package subtreeprocessor

import (
	"context"
	"runtime"
	"sync"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	txmap "github.com/bsv-blockchain/go-tx-map"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// deferredBlockDrain is the end of a moveForwardBlock that the caller runs
// after it has reported the block as applied: the drain of the queue that
// built up while the block was applied (filtered against the block, as
// dequeueDuringBlockMovement does) and the clear of the retired tx map half.
// Neither changes what the block itself did, and both used to sit between the
// block being applied and MoveForwardBlock returning - seconds on a large
// block, during which block assembly kept serving empty mining candidates.
//
// The drain's time cutoff is sampled when the drain starts, after the
// response, not when the block was applied. It therefore also takes the
// batches queued while the block was being answered, and filters them against
// the block the same way, which only drops more txs that the block already
// holds.
type deferredBlockDrain struct {
	drainQueue        bool // false on the own-block path, which never drains
	transactionMap    *SortedHashSet
	losingTxHashesMap txmap.TxMap
	conflictingHashes map[chainhash.Hash]struct{}
	// ackConflictIntents is set when the block has conflicting nodes, so ProcessConflicting ran
	// for it and left a forward intent to acknowledge. It does not depend on how many
	// transactions the operation demoted, which can be none.
	ackConflictIntents bool
	// skipNotification is whether the subtrees the drain completes are stored without being
	// announced: a fork reorg stores and announces what it built at its end. The drain after a block
	// leaves it false.
	skipNotification bool
}

// runDeferredBlockDrain runs the end of a moveForwardBlock that
// handleMoveForwardRequest deferred past its response. The block is already
// applied and reported, so nothing here can be rolled back: a failure is
// logged and requests a block assembly reset (TakeDrainResetRequested), which
// reloads the unmined transactions from the UTXO store. Storage errors seen by
// the flush keep the disk tx map's own reset path.
func (stp *SubtreeProcessor) runDeferredBlockDrain(ctx context.Context, block *model.Block, drain *deferredBlockDrain) {
	if drainStartHook != nil {
		drainStartHook()
	}

	if drain.drainQueue {
		if err := stp.runHandlerWithRecover("deferredBlockDrain", func() error {
			return stp.drainQueueAfterBlock(ctx, drain)
		}); err != nil {
			stp.logger.Errorf("[SubtreeProcessor][%s] error draining the queue after moveForwardBlock, requesting a block assembly reset: %v", block.String(), err)
			stp.drainResetRequested.Store(true)
		}

		// addNode does not count what it adds; finalizeBlockProcessing's
		// recount ran before this drain, so count again.
		stp.setTxCountFromSubtrees()

		// The drain's own SetIfNotExists calls may still be below
		// logBufferSize; flush so a failure among them is seen here.
		stp.flushDiskTxMapWriters()
		stp.drainAndLogDiskTxMapErr("moveForwardBlock_postDequeue")
	}

	if err := stp.runHandlerWithRecover("clearCurrentTxMapShadow", func() error {
		stp.clearCurrentTxMapShadow()
		return nil
	}); err != nil {
		stp.logger.Errorf("[SubtreeProcessor][%s] error clearing the retired tx map after moveForwardBlock, requesting a block assembly reset: %v", block.String(), err)
		stp.drainResetRequested.Store(true)
	}

	// The clear is moveForwardBlock's commit point, so a storage error from it
	// keeps the label it had when the clear ran inside moveForwardBlock.
	stp.drainAndLogDiskTxMapErr("moveForwardBlock_commit")
	if !stp.drainResetRequested.Load() && drain.ackConflictIntents {
		// The block is committed. A failed acknowledgement is only reported, as in moveForwardBlock:
		// the finished intent stays pending, and the next startup replays and acknowledges it.
		if err := utxo.CompleteConflictIntentsForBlock(ctx, stp.utxoStore, *block.Hash()); err != nil {
			stp.logger.Errorf("[SubtreeProcessor][%s] conflict WAL acknowledgement failed after commit; the intent stays pending until startup recovery: %v", block.String(), err)
		}
	}
}

// drainQueueAfterBlock drains the queue as dequeueDuringBlockMovement does -
// the same batches, the same txs skipped and the same txs added in the same
// order - but filters the txs, inserts them into the tx map and builds their
// subtrees on every core instead of one tx at a time. A block queues seconds of
// ingest while it is applied, millions of txs on a busy node.
//
// It falls back to the sequential drain when the block left conflicting
// hashes, because then a tx is skipped when an earlier queued tx was, which is
// an order the parallel steps do not keep, and when a queued tx has no
// inpoints, which addNode treats specially.
func (stp *SubtreeProcessor) drainQueueAfterBlock(ctx context.Context, drain *deferredBlockDrain) error {
	if len(drain.conflictingHashes) > 0 {
		return stp.dequeueDuringBlockMovement(drain.transactionMap, drain.losingTxHashesMap, drain.conflictingHashes, drain.skipNotification)
	}

	stp.drainingBlockSet = drain.transactionMap
	defer func() { stp.drainingBlockSet = nil }()

	return stp.forEachDrainChunk(drainChunkItems, func(batches []*TxBatch) (int, error) {
		return stp.addDrainedBatches(ctx, batches, drain)
	})
}

// drainStartHook, when set, runs as the deferred drain starts. Nil in production; tests set it
// to hold the drain where they need it, which ordering on newSubtreeChan cannot do reliably when
// a test reads that channel with one gated goroutine. Production is not order-sensitive here:
// runNewSubtreeListener (services/blockassembly/Server.go) hands each request to one of the
// parallel storage workers and answers its ErrChan from there, so a snapshot store waits only
// for its own write.
var drainStartHook func()

// drainChunkItems is about how many txs drainQueueAfterBlock takes off the
// queue at a time: enough to keep every core busy, few enough that the queue
// length stays close to the truth while a large backlog drains.
var drainChunkItems = 1 << 20 // a var so tests can make the drain cross chunks

// addDrainedBatches adds one chunk of drained batches, in parallel unless a
// tx in it has no inpoints. It reports how many it placed in subtrees.
func (stp *SubtreeProcessor) addDrainedBatches(ctx context.Context, batches []*TxBatch, drain *deferredBlockDrain) (int, error) {
	total := 0
	for _, batch := range batches {
		total += len(batch.nodes)
	}

	nodes := make([]subtreepkg.Node, 0, total)
	inpoints := make([]*subtreepkg.TxInpoints, 0, total)
	positions := drainedPositions(batches, total)

	for _, batch := range batches {
		nodes = append(nodes, batch.nodes...)
		inpoints = append(inpoints, batch.txInpoints...)
	}

	for _, ip := range inpoints {
		if ip == nil {
			return stp.addDrainedNodesSequentially(nodes, inpoints, positions, drain.transactionMap, drain.losingTxHashesMap, drain.skipNotification)
		}
	}

	keep := filterDrainedNodes(nodes, drain.transactionMap, drain.losingTxHashesMap)

	setIfNotExistsInOrder(stp.currentTxMap, nodes, inpoints, positions, keep)

	// Compact in place: nodes is not read again, and each write lands at or
	// before the position being read.
	kept := nodes[:0]

	// the subtrees are built from each tx's own position, for their lane bitmaps
	var keptPositions []uint64
	if positions != nil {
		keptPositions = make([]uint64, 0, len(nodes))
	}

	for i := range nodes {
		if keep[i] {
			kept = append(kept, nodes[i])

			if positions != nil {
				keptPositions = append(keptPositions, positions[i].Own)
			}
		}
	}

	prometheusSubtreeProcessorDequeuedTxs.Add(float64(total))

	if err := stp.parallelBuildRemainderSubtrees(ctx, kept, keptPositions, drain.skipNotification); err != nil {
		return 0, err
	}

	return len(kept), nil
}

// drainedPositions returns the lane positions of the batches' transactions in batch order, total
// of them, or nil when no batch carries any, as at utxostore_laneMigration off.
func drainedPositions(batches []*TxBatch, total int) []lane.TxPositions {
	var positions []lane.TxPositions

	at := 0

	for _, batch := range batches {
		if batch.positions != nil {
			if positions == nil {
				positions = make([]lane.TxPositions, total)
			}

			copy(positions[at:], batch.positions)
		}

		at += len(batch.nodes)
	}

	return positions
}

// addDrainedNodesSequentially is dequeueDuringBlockMovement's per-tx loop
// for nodes already taken from the queue, without conflicting hashes. It
// reports how many it placed in subtrees: a duplicate that placeNode skipped
// is not counted, and a node that placeNode put in a subtree is counted even
// when completing that subtree failed.
func (stp *SubtreeProcessor) addDrainedNodesSequentially(nodes []subtreepkg.Node, inpoints []*subtreepkg.TxInpoints, positions []lane.TxPositions,
	transactionMap *SortedHashSet, losingTxHashesMap txmap.TxMap, skipNotification bool) (int, error) {
	placed := 0

	for i, node := range nodes {
		if transactionMap != nil && transactionMap.Exists(node.Hash) {
			continue
		}

		if losingTxHashesMap != nil && losingTxHashesMap.Exists(node.Hash) {
			continue
		}

		var held lane.TxPositions
		if positions != nil {
			held = positions[i]
		}

		wasPlaced, err := stp.placeNodeAt(node, inpoints[i], held, skipNotification)
		if err != nil {
			stp.logger.Errorf("[SubtreeProcessor] error adding node %s during sequential remainder processing: %v", node.Hash.String(), err)
		}

		if wasPlaced {
			placed++
		}
	}

	prometheusSubtreeProcessorDequeuedTxs.Add(float64(len(nodes)))

	return placed, nil
}

// filterDrainedNodes reports, per node, whether it is neither in the block
// nor on the losing side of a conflict. Both maps are read-only here.
func filterDrainedNodes(nodes []subtreepkg.Node, transactionMap *SortedHashSet, losingTxHashesMap txmap.TxMap) []bool {
	keep := make([]bool, len(nodes))

	forEachChunk(len(nodes), func(start, end int) {
		for i := start; i < end; i++ {
			h := nodes[i].Hash

			keep[i] = !(transactionMap != nil && transactionMap.Exists(h)) &&
				!(losingTxHashesMap != nil && losingTxHashesMap.Exists(h))
		}
	})

	return keep
}

// setIfNotExistsInOrder inserts every kept node into m, as addNode does one
// node at a time, and clears keep for the nodes m already held. Copies of the
// same hash always go to the same worker, which walks its nodes in input
// order, so the first copy is the one that is inserted and kept, as it is
// when the nodes are added one by one.
//
// positions, when not nil, holds each node's lane positions, kept with its inpoints.
func setIfNotExistsInOrder(m TxInpointsMap, nodes []subtreepkg.Node, inpoints []*subtreepkg.TxInpoints, positions []lane.TxPositions, keep []bool) {
	workers := runtime.GOMAXPROCS(0)

	owned := make([][]int, workers)
	for i := range nodes {
		if keep[i] {
			w := int(uint16(nodes[i].Hash[0])<<8|uint16(nodes[i].Hash[1])) % workers
			owned[w] = append(owned[w], i)
		}
	}

	var wg sync.WaitGroup

	for _, idxs := range owned {
		if len(idxs) == 0 {
			continue
		}

		wg.Go(func() {
			for _, i := range idxs {
				var held lane.TxPositions
				if positions != nil {
					held = positions[i]
				}

				if _, wasSet := m.SetIfNotExistsAt(nodes[i].Hash, inpoints[i], held); !wasSet {
					keep[i] = false
				}
			}
		})
	}

	wg.Wait()
}

// forEachChunk splits [0, n) into one contiguous chunk per GOMAXPROCS worker
// and runs fn on each in parallel.
func forEachChunk(n int, fn func(start, end int)) {
	workers := runtime.GOMAXPROCS(0)
	chunk := max(1024, (n+workers-1)/workers)

	var wg sync.WaitGroup

	for start := 0; start < n; start += chunk {
		end := min(start+chunk, n)

		wg.Go(func() { fn(start, end) })
	}

	wg.Wait()
}
