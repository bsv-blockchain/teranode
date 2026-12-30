package blockvalidation

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	bloboptions "github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// Lane rows for a block stored by quick validation, at utxostore_laneMigration shadow (lanes
// Phase 1). Full validation builds a peer block's rows from the lane bitmaps subtree validation
// saved beside each subtree (laneRows). Quick validation runs no subtree validation, so it builds
// them from the records it writes itself. A record utxoset or Aerospike creates for the block comes
// back with the lane position it was written with; one that comes back without a valid position, as
// a SQL-store create does, is left out and counted. A record the list found already written, by an
// earlier attempt of the block or before it, holds another position than the one the store took for
// this attempt, which was burned, not written. At lanes the store answers with the record's
// position where an earlier netted write left the record; every other one is read back. A
// transaction skipped as unspendable is looked up only in a batch that found records already
// written, as for the restamp with the block's ID (readBatchLanePositions); otherwise it counts as
// stored without a record. The rows are
// the ones P2 builds: one Roaring bitmap per lane, turned into map rows by lane.BuildBlockRows, with
// the coinbase left out, since block assembly creates it. A redone block takes the position of every
// record its list finds already written, from the store's answer or by reading it, so no record
// takes a second position; a skipped transaction's record is read back only when that list found one
// it had to read. Its rows can also hold a skipped transaction stored
// before the block that the first attempt did not look for.

// quickLanePendingMax is how many positions a block's collection holds unsorted, at 8 bytes each,
// before it adds them to its per-lane bitmaps. The bitmaps' own size depends on how the positions
// spread: those a block's creates take are near-consecutive runs, but a record read back keeps the
// position it was first written with, anywhere in any lane.
const quickLanePendingMax = 1 << 16

// quickLaneReadChunk is how many records one read of existing records' positions asks for, and
// quickLaneReadConcurrency how many such reads run at once across every block (quickLaneReadSlots).
const (
	quickLaneReadChunk       = 1024
	quickLaneReadConcurrency = 8
)

// quickLaneReadTimeout bounds a batch's read-backs of positions together: past it the read counts
// as failed, whether or not the store has answered (readLanePositions). A variable so a test can
// shorten it.
var quickLaneReadTimeout = 30 * time.Second

// quickLanePositions collects the lane positions of one quick-validation attempt of one block, by
// subtree, as the subtrees' lane bitmaps files hold them. A nil collection, which is what an
// attempt at off has, collects nothing.
type quickLanePositions struct {
	mu sync.Mutex
	// pending are positions not yet added to subtrees, by subtree index and lane.
	pending  map[int]map[uint8][]uint64
	npending int
	// lastIdx and lastPending are the subtree the last position went to and its pending map, so a
	// run of positions from one subtree looks the subtree up once.
	lastIdx     int
	lastPending map[uint8][]uint64
	// subtrees are the per-lane bitmaps of each subtree, by its index in the block.
	subtrees map[int]lane.LaneBitmaps
	// unpositioned counts records stored with no valid position: written before shadow, or by a
	// store that returned none.
	unpositioned int
	// noRecord holds, by subtree index, the node indexes of the transactions whose create is skipped
	// as unspendable (shouldSkipUnspendableCreate) and that their batch did not find a record for. A
	// batch that found no records already written does not look, so one stored before the block is
	// held here though its record holds a position; the rows leave it out either way.
	noRecord map[int]*roaring64.Bitmap
	// failed is the first read of existing records that failed; the collection is then incomplete.
	failed error
}

// quickLanePositionsKey is the context key of an attempt's collection. The collection travels on
// the context because an attempt reaches the store through three batch drivers and their stages,
// all of which derive their contexts from the attempt's, and a block retried is a new attempt with
// a new collection.
type quickLanePositionsKey struct{}

// withQuickLanePositions returns ctx carrying a new, empty collection for one quick-validation
// attempt, or ctx unchanged when lanes are off.
func (u *BlockValidation) withQuickLanePositions(ctx context.Context) context.Context {
	if u.settings == nil || !u.settings.UtxoStore.LaneMigration.Stamps() {
		return ctx
	}

	return context.WithValue(ctx, quickLanePositionsKey{}, newQuickLanePositions())
}

// newQuickLanePositions is an empty collection.
func newQuickLanePositions() *quickLanePositions {
	return &quickLanePositions{pending: map[int]map[uint8][]uint64{}, subtrees: map[int]lane.LaneBitmaps{}, noRecord: map[int]*roaring64.Bitmap{}}
}

// quickLanePositionsFrom is the collection ctx carries, or nil.
func quickLanePositionsFrom(ctx context.Context) *quickLanePositions {
	q, _ := ctx.Value(quickLanePositionsKey{}).(*quickLanePositions)

	return q
}

// add records the positions of records of the subtree at subtreeIdx the block is stored with.
func (q *quickLanePositions) add(subtreeIdx int, positions ...uint64) {
	if q == nil || len(positions) == 0 {
		return
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	for _, v := range positions {
		q.addLocked(subtreeIdx, v)
	}
}

// addLocked records one position, adding the pending ones to the bitmaps at the bound.
func (q *quickLanePositions) addLocked(subtreeIdx int, v uint64) {
	if !lane.Valid(v) {
		q.unpositioned++
		return
	}

	byLane := q.lastPending
	if byLane == nil || q.lastIdx != subtreeIdx {
		byLane = q.pending[subtreeIdx]
		if byLane == nil {
			byLane = map[uint8][]uint64{}
			q.pending[subtreeIdx] = byLane
		}

		q.lastIdx, q.lastPending = subtreeIdx, byLane
	}

	l, p := lane.Unpack(v)
	byLane[l] = append(byLane[l], p)
	q.npending++

	if q.npending >= quickLanePendingMax {
		q.flushLocked()
	}
}

// addCreated records the position of every record a list's results say this call created, under
// the subtree index of the transaction beside it. A transaction reported existing is not one of
// them: the position taken for it was burned, so applyList takes the record's own position from the
// result or has it read back.
func (q *quickLanePositions) addCreated(results []utxo.SpendAndCreateMultiResult, subtreeIdxs []int) {
	if q == nil {
		return
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	for i, r := range results {
		if r.Status != utxo.MultiTxCreated {
			continue
		}

		position := lane.None
		if r.Meta != nil {
			position = r.Meta.LanePosition
		}

		q.addLocked(subtreeIdxs[i], position)
	}
}

// addNoRecord records transactions the block is stored without a record for, by their node
// indexes in the subtree at subtreeIdx.
func (q *quickLanePositions) addNoRecord(subtreeIdx int, nodes ...uint64) {
	if q == nil || len(nodes) == 0 {
		return
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	bm := q.noRecord[subtreeIdx]
	if bm == nil {
		bm = roaring64.New()
		q.noRecord[subtreeIdx] = bm
	}

	bm.AddMany(nodes)
}

// noRecordOf returns, for each of the block's n subtrees in order, the node indexes of its
// transactions stored without a record, and how many there are in all.
func (q *quickLanePositions) noRecordOf(n int) ([]*roaring64.Bitmap, uint64) {
	q.mu.Lock()
	defer q.mu.Unlock()

	out := make([]*roaring64.Bitmap, n)

	var total uint64

	for i := range out {
		out[i] = roaring64.New()
		if bm := q.noRecord[i]; bm != nil {
			out[i].Or(bm)
			total += bm.GetCardinality()
		}
	}

	return out, total
}

// fail records a read that failed, which makes the collection incomplete.
func (q *quickLanePositions) fail(err error) {
	if q == nil {
		return
	}

	q.mu.Lock()
	if q.failed == nil {
		q.failed = err
	}
	q.mu.Unlock()
}

// hasFailed reports whether a read has failed.
func (q *quickLanePositions) hasFailed() bool {
	q.mu.Lock()
	defer q.mu.Unlock()

	return q.failed != nil
}

// flushLocked adds the pending positions to the subtrees' per-lane bitmaps.
func (q *quickLanePositions) flushLocked() {
	for idx, byLane := range q.pending {
		lanes := q.subtrees[idx]
		if lanes == nil {
			lanes = lane.LaneBitmaps{}
			q.subtrees[idx] = lanes
		}

		for l, positions := range byLane {
			bm := lanes[l]
			if bm == nil {
				bm = roaring64.New()
				lanes[l] = bm
			}

			bm.AddMany(positions)

			byLane[l] = positions[:0]
		}
	}

	q.npending = 0
}

// subtreeBitmaps flushes the collection and returns the per-lane bitmaps of each of the block's n
// subtrees, in order: empty for a subtree whose records hold no position.
func (q *quickLanePositions) subtreeBitmaps(n int) []lane.LaneBitmaps {
	q.mu.Lock()
	defer q.mu.Unlock()

	q.flushLocked()

	out := make([]lane.LaneBitmaps, n)
	for i := range out {
		out[i] = q.subtrees[i]
		if out[i] == nil {
			out[i] = lane.LaneBitmaps{}
		}
	}

	return out
}

// readExistingLanePositions reads back the lane position of each transaction in hashes, ones of the
// subtree at subtreeIdx whose record already existed, and records it. A record not found, or one
// without a valid position, counts as unpositioned. A read that fails, whole or for one record, is
// recorded in q (fail).
func (u *BlockValidation) readExistingLanePositions(ctx context.Context, q *quickLanePositions, subtreeIdx int, hashes []*chainhash.Hash) {
	u.readLanePositions(ctx, q, subtreeIdx, hashes)
}

// laneChunkRead is one chunk's read-back: the positions read and the read's error.
type laneChunkRead struct {
	positions []uint64
	err       error
}

// readLanePositions reads hashes' positions in chunks of quickLaneReadChunk and returns by
// quickLaneReadTimeout, or when ctx ends, whether or not every read has. It does not wait for a
// read past the deadline, because the Aerospike client does not follow its context: such a read
// keeps its goroutine and its slot of the pool every block shares (quickLaneReadSlots) until the
// store answers, its answer is dropped, and the read counts as failed.
func (u *BlockValidation) readLanePositions(ctx context.Context, q *quickLanePositions, subtreeIdx int, hashes []*chainhash.Hash) {
	// Once a read has failed the collection is incomplete, so nothing more is read for it.
	if q == nil || len(hashes) == 0 || q.hasFailed() {
		return
	}

	readCtx, cancel := context.WithTimeout(ctx, quickLaneReadTimeout)
	defer cancel()

	chunks := (len(hashes) + quickLaneReadChunk - 1) / quickLaneReadChunk

	// Room for every chunk, so a read that answers after this call returned never blocks.
	results := make(chan laneChunkRead, chunks)

	go u.dispatchLaneReads(readCtx, hashes, results)

	for got := 0; got < chunks; got++ {
		select {
		case r := <-results:
			// A result and the deadline can be ready together; one past the deadline does not count.
			if err := readCtx.Err(); err != nil {
				q.fail(err)

				return
			}

			q.add(subtreeIdx, r.positions...)

			if r.err != nil {
				q.fail(r.err)

				return
			}

			if quickLanePositionsFrom(ctx) == q {
				countQuickLaneRecords(quickLaneReadBack, len(r.positions))
			}
		case <-readCtx.Done():
			q.fail(readCtx.Err())

			return
		}
	}
}

// quickLaneReadSlots is the slot pool every block's position reads share, quickLaneReadConcurrency
// slots, so reads stuck in the store hold at most that many: a later block finds no free slot,
// times out, and its read counts as failed.
func (u *BlockValidation) quickLaneReadSlots() chan struct{} {
	u.quickLaneSlotsOnce.Do(func() { u.quickLaneSlots = make(chan struct{}, quickLaneReadConcurrency) })

	return u.quickLaneSlots
}

// dispatchLaneReads starts one read per chunk of hashes, each once it holds a slot, and stops when
// readCtx ends. Each read checks readCtx before the store call; a read that passed that check just
// before the deadline can still reach the store, at most one per slot. A read that fails sets failed
// before it frees its slot, and each read checks failed before the store call, so the read that
// takes a failed read's slot never reaches the store, whether or not the collector has received the
// failure yet. Once failed is set, only reads that had already passed that check can still reach the
// store, at most one per other slot.
func (u *BlockValidation) dispatchLaneReads(readCtx context.Context, hashes []*chainhash.Hash, results chan<- laneChunkRead) {
	slots := u.quickLaneReadSlots()

	var failed atomic.Bool

	for start := 0; start < len(hashes); start += quickLaneReadChunk {
		chunk := hashes[start:min(start+quickLaneReadChunk, len(hashes))]

		select {
		case slots <- struct{}{}:
		case <-readCtx.Done():
			return
		}

		go func() {
			defer func() { <-slots }()

			if err := readCtx.Err(); err != nil {
				results <- laneChunkRead{err: err}

				return
			}

			// A read that failed has sent its failure already, so this chunk is not read.
			if failed.Load() {
				return
			}

			r := u.readLaneChunk(readCtx, chunk)
			results <- r

			if r.err != nil {
				failed.Store(true)
			}
		}()
	}
}

// readLaneChunk reads one chunk's positions.
func (u *BlockValidation) readLaneChunk(readCtx context.Context, chunk []*chainhash.Hash) laneChunkRead {
	items := make([]*utxo.UnresolvedMetaData, 0, len(chunk))
	for i, h := range chunk {
		items = append(items, &utxo.UnresolvedMetaData{Hash: *h, Idx: i})
	}

	if err := u.utxoStore.BatchDecorate(readCtx, items, fields.LanePosition); err != nil {
		return laneChunkRead{err: err}
	}

	r := laneChunkRead{positions: make([]uint64, 0, len(items))}

	for _, it := range items {
		switch {
		case it.Err != nil && !errors.Is(it.Err, errors.ErrTxNotFound):
			if r.err == nil {
				r.err = it.Err
			}
		case it.Err == nil && it.Data != nil:
			r.positions = append(r.positions, it.Data.LanePosition)
		default:
			r.positions = append(r.positions, lane.None)
		}
	}

	return r
}

// writeQuickLaneBitmaps writes each of block's subtrees' lane bitmaps file from the positions its
// quick validation collected on ctx, so the mined step builds the block's rows from them, as from
// the files subtree validation writes. Each file also lists its subtree's transactions stored
// without a record, which the rows leave out and the setMined worker's mined write passes over. It
// returns how many there are in the block. complete is false, counted and logged, when a read of
// existing positions failed or a file could not be written; the block must not then be stored.
func (u *BlockValidation) writeQuickLaneBitmaps(ctx context.Context, block *model.Block) (withoutRecord uint64, complete bool) {
	q := quickLanePositionsFrom(ctx)
	if q == nil || len(block.Subtrees) == 0 {
		return 0, true
	}

	q.mu.Lock()
	q.flushLocked()
	failed, unpositioned := q.failed, q.unpositioned
	q.mu.Unlock()

	lane.CountTxsWithoutPosition(laneQuickValidationService, unpositioned)

	if failed != nil {
		lane.CountRowInsertFailure(lane.BlockPeer)
		u.logger.Warnf("[writeQuickLaneBitmaps][%s] not storing the block: the lane positions of its existing records could not be read: %v", block.Hash().String(), failed)

		return 0, false
	}

	noRecord, withoutRecord := q.noRecordOf(len(block.Subtrees))

	if err := u.storeQuickLaneFiles(ctx, block, q.subtreeBitmaps(len(block.Subtrees)), noRecord); err != nil {
		lane.CountMissingBitmaps(lane.BlockPeer, lane.MissingBitmapsWriteFailed, 1)
		u.logger.Warnf("[writeQuickLaneBitmaps][%s] not storing the block: a subtree's lane bitmaps file was not written: %v", block.Hash().String(), err)

		return 0, false
	}

	return withoutRecord, true
}

// commitMinedLaneRows is quick validation's mined step, at shadow: its creates marked mined every
// record they wrote, so it runs the mined step's lane part (storeMinedLaneRows), which builds the rows
// from the files writeQuickLaneBitmaps wrote, and sets mined_set. A failure leaves mined_set false,
// and the block is queued for the setMined worker, whose full run is the retry the mined-not-set
// sweep also reaches. Before lane input is strict, when the rows had landed at mined_set generation 0,
// a failed row step in the setMined worker (rows that cannot be built, or the insert) or a mined
// write that only left records unmarked can still set mined_set through the stored-rows shortcut,
// under the conditions markMinedIfLaneRowsStored and markMinedAfterIncompleteWrite check. A block AddBlock found stored,
// possibly by another route under another id, is left to that worker too: only it marks the records
// with the stored block's id.
func (u *BlockValidation) commitMinedLaneRows(ctx context.Context, block *model.Block, storedHere bool, caller string) {
	if !storedHere {
		u.enqueueSetMined(block.Hash())

		return
	}

	// ctx is the catch-up errgroup's context, which any failing worker of the run cancels: a peer's
	// missing subtree for another block cut this step after its rows had landed. So the step runs
	// detached from ctx, as the unlock does, bounded by postCommitTimeout. A shutdown waits for it
	// only as commitBlock's doc says: up to Server.Stop's deadline, and only once registered.
	stepCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), postCommitTimeout)
	defer cancel()

	// The block was stored just above under block.ID, so its mined_set generation is still the first one.
	err := u.storeMinedLaneRows(stepCtx, block, &model.BlockHeaderMeta{ID: block.ID}, false, nil, nil, false)
	if err == nil {
		err = u.blockchainClient.SetBlockMinedSet(stepCtx, block.Hash(), 0)
	}

	if err != nil {
		u.logger.Warnf("[%s][%s] the block is stored not yet mined, for the setMined worker: %v", caller, block.Hash().String(), err)
		u.enqueueSetMined(block.Hash())

		return
	}

	// At lanes the block's rows rest on its member count alone until its sample reads some members.
	u.queueLaneSample(block.Hash())
}

// storeQuickLaneBitmaps writes the lane bitmaps file of each of block's subtrees, bitmaps[i] for
// subtree i, with the subtree file's expiry, listing no transaction stored without a record.
func (u *BlockValidation) storeQuickLaneBitmaps(ctx context.Context, block *model.Block, bitmaps []lane.LaneBitmaps) error {
	return u.storeQuickLaneFiles(ctx, block, bitmaps, nil)
}

// storeQuickLaneFiles is storeQuickLaneBitmaps with noRecord[i], when noRecord is set, the node
// indexes of subtree i's transactions stored without a record.
func (u *BlockValidation) storeQuickLaneFiles(ctx context.Context, block *model.Block, bitmaps []lane.LaneBitmaps, noRecord []*roaring64.Bitmap) error {
	if u.subtreeStore == nil {
		return nil
	}

	dah := block.Height + u.subtreeBlockHeightRetention

	for i, hash := range block.Subtrees {
		var skipped *roaring64.Bitmap
		if noRecord != nil {
			skipped = noRecord[i]
		}

		data, err := lane.EncodeSubtreeBitmaps(lane.SubtreeBitmaps{SubtreeHash: *hash, Lanes: bitmaps[i], NoRecord: skipped})
		if err != nil {
			return err
		}

		if err = u.subtreeStore.Set(ctx, hash[:], fileformat.FileTypeSubtreeLaneBitmaps, data,
			bloboptions.WithAllowOverwrite(true), bloboptions.WithDeleteAt(dah)); err != nil {
			return errors.NewStorageError("[writeQuickLaneBitmaps][%s] storing the lane bitmaps of subtree %d (%s)", block.Hash().String(), i, hash.String(), err)
		}
	}

	return nil
}

// laneQuickValidationService is the service label quick validation counts its records stored
// without a lane position under.
const laneQuickValidationService = "blockvalidation"
