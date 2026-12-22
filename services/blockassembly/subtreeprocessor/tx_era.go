package subtreeprocessor

import (
	"context"
	"math"
	"slices"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/txrules"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// txEra is the inclusive range of block heights whose transactions are checked under the
// same consensus rules as the next block's (txrules.EraBounds).
type txEra struct {
	lo, hi uint32
}

// SetTxEra sets the rules the template is built under to those at nextHeight, the height
// of the next block. Block assembly mines a transaction without re-checking it, so one
// validated at a height under other rules (a side block below Genesis or Chronicle, or a
// transaction in flight while the tip crosses an activation height) must
// not reach the template. A network the script engine does not know clears the era, which
// admits everything.
func (stp *SubtreeProcessor) SetTxEra(nextHeight uint32) {
	var next *txEra

	if lo, hi, ok := txrules.EraBounds(stp.settings.ChainCfgParams, nextHeight); ok {
		next = &txEra{lo: lo, hi: hi}
	}

	stp.txEra.Store(next)
}

// TxEra returns the range of validated heights the template admits, ok false when it
// admits every height.
func (stp *SubtreeProcessor) TxEra() (lo, hi uint32, ok bool) {
	era := stp.txEra.Load()
	if era == nil {
		return 0, 0, false
	}

	return era.lo, era.hi, true
}

// lastEraHi is the highest height txrules.EraBounds answers with: the rules past the last
// activation.
const lastEraHi = math.MaxInt32 - 1

// LaneEraDates dates, at utxostore_laneMigration lanes, a record in no block for the transaction
// era. No unminedSince dates a record there (only a half-written one carries it), so the date comes
// from its lane position: the height of a block off the chain the caller dates against that took it,
// else which side of the era's bounds it was handed out on, from the blockchain database's cap grants
// (lane.CapGrant). The answer is a height inside the era for a record to admit and one above it for a
// record to keep out. One value serves one reload or re-admission and reads the grants of each bound
// at most once. It is not safe for concurrent use.
type LaneEraDates struct {
	lo, hi, tip, retention uint32
	offChain               func(ctx context.Context, pos uint64) (height uint32, taken, judged bool)
	read                   func(ctx context.Context, target *chainhash.Hash, height uint32) (*lane.Cap, error)
	// lower and upper are the reads at lo and hi, nil until a record needs one
	lower, upper *laneEraBound
}

// laneEraBound is the cap read at one bound of the era.
type laneEraBound struct {
	// grants is by lane; a lane with no hand-out, or whose grants could not be read, has none
	grants map[uint8]lane.CapGrant
	// unknown is the lanes whose grants could not be read (lane.Cap.Unknown)
	unknown []uint8
	// noBlocks is that no block at or above the bound was ever stored
	noBlocks bool
}

// NewLaneEraDates dates records for the era from lo to hi, with the chain tip at tip, retention as
// utxostore_unminedTxRetention, the blocks off the dating chain offChain answers for
// (lane.ChainView.OffChainHeight, waiting or not as the caller can) and the cap grants read answers.
func NewLaneEraDates(lo, hi, tip, retention uint32,
	offChain func(ctx context.Context, pos uint64) (height uint32, taken, judged bool),
	read func(ctx context.Context, target *chainhash.Hash, height uint32) (*lane.Cap, error)) *LaneEraDates {
	return &LaneEraDates{lo: lo, hi: hi, tip: tip, retention: retention, offChain: offChain, read: read}
}

// ValidatedHeight answers for the record at lane position pos, which is in no block the record
// names. judged is false, with no height, when offChain cannot judge the position yet. It fails
// rather than guess: on a position that is not valid, a failed read of the cap grants, and a lane
// whose grants could not be read at a bound it has to ask.
func (d *LaneEraDates) ValidatedHeight(ctx context.Context, pos uint64) (height uint32, judged bool, err error) {
	if !lane.Valid(pos) {
		return 0, false, errors.NewProcessingError("no valid lane position to date the transaction by")
	}

	forkHeight, taken, judged := d.offChain(ctx, pos)
	if !judged {
		return 0, false, nil
	}

	if taken {
		return forkHeight, true, nil
	}

	laneNum, p := lane.Unpack(pos)
	outside := d.hi + 1

	// The lower bound. Once the tip is retention past it, a record from before it is as old as one
	// due for pruning, and is admitted as below lanes.
	if d.lo > 0 && uint64(d.tip) < uint64(d.lo)+uint64(d.retention) {
		bound, err := d.bound(ctx, &d.lower, d.lo)
		if err != nil {
			return 0, false, err
		}

		if slices.Contains(bound.unknown, laneNum) {
			return 0, false, errors.NewProcessingError("the cap grants of lane %d at height %d could not be read", laneNum, d.lo)
		}

		// at or above After: from a grant handed out with the tip at lo or above
		if g, ok := bound.grants[laneNum]; !ok || g.After == 0 || p < g.After {
			return outside, true, nil
		}
	}

	if d.hi < lastEraHi {
		bound, err := d.bound(ctx, &d.upper, d.hi)
		if err != nil {
			return 0, false, err
		}

		// below First: taken before any block at hi was stored. With no such block, all were.
		if !bound.noBlocks {
			if slices.Contains(bound.unknown, laneNum) {
				return 0, false, errors.NewProcessingError("the cap grants of lane %d at height %d could not be read", laneNum, d.hi)
			}

			if g, ok := bound.grants[laneNum]; !ok || p >= g.First {
				return outside, true, nil
			}
		}
	}

	// 0 means unknown to the filter, which admits it too; 1 is inside every era that starts at 0
	return max(d.lo, 1), true, nil
}

// bound returns the cap read at height, kept in cached. A failed read is not kept.
func (d *LaneEraDates) bound(ctx context.Context, cached **laneEraBound, height uint32) (*laneEraBound, error) {
	if *cached != nil {
		return *cached, nil
	}

	if d.read == nil {
		return nil, errors.NewProcessingError("no lane cap reader to date transactions at height %d", height)
	}

	bound := &laneEraBound{}

	// no target: only the grants are needed, not where a restart window starts
	c, err := d.read(ctx, nil, height)

	switch {
	case errors.Is(err, errors.ErrNotFound):
		bound.noBlocks = true
	case err != nil:
		return nil, errors.NewProcessingError("reading the lane cap grants at the transaction era bound %d", height, err)
	case c == nil:
		return nil, errors.NewProcessingError("no lane cap returned for height %d", height)
	default:
		bound.unknown = c.Unknown
		bound.grants = make(map[uint8]lane.CapGrant, len(c.Grants))
		for _, g := range c.Grants {
			bound.grants[g.Lane] = g
		}
	}

	*cached = bound

	return bound, nil
}

// admitTxLocked reports whether a transaction validated at height (0 when untagged) may
// enter the template: its height is under the next block's rules and none of its parents
// was kept out. A refused transaction is recorded so its descendants are refused too,
// which is why callers offer transactions in queue order, parents before children. An
// admitted transaction that was refused before is forgotten, so its own descendants are
// admitted again. The caller holds droppedMu.
func (stp *SubtreeProcessor) admitTxLocked(hash chainhash.Hash, inpoints *subtreepkg.TxInpoints, height uint32) bool {
	if era := stp.txEra.Load(); era != nil && height != 0 && (height < era.lo || height > era.hi) {
		stp.recordDroppedLocked(hash)
		return false
	}

	if len(stp.droppedTxs) == 0 {
		return true
	}

	if inpoints != nil {
		for _, parent := range inpoints.ParentTxHashes {
			if _, dropped := stp.droppedTxs[parent]; dropped {
				stp.recordDroppedLocked(hash)
				return false
			}
		}
	}

	if _, dropped := stp.droppedTxs[hash]; dropped {
		delete(stp.droppedTxs, hash)
		stp.droppedCount.Add(-1)
	}

	return true
}

func (stp *SubtreeProcessor) recordDroppedLocked(hash chainhash.Hash) {
	if stp.droppedTxs == nil {
		stp.droppedTxs = make(map[chainhash.Hash]struct{})
	}

	if _, ok := stp.droppedTxs[hash]; !ok {
		stp.droppedTxs[hash] = struct{}{}
		stp.droppedCount.Add(1)
	}

	prometheusSubtreeProcessorTxEraDropped.Inc()
}

// filterTxEra removes from the dequeued batches, in queue order, every transaction
// admitTxLocked or the running cap (capAdmitLocked) refuses. It runs before any of them is added
// to the tx map.
func (stp *SubtreeProcessor) filterTxEra(batches []*TxBatch) {
	capMode := stp.runningCapMode()

	var capView *laneCapView
	if capMode != capOff {
		capView = stp.laneCap.Load()
	}

	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	for _, b := range batches {
		// One height per node, or none: anything else is untagged.
		if len(b.validatedHeights) != len(b.nodes) {
			b.validatedHeights = nil
		}

		// one lane position per node, or none
		if len(b.positions) != len(b.nodes) {
			b.positions = nil
		}

		// At shadow before the conversion the cap only counts, which the batch scan does.
		if capMode == capCount {
			if over := capView.countOver(b.positions); over > 0 {
				prometheusRunningCapArrivals.WithLabelValues(capArrivalOverCap, capArrivalCounted).Add(float64(over))
			}
		}

		if len(stp.droppedTxs) == 0 && stp.allInTxEra(b.validatedHeights) &&
			(capMode != capAct || stp.capDroppedCount.Load() == 0 && !capView.anyOver(b.positions)) {
			continue
		}

		kept := 0

		for i := range b.nodes {
			var height uint32
			if b.validatedHeights != nil {
				height = b.validatedHeights[i]
			}

			if !stp.admitTxLocked(b.nodes[i].Hash, b.txInpoints[i], height) {
				continue
			}

			var position uint64
			if b.positions != nil {
				position = b.positions[i]
			}

			if !stp.capAdmitLocked(capMode, capView, b.nodes[i], b.txInpoints[i], position) {
				continue
			}

			b.nodes[kept] = b.nodes[i]
			b.txInpoints[kept] = b.txInpoints[i]

			if b.validatedHeights != nil {
				b.validatedHeights[kept] = b.validatedHeights[i]
			}

			// at utxostore_laneMigration shadow each kept tx keeps its own lane position
			if b.positions != nil {
				b.positions[kept] = b.positions[i]
			}

			kept++
		}

		b.nodes = b.nodes[:kept]
		b.txInpoints = b.txInpoints[:kept]

		if b.validatedHeights != nil {
			b.validatedHeights = b.validatedHeights[:kept]
		}

		if b.positions != nil {
			b.positions = b.positions[:kept]
		}
	}
}

// allInTxEra reports whether every height is untagged (0) or under the next block's rules, so
// admitTxLocked would admit each one while nothing is kept out. It lets the common batch skip
// the per-transaction pass.
func (stp *SubtreeProcessor) allInTxEra(heights []uint32) bool {
	era := stp.txEra.Load()
	if era == nil {
		return true
	}

	for _, h := range heights {
		if h != 0 && (h < era.lo || h > era.hi) {
			return false
		}
	}

	return true
}

// FilterUnminedTxEra returns the reloaded transactions admitTxLocked accepts, in the order
// given. validatedHeights holds, per transaction, the height it was validated at (0 when
// unknown); block assembly derives it (see BlockAssembler.reloadValidatedHeights).
func (stp *SubtreeProcessor) FilterUnminedTxEra(txs []*utxostore.UnminedTransaction, validatedHeights []uint32) []*utxostore.UnminedTransaction {
	if stp.txEra.Load() == nil && stp.droppedCount.Load() == 0 {
		return txs
	}

	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	var kept []*utxostore.UnminedTransaction

	for i, tx := range txs {
		var height uint32
		if i < len(validatedHeights) {
			height = validatedHeights[i]
		}

		admitted := stp.admitTxLocked(tx.Node.Hash, tx.TxInpoints, height)

		switch {
		case admitted && kept != nil:
			kept = append(kept, tx)
		case !admitted && kept == nil:
			kept = make([]*utxostore.UnminedTransaction, i, len(txs))
			copy(kept, txs[:i])
		}
	}

	if kept == nil {
		return txs
	}

	return kept
}

// RestartDroppedTxs starts a reload's own record of dropped transactions. A reload
// re-derives every drop from the UTXO store, which no longer lists a dropped parent a block
// has mined since, so its records replace the old ones. The returned finish keeps the new
// records when the reload succeeded and puts the old ones back when it did not, so a
// failed reload cannot let a queued child of a dropped parent in. The processor does not
// dequeue while a reset reloads.
func (stp *SubtreeProcessor) RestartDroppedTxs() (finish func(reloaded bool)) {
	stp.droppedMu.Lock()
	prev := stp.droppedTxs
	stp.droppedTxs = nil
	stp.droppedCount.Store(0)

	// The running cap's drops too: the reload skips every capped record and records it again
	// (RecordReloadCap).
	prevCap := stp.capDropped
	stp.capDropped = nil
	stp.capDroppedCount.Store(0)
	prometheusRunningCapDroppedSet.Set(0)
	stp.capPendingLock = 0
	stp.capReadmitFrom = nil
	stp.capUnlockPending = nil
	stp.droppedMu.Unlock()

	return func(reloaded bool) {
		if reloaded {
			return
		}

		stp.droppedMu.Lock()
		defer stp.droppedMu.Unlock()

		for hash, d := range prevCap {
			stp.recordCapDropLocked(hash, d)
		}

		// Not through recordDroppedLocked: these drops were counted when they happened.
		if stp.droppedTxs == nil {
			stp.droppedTxs = make(map[chainhash.Hash]struct{}, len(prev))
		}

		for hash := range prev {
			if _, ok := stp.droppedTxs[hash]; !ok {
				stp.droppedTxs[hash] = struct{}{}
				stp.droppedCount.Add(1)
			}
		}
	}
}

// forgetMinedDroppedTxs forgets the dropped transactions a block mines. They are confirmed,
// so their descendants are validated against them under the next block's rules and must
// not stay out for the drop. A block made only of this node's own subtrees has no map, and
// mines nothing that was dropped: a dropped transaction never entered them.
//
// It returns the drops it forgot, for a move that fails afterwards to put back
// (restoreForgottenDroppedTxs): the block is then not applied.
func (stp *SubtreeProcessor) forgetMinedDroppedTxs(mined *SortedHashSet) []chainhash.Hash {
	if mined == nil || stp.droppedCount.Load() == 0 {
		return nil
	}

	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	var forgotten []chainhash.Hash

	for hash := range stp.droppedTxs {
		if mined.Exists(hash) {
			delete(stp.droppedTxs, hash)
			stp.droppedCount.Add(-1)

			forgotten = append(forgotten, hash)
		}
	}

	return forgotten
}

// restoreForgottenDroppedTxs puts back the drops a failed move forgot. Not through
// recordDroppedLocked: these drops were counted when they happened.
func (stp *SubtreeProcessor) restoreForgottenDroppedTxs(forgotten []chainhash.Hash) {
	if len(forgotten) == 0 {
		return
	}

	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	if stp.droppedTxs == nil {
		stp.droppedTxs = make(map[chainhash.Hash]struct{}, len(forgotten))
	}

	for _, hash := range forgotten {
		if _, ok := stp.droppedTxs[hash]; !ok {
			stp.droppedTxs[hash] = struct{}{}
			stp.droppedCount.Add(1)
		}
	}
}

// keepPreviousNodeFunc returns the check a moveBack applies to the template it rebuilds around
// the moved-back block: a node one of whose parents was kept out is kept out too, recorded so
// its own descendants follow, and taken out of the tx map. Only a drop from the moved-back
// block can orphan a template node, since every earlier drop already kept its descendants out
// on admission, so the check runs only when droppedFromBlock is set.
func (stp *SubtreeProcessor) keepPreviousNodeFunc(droppedFromBlock bool) func(hash chainhash.Hash) bool {
	if !droppedFromBlock {
		return func(chainhash.Hash) bool { return true }
	}

	return func(hash chainhash.Hash) bool {
		inpoints, ok := stp.currentTxMap.Get(hash)
		if !ok || inpoints == nil {
			return true
		}

		stp.droppedMu.Lock()
		defer stp.droppedMu.Unlock()

		for _, parent := range inpoints.ParentTxHashes {
			if _, dropped := stp.droppedTxs[parent]; dropped {
				stp.recordDroppedLocked(hash)
				stp.currentTxMap.Delete(hash)

				return false
			}
		}

		return true
	}
}

// dropStrandedHeld keeps out of the template the held-back transactions whose parent the move-back
// did not emit: recorded as dropped, so their descendants follow, and taken out of the tx map.
func (stp *SubtreeProcessor) dropStrandedHeld(block *model.Block, hashes []chainhash.Hash) {
	if len(hashes) == 0 {
		return
	}

	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	for _, hash := range hashes {
		stp.recordDroppedLocked(hash)
		stp.currentTxMap.Delete(hash)
	}

	stp.strandedHeld = append(stp.strandedHeld, hashes...)

	stp.logger.Warnf("[moveBackBlock:BulkBuild][%s] dropped %d held-back transactions whose parent is not in the template", block.String(), len(hashes))
}

func (stp *SubtreeProcessor) clearStrandedHeld() {
	stp.droppedMu.Lock()
	stp.strandedHeld = nil
	stp.droppedMu.Unlock()
}

// strandedHeldHashes returns a copy of the held-back transactions this reorg's move-back dropped.
func (stp *SubtreeProcessor) strandedHeldHashes() []chainhash.Hash {
	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	return append([]chainhash.Hash(nil), stp.strandedHeld...)
}

// strandedHeldNotMined returns the held-back transactions dropped by the reorg's move-backs that no
// moveForward block mined, so the reorg marks them not on the longest chain like the rest of the
// moved-back transactions it keeps out of the template.
func (stp *SubtreeProcessor) strandedHeldNotMined(movedBack map[chainhash.Hash]bool) []chainhash.Hash {
	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	var out []chainhash.Hash

	for _, hash := range stp.strandedHeld {
		if minedForward, ok := movedBack[hash]; ok && !minedForward {
			out = append(out, hash)
		}
	}

	return out
}
