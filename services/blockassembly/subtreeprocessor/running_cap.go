package subtreeprocessor

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// The running cap (the lanes design, "Stuck transactions: capped, then dropped and locked").
//
// A pooled transaction is over the cap when its lane position is below its lane's cap grant
// (lane.CapGrant) for the block the pool sits on: the cap height is that block's height less
// utxostore_unminedTxRetention, and a position below the cap grant was taken below the cap height.
// The test is position only. A lane whose cap grant does not exist, or whose grants could not be
// read, caps nothing.
//
// Each block that holds transactions already copies every pooled transaction, with its lane
// position, into a fresh tx map (processRemainderTxHashes, processOwnBlockSubtreeNodes). The test is
// one comparison in that copy, and the over-cap transactions it finds are acted on once the block
// has been answered (applyRunningCap). A block with no transactions copies nothing, so the test
// waits for the next block that has some. A reorg's move-back puts a transaction back as today, and
// the walk of the reorg's forward blocks finds it.
//
// Under strict lane input (settings.UtxoStoreSettings.LaneStrict) the cap acts. It locks an
// over-cap transaction and every pooled descendant with the store's lock call, and only once the
// lock has committed takes them out of the pool and keeps their hashes, with the height they were
// dropped at, for global_blockHeightRetention blocks. A failed lock leaves them in the pool, and the
// next block's walk finds them again. An arriving transaction over the cap, or one spending a
// dropped hash, is kept out, kept as dropped, and locked. A block that mines a dropped hash takes it
// out of the set.
//
// At utxostore_laneMigration shadow before the historical conversion, lane input is not strict, and
// the cap only counts: the pooled transactions over it after each block, and the arrivals over it.

// capMode is what the running cap does at this node's migration step.
type capMode int

const (
	// capOff: utxostore_laneMigration off; the pool keeps no lane positions.
	capOff capMode = iota
	// capCount: shadow before the historical conversion; the cap only counts.
	capCount
	// capAct: strict lane input; the cap locks and drops.
	capAct
)

func (stp *SubtreeProcessor) runningCapMode() capMode {
	switch {
	case !stp.keepsLanePositions():
		return capOff
	case stp.laneStrict():
		return capAct
	default:
		return capCount
	}
}

// laneCapView is the cap for the block the pool sits on: for each lane, the first position of its
// cap grant, 0 for a lane that caps nothing.
type laneCapView struct {
	// tip is the height of the block the cap was read for.
	tip uint32
	// firsts holds, by lane, the first position of the lane's cap grant; 0 caps nothing.
	firsts [lane.MaxLane + 1]uint64
}

// over reports whether the packed lane position pos is below its lane's cap grant. A nil view, a
// position that is not valid and a lane that caps nothing are never over.
func (v *laneCapView) over(pos uint64) bool {
	if v == nil || !lane.Valid(pos) {
		return false
	}

	l, p := lane.Unpack(pos)

	return p < v.firsts[l]
}

// countOver returns how many of positions are over the cap.
func (v *laneCapView) countOver(positions []uint64) int {
	if v == nil {
		return 0
	}

	over := 0

	for _, pos := range positions {
		if v.over(pos) {
			over++
		}
	}

	return over
}

// anyOver reports whether any of positions is over the cap.
func (v *laneCapView) anyOver(positions []uint64) bool {
	if v == nil {
		return false
	}

	for _, pos := range positions {
		if v.over(pos) {
			return true
		}
	}

	return false
}

// newLaneCapView builds the view of c read for the block at tip.
func newLaneCapView(tip uint32, c *lane.Cap) *laneCapView {
	v := &laneCapView{tip: tip}
	if c == nil {
		return v
	}

	for _, g := range c.Grants {
		if g.First > lane.FirstPosition {
			v.firsts[g.Lane] = g.First
		}
	}

	// Lanes whose grants could not be read cap nothing (c.Unknown), which zero already says.
	return v
}

// capDrop is a transaction the running cap dropped.
type capDrop struct {
	// height is the height of the block the pool sat on when it was dropped.
	height uint32
	// locked is whether its lock has committed. A drop on arrival is kept out first and locked
	// after (lockPendingCapDrops).
	locked bool
}

// refreshLaneCap reads the cap for block, the block the pool is moving onto, and publishes it for
// the walk and for arrivals. A read that fails publishes a cap that caps nothing, so the walk and
// arrivals keep everything until a later block's read succeeds. It returns the view it replaced.
func (stp *SubtreeProcessor) refreshLaneCap(ctx context.Context, block *model.Block) *laneCapView {
	prev := stp.laneCap.Load()

	if stp.runningCapMode() == capOff || stp.laneCapRead == nil {
		stp.laneCap.Store(nil)

		return prev
	}

	height, err := stp.blockHeight(ctx, block)
	if err != nil {
		prometheusRunningCapReadFailures.Inc()
		stp.logger.Warnf("[runningCap][%s] reading the block's height: %v; this block caps nothing", block.String(), err)
		stp.laneCap.Store(&laneCapView{})

		return prev
	}

	retention := stp.settings.UtxoStore.UnminedTxRetention
	if height <= retention {
		// every position was taken at or above height 0, so nothing is over the cap
		stp.laneCap.Store(&laneCapView{tip: height})

		return prev
	}

	c, err := stp.laneCapRead(ctx, block.Hash(), height-retention)
	if err != nil {
		prometheusRunningCapReadFailures.Inc()
		stp.logger.Warnf("[runningCap][%s] reading the lane cap for height %d: %v; this block caps nothing", block.String(), height-retention, err)
		stp.laneCap.Store(&laneCapView{tip: height})

		return prev
	}

	stp.laneCap.Store(newLaneCapView(height, c))

	return prev
}

// blockHeight returns block's height, from the blockchain service when the block does not carry it.
func (stp *SubtreeProcessor) blockHeight(ctx context.Context, block *model.Block) (uint32, error) {
	if block.Height != 0 || stp.blockchainClient == nil {
		return block.Height, nil
	}

	_, meta, err := stp.blockchainClient.GetBlockHeader(ctx, block.Hash())
	if err != nil {
		return 0, err
	}

	if meta == nil {
		return 0, errors.NewProcessingError("no meta for block %s", block.Hash())
	}

	return meta.Height, nil
}

// startCapWalk starts a block's walk: it forgets the over-cap transactions an earlier walk found
// and returns the cap the walk tests against, nil when it tests nothing.
func (stp *SubtreeProcessor) startCapWalk() *laneCapView {
	stp.capRoots = stp.capRoots[:0]
	stp.capRootsReady = false

	return stp.laneCap.Load()
}

// noteCapWalk notes one pooled transaction of a block's walk. view is what startCapWalk returned.
func (stp *SubtreeProcessor) noteCapWalk(view *laneCapView, hash chainhash.Hash, position uint64) {
	if view.over(position) {
		stp.capRoots = append(stp.capRoots, hash)
	}
}

// walkPosition is the lane position of the walk's idx-th node: from positions when the copy returned
// them, else from the tx map the node was copied from.
func (stp *SubtreeProcessor) walkPosition(positions []uint64, idx int, m TxInpointsMap, hash chainhash.Hash) uint64 {
	if positions != nil {
		return positions[idx]
	}

	return stp.lanePositionIn(m, hash)
}

// finishCapWalk marks the walk's findings as the pool's once the block move has committed.
func (stp *SubtreeProcessor) finishCapWalk() {
	stp.capRootsReady = true
}

// applyRunningCap acts on what the last committed block walk found, once the block has been
// answered. It runs on the processor goroutine.
func (stp *SubtreeProcessor) applyRunningCap(ctx context.Context) {
	mode := stp.runningCapMode()
	if mode == capOff {
		return
	}

	roots, ready := stp.capRoots, stp.capRootsReady
	stp.capRoots, stp.capRootsReady = nil, false

	if ready {
		prometheusRunningCapOver.Set(float64(len(roots)))
	}

	if mode != capAct {
		return
	}

	view := stp.laneCap.Load()
	if view != nil {
		stp.expireCapDrops(view.tip)
	}

	stp.lockPendingCapDrops(ctx)

	if !ready || len(roots) == 0 || view == nil {
		return
	}

	stp.dropOverCap(ctx, roots, view.tip)
}

// dropOverCap locks roots and their pooled descendants, then takes them out of the pool and keeps
// them as dropped at height. A failed lock leaves them all in the pool.
func (stp *SubtreeProcessor) dropOverCap(ctx context.Context, roots []chainhash.Hash, height uint32) {
	descendants := stp.inAssemblyDescendantsOf(roots, nil)

	all := make([]chainhash.Hash, 0, len(roots)+len(descendants))
	all = append(all, roots...)
	all = append(all, descendants...)

	if err := stp.utxoStore.SetLocked(ctx, all, true); err != nil {
		prometheusRunningCapLockFailures.Inc()
		stp.logger.Warnf("[runningCap] locking %d transactions over the cap and %d pooled descendants failed, so they stay in the pool and the next block retries: %v", len(roots), len(descendants), err)

		return
	}

	if err := stp.removeTxsFromSubtrees(ctx, all); err != nil {
		// They are locked, and kept as dropped below, so no child joins them; the reset rebuilds the
		// pool from the store, which skips them.
		stp.logger.Errorf("[runningCap] taking %d locked transactions over the cap out of the pool failed, requesting a reset: %v", len(all), err)
		stp.requestReset("runningCap")
	}

	stp.droppedMu.Lock()
	for _, hash := range all {
		stp.recordCapDropLocked(hash, height, true)
	}
	stp.droppedMu.Unlock()

	prometheusRunningCapDropped.WithLabelValues(capDropOverCap).Add(float64(len(roots)))
	prometheusRunningCapDropped.WithLabelValues(capDropDescendant).Add(float64(len(descendants)))

	stp.logger.Infof("[runningCap] locked and dropped %d transactions over the cap at height %d and %d pooled descendants, the first %s", len(roots), height, len(descendants), roots[0])
}

// recordCapDropLocked keeps hash as dropped at height. The caller holds droppedMu.
func (stp *SubtreeProcessor) recordCapDropLocked(hash chainhash.Hash, height uint32, locked bool) {
	if stp.capDropped == nil {
		stp.capDropped = make(map[chainhash.Hash]capDrop)
	}

	if prev, ok := stp.capDropped[hash]; ok {
		stp.capDropped[hash] = capDrop{height: prev.height, locked: prev.locked || locked}

		return
	}

	stp.capDropped[hash] = capDrop{height: height, locked: locked}
	stp.capDroppedCount.Add(1)

	if !locked {
		stp.capPendingLock++
	}
}

// capAdmitLocked reports whether an arriving transaction at the given lane position may join the
// pool under the running cap. Under strict lane input one over the cap, or spending a dropped hash,
// is kept as dropped, unlocked until lockPendingCapDrops locks it, and refused. Below it every
// arrival is admitted (filterTxEra counts those over the cap at shadow). The caller holds droppedMu.
func (stp *SubtreeProcessor) capAdmitLocked(mode capMode, view *laneCapView, hash chainhash.Hash, inpoints *subtreepkg.TxInpoints, position uint64) bool {
	if mode != capAct {
		return true
	}

	reason := ""

	switch {
	case view.over(position):
		reason = capArrivalOverCap
	case stp.capDroppedCount.Load() > 0 && stp.spendsCapDroppedLocked(inpoints):
		reason = capArrivalLateChild
	default:
		return true
	}

	var height uint32
	if view != nil {
		height = view.tip
	}

	stp.recordCapDropLocked(hash, height, false)
	prometheusRunningCapArrivals.WithLabelValues(reason, capArrivalRefused).Inc()

	return false
}

// spendsCapDroppedLocked reports whether any parent in inpoints is a dropped hash. The caller holds
// droppedMu.
func (stp *SubtreeProcessor) spendsCapDroppedLocked(inpoints *subtreepkg.TxInpoints) bool {
	if inpoints == nil {
		return false
	}

	for _, parent := range inpoints.ParentTxHashes {
		if _, ok := stp.capDropped[parent]; ok {
			return true
		}
	}

	return false
}

// lockPendingCapDrops locks the dropped transactions whose lock has not committed: those kept out
// on arrival. The validator unlocks a transaction once block assembly has taken its handoff, and that
// unlock can land after this lock, leaving the record unlocked in the store. The dropped set keeps it
// and its children out of the pool, and the next reload, which judges every unmined record against
// the cap, locks it again. A failure leaves them pending for the next dequeue or block. They stay out
// of the pool either way.
func (stp *SubtreeProcessor) lockPendingCapDrops(ctx context.Context) {
	stp.droppedMu.Lock()
	if stp.capPendingLock == 0 {
		stp.droppedMu.Unlock()

		return
	}

	pending := make([]chainhash.Hash, 0, stp.capPendingLock)

	for hash, d := range stp.capDropped {
		if !d.locked {
			pending = append(pending, hash)
		}
	}
	stp.droppedMu.Unlock()

	if len(pending) == 0 {
		return
	}

	if err := stp.utxoStore.SetLocked(ctx, pending, true); err != nil {
		prometheusRunningCapLockFailures.Inc()
		stp.logger.Warnf("[runningCap] locking %d transactions kept out on arrival failed, the next block retries: %v", len(pending), err)

		return
	}

	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	for _, hash := range pending {
		if d, ok := stp.capDropped[hash]; ok && !d.locked {
			stp.capDropped[hash] = capDrop{height: d.height, locked: true}
			stp.capPendingLock--
		}
	}
}

// expireCapDrops forgets the dropped hashes kept for global_blockHeightRetention blocks by tip. One
// whose lock never committed is kept until it does.
func (stp *SubtreeProcessor) expireCapDrops(tip uint32) {
	if stp.capDroppedCount.Load() == 0 {
		return
	}

	keep := stp.settings.GlobalBlockHeightRetention

	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	for hash, d := range stp.capDropped {
		if d.locked && tip >= d.height && tip-d.height >= keep {
			delete(stp.capDropped, hash)
			stp.capDroppedCount.Add(-1)
		}
	}

	prometheusRunningCapDroppedSet.Set(float64(len(stp.capDropped)))
}

// forgetMinedCapDrops forgets the dropped hashes a block mines, and returns them for a move that
// fails afterwards to put back (restoreForgottenCapDrops).
func (stp *SubtreeProcessor) forgetMinedCapDrops(mined *SortedHashSet) map[chainhash.Hash]capDrop {
	if mined == nil || stp.capDroppedCount.Load() == 0 {
		return nil
	}

	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	var forgotten map[chainhash.Hash]capDrop

	for hash, d := range stp.capDropped {
		if !mined.Exists(hash) {
			continue
		}

		if forgotten == nil {
			forgotten = make(map[chainhash.Hash]capDrop)
		}

		forgotten[hash] = d

		delete(stp.capDropped, hash)
		stp.capDroppedCount.Add(-1)

		if !d.locked {
			stp.capPendingLock--
		}
	}

	return forgotten
}

// restoreForgottenCapDrops puts back the dropped hashes a failed move forgot.
func (stp *SubtreeProcessor) restoreForgottenCapDrops(forgotten map[chainhash.Hash]capDrop) {
	if len(forgotten) == 0 {
		return
	}

	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	for hash, d := range forgotten {
		stp.recordCapDropLocked(hash, d.height, d.locked)
	}
}

// RecordReloadCap publishes the cap a reload judged its records by, c read for the block at tip (nil
// caps nothing), so arrivals are tested before the next block. It keeps as dropped, at tip, the
// transactions the reload skipped for the cap, every one of them locked. A reload re-derives the
// drops from the UTXO store (RestartDroppedTxs), so a child arriving after it is kept out as before
// the restart.
func (stp *SubtreeProcessor) RecordReloadCap(tip uint32, c *lane.Cap, hashes []chainhash.Hash) {
	if stp.runningCapMode() != capOff {
		stp.laneCap.Store(newLaneCapView(tip, c))
	}

	if len(hashes) == 0 {
		return
	}

	height := tip

	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	for _, hash := range hashes {
		stp.recordCapDropLocked(hash, height, true)
	}

	prometheusRunningCapDroppedSet.Set(float64(len(stp.capDropped)))
}

// clearLaneCap forgets the cap and the last walk's findings when the pool leaves the block they were
// read for other than by a block walk: a reorg (whose forward walks read their own) and a reset
// (whose reload publishes its own, RecordReloadCap).
func (stp *SubtreeProcessor) clearLaneCap() {
	stp.laneCap.Store(nil)
	stp.capRoots = stp.capRoots[:0]
	stp.capRootsReady = false
}

// Running cap metric labels.
const (
	capDropOverCap    = "over_cap"
	capDropDescendant = "descendant"

	capArrivalOverCap   = "over_cap"
	capArrivalLateChild = "late_child"
	capArrivalCounted   = "counted"
	capArrivalRefused   = "refused"
)
