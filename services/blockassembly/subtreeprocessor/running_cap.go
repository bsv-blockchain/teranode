package subtreeprocessor

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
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
// has been answered (applyRunningCap). The cap the walk tests against was read in the background
// after an earlier block (startLaneCapRead), so it trails the pool by at least one block. A block
// with no transactions copies nothing, so the test waits for the next block that has some. A reorg's
// move-back puts a transaction back as today, and the walk of the reorg's forward blocks finds it.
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

// capReadRequest names the block a background cap read is for, and the reorg and reset generation
// (capGen) it was asked in.
type capReadRequest struct {
	hash   *chainhash.Hash
	height uint32
	gen    uint64
}

// noteCapRead asks for the running cap of block, just applied, to be read once the block has been
// answered (startLaneCapRead).
func (stp *SubtreeProcessor) noteCapRead(block *model.Block) {
	if stp.runningCapMode() == capOff || stp.laneCapRead == nil {
		return
	}

	stp.capNextRead.Store(&capReadRequest{hash: block.Hash(), height: block.Height, gen: stp.capGen.Load()})
}

// startLaneCapRead reads, in the background, the running cap of the last block noteCapRead named,
// and publishes it for the next block's walk and for arrivals. A read costs one query per lane on
// the blockchain database, so it stays off the block move. Until it lands the previous cap stands:
// a cap read for a lower block caps fewer transactions, never one that is not over. One read runs at
// a time, and a block applied meanwhile is read when it ends.
func (stp *SubtreeProcessor) startLaneCapRead(ctx context.Context) {
	if stp.capNextRead.Load() == nil || !stp.capReading.CompareAndSwap(false, true) {
		return
	}

	stp.capReadWG.Add(1)

	go func() {
		defer stp.capReadWG.Done()

		for {
			req := stp.capNextRead.Swap(nil)
			if req == nil {
				stp.capReading.Store(false)

				// a request noted after the swap, whose start saw this read still running
				if stp.capNextRead.Load() == nil || !stp.capReading.CompareAndSwap(false, true) {
					return
				}

				continue
			}

			view, err := stp.readLaneCap(ctx, req)
			if err != nil {
				prometheusRunningCapReadFailures.Inc()
				stp.logger.Warnf("[runningCap][%s] reading the running cap failed, the previous cap stands: %v", req.hash, err)

				continue
			}

			stp.publishLaneCap(req.gen, view)
		}
	}()
}

// readLaneCap reads the cap of the block req names: its height less utxostore_unminedTxRetention.
func (stp *SubtreeProcessor) readLaneCap(ctx context.Context, req *capReadRequest) (*laneCapView, error) {
	height := req.height

	if height == 0 && stp.blockchainClient != nil {
		_, meta, err := stp.blockchainClient.GetBlockHeader(ctx, req.hash)
		if err != nil {
			return nil, err
		}

		if meta == nil {
			return nil, errors.NewProcessingError("no meta for block %s", req.hash)
		}

		height = meta.Height
	}

	retention := stp.settings.UtxoStore.UnminedTxRetention
	if height <= retention {
		// every position was taken at or above height 0, so nothing is over the cap
		return &laneCapView{tip: height}, nil
	}

	// no target: the running cap needs only the cap grants, not utxoset's scan bound
	c, err := stp.laneCapRead(ctx, nil, height-retention)
	if err != nil {
		return nil, err
	}

	if c == nil {
		return nil, errors.NewProcessingError("no lane cap returned for height %d", height-retention)
	}

	return newLaneCapView(height, c), nil
}

// publishLaneCap publishes view unless a reorg or reset has overtaken the read (gen) or a cap for a
// higher block is already published. capMu orders it against clearLaneCap.
func (stp *SubtreeProcessor) publishLaneCap(gen uint64, view *laneCapView) {
	stp.capMu.Lock()
	defer stp.capMu.Unlock()

	if cur := stp.laneCap.Load(); stp.capGen.Load() != gen || cur != nil && cur.tip > view.tip {
		return
	}

	stp.laneCap.Store(view)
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

// finishCapWalk marks the walk's findings as the pool's once the move onto block has committed, and
// asks for block's cap.
func (stp *SubtreeProcessor) finishCapWalk(block *model.Block) {
	stp.capRootsReady = true
	stp.noteCapRead(block)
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
		stp.startLaneCapRead(ctx)

		return
	}

	view := stp.laneCap.Load()
	if view != nil {
		stp.expireCapDrops(view.tip)
	}

	stp.lockPendingCapDrops(ctx)

	if ready && len(roots) != 0 && view != nil {
		stp.dropOverCap(ctx, roots, view.tip)
	}

	stp.startLaneCapRead(ctx)
}

// dropOverCap locks roots and their pooled descendants, then takes them out of the pool and keeps
// them as dropped at height. A failed lock leaves them all in the pool.
func (stp *SubtreeProcessor) dropOverCap(ctx context.Context, roots []chainhash.Hash, height uint32) {
	// a root may have left the pool since the walk, by a conflict removal for one
	inPool := roots[:0]

	for _, hash := range roots {
		if stp.currentTxMap.Exists(hash) {
			inPool = append(inPool, hash)
		}
	}

	roots = inPool
	if len(roots) == 0 {
		return
	}

	// The store locks only what the longest chain has not mined (LockUnmined), so a root a block
	// mined meanwhile stays in the pool for that block's move to take, and its descendants with it.
	lockedRoots, err := stp.utxoStore.LockUnmined(ctx, roots)
	if err != nil {
		// A failed call may have locked some of them; a block that mines one unlocks it
		// (releaseMinedCapDrops), since its best-chain mark does not.
		stp.noteCapUnsure(roots, height)
		prometheusRunningCapLockFailures.Inc()
		stp.logger.Warnf("[runningCap] locking the transactions over the cap failed, so they stay in the pool and the next block retries: %v", err)

		return
	}

	roots = lockedRoots
	if len(roots) == 0 {
		return
	}

	// A descendant the store skipped was mined on the longest chain, so its block also mined the
	// root; that block's move takes both, so it leaves the pool here but is not kept as dropped.
	descendants := stp.inAssemblyDescendantsOf(roots, nil)

	lockedDescendants, err := stp.utxoStore.LockUnmined(ctx, descendants)
	if err != nil {
		// What locked stays locked: every one of them is unmined, and over the cap or spending one
		// that is. They stay in the pool, and the next block's walk finds them again.
		stp.noteCapUnsure(roots, height)
		stp.noteCapUnsure(descendants, height)
		prometheusRunningCapLockFailures.Inc()
		stp.logger.Warnf("[runningCap] locking the %d pooled descendants of %d transactions over the cap failed, so they stay in the pool and the next block retries: %v", len(descendants), len(roots), err)

		return
	}

	all := make([]chainhash.Hash, 0, len(roots)+len(descendants))
	all = append(all, roots...)
	all = append(all, descendants...)

	kept := make([]chainhash.Hash, 0, len(roots)+len(lockedDescendants))
	kept = append(kept, roots...)
	kept = append(kept, lockedDescendants...)

	if err := stp.removeTxsFromSubtrees(ctx, all); err != nil {
		// They are locked, and kept as dropped below, so no child joins them; the reset rebuilds the
		// pool from the store, which skips them.
		stp.logger.Errorf("[runningCap] taking %d locked transactions over the cap out of the pool failed, requesting a reset: %v", len(all), err)
		stp.requestReset("runningCap")
	}

	stp.droppedMu.Lock()
	for _, hash := range kept {
		stp.recordCapDropLocked(hash, height, true)
	}

	for _, hash := range all {
		delete(stp.capUnsure, hash)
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

	locked, err := stp.utxoStore.LockUnmined(ctx, pending)
	if err != nil {
		prometheusRunningCapLockFailures.Inc()
		stp.logger.Warnf("[runningCap] locking %d transactions kept out on arrival failed, the next dequeue or block retries: %v", len(pending), err)

		return
	}

	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	// one the store skipped, mined on the longest chain, is forgotten, as the block's move would
	isLocked := make(map[chainhash.Hash]struct{}, len(locked))
	for _, hash := range locked {
		isLocked[hash] = struct{}{}
	}

	for _, hash := range pending {
		if _, ok := isLocked[hash]; ok {
			continue
		}

		if d, ok := stp.capDropped[hash]; ok {
			delete(stp.capDropped, hash)
			stp.capDroppedCount.Add(-1)

			if !d.locked {
				stp.capPendingLock--
			}
		}
	}

	for _, hash := range pending {
		if d, ok := stp.capDropped[hash]; ok && !d.locked {
			stp.capDropped[hash] = capDrop{height: d.height, locked: true}
			stp.capPendingLock--
		}
	}
}

// expireCapDrops forgets the dropped hashes kept for global_blockHeightRetention blocks by tip, and
// the capUnsure hashes tried that long ago. A dropped hash whose lock never committed is kept until
// it does.
func (stp *SubtreeProcessor) expireCapDrops(tip uint32) {
	keep := stp.settings.GlobalBlockHeightRetention

	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	for hash, height := range stp.capUnsure {
		if tip >= height && tip-height >= keep {
			delete(stp.capUnsure, hash)
		}
	}

	if stp.capDroppedCount.Load() == 0 {
		return
	}

	for hash, d := range stp.capDropped {
		if d.locked && tip >= d.height && tip-d.height >= keep {
			delete(stp.capDropped, hash)
			stp.capDroppedCount.Add(-1)
		}
	}

	prometheusRunningCapDroppedSet.Set(float64(len(stp.capDropped)))
}

// noteCapUnsure keeps hashes, still pooled, whose lock may have committed in a failed call, so a
// block that mines one unlocks it.
func (stp *SubtreeProcessor) noteCapUnsure(hashes []chainhash.Hash, height uint32) {
	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	if stp.capUnsure == nil {
		stp.capUnsure = make(map[chainhash.Hash]uint32, len(hashes))
	}

	for _, hash := range hashes {
		if _, ok := stp.capUnsure[hash]; !ok {
			stp.capUnsure[hash] = height
		}
	}
}

// forgetMinedCapUnsure forgets the hashes of capUnsure a block mines and returns them.
func (stp *SubtreeProcessor) forgetMinedCapUnsure(mined *SortedHashSet) map[chainhash.Hash]uint32 {
	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	if mined == nil || len(stp.capUnsure) == 0 {
		return nil
	}

	var forgotten map[chainhash.Hash]uint32

	for hash, height := range stp.capUnsure {
		if !mined.Exists(hash) {
			continue
		}

		if forgotten == nil {
			forgotten = make(map[chainhash.Hash]uint32)
		}

		forgotten[hash] = height

		delete(stp.capUnsure, hash)
	}

	return forgotten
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

// releaseMinedCapDrops forgets the dropped hashes a block mines (forgetMinedCapDrops), and the
// pooled ones a failed lock may have locked (capUnsure), and unlocks them. A failed unlock keeps the
// latter for the retry. A mine on the longest chain unlocks its records itself; this covers a fork block that a
// reorg now puts on the longest chain, whose mark removes the unmined state without unlocking. It
// runs before that mark, so a crash between the two leaves the record unlocked with its block on
// the best chain, which the next reload marks.
func (stp *SubtreeProcessor) releaseMinedCapDrops(ctx context.Context, mined *SortedHashSet) (map[chainhash.Hash]capDrop, error) {
	forgotten := stp.forgetMinedCapDrops(mined)
	unsure := stp.forgetMinedCapUnsure(mined)

	if len(forgotten) == 0 && len(unsure) == 0 {
		return nil, nil
	}

	hashes := make([]chainhash.Hash, 0, len(forgotten)+len(unsure))
	for hash := range forgotten {
		hashes = append(hashes, hash)
	}

	for hash := range unsure {
		hashes = append(hashes, hash)
	}

	if err := stp.utxoStore.SetLocked(ctx, hashes, false); err != nil {
		stp.droppedMu.Lock()
		for hash, height := range unsure {
			if _, ok := stp.capUnsure[hash]; !ok {
				stp.capUnsure[hash] = height
			}
		}
		stp.droppedMu.Unlock()

		return forgotten, errors.NewProcessingError("[runningCap] unlocking %d dropped transactions the block mines", len(hashes), err)
	}

	return forgotten, nil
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
		stp.capMu.Lock()
		stp.laneCap.Store(newLaneCapView(tip, c))
		stp.capMu.Unlock()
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

// clearLaneCap starts a reorg or reset: it discards any cap read in flight and the last walk's
// findings, and keeps the published cap only when it was read for a block no higher than keepUpTo,
// the reorg's last forward block (0 when unknown, and for a reset, whose reload publishes its own
// cap, RecordReloadCap).
func (stp *SubtreeProcessor) clearLaneCap(keepUpTo uint32) {
	stp.capRoots = stp.capRoots[:0]
	stp.capRootsReady = false

	stp.capMu.Lock()
	defer stp.capMu.Unlock()

	stp.capGen.Add(1)
	stp.capNextRead.Store(nil)

	if cur := stp.laneCap.Load(); cur != nil && (keepUpTo == 0 || cur.tip > keepUpTo) {
		stp.laneCap.Store(nil)
	}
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

// MarkMinedOnLongestChain marks records a block on the best chain contains as mined on the longest
// chain. Under strict lane input it unlocks them first: the running cap may have locked one mined
// only on a fork, and the mark removes the unmined state without unlocking.
func MarkMinedOnLongestChain(ctx context.Context, store utxostore.Store, strict bool, hashes []chainhash.Hash) error {
	if strict {
		if err := store.SetLocked(ctx, hashes, false); err != nil {
			return err
		}
	}

	return store.MarkTransactionsOnLongestChain(ctx, hashes, true)
}
