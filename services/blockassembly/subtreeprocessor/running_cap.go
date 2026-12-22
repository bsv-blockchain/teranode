package subtreeprocessor

import (
	"context"
	"math"
	"slices"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"golang.org/x/sync/semaphore"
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
// Under strict lane input (settings.UtxoStoreSettings.RunningCapActs) the cap acts. It locks an over-cap transaction and every pooled descendant with the store's lock call, and
// only once the lock has committed takes them out of the pool and keeps their hashes, with the height
// they were dropped at, for global_blockHeightRetention blocks. A failed lock leaves them in the pool,
// and the next block's walk finds them again. An arriving transaction over the cap, or one spending a
// dropped hash, is kept out, kept as dropped, and locked. A block that mines a dropped hash takes it
// out of the set, and the dropped transactions that descend from it and are not over the cap rejoin
// the pool and are unlocked (readmitCapDrops). At expiry a dropped hash not over the cap is kept for
// another global_blockHeightRetention blocks, since on Aerospike its lock covers only the master
// record, and rejoins the pool once each parent is in the pool or mined.
//
// At utxostore_laneMigration shadow before the historical conversion, lane input is not strict, and
// the cap only counts: the pooled transactions over it after each block, and the arrivals over it.
//
// At lanes no block writes a record, so no record says whether it is mined, the store's lock is not
// conditional on it, and nothing unlocks a record a block mines. There the cap judges
// "mined" from the lane index, on the chain ending at block assembly's current block
// (capLaneJudge), before each lock, at expiry and re-admission, and for an arrival's parents. And
// block assembly unlocks a dropped transaction once it has moved onto a block that mines it
// (forgetMinedCapDrops): the cap's locks and block assembly's moves run on the processor goroutine,
// so a lock taken before the move is undone by it, and a lock after it finds the block in the index.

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
	case stp.settings.UtxoStore.RunningCapActs():
		return capAct
	default:
		return capCount
	}
}

// capStoreTimeout bounds each store call of a lock or unlock the running cap makes from the
// processor goroutine, where a row another open transaction holds on utxoset would otherwise hold
// block assembly until that transaction ends, and each cap grant read a re-admission makes there
// (capReadmittable). A call cut short fails as a refused one does.
var capStoreTimeout = 10 * time.Second

// capLockChunk is the most hashes one of those store calls sends. On utxoset each call is one
// database transaction, so a set too large to lock within one deadline makes progress as long as
// each chunk finishes within its own; a chunk that does not fails the call. The deadlines bound each
// wait, not the whole call: a large set takes as long as its chunks take.
var capLockChunk = 4096

// LockUnminedInChunks calls store's LockUnmined on hashes, chunk at a time, each call bounded by
// timeout. A chunk that fails or outlives its deadline ends it with that chunk's error; the chunks
// before it are not undone.
func LockUnminedInChunks(ctx context.Context, store utxostore.Store, hashes []chainhash.Hash, chunk int, timeout time.Duration) ([]chainhash.Hash, []chainhash.Hash, error) {
	var locked, forkMined []chainhash.Hash

	for start := 0; start < len(hashes); start += chunk {
		chunkLocked, chunkForkMined, err := lockUnminedWithin(ctx, store, hashes[start:min(start+chunk, len(hashes))], timeout)
		if err != nil {
			return nil, nil, err
		}

		locked = append(locked, chunkLocked...)
		forkMined = append(forkMined, chunkForkMined...)
	}

	return locked, forkMined, nil
}

func lockUnminedWithin(ctx context.Context, store utxostore.Store, hashes []chainhash.Hash, timeout time.Duration) ([]chainhash.Hash, []chainhash.Hash, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	return store.LockUnmined(ctx, hashes)
}

// capLockUnmined is LockUnminedInChunks with the cap's chunk and deadline. At lanes it first judges
// each hash by its lane position (position) on block assembly's chain (capLaneJudge): one a block
// mined is returned in mined and not sent to the store, and one the index cannot judge fails the
// call before anything is sent. With undo, a store call that fails at lanes unlocks what was sent,
// since no block's write would unlock a record that stays in the pool.
func (stp *SubtreeProcessor) capLockUnmined(ctx context.Context, hashes []chainhash.Hash, position func(chainhash.Hash) uint64, undo bool) (locked, forkMined, mined []chainhash.Hash, err error) {
	judge := stp.newCapLaneJudge()
	if judge != nil {
		unmined := make([]chainhash.Hash, 0, len(hashes))

		for _, hash := range hashes {
			switch judge.judge(position(hash)) {
			case capLaneMined:
				mined = append(mined, hash)
			case capLaneUnjudged:
				return nil, nil, nil, errors.NewProcessingError("the lane index cannot judge whether %s is mined on block assembly's chain", hash)
			default:
				unmined = append(unmined, hash)
			}
		}

		hashes = unmined
	}

	if len(hashes) == 0 {
		return nil, nil, mined, nil
	}

	locked, forkMined, err = LockUnminedInChunks(ctx, stp.utxoStore, hashes, capLockChunk, capStoreTimeout)
	if err != nil {
		if undo && judge != nil {
			stp.undoCapLock(hashes)
		}

		return nil, nil, nil, err
	}

	return locked, forkMined, mined, nil
}

// pooledPosition is the lane position of a pooled transaction, 0 for none.
func (stp *SubtreeProcessor) pooledPosition(hash chainhash.Hash) uint64 {
	return stp.lanePositionIn(stp.currentTxMap, hash)
}

// undoCapLock queues, at lanes, an unlock of hashes a lock that failed may have locked, which stay in
// the pool, where nothing else would unlock them. The unlock waits for the next block's re-admission.
// A failed Aerospike LockUnmined returns once its writes have finished, unless its deadline or the
// store's batcher wait ends first with writes still in flight; the wait for the next block gives
// those time to land.
// A hash dropped by then keeps its lock.
func (stp *SubtreeProcessor) undoCapLock(hashes []chainhash.Hash) {
	stp.droppedMu.Lock()
	stp.capUndoNext = append(stp.capUndoNext, hashes...)
	stp.droppedMu.Unlock()
}

// queueCapUnlockLocked queues, at lanes, an unlock of dropped hashes a block mined, for the next
// re-admission (readmitCapDrops), which runs once the block's move has committed and skips a hash
// dropped again by then. Below lanes the block's mined write unlocks them. The caller holds droppedMu.
func (stp *SubtreeProcessor) queueCapUnlockLocked(hashes ...chainhash.Hash) {
	if len(hashes) == 0 || stp.settings == nil || !stp.settings.UtxoStore.LaneMigration.StopsMinedWrites() {
		return
	}

	stp.capUnlockPending = append(stp.capUnlockPending, hashes...)
}

// capLaneVerdict is what the lane index says of one lane position for the running cap at lanes.
type capLaneVerdict int

const (
	capLaneUnmined capLaneVerdict = iota
	capLaneMined
	capLaneUnjudged
)

// capLaneJudge answers, at utxostore_laneMigration lanes, whether a block of block assembly's chain
// took a lane position, where the record's unmined mark no longer says.
type capLaneJudge struct {
	snap *lane.IndexSnapshot
	view *lane.ChainView
	// moved is the positions of the drops the moves onto block assembly's block and its recorded
	// ancestors mined (capMoveMined).
	moved []map[uint64]struct{}
	// partial is set when the view lacks some of the rows of block assembly's chain: it ends at the
	// parent, or holds a block without rows (judgeParent).
	partial bool
}

// newCapLaneJudge returns the judge at lanes, nil below it. Its view is the chain ending at block
// assembly's current block, or at that block's parent while the index has not loaded the current
// one; with neither loaded it judges nothing.
func (stp *SubtreeProcessor) newCapLaneJudge() *capLaneJudge {
	if stp.settings == nil || !stp.settings.UtxoStore.LaneMigration.StopsMinedWrites() {
		return nil
	}

	j := &capLaneJudge{snap: lanereader.Current().Snapshot()}

	// the moves as recorded while the block read was block assembly's: each record keeps that
	// block's moves, but one replaced since may not. A block that changes and changes back (a failed
	// catch-up) puts back its record first, which moves the generation.
	var (
		header *model.BlockHeader
		moves  *[]capMove
	)

	for {
		gen := stp.capMoveGen.Load()
		header, moves = stp.currentBlockHeader.Load(), stp.capMoveMined.Load()

		if gen%2 == 0 && stp.capMoveGen.Load() == gen && stp.currentBlockHeader.Load() == header {
			break
		}
	}

	if header == nil {
		return j
	}

	// the index can hold a block before its rows, or not at all yet: walk the recorded moves back from
	// block assembly's block
	if moves != nil {
		at := *header.Hash()

		for i := len(*moves) - 1; i >= 0; i-- {
			if m := (*moves)[i]; m.block == at {
				if len(m.positions) != 0 {
					j.moved = append(j.moved, m.positions)
				}

				at = m.parent
			}
		}
	}

	if j.snap == nil {
		return j
	}

	if view, loaded := j.snap.ViewFrom(*header.Hash()); loaded {
		j.view = view
		j.partial = view != nil && view.HasBlocksWithoutRows()
	} else if header.HashPrevBlock != nil {
		j.view, _ = j.snap.ViewFrom(*header.HashPrevBlock)
		j.partial = true
	}

	return j
}

// judgeParent is judge for a parent that was never dropped. Its block took it out of the pool, not
// out of the dropped set, so the moves do not record it: while the view lacks rows of block
// assembly's chain, "unmined" cannot be told from mined in a block without rows.
func (j *capLaneJudge) judgeParent(pos uint64) capLaneVerdict {
	v := j.judge(pos)
	if v == capLaneUnmined && j.partial {
		return capLaneUnjudged
	}

	return v
}

// judge answers for the packed lane position pos. Mined needs a row or floor of the view. A position
// is unjudged when it is not valid, its row spilled and is not in memory, or the view's floors or
// older blocks are not known (lanereader.JudgeTaken's tests). A block of the view whose rows have not
// come yet does not leave it unjudged: block assembly has moved onto every block of the view, and its
// move took the transactions that block mined out of the pool and out of the dropped set. The drops
// the last capMovesKept moves on block assembly's chain mined are found mined from those moves (moved)
// before the index holds their rows; any other position is judged by the rows the index holds.
func (j *capLaneJudge) judge(pos uint64) capLaneVerdict {
	if j == nil || !lane.Valid(pos) {
		return capLaneUnjudged
	}

	for _, moved := range j.moved {
		if _, ok := moved[pos]; ok {
			return capLaneMined
		}
	}

	if j.view == nil {
		return capLaneUnjudged
	}

	a := j.view.Lookup(pos)

	switch {
	case a.Mined:
		return capLaneMined
	case a.Via == lane.ViaUnread,
		j.view.Disconnected(),
		j.view.IDSet(),
		!j.view.FloorValid() && j.snap.AnchorHeight() > 0,
		j.snap.BeforeStart(pos):
		return capLaneUnjudged
	}

	return capLaneUnmined
}

// offChainHeight is lane.ChainView.OffChainHeight on block assembly's chain, unjudged without a view
// of it. It does not wait for a spilled row: the judge runs on the processor's goroutine.
func (j *capLaneJudge) offChainHeight(_ context.Context, pos uint64) (height uint32, taken, judged bool) {
	if j.view == nil {
		return 0, false, false
	}

	return j.view.OffChainHeight(pos)
}

// capUnlock is the store's SetLocked(false), capLockChunk hashes at a time, each call bounded by
// capStoreTimeout. A chunk that fails ends it; the chunks before it are not undone.
func (stp *SubtreeProcessor) capUnlock(ctx context.Context, hashes []chainhash.Hash) error {
	for start := 0; start < len(hashes); start += capLockChunk {
		if err := stp.unlockWithin(ctx, hashes[start:min(start+capLockChunk, len(hashes))]); err != nil {
			return err
		}
	}

	return nil
}

// capHeld is hashes less those whose records the store no longer holds, read capReadmitReadKeys at a
// time within one capStoreTimeout: at lanes the pruner can delete a locked record once its delete
// height passes, and an unlock batch holding one fails whole. A read that fails keeps every hash, and
// one cut off by the deadline or a cancel keeps those not read.
func (stp *SubtreeProcessor) capHeld(ctx context.Context, hashes []chainhash.Hash) []chainhash.Hash {
	ctx, cancel := context.WithTimeout(ctx, capStoreTimeout)
	defer cancel()

	reads := make([]*utxostore.UnresolvedMetaData, len(hashes))
	for i, hash := range hashes {
		reads[i] = &utxostore.UnresolvedMetaData{Hash: hash, Idx: i, Fields: []fields.FieldName{fields.UnminedSince}}
	}

	read := 0

	for read < len(reads) && ctx.Err() == nil {
		end := min(read+capReadmitReadKeys, len(reads))
		if err := stp.utxoStore.BatchDecorate(ctx, reads[read:end], fields.UnminedSince); err != nil {
			return hashes
		}

		read = end
	}

	held := make([]chainhash.Hash, 0, len(hashes))

	for i, r := range reads {
		if i >= read || r.Err == nil || !errors.Is(r.Err, errors.ErrTxNotFound) {
			held = append(held, hashes[i])
		}
	}

	return held
}

func (stp *SubtreeProcessor) unlockWithin(ctx context.Context, hashes []chainhash.Hash) error {
	ctx, cancel := context.WithTimeout(ctx, capStoreTimeout)
	defer cancel()

	return stp.utxoStore.SetLocked(ctx, hashes, false)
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
	// position is its own lane position, 0 for none: expireCapDrops forgets it only once that is over
	// the cap.
	position uint64
	// node and inpoints put it back in the pool once the dropped parents it spends are mined
	// (readmitCapDrops); one without inpoints, as a root over the cap, is never put back.
	node     subtreepkg.Node
	inpoints *subtreepkg.TxInpoints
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

	// An unknown lane caps nothing, so where the cap acts publishing it would let that lane's
	// over-cap transactions back in; the read fails instead and the previous cap stands.
	if stp.runningCapMode() == capAct && len(c.Unknown) != 0 {
		return nil, errors.NewProcessingError("the running cap for height %d has unknown lanes %v", height-retention, c.Unknown)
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
	stp.expireCapDrops(ctx, view)

	stp.lockPendingCapDrops(ctx)

	if ready && len(roots) != 0 && view != nil {
		stp.dropOverCap(ctx, roots, view.tip)
	}

	// after this block's drops, so a child whose parent was just dropped again stays out
	stp.readmitCapDrops(ctx, view)

	stp.startLaneCapRead(ctx)
}

// dropOverCap locks roots and their pooled descendants, then takes them out of the pool and keeps
// them as dropped at height. A failed lock leaves them all in the pool.
func (stp *SubtreeProcessor) dropOverCap(ctx context.Context, roots []chainhash.Hash, height uint32) {
	// a root may have left the pool since the walk, by a conflict removal for one
	inPool := roots[:0]
	positions := make(map[chainhash.Hash]uint64, len(roots))

	for _, hash := range roots {
		if stp.currentTxMap.Exists(hash) {
			inPool = append(inPool, hash)
			positions[hash] = stp.lanePositionIn(stp.currentTxMap, hash)
		}
	}

	roots = inPool
	if len(roots) == 0 {
		return
	}

	// The store locks only what the longest chain has not mined (LockUnmined), and at lanes the lane
	// index judges that first, so a root a block mined meanwhile stays in the pool for that block's
	// move to take, and its descendants with it. Aerospike also skips a conflicting record, which stays
	// in the pool as it would without the cap, for the conflict handling that marked it to take out.
	lockedRoots, _, _, err := stp.capLockUnmined(ctx, roots, func(hash chainhash.Hash) uint64 { return positions[hash] }, true)
	if err != nil {
		// What locked stays locked, as below.
		prometheusRunningCapLockFailures.Inc()
		stp.logger.Warnf("[runningCap] locking the transactions over the cap failed, so they stay in the pool and the next block retries: %v", err)

		return
	}

	// A root the lock skipped stays in the pool and is not noted: re-admission would not read a parent
	// in the pool, and on Aerospike the skip can be a conflict. The move onto the block that mines it
	// notes it for a child held meanwhile (forgetMinedCapDrops).
	roots = lockedRoots
	if len(roots) == 0 {
		return
	}

	descendants, ok := stp.dropPooledDescendants(ctx, roots, roots, height, func() {
		for _, hash := range roots {
			stp.recordCapDropLocked(hash, capDrop{height: height, locked: true, position: positions[hash]})
		}
	})
	if !ok {
		// the roots stay in the pool, so at lanes nothing else would unlock them
		if stp.newCapLaneJudge() != nil {
			stp.undoCapLock(roots)
		}

		return
	}

	prometheusRunningCapDropped.WithLabelValues(capDropOverCap).Add(float64(len(roots)))

	stp.logger.Infof("[runningCap] locked and dropped %d transactions over the cap at height %d and %d pooled descendants, the first %s", len(roots), height, descendants, roots[0])
}

// dropPooledDescendants locks the pooled descendants of roots, takes them and pooledRoots out of
// the pool, and keeps the locked descendants as dropped at height. It returns how many descendants
// it found, or false when their lock failed: then they all stay in the pool, and the caller retries.
// It walks every pooled transaction (inAssemblyDescendantsOf), on the processor goroutine.
func (stp *SubtreeProcessor) dropPooledDescendants(ctx context.Context, roots, pooledRoots []chainhash.Hash, height uint32, recordRoots func()) (int, bool) {
	// A descendant the store skipped (or, at lanes, the lane index found mined) was mined on the
	// longest chain, so its block also mined the root; that block's move takes both, so it leaves the
	// pool here but is not kept as dropped. On Aerospike it may instead be conflicting, which leaves the
	// pool the same way and is never mined.
	descendants := stp.inAssemblyDescendantsOf(roots, nil)

	// The walk is one pass in pool order, and a fork block's mine can pool a grandchild ahead of its
	// child; each further pass takes the descendants found so far as parents, until one finds none.
	for found := descendants; len(found) != 0; {
		found = stp.inAssemblyDescendantsOf(slices.Concat(roots, descendants), nil)
		descendants = append(descendants, found...)
	}

	var lockedDescendants []chainhash.Hash

	if len(descendants) != 0 {
		var err error

		lockedDescendants, _, _, err = stp.capLockUnmined(ctx, descendants, stp.pooledPosition, true)
		if err != nil {
			// What locked stays locked: every one of them is unmined, and over the cap or spending one
			// that is. They stay in the pool, and the caller retries. A block that mines one unlocks it:
			// setMined on the longest chain, or the longest-chain mark of a fork block a reorg makes
			// best (the stores clear the lock with the marker while the cap runs).
			prometheusRunningCapLockFailures.Inc()
			stp.logger.Warnf("[runningCap] locking the %d pooled descendants of %d dropped transactions failed, so they stay in the pool and are retried: %v", len(descendants), len(roots), err)

			return 0, false
		}
	}

	// a descendant the lock skipped is noted, so its own dropped children rejoin the pool
	stp.noteCapLockSkipped(descendants, lockedDescendants)

	// read before they leave the pool, which holds what puts them back (readmitCapDrops)
	drops := stp.pooledCapDrops(lockedDescendants, height)

	all := make([]chainhash.Hash, 0, len(pooledRoots)+len(descendants))
	all = append(all, pooledRoots...)
	all = append(all, descendants...)

	if len(all) != 0 {
		if err := stp.removeTxsFromSubtrees(ctx, all); err != nil {
			// They are locked, and kept as dropped, so no child joins them; the reset rebuilds the
			// pool from the store, which skips them.
			stp.logger.Errorf("[runningCap] taking %d locked transactions out of the pool failed, requesting a reset: %v", len(all), err)
			stp.requestReset("runningCap")
		}

		// a mining candidate stops listing the subtrees they were taken out of
		stp.updatePrecomputedMiningData()
	}

	// The dropped set counts them, and then the pool's count leaves them out, with the held count's
	// readers waiting (heldBase): only these two steps, not the lock or the subtree rebuild above.
	stp.heldTransferMu.Lock()
	stp.droppedMu.Lock()
	for i, hash := range lockedDescendants {
		stp.recordCapDropLocked(hash, drops[i])
	}

	if recordRoots != nil {
		recordRoots()
	}
	stp.droppedMu.Unlock()

	if stp.heldTransferHook != nil {
		stp.heldTransferHook()
	}

	stp.setTxCountFromSubtrees()
	stp.heldTransferMu.Unlock()

	prometheusRunningCapDropped.WithLabelValues(capDropDescendant).Add(float64(len(descendants)))

	return len(descendants), true
}

// ownCapInpoints returns a copy of inpoints that shares no memory with it, so a dropped entry, kept
// for global_blockHeightRetention blocks or more, does not hold the arrival batch its parents were
// read from; nil if it cannot be copied, which only stops the entry rejoining the pool.
func ownCapInpoints(inpoints *subtreepkg.TxInpoints) *subtreepkg.TxInpoints {
	if inpoints == nil {
		return nil
	}

	data, err := inpoints.Serialize()
	if err != nil {
		return nil
	}

	owned, err := subtreepkg.NewTxInpointsFromBytes(data)
	if err != nil {
		return nil
	}

	return &owned
}

// noteCapLockSkipped notes for re-admission each of hashes that is not in locked: the lock skipped it
// as mined (or, on Aerospike, conflicting), so it is never kept as dropped, and no block's move would
// note it for the dropped children it already has. Each has left the pool, so re-admission asks the
// store, or at lanes the lane index, whether it is mined, and a conflicting one keeps its children out.
func (stp *SubtreeProcessor) noteCapLockSkipped(hashes, locked []chainhash.Hash) {
	if len(locked) == len(hashes) {
		return
	}

	isLocked := make(map[chainhash.Hash]struct{}, len(locked))
	for _, hash := range locked {
		isLocked[hash] = struct{}{}
	}

	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	for _, hash := range hashes {
		if _, ok := isLocked[hash]; !ok {
			stp.noteCapReadmitLocked(hash, 0)
		}
	}
}

// addCapDroppedLocked counts n hashes added to (or, negative, removed from) the dropped set, and
// publishes its size. The caller holds droppedMu.
func (stp *SubtreeProcessor) addCapDroppedLocked(n int64) {
	prometheusRunningCapDroppedSet.Set(float64(stp.capDroppedCount.Add(n)))
}

// recordCapDropLocked keeps hash as dropped as d says; one already kept keeps its height and gains
// what it lacked. The caller holds droppedMu.
func (stp *SubtreeProcessor) recordCapDropLocked(hash chainhash.Hash, d capDrop) {
	if stp.capDropped == nil {
		stp.capDropped = make(map[chainhash.Hash]capDrop)
	}

	if prev, ok := stp.capDropped[hash]; ok {
		// one kept out on arrival, then locked by a block's drop before its own lock ran
		if !prev.locked && d.locked {
			stp.capPendingLock--
		}

		prev.locked = prev.locked || d.locked

		if prev.position == 0 {
			prev.position = d.position
		}

		if prev.inpoints == nil {
			prev.node, prev.inpoints = d.node, ownCapInpoints(d.inpoints)
		}

		stp.capDropped[hash] = prev

		return
	}

	d.inpoints = ownCapInpoints(d.inpoints)
	stp.capDropped[hash] = d
	stp.addCapDroppedLocked(1)
	stp.capDropSeq.Add(1)

	if !d.locked {
		stp.capPendingLock++
	}
}

// capAdmitLocked reports whether an arriving transaction at the given lane position may join the
// pool under the running cap. Where the cap acts one over the cap, or spending a dropped hash,
// is kept as dropped, unlocked until lockPendingCapDrops locks it, and refused. Below it every
// arrival is admitted (filterTxEra counts those over the cap at shadow). The caller holds droppedMu.
func (stp *SubtreeProcessor) capAdmitLocked(mode capMode, view *laneCapView, node subtreepkg.Node, inpoints *subtreepkg.TxInpoints, position uint64) bool {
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

	// with no cap published (a reorg cleared it), 0, which the next expiry replaces with its tip
	var height uint32
	if view != nil {
		height = view.tip
	}

	stp.recordCapDropLocked(node.Hash, capDrop{height: height, position: position, node: node, inpoints: inpoints})
	prometheusRunningCapArrivals.WithLabelValues(reason, capArrivalRefused).Inc()

	return false
}

// HoldChildrenOfCappedParents keeps out of the pool, where the cap acts, each arriving
// transaction with a parent still unmined on the longest chain whose lane position is over the cap.
// unminedParents holds, per transaction, the positions of the parents the caller names (zero for its
// other parents), or nil for none; at lanes one named may already be mined. txInpoints and positions
// hold each transaction's own parents and position (nil for none), kept with a held one so it can
// rejoin the pool (readmitCapDrops). Such a parent is dropped at the next block, or was dropped and
// has left the dropped set, which a fork block's mine can then have unlocked.
//
// admit is called once with which transactions are held (nil for none) and queues the rest. Only if
// it reports them queued does each held one join the dropped set, unlocked until the dequeue loop
// locks it, as capAdmitLocked's arrivals do; a refused batch leaves nothing recorded. It returns
// what admit returned, or the error that ended a wait for the round lock, having called nothing.
func (stp *SubtreeProcessor) HoldChildrenOfCappedParents(ctx context.Context, wait time.Duration, nodes []subtreepkg.Node, txInpoints []*subtreepkg.TxInpoints,
	positions []uint64, unminedParents [][]uint64, admit func(held []bool) bool) (bool, error) {
	if len(unminedParents) != len(nodes) || stp.runningCapMode() != capAct {
		return admit(nil), nil
	}

	// At lanes the caller names the parents its own lane judgment does not find mined, or, from the
	// pruner's creating sweep, every parent with a record; a parent over the cap holds the child only
	// if the lane index does not find it mined on block assembly's chain. One it cannot judge holds it.
	// The judge is made at the first parent over the cap, so most batches never look at the index.
	var (
		judge      *capLaneJudge
		judgeReady bool
	)

	minedOnChain := func(pos uint64) bool {
		if !judgeReady {
			judge, judgeReady = stp.newCapLaneJudge(), true
		}

		return judge != nil && judge.judge(pos) == capLaneMined
	}

	overUnmined := func(view *laneCapView) func([]uint64) bool {
		return func(parents []uint64) bool {
			for _, pos := range parents {
				if view.over(pos) && !minedOnChain(pos) {
					return true
				}
			}

			return false
		}
	}

	// Most arrivals spend no parent over the cap, and take no lock.
	if view := stp.laneCap.Load(); view == nil || !slices.ContainsFunc(unminedParents, overUnmined(view)) {
		return admit(nil), nil
	}

	// A dequeue round's last check and insertion run under the round lock (capRound), so a hold lands
	// before the check, which then refuses the round's children of the held one, or after the
	// round's transactions are in subtrees, which the next round's walk searches. A round can wait
	// on a full subtree channel, so a hold that finds the lock taken waits at most wait, and less if
	// ctx ends first. admit waits on no round or store call (only on the held count's short transfer
	// step, heldBase), so the lock is held only for the one attempt.
	if round := stp.capRound(); !round.TryAcquire(1) {
		waitCtx, cancel := context.WithTimeout(ctx, wait)
		err := round.Acquire(waitCtx, 1)

		cancel()

		if err != nil {
			return false, err
		}
	}
	defer stp.capRound().Release(1)

	// capMu orders the decision against a reorg's clearLaneCap, as it orders a publish: a hold
	// judged by a cap the reorg is discarding is recorded before the clear, or not made.
	stp.capMu.Lock()
	defer stp.capMu.Unlock()

	var held []bool

	// block assembly may have moved during the wait, so the judge is made again on its chain now
	judgeReady = false

	view := stp.laneCap.Load()
	if view != nil {
		capped := overUnmined(view)

		for i, parents := range unminedParents {
			if capped(parents) {
				if held == nil {
					held = make([]bool, len(nodes))
				}

				held[i] = true
			}
		}
	}

	if admitted := admit(held); !admitted || held == nil {
		return admitted, nil
	}

	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	for i := range held {
		if held[i] {
			d := capDrop{height: view.tip, node: nodes[i]}
			if len(positions) == len(nodes) {
				d.position = positions[i]
			}

			if len(txInpoints) == len(nodes) {
				d.inpoints = txInpoints[i]
			}

			stp.recordCapDropLocked(nodes[i].Hash, d)
			prometheusRunningCapArrivals.WithLabelValues(capArrivalCappedParent, capArrivalRefused).Inc()
		}
	}

	return true, nil
}

// capRound is the round lock, made on first use so a processor built in a test without
// NewSubtreeProcessor has one too.
func (stp *SubtreeProcessor) capRound() *semaphore.Weighted {
	stp.capRoundOnce.Do(func() { stp.capRoundSem = semaphore.NewWeighted(1) })

	return stp.capRoundSem
}

// lockCapRound takes the round lock (capRound) while the running cap acts, and returns its release;
// with the cap off it takes nothing. A hold keeps it only to record itself, so the round waits briefly.
func (stp *SubtreeProcessor) lockCapRound() func() {
	if stp.runningCapMode() != capAct {
		return func() {}
	}

	round := stp.capRound()
	_ = round.Acquire(context.Background(), 1) // a background context never ends the wait

	if stp.capRoundHook != nil {
		stp.capRoundHook(false)
	}

	return func() {
		if stp.capRoundHook != nil {
			stp.capRoundHook(true)
		}

		round.Release(1)
	}
}

// refuseChildrenOfCapDrops keeps out, where the cap acts, each of the round's admitted
// transactions that spends a dropped hash, passing over the round until a pass finds none. The era
// filter checks in queue order, so a child queued ahead of a parent the filter refused later in the
// round, or ahead of a descendant lockPendingCapDrops dropped, passed it. Each one joins the dropped
// set unlocked, as a late child. It runs only when a drop was recorded since seq.
func (stp *SubtreeProcessor) refuseChildrenOfCapDrops(batches []*TxBatch, seq uint64) {
	if stp.runningCapMode() != capAct || stp.capDropSeq.Load() == seq {
		return
	}

	var height uint32
	if view := stp.laneCap.Load(); view != nil {
		height = view.tip
	}

	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	for refused := true; refused; {
		refused = false

		for _, b := range batches {
			kept := 0

			for i := range b.nodes {
				if stp.spendsCapDroppedLocked(b.txInpoints[i]) {
					d := capDrop{height: height, node: b.nodes[i], inpoints: b.txInpoints[i]}
					if b.positions != nil {
						d.position = b.positions[i]
					}

					stp.recordCapDropLocked(b.nodes[i].Hash, d)
					prometheusRunningCapArrivals.WithLabelValues(capArrivalLateChild, capArrivalRefused).Inc()

					refused = true

					continue
				}

				b.nodes[kept] = b.nodes[i]
				b.txInpoints[kept] = b.txInpoints[i]

				if b.validatedHeights != nil {
					b.validatedHeights[kept] = b.validatedHeights[i]
				}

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

// capLockRetryInterval is how long the dequeue loop waits to retry a failed lock or walk when no new
// drop was recorded.
const capLockRetryInterval = time.Second

// capLockClock is the base capLockFailedAt counts from: time.Since on it reads the monotonic clock,
// so a wall-clock step does not move the retry.
var capLockClock = time.Now()

// retryPendingCapDrops is lockPendingCapDrops for the dequeue loop, which passes every
// blockassembly_idle_sleep_duration while idle. After a failed lock or walk it tries again once a new
// drop is recorded or capLockRetryInterval has passed; a block's applyRunningCap retries regardless.
func (stp *SubtreeProcessor) retryPendingCapDrops(ctx context.Context) {
	if failed := stp.capLockFailedSeq.Load(); failed != 0 && failed-1 == stp.capDropSeq.Load() {
		retryAfter := stp.capLockRetryAfter
		if retryAfter == 0 {
			retryAfter = capLockRetryInterval
		}

		if time.Since(capLockClock)-time.Duration(stp.capLockFailedAt.Load()) < retryAfter {
			return
		}
	}

	stp.lockPendingCapDrops(ctx)
}

// noteCapParentsLeftLocked notes, for the store to judge, each parent of a drop kept out on arrival
// that is neither pooled nor dropped. A hold can land after the move onto the block that mines its
// parent, which then had no drop to note it for (forgetMinedCapDrops). The caller holds droppedMu.
func (stp *SubtreeProcessor) noteCapParentsLeftLocked(d capDrop) {
	if d.inpoints == nil {
		return
	}

	for _, parent := range d.inpoints.ParentTxHashes {
		if _, dropped := stp.capDropped[parent]; !dropped && !stp.currentTxMap.Exists(parent) {
			stp.noteCapReadmitLocked(parent, 0)
		}
	}
}

// lockPendingCapDrops locks the dropped transactions whose lock has not committed: those kept out
// on arrival. The validator unlocks a transaction once block assembly has taken its handoff, and that
// unlock can land after this lock, leaving the record unlocked in the store. The dropped set keeps it
// and its children out of the pool, and the next reload, which judges every unmined record against
// the cap, locks it again. A failure leaves them pending for a later dequeue (retryPendingCapDrops) or the next block. They stay out
// of the pool either way. The dequeue loop then refuses the round's own children of what it dropped
// (refuseChildrenOfCapDrops), which the walk of the pool cannot see.
func (stp *SubtreeProcessor) lockPendingCapDrops(ctx context.Context) {
	stp.droppedMu.Lock()
	if stp.capPendingLock == 0 {
		stp.droppedMu.Unlock()

		return
	}

	seq := stp.capDropSeq.Load()

	pending := make([]chainhash.Hash, 0, stp.capPendingLock)
	heights := make(map[chainhash.Hash]uint32, stp.capPendingLock)
	positions := make(map[chainhash.Hash]uint64, stp.capPendingLock)

	for hash, d := range stp.capDropped {
		if !d.locked {
			pending = append(pending, hash)
			heights[hash] = d.height
			positions[hash] = d.position

			stp.noteCapParentsLeftLocked(d)
		}
	}
	stp.droppedMu.Unlock()

	if len(pending) == 0 {
		return
	}

	// At lanes no fork block writes a record, so a fork block's mine never releases the validator's
	// lock early. forkMined (read from block ids, which lanes no longer writes) then names only a
	// transaction a block took before the move to lanes, whose lock that mine released.
	locked, forkMined, mined, err := stp.capLockUnmined(ctx, pending, func(hash chainhash.Hash) uint64 { return positions[hash] }, false)
	if err != nil {
		stp.capLockFailedAt.Store(int64(time.Since(capLockClock)))
		stp.capLockFailedSeq.Store(seq + 1)
		prometheusRunningCapLockFailures.Inc()
		stp.logger.Warnf("[runningCap] locking %d transactions kept out on arrival failed, a later dequeue or the next block retries: %v", len(pending), err)

		return
	}

	// The validator creates a transaction locked on every output until block assembly takes its
	// handoff, so a child of one kept out on arrival cannot be pooled ahead of it. A fork block's mine
	// releases that lock early, so only for those is the pool walked for descendants to drop. One
	// whose walk failed stays pending, and a later dequeue or the next block locks and walks again.
	var walkAgain map[chainhash.Hash]struct{}

	if len(forkMined) != 0 {
		var height uint32
		for _, hash := range forkMined {
			height = max(height, heights[hash])
		}

		descendants, ok := stp.dropPooledDescendants(ctx, forkMined, nil, height, nil)
		if !ok {
			stp.capLockFailedAt.Store(int64(time.Since(capLockClock)))
			stp.capLockFailedSeq.Store(seq + 1)

			walkAgain = make(map[chainhash.Hash]struct{}, len(forkMined))
			for _, hash := range forkMined {
				walkAgain[hash] = struct{}{}
			}
		} else if descendants != 0 {
			stp.logger.Infof("[runningCap] %d transactions kept out on arrival were mined in a fork block; locked and dropped %d pooled descendants, the first parent %s", len(forkMined), descendants, forkMined[0])
		}
	}

	if walkAgain == nil {
		stp.capLockFailedSeq.Store(0)
	}

	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	// one the store skipped (mined on the longest chain, or on Aerospike conflicting) is forgotten; its
	// children are then judged by re-admission, which keeps them out for a conflicting parent. At lanes
	// one the lane index found mined is also unlocked, as an earlier failed lock may have locked it.
	stp.queueCapUnlockLocked(mined...)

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
			stp.addCapDroppedLocked(-1)
			stp.noteCapReadmitLocked(hash, 0)

			if !d.locked {
				stp.capPendingLock--
			}
		}
	}

	for _, hash := range pending {
		if _, again := walkAgain[hash]; again {
			continue
		}

		if d, ok := stp.capDropped[hash]; ok && !d.locked {
			d.locked = true
			stp.capDropped[hash] = d
			stp.capPendingLock--
		}
	}
}

// expireCapDrops forgets the dropped hashes kept for global_blockHeightRetention blocks by view's tip
// whose own lane position is over the cap: an arriving child of one is then held by that position
// (HoldChildrenOfCappedParents). One whose lock never committed is kept until it does. Each is locked
// again first (LockUnmined), since the validator's own unlock can land after the cap's lock, and one
// the store skips (mined on the longest chain, not stored, or on Aerospike conflicting) is forgotten whatever
// its position. One whose position is not over the cap is kept for another global_blockHeightRetention
// blocks: on Aerospike its lock covers only the master record, so nothing else would keep out a child
// spending an output in a later page. A failed lock keeps them all for the next block. A drop recorded
// with no cap published (height 0) takes view's tip as its height.
func (stp *SubtreeProcessor) expireCapDrops(ctx context.Context, view *laneCapView) {
	if view == nil || stp.capDroppedCount.Load() == 0 {
		return
	}

	tip := view.tip
	keep := stp.settings.GlobalBlockHeightRetention

	stp.droppedMu.Lock()

	var expired []chainhash.Hash

	positions := make(map[chainhash.Hash]uint64)

	for hash, d := range stp.capDropped {
		if d.height == 0 {
			d.height = tip
			stp.capDropped[hash] = d

			continue
		}

		if d.locked && tip >= d.height && tip-d.height >= keep {
			expired = append(expired, hash)
			positions[hash] = d.position
		}
	}

	stp.droppedMu.Unlock()

	if len(expired) == 0 {
		return
	}

	locked, _, mined, err := stp.capLockUnmined(ctx, expired, func(hash chainhash.Hash) uint64 { return positions[hash] }, false)
	if err != nil {
		prometheusRunningCapLockFailures.Inc()
		stp.logger.Warnf("[runningCap] locking %d expiring dropped transactions failed, so they are kept and the next block retries: %v", len(expired), err)

		return
	}

	stillUnmined := make(map[chainhash.Hash]struct{}, len(locked))
	for _, hash := range locked {
		stillUnmined[hash] = struct{}{}
	}

	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	// at lanes one a block mined is unlocked, as the block's mined write unlocks it below lanes
	stp.queueCapUnlockLocked(mined...)

	for _, hash := range expired {
		d, ok := stp.capDropped[hash]
		if !ok {
			continue
		}

		_, unmined := stillUnmined[hash]
		if unmined && !view.over(d.position) {
			d.height = tip
			stp.capDropped[hash] = d

			// a parent mined since without leaving the dropped set gave no reason to look again
			if d.inpoints != nil {
				for _, parent := range d.inpoints.ParentTxHashes {
					stp.noteCapReadmitLocked(parent, 0)
				}
			}

			continue
		}

		delete(stp.capDropped, hash)
		stp.addCapDroppedLocked(-1)

		if !unmined {
			stp.noteCapReadmitLocked(hash, 0)
		}
	}

	prometheusRunningCapDroppedSet.Set(float64(len(stp.capDropped)))
}

// noteCapReadmitLocked notes a hash whose dropped children readmitCapDrops should look at: a drop or a
// parent of one that a block mined, or a drop that left the dropped set otherwise; height is that of
// the block the processor moved onto that mined it, or 0 to ask the store or the lane index. The caller
// holds droppedMu.
func (stp *SubtreeProcessor) noteCapReadmitLocked(hash chainhash.Hash, height uint32) {
	if stp.capReadmitFrom == nil {
		stp.capReadmitFrom = make(map[chainhash.Hash]uint32)
	}

	if _, noted := stp.capReadmitFrom[hash]; height != 0 || !noted {
		stp.capReadmitFrom[hash] = height
	}
}

// readmitCapDrops puts back in the pool, then unlocks, the dropped transactions whose own positions
// are not over the cap and that descend, through dropped transactions only, from a noted hash
// (noteCapReadmitLocked). Each goes once none of its parents is still
// dropped, parents first. Each must still be unmined on the longest chain, not in a conflict and
// validated under the next block's rules, and each parent outside the dropped set must be in the pool,
// mined by a block the processor moved onto, or mined on the longest chain in the store; one that is
// not stays dropped, locked or not as it was, with its descendants (capReadmittable). One refused for
// its era stays dropped until a parent is noted again: at expiry, if its own position is not over the
// cap by then, else it is forgotten still locked, as any drop over the cap is. With the defaults
// (expiry after global_blockHeightRetention, 288 blocks, and the cap at utxostore_unminedTxRetention,
// 144) its position is over the cap by expiry, so it is not tried again. The store is read in
// batches; a failed read keeps the hashes noted for the next block, and so does a record that alone
// could not be read or judged, which stays out with its descendants while the rest are decided. It
// runs on the processor goroutine, after the block's move has committed.
func (stp *SubtreeProcessor) readmitCapDrops(ctx context.Context, view *laneCapView) {
	stp.droppedMu.Lock()

	// a failed unlock of an earlier re-admission is retried, and at lanes an unlock queued by a move
	// runs (queueCapUnlockLocked), unless the hash has been dropped again; neither needs a cap
	unlock := make([]chainhash.Hash, 0, len(stp.capUnlockPending))
	for _, hash := range stp.capUnlockPending {
		if _, dropped := stp.capDropped[hash]; !dropped {
			unlock = append(unlock, hash)
		}
	}

	stp.capUnlockPending = nil

	// the undo of a lock that failed this block waits for the next one (undoCapLock)
	stp.capUnlockPending, stp.capUndoNext = stp.capUndoNext, nil

	if view == nil {
		stp.droppedMu.Unlock()
		stp.unlockReadmitted(ctx, unlock)

		return
	}

	from := stp.capReadmitFrom
	stp.capReadmitFrom = nil

	order, drops := stp.capReadmitOrderLocked(view, from)

	stp.droppedMu.Unlock()

	defer func() { stp.unlockReadmitted(ctx, unlock) }()

	if len(order) == 0 {
		return
	}

	ok, waiting, retry, err := stp.capReadmittable(ctx, view.tip, order, drops, from)

	retried := err != nil || retry != nil
	if retried {
		prometheusRunningCapReadmitReadFailures.Inc()

		if err == nil {
			err = retry
		}

		stp.logger.Warnf("[runningCap] reading whether %d dropped transactions may rejoin the pool failed, the next block retries: %v", len(order), err)

		// the next block walks from the same hashes; those that rejoin now are no longer dropped
		stp.droppedMu.Lock()
		for hash, height := range from {
			stp.noteCapReadmitLocked(hash, height)
		}
		stp.droppedMu.Unlock()

		if ok == nil {
			return
		}
	}

	// one waiting on the index keeps the notes of its parents for the next block
	stp.droppedMu.Lock()
	for i := range order {
		if !waiting[i] {
			continue
		}

		// every parent, as expiry notes them: one reached through a dropped parent re-admitted now
		// has none in from
		for _, parent := range drops[i].inpoints.ParentTxHashes {
			stp.noteCapReadmitLocked(parent, from[parent])
		}
	}
	stp.droppedMu.Unlock()

	refused := make(map[chainhash.Hash]struct{})
	readmitted := make([]chainhash.Hash, 0, len(order))

	// One a block block assembly moved onto already mined (a block set it keeps, recentMined) leaves
	// the dropped set as a mined drop does at the move (forgetCapDropsMinedBy): noted for its children,
	// which the kept set judges mined, and unlocked, as at lanes no mined write clears its lock.
	recent := stp.recentMined.load()

	stp.droppedMu.Lock()
	for _, hash := range order {
		if !inKeptSet(recent, hash) {
			continue
		}

		refused[hash] = struct{}{}

		d, kept := stp.capDropped[hash]
		if !kept {
			continue
		}

		delete(stp.capDropped, hash)
		stp.addCapDroppedLocked(-1)
		stp.noteCapReadmitLocked(hash, 0)
		stp.queueCapUnlockLocked(hash)

		if !d.locked {
			stp.capPendingLock--
		}
	}
	stp.droppedMu.Unlock()

	// placed counts those the pool now holds; the pool's count takes them only with the dropped set's
	// removal below, so a slow placement (a full subtree waits on its storage) holds up no reader of
	// the held count, which sees them in the dropped set meanwhile
	placedCount := uint64(0)

	for i, hash := range order {
		if !ok[i] || slices.ContainsFunc(drops[i].inpoints.ParentTxHashes, func(parent chainhash.Hash) bool { _, no := refused[parent]; return no }) {
			refused[hash] = struct{}{}

			continue
		}

		// One placed in a subtree whose completion then failed is in the pool all the same, and one
		// the pool already holds is not placed again; neither stays dropped.
		placed, err := stp.placeNodeAt(drops[i].node, drops[i].inpoints, drops[i].position, false)
		if stp.readmitPlaceHook != nil {
			stp.readmitPlaceHook()
		}
		if placed {
			placedCount++
		}

		if err != nil {
			if !placed {
				stp.logger.Errorf("[runningCap] putting dropped transaction %s back in the pool failed, it stays dropped: %v", hash, err)

				refused[hash] = struct{}{}

				continue
			}

			stp.logger.Errorf("[runningCap] put dropped transaction %s back in the pool, but completing its subtree failed: %v", hash, err)
		}

		readmitted = append(readmitted, hash)
	}

	if len(readmitted) == 0 {
		return
	}

	stp.heldTransferMu.Lock()
	stp.txCount.Add(placedCount)

	if stp.heldTransferHook != nil {
		stp.heldTransferHook()
	}

	stp.droppedMu.Lock()
	for _, hash := range readmitted {
		// after a partial pass, a drop left to retry may descend from one that rejoins now, which the
		// next walk from the same hashes no longer passes through
		if retried {
			stp.noteCapReadmitLocked(hash, 0)
		}

		if d, kept := stp.capDropped[hash]; kept {
			delete(stp.capDropped, hash)
			stp.addCapDroppedLocked(-1)

			if !d.locked {
				stp.capPendingLock--
			}
		}
	}

	prometheusRunningCapDroppedSet.Set(float64(len(stp.capDropped)))
	stp.droppedMu.Unlock()
	stp.heldTransferMu.Unlock()

	// unlocked after they are in the pool (the deferred unlockReadmitted), so a child the unlock lets
	// through the validator finds its parent there
	unlock = append(unlock, readmitted...)

	stp.logger.Infof("[runningCap] put %d dropped transactions back in the pool, their dropped parents no longer unmined, the first %s", len(readmitted), readmitted[0])
}

// unlockReadmitted unlocks transactions re-admission put back in the pool. A failed unlock is counted
// and kept for the next block's re-admission to retry.
func (stp *SubtreeProcessor) unlockReadmitted(ctx context.Context, hashes []chainhash.Hash) {
	if len(hashes) == 0 {
		return
	}

	if err := stp.capUnlock(ctx, hashes); err != nil {
		prometheusRunningCapReadmitUnlockFailures.Inc()
		stp.logger.Warnf("[runningCap] unlocking %d dropped transactions put back in the pool failed, the next block retries: %v", len(hashes), err)

		// a record the store no longer holds has no lock left, and would fail every retry
		retry := hashes
		if errors.Is(err, errors.ErrTxNotFound) {
			retry = stp.capHeld(ctx, hashes)
		}

		stp.droppedMu.Lock()
		stp.capUnlockPending = append(stp.capUnlockPending, retry...)
		stp.droppedMu.Unlock()
	}
}

// capReadmitOrderLocked returns the dropped transactions readmitCapDrops may put back, with their
// drops, parents first: those whose own positions are not over view's cap, reached from the hashes of
// from through dropped parents, each once all its dropped parents are in the order. The caller holds
// droppedMu.
func (stp *SubtreeProcessor) capReadmitOrderLocked(view *laneCapView, from map[chainhash.Hash]uint32) ([]chainhash.Hash, []capDrop) {
	if len(from) == 0 || len(stp.capDropped) == 0 {
		return nil, nil
	}

	children := make(map[chainhash.Hash][]chainhash.Hash)

	for hash, d := range stp.capDropped {
		if d.inpoints == nil || view.over(d.position) {
			continue
		}

		for _, parent := range d.inpoints.ParentTxHashes {
			children[parent] = append(children[parent], hash)
		}
	}

	var (
		order []chainhash.Hash
		drops []capDrop
	)

	placed := make(map[chainhash.Hash]struct{})

	next := make([]chainhash.Hash, 0, len(from))
	for hash := range from {
		next = append(next, hash)
	}

	for len(next) != 0 {
		parent := next[len(next)-1]
		next = next[:len(next)-1]

		for _, child := range children[parent] {
			if _, done := placed[child]; done {
				continue
			}

			d := stp.capDropped[child]

			// a parent still in the pool but over the cap is dropped at a later block, with this child
			if slices.ContainsFunc(d.inpoints.ParentTxHashes, func(p chainhash.Hash) bool {
				return stp.currentTxMap.Exists(p) && view.over(stp.lanePositionIn(stp.currentTxMap, p))
			}) {
				continue
			}

			// every dropped parent must go first
			if slices.ContainsFunc(d.inpoints.ParentTxHashes, func(p chainhash.Hash) bool {
				_, dropped := stp.capDropped[p]
				_, done := placed[p]

				return dropped && !done
			}) {
				continue
			}

			placed[child] = struct{}{}
			order = append(order, child)
			drops = append(drops, d)
			next = append(next, child)
		}
	}

	return order, drops
}

// capReadmitReadKeys is the most keys one store read of readmitCapDrops asks for, below Aerospike's
// default batch-max-requests of 5,000. Tests lower it.
var capReadmitReadKeys = 4096

// capReadmittable reports, for each of order with its drop, whether it may rejoin the pool as far as
// the store says: it is still unmined on the longest chain and in no block set block assembly still
// keeps (recentMined), not in a conflict, and validated under
// the next block's rules (capValidatedHeight, as admitTxLocked judges an arrival), and each parent
// outside order is in the pool, mined by a block the processor moved onto (from, or a block whose
// transaction set is still kept, recentMined), or mined on the longest chain in the store. One the
// store does not hold, or a parent it does not hold, may not. It reads the store in batches of at most
// capReadmitReadKeys keys; tip is the block the pool sits on. waiting marks one that may not yet only
// because the lane index cannot judge now: its own position or a parent's (judge, judgeParent), or a
// row its date for the era needs (capValidatedHeight). It is tried again at the next block. A record
// that alone cannot be read keeps out the one it decides and returns the first such error as retry; a
// failed batch read or block lookup returns err and no answers.
func (stp *SubtreeProcessor) capReadmittable(ctx context.Context, tip uint32, order []chainhash.Hash, drops []capDrop, from map[chainhash.Hash]uint32) (ok, waiting []bool, retry, err error) {
	inOrder := make(map[chainhash.Hash]struct{}, len(order))
	for _, hash := range order {
		inOrder[hash] = struct{}{}
	}

	reads := make([]*utxostore.UnresolvedMetaData, 0, len(order))
	at := make(map[chainhash.Hash]int, len(order))

	read := func(hash chainhash.Hash) {
		if _, seen := at[hash]; seen {
			return
		}

		at[hash] = len(reads)
		reads = append(reads, &utxostore.UnresolvedMetaData{Hash: hash, Idx: len(reads)})
	}

	// A parent mined by an earlier block the processor moved onto may not be marked in the store yet
	// (block validation's mined write runs apart from block assembly's move), and was noted, if at all,
	// at a re-admission that could not yet put its child back.
	recent := stp.recentMined.load()

	for i, hash := range order {
		read(hash)

		for _, parent := range drops[i].inpoints.ParentTxHashes {
			if _, placed := inOrder[parent]; placed || from[parent] != 0 || stp.currentTxMap.Exists(parent) || inKeptSet(recent, parent) {
				continue
			}

			read(parent)
		}
	}

	// At lanes the unmined mark does not say what is mined, so mined state comes from the lane index, by each
	// record's own lane position (capLaneJudge).
	judge := stp.newCapLaneJudge()

	readFields := []fields.FieldName{fields.UnminedSince, fields.Conflicting, fields.BlockIDs}
	if judge != nil {
		readFields = append(readFields, fields.LanePosition)
	}

	for start := 0; start < len(reads); start += capReadmitReadKeys {
		if err := stp.utxoStore.BatchDecorate(ctx, reads[start:min(start+capReadmitReadKeys, len(reads))], readFields...); err != nil {
			return nil, nil, nil, err
		}
	}

	era := stp.txEra.Load()
	blockHeights := make(map[uint32]uint32)

	// at lanes unminedSince does not date a record, so one in no block is dated by its lane position
	var dates *LaneEraDates
	if era != nil && judge != nil {
		read := stp.laneCapRead
		if read != nil {
			// this is the processor goroutine, so a read that hangs would hold block assembly
			read = func(ctx context.Context, target *chainhash.Hash, height uint32) (*lane.Cap, error) {
				ctx, cancel := context.WithTimeout(ctx, capStoreTimeout)
				defer cancel()

				return stp.laneCapRead(ctx, target, height)
			}
		}

		dates = NewLaneEraDates(era.lo, era.hi, tip, stp.settings.UtxoStore.UnminedTxRetention, judge.offChainHeight, read)
	}

	// state is 1 for a record unmined and not conflicting, 2 for one mined on the longest chain, 3 for
	// one the lane index cannot judge, or a parent it cannot judge until it holds more rows, 0 else
	state := func(hash chainhash.Hash, parent bool) (int, error) {
		r := reads[at[hash]]
		if r.Err != nil {
			if errors.Is(r.Err, errors.ErrTxNotFound) {
				return 0, nil
			}

			return 0, r.Err
		}

		// a conflicting record is never mined, whatever its unmined mark says
		switch {
		case r.Data == nil, r.Data.Conflicting:
			return 0, nil
		case judge != nil:
			verdict := judge.judge(r.Data.LanePosition)
			if parent && verdict == capLaneUnmined && judge.judgeParent(r.Data.LanePosition) == capLaneUnjudged {
				return 3, nil
			}

			switch verdict {
			case capLaneMined:
				return 2, nil
			case capLaneUnjudged:
				return 3, nil
			default:
				return 1, nil
			}
		case r.Data.UnminedSince == 0:
			return 2, nil
		default:
			return 1, nil
		}
	}

	ok, waiting = make([]bool, len(order)), make([]bool, len(order))

	// stateOf is state with a record's own error kept as retry; that record decides nothing (0)
	stateOf := func(hash chainhash.Hash, parent bool) int {
		s, err := state(hash, parent)
		if err != nil {
			if retry == nil {
				retry = err
			}

			return 0
		}

		return s
	}

	for i, hash := range order {
		// a block block assembly moved onto mined it, though the store may not say so yet
		if inKeptSet(recent, hash) {
			continue
		}

		own := stateOf(hash, false)
		ok[i], waiting[i] = own == 1, own == 3

		if ok[i] && era != nil {
			validated, judged, err := stp.capValidatedHeight(ctx, reads[at[hash]].Data, tip, blockHeights, dates)
			if err != nil {
				return nil, nil, nil, err
			}

			if !judged {
				ok[i], waiting[i] = false, true

				continue
			}

			ok[i] = validated == 0 || (validated >= era.lo && validated <= era.hi)
		}

		for _, parent := range drops[i].inpoints.ParentTxHashes {
			if !ok[i] {
				break
			}

			if _, readParent := at[parent]; !readParent {
				continue
			}

			if _, placed := inOrder[parent]; placed {
				continue
			}

			parentState := stateOf(parent, true)

			ok[i] = parentState == 2
			waiting[i] = parentState == 3
		}
	}

	return ok, waiting, retry, nil
}

// capValidatedHeight dates an unmined record as a reload does (reloadValidatedHeight in block
// assembly): the highest height of the blocks it is mined in when it has any, else its unmined_since
// when that is within utxostore_unminedTxRetention of tip, else 0, which every era admits. Without a
// blockchain client a mined record is also 0. blockHeights caches block id to height. judged is false
// when dates cannot judge the record yet.
func (stp *SubtreeProcessor) capValidatedHeight(ctx context.Context, data *meta.Data, tip uint32, blockHeights map[uint32]uint32,
	dates *LaneEraDates) (height uint32, judged bool, err error) {
	if len(data.BlockIDs) == 0 {
		if dates != nil {
			return dates.ValidatedHeight(ctx, data.LanePosition)
		}

		retention := stp.settings.UtxoStore.UnminedTxRetention
		unminedSince := uint32(max(data.UnminedSince, 0)) //nolint:gosec // a block height

		if unminedSince > 1 && (tip <= retention || unminedSince > tip-retention) {
			return unminedSince, true, nil
		}

		return 0, true, nil
	}

	if stp.blockchainClient == nil {
		return 0, true, nil
	}

	var highest uint32

	for _, id := range data.BlockIDs {
		blockHeight, ok := blockHeights[id]
		if !ok {
			block, err := stp.blockchainClient.GetBlockByID(ctx, uint64(id))
			if err != nil {
				return 0, false, err
			}

			blockHeight = block.Height
			blockHeights[id] = blockHeight
		}

		highest = max(highest, blockHeight)
	}

	return highest, true, nil
}

// pooledCapDrops returns, for each of hashes in the pool, its drop at height: its position, parents
// and node, read from the pool before it is taken out. It walks the pool's subtrees once for the nodes.
func (stp *SubtreeProcessor) pooledCapDrops(hashes []chainhash.Hash, height uint32) []capDrop {
	drops := make([]capDrop, len(hashes))
	at := make(map[chainhash.Hash]int, len(hashes))

	for i, hash := range hashes {
		at[hash] = i
		drops[i] = capDrop{height: height, locked: true}

		if inpoints, position, found := stp.getWithLanePosition(hash); found {
			drops[i].inpoints, drops[i].position = inpoints, position
		}
	}

	visit := func(nodes []subtreepkg.Node) {
		for _, node := range nodes {
			if i, ok := at[node.Hash]; ok {
				drops[i].node = node
			}
		}
	}

	for _, chainedSubtree := range stp.chainedSubtrees {
		visit(chainedSubtree.Nodes)
	}

	if currentSubtree := stp.currentSubtree.Load(); currentSubtree != nil {
		visit(currentSubtree.Nodes)
	}

	// one whose node was not found has no fee or size to go back with
	for i := range drops {
		if drops[i].node.Hash != hashes[i] {
			drops[i].inpoints = nil
		}
	}

	return drops
}

// capForgotten is what forgetMinedCapDrops changed, for a move that fails afterwards to put back
// (restoreForgottenCapDrops): the forgotten drops, and each re-admission note it set with the note
// it replaced.
type capForgotten struct {
	drops map[chainhash.Hash]capDrop
	notes map[chainhash.Hash]capNotePrior
	// moveMined is set when the move published to capMoveMined, and priorMoveMined is what it replaced.
	moveMined      bool
	priorMoveMined *[]capMove
}

// capMovesKept is how many of block assembly's last moves capMoveMined keeps, besides a move under way.
const capMovesKept = 16

// capMove is one move at lanes, onto block from parent, with the lane positions of the drops it mined
// (none for a move that mined none). Until the lane index holds a block's rows (it may not hold the
// block at all yet), the cap's judge cannot find them mined; a child spending one that arrives in that
// time is judged with these as mined. A reorg's moves are one entry, from the fork point.
type capMove struct {
	block, parent chainhash.Hash
	positions     map[uint64]struct{}
}

// capNotePrior is a re-admission note as it was before a move set it: whether there was one, and the
// height of the block that mined it.
type capNotePrior struct {
	had    bool
	height uint32
}

// noteLocked notes hash as mined by the block at height, keeping the note it replaces the first
// time. The caller holds droppedMu.
func (f *capForgotten) noteLocked(stp *SubtreeProcessor, hash chainhash.Hash, height uint32) {
	if _, saved := f.notes[hash]; !saved {
		prior, had := stp.capReadmitFrom[hash]
		f.notes[hash] = capNotePrior{had: had, height: prior}
	}

	stp.noteCapReadmitLocked(hash, height)
}

// noteCapParentsInOwnSubtrees notes, as mined at the block's height, each pooled parent of a dropped hash
// that one of the block's subtrees shared with the pool holds, and forgets a dropped hash the pool holds
// too that those subtrees hold: the block's transaction set leaves those subtrees out
// (processBlockSubtrees), so forgetMinedCapDrops cannot see them. The subtrees are read only while a
// dropped transaction has a parent in the pool or is in it. It returns forgotten with its changes added,
// for a move that fails afterwards to put back.
func (stp *SubtreeProcessor) noteCapParentsInOwnSubtrees(forgotten *capForgotten, block *model.Block) *capForgotten {
	if stp.capDroppedCount.Load() == 0 || len(block.Subtrees) == 0 {
		return forgotten
	}

	inBlock := make(map[chainhash.Hash]struct{}, len(block.Subtrees))
	for _, subtree := range block.Subtrees {
		inBlock[*subtree] = struct{}{}
	}

	// a block that shares no subtree with the pool, a peer's, costs no pass over the dropped set
	if !slices.ContainsFunc(stp.chainedSubtrees, func(subtree *subtreepkg.Subtree) bool {
		_, shared := inBlock[*subtree.RootHash()]
		return shared
	}) {
		return forgotten
	}

	// the parents are gathered under the dropped set's lock, but the subtrees are read without it: an
	// arriving hold waits on that lock, and the subtrees belong to the processor goroutine this runs on
	pooled, pooledDrops := stp.pooledCapParents()
	if len(pooled) == 0 && len(pooledDrops) == 0 {
		return forgotten
	}

	mined := make([]chainhash.Hash, 0, len(pooled)+len(pooledDrops))
	want := len(pooled) + len(pooledDrops)

	for _, subtree := range stp.chainedSubtrees {
		if len(mined) == want {
			break
		}

		if _, shared := inBlock[*subtree.RootHash()]; !shared {
			continue
		}

		for _, node := range subtree.Nodes {
			_, parent := pooled[node.Hash]
			_, drop := pooledDrops[node.Hash]

			if parent || drop {
				mined = append(mined, node.Hash)

				if len(mined) == want {
					break
				}
			}
		}
	}

	if len(mined) == 0 {
		return forgotten
	}

	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	if forgotten == nil {
		forgotten = &capForgotten{}
	}

	if forgotten.notes == nil {
		forgotten.notes = make(map[chainhash.Hash]capNotePrior)
	}

	for _, hash := range mined {
		// a dropped hash the pool holds too (a hand-off resent after it was queued, say) is mined here
		if d, dropped := stp.capDropped[hash]; dropped {
			if forgotten.drops == nil {
				forgotten.drops = make(map[chainhash.Hash]capDrop)
			}

			stp.forgetCapDropLocked(forgotten, hash, d, block.Height)

			continue
		}

		forgotten.noteLocked(stp, hash, block.Height)
	}

	return forgotten
}

// pooledCapParents returns each parent of a dropped hash that is in the pool and not dropped itself, and
// each dropped hash that is in the pool too.
func (stp *SubtreeProcessor) pooledCapParents() (pooled, pooledDrops map[chainhash.Hash]struct{}) {
	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	for hash, d := range stp.capDropped {
		if stp.currentTxMap.Exists(hash) {
			if pooledDrops == nil {
				pooledDrops = make(map[chainhash.Hash]struct{})
			}

			pooledDrops[hash] = struct{}{}
		}

		if d.inpoints == nil {
			continue
		}

		for _, parent := range d.inpoints.ParentTxHashes {
			if _, dropped := stp.capDropped[parent]; !dropped && stp.currentTxMap.Exists(parent) {
				if pooled == nil {
					pooled = make(map[chainhash.Hash]struct{})
				}

				pooled[parent] = struct{}{}
			}
		}
	}

	return pooled, pooledDrops
}

// forgetMinedCapDrops forgets the dropped hashes a block mines and notes them, and every parent of a
// dropped hash that the block mines, for re-admission, as mined at height (the highest, for several
// blocks). At lanes it records the move onto onto from parent with their lane positions
// (capMoveMined). It returns what it changed, nil for nothing, for a move that fails afterwards to put
// back (restoreForgottenCapDrops).
func (stp *SubtreeProcessor) forgetMinedCapDrops(mined *SortedHashSet, height uint32, onto, parent *chainhash.Hash) *capForgotten {
	return stp.recordCapMove(stp.forgetCapDropsMinedBy(mined, height), onto, parent)
}

// recordCapMove is forgetMinedCapDrops' record, at lanes, of the move onto onto from parent with the
// lane positions of the drops forgotten holds. It returns forgotten, made when nil at lanes.
func (stp *SubtreeProcessor) recordCapMove(forgotten *capForgotten, onto, parent *chainhash.Hash) *capForgotten {
	if onto == nil || parent == nil || stp.settings == nil || !stp.settings.UtxoStore.LaneMigration.StopsMinedWrites() {
		return forgotten
	}

	if forgotten == nil {
		forgotten = &capForgotten{}
	}

	move := capMove{block: *onto, parent: *parent}

	for _, d := range forgotten.drops {
		if lane.Valid(d.position) {
			if move.positions == nil {
				move.positions = make(map[uint64]struct{}, len(forgotten.drops))
			}

			move.positions[d.position] = struct{}{}
		}
	}

	prior := stp.capMoveMined.Load()

	// the last capMovesKept moves this one follows, and those block assembly's block follows, which
	// the judge walks from until the block changes (a reorg's differ); a branch abandoned before
	// takes no place
	var moves []capMove

	if prior != nil {
		keep := make([]bool, len(*prior))

		ancestry := func(at chainhash.Hash) {
			for i, n := len(*prior)-1, 0; i >= 0 && n < capMovesKept; i-- {
				if m := (*prior)[i]; m.block == at {
					keep[i], at = true, m.parent
					n++
				}
			}
		}

		ancestry(*parent)

		if current := stp.currentBlockHeader.Load(); current != nil && *current.Hash() != *parent {
			ancestry(*current.Hash())
		}

		for i, m := range *prior {
			if keep[i] {
				moves = append(moves, m)
			}
		}
	}

	moves = append(moves, move)

	forgotten.moveMined, forgotten.priorMoveMined = true, prior
	stp.storeCapMoves(&moves)

	return forgotten
}

// forgetCapDropsMinedBy is forgetMinedCapDrops' change to the dropped set and its notes.
func (stp *SubtreeProcessor) forgetCapDropsMinedBy(mined *SortedHashSet, height uint32) *capForgotten {
	if mined == nil || stp.capDroppedCount.Load() == 0 {
		return nil
	}

	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	var forgotten *capForgotten

	changed := func() *capForgotten {
		if forgotten == nil {
			forgotten = &capForgotten{drops: make(map[chainhash.Hash]capDrop), notes: make(map[chainhash.Hash]capNotePrior)}
		}

		return forgotten
	}

	for hash, d := range stp.capDropped {
		if !mined.Exists(hash) {
			// Every parent this block mines of a hash still dropped is noted, dropped or not: one the
			// cap held a child for before dropping it, one that left the dropped set, or a child's
			// other parent, which the store may not report mined yet. Nothing else notes a parent
			// that was never dropped.
			if d.inpoints != nil {
				for _, parent := range d.inpoints.ParentTxHashes {
					if mined.Exists(parent) {
						changed().noteLocked(stp, parent, height)
					}
				}
			}

			continue
		}

		stp.forgetCapDropLocked(changed(), hash, d, height)
	}

	return forgotten
}

// forgetCapDropLocked forgets the dropped hash a block at height mines, recording it in forgotten, whose
// drops and notes are made. The caller holds droppedMu.
func (stp *SubtreeProcessor) forgetCapDropLocked(forgotten *capForgotten, hash chainhash.Hash, d capDrop, height uint32) {
	forgotten.drops[hash] = d

	delete(stp.capDropped, hash)
	stp.addCapDroppedLocked(-1)
	forgotten.noteLocked(stp, hash, height)

	// at lanes no block writes the record, so block assembly unlocks it once this move commits;
	// a move that fails restores the drop, and the queued unlock then skips it
	stp.queueCapUnlockLocked(hash)

	if !d.locked {
		stp.capPendingLock--
	}
}

// restoreForgottenCapDrops puts back the dropped hashes a failed move forgot, and the re-admission
// notes it replaced.
func (stp *SubtreeProcessor) restoreForgottenCapDrops(forgotten *capForgotten) {
	stp.restoreCapForgotten(forgotten, true)
}

// restoreCapForgotten is restoreForgottenCapDrops, putting back the recorded moves only when moves is set.
func (stp *SubtreeProcessor) restoreCapForgotten(forgotten *capForgotten, moves bool) {
	if forgotten == nil {
		return
	}

	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	if forgotten.moveMined && moves {
		stp.storeCapMoves(forgotten.priorMoveMined)
	}

	for hash, d := range forgotten.drops {
		stp.recordCapDropLocked(hash, d)
	}

	// nor may the unlock the move queued for them run: a drop put back may expire before it would skip
	if len(forgotten.drops) != 0 {
		stp.capUnlockPending = slices.DeleteFunc(stp.capUnlockPending, func(hash chainhash.Hash) bool {
			_, ok := forgotten.drops[hash]
			return ok
		})
	}

	for hash, prior := range forgotten.notes {
		if prior.had {
			stp.capReadmitFrom[hash] = prior.height
		} else {
			delete(stp.capReadmitFrom, hash)
		}
	}
}

// storeCapMoves replaces capMoveMined, moving capMoveGen on either side (capMoveGen).
func (stp *SubtreeProcessor) storeCapMoves(moves *[]capMove) {
	stp.capMoveGen.Add(1)
	stp.capMoveMined.Store(moves)
	stp.capMoveGen.Add(1)
}

// keepForCatchUpRollback keeps what a move that succeeded forgot while a catch-up runs, for the
// catch-up's rollback if a later block fails (restoreCatchUpCapDrops).
func (stp *SubtreeProcessor) keepForCatchUpRollback(forgotten *capForgotten) {
	if forgotten != nil && stp.catchUpRollbackPinned {
		stp.capCatchUpForgotten = append(stp.capCatchUpForgotten, forgotten)
	}
}

// restoreCatchUpCapDrops puts back, newest first, what the running cap forgot for the blocks a failed
// catch-up rolls back; a drop put back stays locked. The recorded moves become those of both the
// catch-up's last block and the block before it, until finish, called once block assembly's block is
// put back, keeps only the latter's.
func (stp *SubtreeProcessor) restoreCatchUpCapDrops() (finish func()) {
	current := stp.capMoveMined.Load()

	var (
		before *[]capMove
		moved  bool
	)

	for i := len(stp.capCatchUpForgotten) - 1; i >= 0; i-- {
		f := stp.capCatchUpForgotten[i]
		if f != nil && f.moveMined {
			before, moved = f.priorMoveMined, true
		}

		stp.restoreCapForgotten(f, false)
	}

	stp.capCatchUpForgotten = nil

	if !moved {
		return func() {
			// no block in the rolled-back catch-up recorded a move, so there are no move records to put back
		}
	}

	both := capMovesOf(before, current)
	stp.storeCapMoves(&both)

	return func() { stp.storeCapMoves(before) }
}

// capMovesOf is the moves of a, then those of b that a lacks, oldest first in each.
func capMovesOf(a, b *[]capMove) []capMove {
	var moves []capMove

	seen := make(map[chainhash.Hash]struct{})

	for _, list := range []*[]capMove{a, b} {
		if list == nil {
			continue
		}

		for _, m := range *list {
			if _, dup := seen[m.block]; !dup {
				seen[m.block] = struct{}{}
				moves = append(moves, m)
			}
		}
	}

	return moves
}

// RecordReloadCap publishes the cap a reload judged its records by, c read for the block at tip (nil
// caps nothing), so arrivals are tested before the next block. It keeps as dropped, at tip, the
// transactions the reload skipped for the cap, by their own lane positions. Those include records
// the store declined to lock (conflicting or gone) that a second read did not find mined, so not
// every one is locked. A reload re-derives the drops from the UTXO store (RestartDroppedTxs), so a
// child arriving after it is kept out as before the restart. mined are the records the reload's lock
// found mined, which it does not keep. They are noted, so the next block's re-admission judges their
// dropped children: the block that mined one may be one block assembly has already moved onto, and
// then no later move notes it.
func (stp *SubtreeProcessor) RecordReloadCap(tip uint32, c *lane.Cap, dropped map[chainhash.Hash]*utxostore.UnminedTransaction, mined ...chainhash.Hash) {
	if stp.runningCapMode() != capOff {
		stp.capMu.Lock()
		stp.laneCap.Store(newLaneCapView(tip, c))
		stp.capMu.Unlock()
	}

	if len(dropped) == 0 {
		return
	}

	height := tip

	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	for hash, tx := range dropped {
		d := capDrop{height: height, locked: true}
		if tx != nil {
			d.position, d.inpoints = tx.LanePosition, tx.TxInpoints

			if tx.Node != nil {
				d.node = *tx.Node
			}
		}

		stp.recordCapDropLocked(hash, d)
	}

	for _, hash := range mined {
		stp.noteCapReadmitLocked(hash, 0)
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

// distrustMinedCapNotes starts a reorg or reset that moves back blocks. A re-admission note that a
// block at or above the lowest of them mined its hash may name one of them, so re-admission asks the
// store, or at lanes the lane index, instead. The notes stay.
func (stp *SubtreeProcessor) distrustMinedCapNotes(movedBack []*model.Block) {
	if len(movedBack) == 0 {
		return
	}

	lowest := uint32(math.MaxUint32)
	for _, block := range movedBack {
		if block == nil {
			lowest = 0

			continue
		}

		lowest = min(lowest, block.Height)
	}

	stp.droppedMu.Lock()
	defer stp.droppedMu.Unlock()

	for hash, height := range stp.capReadmitFrom {
		if height != 0 && height >= lowest {
			stp.capReadmitFrom[hash] = 0
		}
	}
}

// Running cap metric labels.
const (
	capDropOverCap    = "over_cap"
	capDropDescendant = "descendant"

	capArrivalOverCap   = "over_cap"
	capArrivalLateChild = "late_child"
	// capArrivalCappedParent is an arrival spending a parent still unmined on the longest chain
	// whose lane position is over the cap.
	capArrivalCappedParent = "capped_parent"
	capArrivalCounted      = "counted"
	capArrivalRefused      = "refused"
)
