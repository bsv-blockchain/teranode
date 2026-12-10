package subtreeprocessor

import (
	"context"
	"runtime"
	"slices"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
)

// forkPrepared is the set of the winners of a one-back fork reorg (issue 2269), built while the
// winners are validated: the set of a competitor of the tip, or of a competitor and its child, so a
// reorg that moves onto them does not read their subtrees again. The set only depends on the blocks'
// subtree lists, so it is used for the same blocks with the same lists, and only while the tip is
// the one it was prepared against. The set of a child holds the competitor's hashes too, because the
// fast path needs one set over every winner and a merge of two at reorg time costs as much as
// reading them; the competitor's own set is let go when the build of its child's starts. The slot
// holds the competitor, then its first child alone.
type forkPrepared struct {
	tip      chainhash.Hash
	blocks   []chainhash.Hash
	subtrees [][]chainhash.Hash
	cancel   context.CancelFunc
	// done is closed when txCount, txMap, conflicting and err are set
	done        chan struct{}
	txCount     uint64
	gateLive    uint64
	txMap       *SortedHashSet
	conflicting []chainhash.Hash
	err         error
	reserved    uint64 // what its gate reserved, until its build ends; guarded by preparedMu
	allocating  bool   // set when the set's build starts; only the build's goroutine reads and writes it

	// lost is the lost block's delta against the competitor's set, started when the competitor's set
	// is built and shared with its child. firstMask is the competitor's hashes in the child's set,
	// which only a child that keeps lost has.
	lost      *forkLostDelta
	firstMask []atomic.Uint64
	charge    *forkCharge
	// kept is what the reorg gate still charges for the built set while it is in the slot, until a GC
	// after cycle keptCycle has sampled it; guarded by preparedMu
	kept      uint64
	keptCycle uint64
}

// forkCharge is what the memory gate needs of a discarded set. It is kept apart from the entry, so a
// retired set can be collected once its build ends while its charge stays.
type forkCharge struct {
	done      chan struct{}
	txCount   uint64 // set before done is closed, and only if the build of the set started
	maskBytes uint64 // the first-winner mask's, set before done is closed
}

// retiredForkSet keeps a discarded set charged until a GC after its build has ended. lostBytes is the
// lost block's probe result, charged with the last entry that held it.
type retiredForkSet struct {
	charge    *forkCharge
	seq       uint64
	lostBytes uint64
	gcCycle   uint64
	recorded  bool
}

// retiredBuildWait is how long a reorg waits for the builders of discarded sets to end. A cancelled
// builder ends after the read it is in, which takes well under a second from a healthy store; one stuck
// in a read that ignores its context must not stall the reorg, which declines the fast path instead.
// The slow path it runs costs seconds on a large block, so five seconds more is the most a stuck
// builder adds. A variable so a test can shorten it.
var retiredBuildWait = 5 * time.Second

// forkPrepareWorkers is how many workers a prepare for a fork builds with: a quarter of the cores,
// so intake keeps the rest while a set of up to a billion hashes is built. Go has no priorities, so
// this bounds the width and nothing else.
func forkPrepareWorkers() int {
	return max(1, runtime.GOMAXPROCS(0)/4)
}

// forkSetFits charges a competitor's set on top of the current live sample, which may have
// been taken by a GC before the set was allocated. This can double-count the set after a GC.
// The set and pending bytes must fit within three quarters of the memory limit. The pending
// count is the processor's atomic one. A reorg's reservation is charged too, and a set that fits
// raises e's reservation to setBytes, the most its build holds at once, until endForkReservation; e is
// nil for a check that reserves nothing.
func (stp *SubtreeProcessor) forkSetFits(ctx context.Context, setBytes uint64, parent *forkPrepared, e *forkPrepared) (bool, uint64, error) {
	gcCycle := reorgGCCycles()
	live, limit := reorgMemoryStats()
	if parent != nil {
		live = max(live, parent.gateLive) + parent.txCount*fastPathSetBytesPerHash
	}

	retiredBytes, err := stp.retiredForkBytes(ctx, gcCycle, nil)
	if err != nil {
		return false, live, err
	}
	if limit <= 0 || limit >= 1<<62 {
		return true, live, nil
	}

	stp.preparedMu.Lock()
	defer stp.preparedMu.Unlock()

	if live+retiredBytes+setBytes+stp.reorgReserved+stp.TxCount()*fastPathBytesPerPending > uint64(limit)/4*3 { //nolint:gosec // limit is positive
		return false, live, nil
	}

	if e != nil && setBytes > e.reserved {
		stp.forkReserved += setBytes - e.reserved
		e.reserved = setBytes
	}

	return true, live, nil
}

// endForkReservation ends what e's gate reserved: its build has ended, and its set is in the slot,
// charged as a competitor or a retired set, or gone. A built set that is still in the slot stays
// charged to the reorg gate (see reserveReorgMemory): the last GC sample may predate it, and the
// reorg may have looked at the slot before the set was in it.
func (stp *SubtreeProcessor) endForkReservation(e *forkPrepared) {
	stp.preparedMu.Lock()
	stp.forkReserved -= e.reserved
	if e.charge != nil {
		// a build that failed before it started allocated no set, whatever count it had sized it by
		if e.allocating {
			e.charge.txCount = e.txCount
		}

		e.charge.maskBytes = uint64(len(e.firstMask)) * 8
	}

	if e.err == nil && slices.Contains(stp.preparedFork, e) {
		// the set and its first-winner mask, not the room a competitor reserved for its child's
		e.kept = e.txCount*fastPathSetBytesPerHash + uint64(len(e.firstMask))*8
		e.keptCycle = reorgGCCycles()
	}

	e.reserved = 0
	stp.preparedMu.Unlock()
}

// reserveReorgMemory admits what the reorg is about to allocate on top of the live heap and of what
// the fork builds past their gates have reserved and of the sets they built that no GC has sampled yet, and reserves it until endReorgReservation.
func (stp *SubtreeProcessor) reserveReorgMemory(bytes, retiredSince uint64) bool {
	gcCycle := reorgGCCycles() // read before the live sample, so a GC between them can only overcharge
	live, limit := reorgMemoryStats()
	if limit <= 0 || limit >= 1<<62 {
		return true
	}

	// Known window, as in forkSetFits: a GC and another gate's prune between the sample above and this
	// lock can drop a retirement the sample need not include. It costs a transient overcount of headroom.
	stp.preparedMu.Lock()
	defer stp.preparedMu.Unlock()

	charged := stp.forkReserved

	// a built set still in the slot, until a GC after its build has sampled it; one taken or retired
	// has left the slot: a taken one is the winners' set, a retired one is charged by the gates that
	// read the retired list
	for _, e := range stp.preparedFork {
		if e.kept > 0 && gcCycle <= e.keptCycle {
			charged += e.kept
		}
	}
	// The take already charged older retired sets. Include sets retired between that snapshot
	// and this admission, while holding the same lock as their retirement and reservation release.
	for _, retired := range stp.retiredFork {
		if retired.seq <= retiredSince {
			continue
		}
		// forkReserved charges a build until its reservation ends, and this set's count from then until
		// done closes; its sample cycle is recorded only after done, so a GC during the build does not
		// release the set the build finishes after that GC
		select {
		case <-retired.charge.done:
			if !retired.recorded {
				retired.gcCycle, retired.recorded = reorgGCCycles(), true
			}
		default:
		}
		if !retired.recorded || gcCycle <= retired.gcCycle {
			charged += retired.charge.txCount*fastPathSetBytesPerHash + retired.charge.maskBytes + retired.lostBytes
		}
	}

	if live+bytes+charged > uint64(limit)/4*3 { //nolint:gosec // limit is positive
		return false
	}

	stp.reorgReserved = bytes

	return true
}

// endReorgReservation ends the reorg's reservation: the reorg is over.
func (stp *SubtreeProcessor) endReorgReservation() {
	stp.preparedMu.Lock()
	stp.reorgReserved = 0
	stp.preparedMu.Unlock()
}

// retiredForkBytes waits for discarded builders, then charges their allocations until a later GC.
// The sample cycle is read before the live-heap sample, so a GC between them can only overcharge.
// The wait ends with ctx: a builder that is itself retired, or that waits on another retired
// builder at its own gate, has its context cancelled and must not wait for a done that only it closes.
func (stp *SubtreeProcessor) retiredForkBytes(ctx context.Context, sampleCycle uint64, skip *forkCharge) (uint64, error) {
	for {
		stp.preparedMu.Lock()
		var unfinished *forkCharge
		for _, retired := range stp.retiredFork {
			select {
			case <-retired.charge.done:
			default:
				unfinished = retired.charge
			}
			if unfinished != nil {
				break
			}
		}
		if unfinished != nil {
			stp.preparedMu.Unlock()
			select {
			case <-unfinished.done:
			case <-ctx.Done():
				return 0, ctx.Err()
			}
			continue
		}

		gcCycle := reorgGCCycles()
		kept := stp.retiredFork[:0]
		var bytes uint64
		for _, retired := range stp.retiredFork {
			if !retired.recorded {
				retired.gcCycle = gcCycle
				retired.recorded = true
			}
			if sampleCycle <= retired.gcCycle {
				if retired.charge != skip {
					bytes += retired.charge.txCount*fastPathSetBytesPerHash + retired.charge.maskBytes + retired.lostBytes
				}

				kept = append(kept, retired)
			}
		}
		clear(stp.retiredFork[len(kept):])
		stp.retiredFork = kept
		stp.preparedMu.Unlock()
		return bytes, nil
	}
}

// prepareForkBlock starts building the set of a block that is not a child of the tip: a competitor
// of the tip, which has the tip's parent, or a child of a competitor that is prepared. Anything
// else is ignored. One fork is prepared at a time: a competitor other than the prepared one
// replaces it. A block already in the slot is not started again; one that fails is taken out of the
// slot, so the next hint for it starts over. A hint for a block in the slot with another subtree
// list is bound to its header first, off the hint's path, and replaces the prepared one only if it
// binds: the header, not the order of the hints, says which list is the block's.
func (stp *SubtreeProcessor) prepareForkBlock(block *model.Block) {
	stp.startForkBlock(block, false, 0)
}

// forkHint is a hint whose subtree list waits to be bound, with the slot's generation when it was heard.
type forkHint struct {
	block *model.Block
	gen   uint64
}

// startForkBlock is prepareForkBlock; bound is true when the block's list is known to be the one its
// header commits to. A bound hint is dropped when a competitor started in the slot after it was heard,
// at generation gen: the newer hint wins.
func (stp *SubtreeProcessor) startForkBlock(block *model.Block, bound bool, gen uint64) {
	tip := stp.currentBlockHeader.Load()
	if tip == nil {
		return
	}

	hash, tipHash := *block.Hash(), *tip.Hash()
	if hash == tipHash {
		return
	}

	subtrees := make([]chainhash.Hash, len(block.Subtrees))
	for i, subtree := range block.Subtrees {
		subtrees[i] = *subtree
	}

	stp.preparedMu.Lock()

	// a tip that moved while this hint waited for the slot makes it the older hint: a set prepared
	// against the new tip stays
	if now := stp.currentBlockHeader.Load(); now == nil || *now.Hash() != tipHash {
		stp.preparedMu.Unlock()
		return
	}

	stp.dropStaleForkLocked(tipHash)

	if bound && gen != stp.forkGen {
		stp.preparedMu.Unlock()
		return
	}

	if stp.replaceForkWithOtherListLocked(hash, subtrees, bound) {
		// one bind runs for a hash at a time, and the last list heard is the next to be bound: a flood
		// of hints for one hash costs neither goroutines nor store reads
		if stp.forkBinding == nil {
			stp.forkBinding = make(map[chainhash.Hash]*forkHint)
		}

		_, running := stp.forkBinding[hash]
		stp.forkBinding[hash] = &forkHint{block: block, gen: stp.forkGen}
		stp.preparedMu.Unlock()

		if !running {
			go stp.bindThenPrepareFork(hash)
		}

		return
	}

	var parent *forkPrepared

	if !block.Header.HashPrevBlock.IsEqual(tip.HashPrevBlock) {
		for _, e := range stp.preparedFork {
			if len(e.blocks) == 1 && e.blocks[0].IsEqual(block.Header.HashPrevBlock) {
				parent = e
			}
		}

		// A child hint that arrives before its competitor's is dropped, not kept for a retry: that
		// child's reorg builds its set on the slow path. Only an optimisation is lost.
		if parent == nil {
			stp.preparedMu.Unlock()
			return
		}
	}

	e := &forkPrepared{tip: tipHash, done: make(chan struct{})}
	e.charge = &forkCharge{done: e.done}

	if parent != nil {
		e.blocks = append(append(e.blocks, parent.blocks...), hash)
		e.subtrees = append(append(e.subtrees, parent.subtrees...), subtrees)
	} else {
		e.blocks = []chainhash.Hash{hash}
		e.subtrees = [][]chainhash.Hash{subtrees}
	}

	for _, existing := range stp.preparedFork {
		if slices.Equal(existing.blocks, e.blocks) {
			stp.preparedMu.Unlock()
			return
		}
	}

	for _, existing := range stp.preparedFork {
		// the competitor again, or a second child of it: the one prepared is kept, and the slot never
		// holds more than the competitor and one child
		if parent == nil && existing.blocks[0] == hash || parent != nil && len(existing.blocks) == 2 {
			stp.preparedMu.Unlock()
			return
		}
	}

	if parent == nil {
		// another competitor: its fork replaces the one prepared
		replaced := stp.preparedFork
		stp.preparedFork = nil
		stp.retireForkLocked(replaced...)

		for _, existing := range replaced {
			existing.cancel()
		}

		stp.forkGen++
		stp.endForkBindsLocked()
	}

	var ctx context.Context

	ctx, e.cancel = context.WithCancel(context.Background())

	// the lost block's probe is the competitor's, and its child holds it too
	if parent == nil {
		e.lost = newForkLostDelta()
	} else if e.lost = parent.lost; e.lost != nil {
		e.lost.refs.Add(1)
	}

	if e.lost != nil {
		e.cancel = e.lost.holdBy(e.cancel)
	}

	stp.preparedFork = append(stp.preparedFork, e)
	stp.preparedMu.Unlock()

	go stp.runForkPrepare(ctx, e, parent, block)
}

// replaceForkWithOtherListLocked handles a hint for a block that the slot holds, as a block or as the
// competitor of a child, with another subtree list. It reports true when the hint must be bound before
// it can replace those entries: they are kept meanwhile. Once bound, they are let go and the hint
// goes on. Entries that are built are already bound, so a hint for another list leaves them be.
// preparedMu is held.
func (stp *SubtreeProcessor) replaceForkWithOtherListLocked(hash chainhash.Hash, subtrees []chainhash.Hash, bound bool) bool {
	var other []*forkPrepared

	for _, e := range stp.preparedFork {
		for i, h := range e.blocks {
			if h == hash && !slices.Equal(e.subtrees[i], subtrees) {
				other = append(other, e)
				break
			}
		}
	}

	if len(other) == 0 {
		return false
	}

	if !bound {
		for _, e := range other {
			select {
			case <-e.done:
				if e.err == nil {
					return false
				}
			default:
			}
		}

		return true
	}

	kept := stp.preparedFork[:0]

	for _, e := range stp.preparedFork {
		if !slices.Contains(other, e) {
			kept = append(kept, e)
		}
	}

	clear(stp.preparedFork[len(kept):])
	stp.preparedFork = kept

	// built or still building, their sets stay allocated until a GC after their builds end
	stp.retireForkLocked(other...)

	for _, e := range other {
		e.cancel()
	}

	return false
}

// bindThenPrepareFork binds the candidates for hash, one after another, and prepares each that binds:
// a list other than the one prepared for the block is used once it is bound to the header.
func (stp *SubtreeProcessor) bindThenPrepareFork(hash chainhash.Hash) {
	for {
		stp.preparedMu.Lock()

		hint := stp.forkBinding[hash]
		if hint == nil {
			delete(stp.forkBinding, hash)
			stp.preparedMu.Unlock()

			return
		}

		stp.forkBinding[hash] = nil

		if stp.forkBindCtx == nil {
			stp.forkBindCtx, stp.forkBindCancel = context.WithCancel(context.Background())
		}

		ctx := stp.forkBindCtx
		stp.preparedMu.Unlock()

		if _, _, err := stp.bindPreparedBlock(ctx, hint.block, true); err != nil {
			if ctx.Err() == nil {
				stp.logger.Warnf("[PrepareBlock][%s] not preparing the block for a fork reorg: %v", hint.block.String(), err)
			}

			continue
		}

		stp.startForkBlock(hint.block, true, hint.gen)
	}
}

// endForkBindsLocked ends the binds running for the slot: their hints are stale, and a bind's result
// would be dropped. A hint queued behind a running bind is stale too: it ends with the bind, as a
// worker that took it would start a competitor in the slot. preparedMu is held.
func (stp *SubtreeProcessor) endForkBindsLocked() {
	for hash := range stp.forkBinding {
		stp.forkBinding[hash] = nil
	}

	if stp.forkBindCancel != nil {
		stp.forkBindCancel()
		stp.forkBindCtx, stp.forkBindCancel = nil, nil
	}
}

// runForkPrepare binds the block, checks the memory gate and builds the set of e, over the blocks of
// the competitor too when parent is set. A failure takes e out of the slot.
func (stp *SubtreeProcessor) runForkPrepare(ctx context.Context, e *forkPrepared, parent *forkPrepared, block *model.Block) {
	defer func() {
		stp.endForkReservation(e)
		close(e.done)
	}()

	// not read after the build: a competitor's entry held here would keep its set alive
	competitor := parent == nil

	e.err = stp.buildForkSet(ctx, e, parent, block)
	if e.err != nil {
		stp.logger.Warnf("[PrepareBlock][%s] not preparing the block for a fork reorg: %v", block.String(), e.err)
		stp.removeFork(e)
	} else if competitor {
		go stp.runForkLostDelta(e)
	}
}

// checkMiddleLengths refuses a block with a subtree between the first and the last that is not as long as
// the first, which the set's size assumes.
func (stp *SubtreeProcessor) checkMiddleLengths(ctx context.Context, block *model.Block, firstLength int) error {
	for i := 1; i < len(block.Subtrees)-1; i++ {
		length, err := stp.readSubtreeLength(ctx, block.Subtrees[i])
		if err != nil {
			return err
		}

		if length != uint64(firstLength) { //nolint:gosec // a length
			return errors.NewProcessingError("middle subtree %d has length %d, expected %d", i, length, firstLength)
		}
	}

	return nil
}

func (stp *SubtreeProcessor) buildForkSet(ctx context.Context, e *forkPrepared, parent *forkPrepared, block *model.Block) error {
	if parent != nil {
		select {
		case <-parent.done:
		case <-ctx.Done():
			return ctx.Err()
		}

		if parent.err != nil {
			return errors.NewProcessingError("the competitor of the block is not prepared", parent.err)
		}

		e.txCount = parent.txCount
	}

	count, firstLength, err := stp.bindPreparedBlock(ctx, block, true)
	if err != nil {
		return err
	}
	if err = stp.checkMiddleLengths(ctx, block, firstLength); err != nil {
		return err
	}

	e.txCount += count

	if stp.forkStale(e) {
		return errors.NewProcessingError("tip moved since the block was prepared")
	}

	// The set over both blocks is built from the store, not from the competitor's set, which is let
	// go before the build. The gate counts that set even when the last GC predates it. The reorg of
	// the competitor alone is then not prepared, which a reorg onto its child makes unlikely to matter.
	setBytes := 2 * e.txCount * fastPathSetBytesPerHash // this set and the room for its child's

	if parent != nil {
		setBytes = e.txCount * fastPathSetBytesPerHash

		// a probe still running holds its gate's bound, which no gate has reserved. One that has not
		// stored its bound yet is marked seen, under the lock it stores it with, and refuses at its gate.
		if e.lost != nil && !e.lost.ready() {
			stp.preparedMu.Lock()
			bound := e.lost.gateBytes.Load()
			if bound == 0 {
				e.lost.seen = true
			}
			stp.preparedMu.Unlock()

			setBytes += bound
		}
	}

	fits, live, err := stp.forkSetFits(ctx, setBytes, parent, e)
	if err != nil {
		return err
	}
	if !fits {
		return errors.NewProcessingError("not enough memory to prepare the block")
	}
	e.gateLive = live

	// The competitor's set is kept through this build only to mark its hashes in this one's, for the
	// lost block's delta, and only if that delta is ready and the room is there. The delta and the mask
	// are charged too: they are kept through the build, and a delta made since the last GC is not in
	// the live figure.
	keepFirst := false
	if parent != nil && e.lost.ready() {
		kept := uint64(cap(e.lost.delta.D1))*forkLostNodeBytes + uint64(cap(e.lost.delta.D2))*chainhash.HashSize + (e.txCount+63)/64*8
		fits, _, err := stp.forkSetFits(ctx, e.txCount*fastPathSetBytesPerHash+kept, parent, e)
		if err != nil {
			return err
		}

		keepFirst = fits
	}

	if parent != nil && !keepFirst {
		// a probe still running is not waited for: it would compete with this build. The slot reads
		// e.lost to charge the probe with its last holder, the competitor removed below.
		e.lost.cancel()
		stp.preparedMu.Lock()
		e.lost = nil
		stp.preparedMu.Unlock()
	}

	// the competitor's set is let go with its entry unless it is kept here
	var first *SortedHashSet
	if keepFirst {
		first = parent.txMap
	}

	if parent != nil {
		stp.removeFork(parent)
	}

	if err := stp.buildForkTxMap(ctx, e); err != nil || !keepFirst {
		return err
	}

	stp.markFirstWinner(ctx, e, first)

	return ctx.Err()
}

// markFirstWinner keeps in e the mask of first's hashes in e's set. A hash of first that e's set lacks
// cannot happen, as both are built from the same blocks: it is logged, and the reorg reads the lost
// block again, without a mask.
func (stp *SubtreeProcessor) markFirstWinner(ctx context.Context, e *forkPrepared, first *SortedHashSet) {
	mask, ok := markFirstSet(ctx, first, e.txMap, forkPrepareWorkers())
	if !ok && ctx.Err() == nil {
		stp.logger.Warnf("[PrepareBlock][%s] the set over the competitor and its child lacks a hash of the competitor's set: keeping no first-winner mask", e.blocks[len(e.blocks)-1].String())
	}

	e.firstMask = mask
}

// buildForkTxMap builds the set of every subtree of e's blocks, bounded to a quarter of the cores,
// with the subtrees that are still to be checked verified.
func (stp *SubtreeProcessor) buildForkTxMap(ctx context.Context, e *forkPrepared) (err error) {
	e.allocating = true

	subtrees := make(map[chainhash.Hash]int)

	for _, list := range e.subtrees {
		for _, st := range list {
			// a subtree two blocks share holds the same hashes, and the set is a set
			if _, ok := subtrees[st]; !ok {
				subtrees[st] = len(subtrees)
			}
		}
	}

	stp.logger.Infof("[PrepareBlock][%s] building the transaction map of %d subtrees for a fork reorg", e.blocks[len(e.blocks)-1].String(), len(subtrees))

	e.txMap, e.conflicting, err = stp.createTransactionMap(ctx, subtrees, len(subtrees), e.txCount,
		txMapBuild{workers: forkPrepareWorkers(), verifyToCheck: true})
	if err != nil {
		return err
	}

	if stp.forkStale(e) {
		e.txMap, e.conflicting = nil, nil

		return errors.NewProcessingError("tip moved while the block was prepared")
	}

	return nil
}

// forkStale reports whether the tip is not the one e was prepared against.
func (stp *SubtreeProcessor) forkStale(e *forkPrepared) bool {
	tip := stp.currentBlockHeader.Load()

	return tip == nil || !tip.Hash().IsEqual(&e.tip)
}

// dropStaleForkLocked lets go of every set prepared against another tip. preparedMu is held.
func (stp *SubtreeProcessor) dropStaleForkLocked(tip chainhash.Hash) {
	var stale []*forkPrepared

	kept := stp.preparedFork[:0]

	for _, e := range stp.preparedFork {
		if e.tip == tip {
			kept = append(kept, e)
			continue
		}

		stale = append(stale, e)
	}

	clear(stp.preparedFork[len(kept):])
	stp.preparedFork = kept

	stp.retireForkLocked(stale...)

	for _, e := range stale {
		e.cancel()
	}
}

// retireForkLocked charges entries that left the slot until a GC after their builds end. The probe of
// the lost block is charged with the last entry that held it: its result when it finished, its gate's
// bound when it is still running. Entries leave the slot before they are retired here. Each gets a
// sequence number, so an admission can charge what was retired after a take. preparedMu is held.
func (stp *SubtreeProcessor) retireForkLocked(entries ...*forkPrepared) {
	for _, e := range entries {
		stp.retiredForkSeq++
		stp.retiredFork = append(stp.retiredFork, &retiredForkSet{charge: e.charge, seq: stp.retiredForkSeq, lostBytes: stp.releasedLostBytesLocked(e)})
	}
}

// releasedLostBytesLocked is what e's probe costs if e is the last entry to hold it, or 0. preparedMu
// is held.
func (stp *SubtreeProcessor) releasedLostBytesLocked(e *forkPrepared) uint64 {
	l := e.lost
	if l == nil || l.charged {
		return 0
	}

	for _, other := range stp.preparedFork {
		if other.lost == l {
			return 0
		}
	}

	l.charged = true

	if !l.ready() {
		// cancelled now: past its gate it can hold up to the bound until a GC, before it it stops there
		return l.gateBytes.Load()
	}

	return uint64(cap(l.delta.D1))*forkLostNodeBytes + uint64(cap(l.delta.D2))*chainhash.HashSize
}

func (stp *SubtreeProcessor) removeFork(e *forkPrepared) {
	stp.preparedMu.Lock()
	defer stp.preparedMu.Unlock()

	for i, existing := range stp.preparedFork {
		if existing == e {
			stp.preparedFork = append(stp.preparedFork[:i:i], stp.preparedFork[i+1:]...)
			stp.retireForkLocked(e)
			break
		}
	}

	e.cancel()
}

// releaseForkPrepared lets go of every set prepared for a fork, built or not.
func (stp *SubtreeProcessor) releaseForkPrepared() {
	stp.preparedMu.Lock()
	entries := stp.preparedFork
	stp.preparedFork = nil
	stp.retireForkLocked(entries...)
	stp.endForkBindsLocked()
	stp.preparedMu.Unlock()

	for _, e := range entries {
		e.cancel()
	}
}

// takePreparedForkSet returns the set prepared for exactly these blocks, in this order, with these
// subtree lists, if it is built and the tip is still the one it was prepared against. A set that
// is still being built is not used: it runs on a quarter of the cores and the reorg's own build
// runs on all of them, so its build is cancelled, and ended, instead. The wait for that end is bounded
// by retiredBuildWait. A cancel stops only the work that checks the context: a subtree already opened is still
// read, checked and inserted, depending on the store, and the set can still be frozen. Every
// prepared set is let go, taken or not, and a set for other blocks is ended the same way, so the
// reorg can also wait on the build of a set it does not need. The fourth return value
// bounds a discarded set's allocation, which can remain in the heap until GC after cancellation.
// The fifth return value identifies the retirements admission must charge after this take.
func (stp *SubtreeProcessor) takePreparedForkSet(blocks []*model.Block) (*SortedHashSet, []chainhash.Hash, bool, uint64, uint64) {
	taken, discarded, retiredSnapshot, _ := stp.takePreparedFork(blocks)
	if taken == nil {
		return nil, nil, false, discarded, retiredSnapshot
	}

	return taken.txMap, taken.conflicting, true, discarded, retiredSnapshot
}

// takePreparedFork is takePreparedForkSet that returns the entry, nil when there is none to use. The wait
// for the retired builders ends after retiredBuildWait: the error is then set, nothing is returned for
// use, and the retired sets stay charged.
func (stp *SubtreeProcessor) takePreparedFork(blocks []*model.Block) (*forkPrepared, uint64, uint64, error) {
	gcCycle := reorgGCCycles()

	// Every entry leaves the slot for the retired list under one lock, so the gate of a fork hint that
	// arrives meanwhile charges them all and waits for their builds.
	stp.preparedMu.Lock()
	entries := stp.preparedFork
	stp.preparedFork = nil

	var taken *forkPrepared

	for _, e := range entries {
		if e.matches(blocks) {
			taken = e
			break
		}
	}

	// the taken entry first: a probe it shares is charged with it, which the take leaves out below as
	// the reorg charges it itself
	if taken != nil {
		stp.retireForkLocked(taken)
	}

	for _, e := range entries {
		if e != taken {
			stp.retireForkLocked(e)
		}
	}
	stp.endForkBindsLocked()
	retiredSnapshot := stp.retiredForkSeq
	stp.preparedMu.Unlock()

	usable := false

	for _, e := range entries {
		if e != taken {
			// cancelled, its build ended, and its set charged: it can stay allocated until a GC
			e.cancel()
			continue
		}

		select {
		case <-e.done:
			usable = e.err == nil && !stp.forkStale(e)
		default:
			// Still being built: the reorg builds its own on all cores. The build is cancelled and
			// waited for, for as long as the work the cancel does not stop takes (see above). Its
			// partial set may remain allocated until GC, so the reorg gate charges the full set as a bound.
		}

		if usable {
			defer e.cancel()
		} else {
			e.cancel()
		}
	}

	// the set the reorg uses is charged by the reorg as the winners' set, not as a discarded one; it is
	// retired all the same, for the gates after the reorg
	var skip *forkCharge
	if usable {
		skip = taken.charge
	}

	// every retired builder is cancelled, so its own gate wait ends; one stuck in a read is not waited for
	retiredBytes, err := stp.retiredForkBytesWithin(gcCycle, skip)
	if err != nil {
		return nil, 0, retiredSnapshot, err
	}

	if !usable {
		return nil, retiredBytes, retiredSnapshot, nil
	}

	return taken, retiredBytes, retiredSnapshot, nil
}

// retiredForkBytesWithin is retiredForkBytes that gives up after retiredBuildWait.
func (stp *SubtreeProcessor) retiredForkBytesWithin(sampleCycle uint64, skip *forkCharge) (uint64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), retiredBuildWait)
	defer cancel()

	return stp.retiredForkBytes(ctx, sampleCycle, skip)
}

// matches reports whether e was prepared for exactly these blocks and subtree lists.
func (e *forkPrepared) matches(blocks []*model.Block) bool {
	if len(blocks) != len(e.blocks) {
		return false
	}

	for i, block := range blocks {
		if !e.blocks[i].IsEqual(block.Hash()) || !sameSubtrees(e.subtrees[i], block.Subtrees) {
			return false
		}
	}

	return true
}
