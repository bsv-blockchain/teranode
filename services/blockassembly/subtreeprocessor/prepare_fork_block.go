package subtreeprocessor

import (
	"context"
	"runtime"
	"slices"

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
	charge      *forkCharge
	reserved    uint64 // what its gate reserved, until its build ends; guarded by preparedMu
	// kept is what the reorg gate still charges for the built set while it is in the slot, until a GC
	// after cycle keptCycle has sampled it; guarded by preparedMu
	kept      uint64
	keptCycle uint64
}

// forkCharge is what the memory gate needs of a discarded set. It is kept apart from the entry, so a
// retired set can be collected once its build ends while its charge stays.
type forkCharge struct {
	done    chan struct{}
	txCount uint64 // set before done is closed
}

// retiredForkSet keeps a discarded set charged until a GC after its build has ended.
type retiredForkSet struct {
	charge   *forkCharge
	seq      uint64
	gcCycle  uint64
	recorded bool
}

// forkPrepareWorkers is how many workers a prepare for a fork builds with: a quarter of the cores,
// so intake keeps the rest while a set of up to a billion hashes is built. Go has no priorities, so
// this bounds the width and nothing else.
func forkPrepareWorkers() int {
	return max(1, runtime.GOMAXPROCS(0)/4)
}

// forkSetFits charges a competitor's set on top of the current live sample, which may have
// been taken by a GC before the set was allocated. This can double-count the set after a GC.
// The set and pending bytes must fit within three quarters of the memory limit. The pending
// count is the processor's atomic one. A reorg's reservation is charged too, and a set that fits is
// reserved for e until endForkReservation; e is nil for a check that reserves nothing.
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

	if e != nil {
		e.reserved += setBytes
		stp.forkReserved += setBytes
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
		e.charge.txCount = e.txCount
	}

	if e.err == nil && slices.Contains(stp.preparedFork, e) {
		// the set itself, not the room a competitor reserved for its child's
		e.kept, e.keptCycle = e.txCount*fastPathSetBytesPerHash, reorgGCCycles()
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
			charged += retired.charge.txCount * fastPathSetBytesPerHash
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
					bytes += retired.charge.txCount * fastPathSetBytesPerHash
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

// retireForkLocked publishes a discarded set and its sequence under preparedMu.
func (stp *SubtreeProcessor) retireForkLocked(e *forkPrepared) {
	stp.retiredForkSeq++
	stp.retiredFork = append(stp.retiredFork, &retiredForkSet{charge: e.charge, seq: stp.retiredForkSeq})
}

// prepareForkBlock starts building the set of a block that is not a child of the tip: a competitor
// of the tip, which has the tip's parent, or a child of a competitor that is prepared. Anything
// else is ignored. One fork is prepared at a time: a competitor other than the prepared one
// replaces it. A block already in the slot is not started again; one that fails is taken out of the
// slot, so the next hint for it starts over.
func (stp *SubtreeProcessor) prepareForkBlock(block *model.Block) {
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
		for _, existing := range stp.preparedFork {
			existing.cancel()
			stp.retireForkLocked(existing)
		}

		stp.preparedFork = nil
	}

	var ctx context.Context

	ctx, e.cancel = context.WithCancel(context.Background())
	stp.preparedFork = append(stp.preparedFork, e)
	stp.preparedMu.Unlock()

	go stp.runForkPrepare(ctx, e, parent, block)
}

// runForkPrepare binds the block, checks the memory gate and builds the set of e, over the blocks of
// the competitor too when parent is set. A failure takes e out of the slot.
func (stp *SubtreeProcessor) runForkPrepare(ctx context.Context, e *forkPrepared, parent *forkPrepared, block *model.Block) {
	defer func() {
		stp.endForkReservation(e)
		close(e.done)
	}()

	e.err = stp.buildForkSet(ctx, e, parent, block)
	if e.err != nil {
		stp.logger.Warnf("[PrepareBlock][%s] not preparing the block for a fork reorg: %v", block.String(), e.err)
		stp.removeFork(e)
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
	}

	fits, live, err := stp.forkSetFits(ctx, setBytes, parent, e)
	if err != nil {
		return err
	}
	if !fits {
		return errors.NewProcessingError("not enough memory to prepare the block")
	}
	e.gateLive = live

	if parent != nil {
		stp.removeFork(parent)
	}

	return stp.buildForkTxMap(ctx, e)
}

// buildForkTxMap builds the set of every subtree of e's blocks, bounded to a quarter of the cores,
// with the subtrees that are still to be checked verified.
func (stp *SubtreeProcessor) buildForkTxMap(ctx context.Context, e *forkPrepared) (err error) {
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
	kept := stp.preparedFork[:0]

	for _, e := range stp.preparedFork {
		if e.tip == tip {
			kept = append(kept, e)
			continue
		}

		e.cancel()
		stp.retireForkLocked(e)
	}

	clear(stp.preparedFork[len(kept):])
	stp.preparedFork = kept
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
	for _, e := range entries {
		stp.retireForkLocked(e)
	}
	stp.preparedMu.Unlock()

	for _, e := range entries {
		e.cancel()
	}
}

// takePreparedForkSet returns the set prepared for exactly these blocks, in this order, with these
// subtree lists, if it is built and the tip is still the one it was prepared against. A set that
// is still being built is not used: it runs on a quarter of the cores and the reorg's own build
// runs on all of them, so its build is cancelled, and ended, instead. The wait for that end has no
// limit. A cancel stops only the work that checks the context: a subtree already opened is still
// read, checked and inserted, depending on the store, and the set can still be frozen. Every
// prepared set is let go, taken or not, and a set for other blocks is ended the same way, so the
// reorg can also wait on the build of a set it does not need. The fourth return value
// bounds a discarded set's allocation, which can remain in the heap until GC after cancellation.
// The fifth identifies retirements that admission must charge after this take.
func (stp *SubtreeProcessor) takePreparedForkSet(blocks []*model.Block) (*SortedHashSet, []chainhash.Hash, bool, uint64, uint64) {
	gcCycle := reorgGCCycles()

	// Every entry leaves the slot for the retired list under one lock, so the gate of a fork hint that
	// arrives meanwhile charges them all and waits for their builds.
	stp.preparedMu.Lock()
	entries := stp.preparedFork
	stp.preparedFork = nil

	var taken *forkPrepared

	for _, e := range entries {
		if taken == nil && e.matches(blocks) {
			taken = e
		}

		stp.retireForkLocked(e)
	}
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

	// the processor waits with no limit: every retired builder is cancelled, so its own gate wait ends
	retiredBytes, _ := stp.retiredForkBytes(context.Background(), gcCycle, skip)

	if !usable {
		return nil, nil, false, retiredBytes, retiredSnapshot
	}

	return taken.txMap, taken.conflicting, true, retiredBytes, retiredSnapshot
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
