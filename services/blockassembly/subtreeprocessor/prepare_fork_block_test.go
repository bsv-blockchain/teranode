package subtreeprocessor

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"weak"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// forkFixture is the prepare fixture with the fast path on and a tip, B, that the fixture's block
// competes with: both are children of genesis.
type forkFixture struct {
	*prepareFixture
	tip      *model.BlockHeader
	children int
}

func newForkFixture(t *testing.T) *forkFixture {
	t.Helper()

	f := &forkFixture{prepareFixture: newPrepareFixture(t)}
	f.stp.settings.BlockAssembly.ReorgFastPath = true

	f.tip = &model.BlockHeader{
		Version:        1,
		HashPrevBlock:  model.GenesisBlockHeader.Hash(),
		HashMerkleRoot: &chainhash.Hash{9},
		Bits:           model.GenesisBlockHeader.Bits,
		Nonce:          99,
	}
	f.stp.currentBlockHeader.Store(f.tip)
	f.serveTip(nil)

	return f
}

// serveTip makes the blockchain client answer a read of the tip with block, or with an error when it
// is nil: the tip has no block behind it, so no probe of the lost block is made.
func (f *forkFixture) serveTip(block *model.Block) {
	client := &blockchain.Mock{}

	if block == nil {
		client.On("GetBlock", mock.Anything, mock.Anything).Return(nil, errors.NewProcessingError("no block for the tip"))
	} else {
		client.On("GetBlock", mock.Anything, mock.Anything).Return(block, nil)
	}

	f.stp.blockchainClient = client
}

// child is a block on top of parent whose two subtrees are stored and bound to its header.
func (f *forkFixture) child(t *testing.T, parent *chainhash.Hash) *model.Block {
	t.Helper()

	f.children++

	var subtrees []*subtreepkg.Subtree

	for s := 0; s < 2; s++ {
		st, err := subtreepkg.NewTreeByLeafCount(4)
		require.NoError(t, err)

		for i := 0; i < 4; i++ {
			if s == 0 && i == 0 {
				require.NoError(t, st.AddCoinbaseNode())
				continue
			}

			require.NoError(t, st.AddNode(chainhash.HashH([]byte(fmt.Sprintf("fork-child-%d-%d-%d", f.children, s, i))), 1, 1))
		}

		b, err := st.Serialize()
		require.NoError(t, err)
		require.NoError(t, f.store.Set(context.Background(), st.RootHash().CloneBytes(), fileformat.FileTypeSubtree, b))

		subtrees = append(subtrees, st)
	}

	root0, err := subtrees[0].RootHashWithReplaceRootNode(f.block.CoinbaseTx.TxIDChainHash(), 0, uint64(f.block.CoinbaseTx.Size()))
	require.NoError(t, err)

	merkleRoot := chainhash.DoubleHashH(append(root0.CloneBytes(), subtrees[1].RootHash().CloneBytes()...))

	block, err := model.NewBlock(&model.BlockHeader{
		Version:        1,
		HashPrevBlock:  parent,
		HashMerkleRoot: &merkleRoot,
		Bits:           model.GenesisBlockHeader.Bits,
	}, f.block.CoinbaseTx, []*chainhash.Hash{subtrees[0].RootHash(), subtrees[1].RootHash()}, 8, 1000, 2, 0)
	require.NoError(t, err)

	return block
}

// takenSet is takePreparedFork as the set, its conflicts, whether one was usable, the discarded bound
// and the retirement snapshot. It does not fail the test on the wait's timeout: it is called from
// goroutines that outlive their test, which a test of the timeout reads from takePreparedFork itself.
func takenSet(stp *SubtreeProcessor, blocks []*model.Block) (*SortedHashSet, []chainhash.Hash, bool, uint64, uint64) {
	taken, discarded, snapshot, _ := stp.takePreparedFork(blocks)
	if taken == nil {
		return nil, nil, false, discarded, snapshot
	}

	return taken.txMap, taken.conflicting, true, discarded, snapshot
}

func forkEntries(stp *SubtreeProcessor) []*forkPrepared {
	stp.preparedMu.Lock()
	defer stp.preparedMu.Unlock()

	return append([]*forkPrepared(nil), stp.preparedFork...)
}

// waitForkDone waits until the slot holds n entries and each is built or has failed.
func waitForkDone(t *testing.T, stp *SubtreeProcessor, n int) []*forkPrepared {
	t.Helper()

	require.Eventually(t, func() bool {
		entries := forkEntries(stp)
		if len(entries) != n {
			return false
		}

		for _, e := range entries {
			select {
			case <-e.done:
			default:
				return false
			}
		}

		return true
	}, 10*time.Second, 5*time.Millisecond)

	return forkEntries(stp)
}

// A competitor of the tip is prepared, and so is its child: the child's set holds both blocks, so a
// reorg onto the two reads neither again, and the competitor's own set is let go.
func TestPrepareForkBlock_PreparesCompetitorAndItsChild(t *testing.T) {
	f := newForkFixture(t)
	f2 := f.child(t, f.block.Hash())

	f.stp.PrepareBlock(f.block)

	entries := waitForkDone(t, f.stp, 1)
	require.NoError(t, entries[0].err)
	require.Equal(t, 8, entries[0].txMap.Length())
	require.Equal(t, []chainhash.Hash{*f.block.Hash()}, entries[0].blocks)

	f.stp.PrepareBlock(f2)

	require.Eventually(t, func() bool {
		e := forkEntries(f.stp)
		return len(e) == 1 && len(e[0].blocks) == 2
	}, 10*time.Second, 5*time.Millisecond)

	entries = waitForkDone(t, f.stp, 1)
	require.NoError(t, entries[0].err)
	require.Equal(t, []chainhash.Hash{*f.block.Hash(), *f2.Hash()}, entries[0].blocks)
	require.Equal(t, 15, entries[0].txMap.Length(), "both blocks' hashes, the coinbase placeholder once")

	for _, st := range f.subtrees {
		for _, n := range st.Nodes {
			require.True(t, entries[0].txMap.Exists(n.Hash))
		}
	}
}

// Nothing is prepared for a fork unless the fast path is on, and only a competitor of the tip or a
// child of one is: not the tip itself, not a block somewhere else.
func TestPrepareForkBlock_OnlyCompetitorsOfTheTip(t *testing.T) {
	f := newForkFixture(t)
	f2 := f.child(t, f.block.Hash())

	f.stp.settings.BlockAssembly.ReorgFastPath = false
	f.stp.PrepareBlock(f.block)
	require.Empty(t, forkEntries(f.stp), "the fast path is off")

	f.stp.settings.BlockAssembly.ReorgFastPath = true

	f.stp.PrepareBlock(f2)
	require.Empty(t, forkEntries(f.stp), "a child of a block that is not prepared")

	// a block with the tip's own header is the tip, not a competitor
	tipBlock, err := model.NewBlock(f.tip, f.block.CoinbaseTx, f.block.Subtrees, 8, 1000, 1, 0)
	require.NoError(t, err)
	f.stp.PrepareBlock(tipBlock)
	require.Empty(t, forkEntries(f.stp))

	// a block on top of the tip is the tip's child, not a fork
	f.stp.currentBlockHeader.Store(f.block.Header)
	f.stp.PrepareBlock(f2)
	require.Empty(t, forkEntries(f.stp))
}

// The slot gives its set only for the same blocks, in order, with the same subtree lists.
func TestPrepareForkBlock_TakenByHashAndSubtreeList(t *testing.T) {
	f := newForkFixture(t)
	f2 := f.child(t, f.block.Hash())

	f.stp.PrepareBlock(f.block)
	waitForkDone(t, f.stp, 1)
	f.stp.PrepareBlock(f2)
	require.Eventually(t, func() bool { e := forkEntries(f.stp); return len(e) == 1 && len(e[0].blocks) == 2 }, 10*time.Second, 5*time.Millisecond)
	waitForkDone(t, f.stp, 1)

	otherList := f.withSubtrees(t, f.subtrees[0].RootHash(), f.spare.RootHash())

	for name, blocks := range map[string][]*model.Block{
		"only the first":     {f.block},
		"another list":       {otherList, f2},
		"wrong order":        {f2, f.block},
		"another block":      {f.block, f.child(t, f.block.Hash())},
		"one block too many": {f.block, f2, f2},
	} {
		// every attempt takes the slot, so a fresh one each time
		if len(forkEntries(f.stp)) == 0 {
			f.stp.PrepareBlock(f.block)
			waitForkDone(t, f.stp, 1)
			f.stp.PrepareBlock(f2)
			require.Eventually(t, func() bool { e := forkEntries(f.stp); return len(e) == 1 && len(e[0].blocks) == 2 }, 10*time.Second, 5*time.Millisecond)
			waitForkDone(t, f.stp, 1)
		}

		set, _, ok, _, _ := takenSet(f.stp, blocks)
		require.False(t, ok, name)
		require.Nil(t, set, name)
		require.Empty(t, forkEntries(f.stp), "%s: the slot is let go either way", name)
	}

	f.stp.PrepareBlock(f.block)
	waitForkDone(t, f.stp, 1)
	f.stp.PrepareBlock(f2)
	require.Eventually(t, func() bool { e := forkEntries(f.stp); return len(e) == 1 && len(e[0].blocks) == 2 }, 10*time.Second, 5*time.Millisecond)
	waitForkDone(t, f.stp, 1)

	set, conflicting, ok, _, _ := takenSet(f.stp, []*model.Block{f.block, f2})
	require.True(t, ok)
	require.Equal(t, 15, set.Length())
	require.Empty(t, conflicting)
	require.Empty(t, forkEntries(f.stp))

	// gates that run while the take waits can prune the taken set's retired record: the bytes the take
	// reports leave that set out either way, and never wrap below zero
	oldCycles := reorgGCCycles

	var gcCycle atomic.Uint64
	gcCycle.Store(oldCycles() + 1) // past the cycle the sets retired above were recorded at
	reorgGCCycles = gcCycle.Load
	defer func() { reorgGCCycles = oldCycles }()

	// with no gate between, the record of the taken set stays: the take leaves it out of its bytes, as
	// the reorg charges that set itself
	f.stp.PrepareBlock(f.block)
	waitForkDone(t, f.stp, 1)

	_, _, ok, retired, _ := takenSet(f.stp, []*model.Block{f.block})
	require.True(t, ok)
	require.Len(t, f.stp.retiredFork, 1, "the taken set's record is not pruned yet")
	require.Zero(t, retired, "the taken set is not charged as a discarded one")

	f.stp.PrepareBlock(f.block)
	waitForkDone(t, f.stp, 1)

	gates := &forkPrepared{done: make(chan struct{}), cancel: func() {
		_, _ = f.stp.retiredForkBytes(context.Background(), gcCycle.Load(), nil) // records the take's entries
		gcCycle.Add(1)                                                           // a GC completes
		_, _ = f.stp.retiredForkBytes(context.Background(), gcCycle.Load(), nil) // and prunes them
	}}
	gates.charge = &forkCharge{done: gates.done}
	close(gates.done)

	f.stp.preparedMu.Lock()
	f.stp.preparedFork = append(f.stp.preparedFork, gates)
	f.stp.preparedMu.Unlock()

	_, _, ok, retired, _ = takenSet(f.stp, []*model.Block{f.block})
	require.True(t, ok)
	require.Zero(t, retired, "nothing else is retired")
}

// A set that is still being built is not used: a reorg takes the rebuild at full width. Its build
// is canceled and has ended when the reorg goes on, though its allocation may remain until GC.
func TestPrepareForkBlock_UnfinishedSetIsCancelledAndItsBuildEnded(t *testing.T) {
	f := newForkFixture(t)

	f.gated.hold()
	defer f.gated.release()

	f.stp.PrepareBlock(f.block)

	entries := forkEntries(f.stp)
	require.Len(t, entries, 1)

	_, _, ok, _, _ := takenSet(f.stp, []*model.Block{f.block})
	require.False(t, ok)
	require.Empty(t, forkEntries(f.stp))

	select {
	case <-entries[0].done:
	default:
		require.FailNow(t, "the build of the unfinished set was still running when the reorg went on")
	}
}

// A reorg that declines before it reads the prepared sets (here: two blocks to move back) still has
// the build of an unfinished set ended before the slow path allocates.
func TestPrepareForkBlock_UnfinishedSetIsAwaitedAfterAnEarlyDecline(t *testing.T) {
	f := newForkFixture(t)

	allow := make(chan struct{})
	cancelled := make(chan struct{})

	unfinished := &forkPrepared{tip: *f.tip.Hash(), blocks: []chainhash.Hash{*f.block.Hash()}, done: make(chan struct{})}
	unfinished.charge = &forkCharge{done: unfinished.done}
	unfinished.cancel = func() {
		close(cancelled)

		go func() {
			<-allow
			close(unfinished.done)
		}()
	}

	f.stp.preparedMu.Lock()
	f.stp.preparedFork = append(f.stp.preparedFork, unfinished)
	f.stp.preparedMu.Unlock()

	returned := make(chan *reorgFastResult, 1)
	go func() {
		res, err := f.stp.reorgInPlace(context.Background(), []*model.Block{f.block, f.block}, []*model.Block{f.block}, nil)
		if err != nil {
			t.Errorf("reorgInPlace: %v", err)
		}

		returned <- res
	}()

	<-cancelled

	select {
	case <-returned:
		require.FailNow(t, "the reorg declined while the build of the unfinished set was still running")
	case <-time.After(100 * time.Millisecond): // a decline that does not wait returns in microseconds
	}

	close(allow)

	select {
	case res := <-returned:
		require.Nil(t, res, "declined, so the slow path runs")
	case <-time.After(10 * time.Second):
		require.FailNow(t, "the reorg did not return after the build ended")
	}
}

// A set prepared for other blocks than the reorg's is cancelled and charged as well: its allocation
// can outlive the cancel, and an unfinished build has ended when the reorg goes on.
func TestPrepareForkBlock_UnmatchedSetIsChargedAndItsBuildEnded(t *testing.T) {
	f := newForkFixture(t)
	f2 := f.child(t, f.block.Hash())

	f.stp.PrepareBlock(f.block)
	waitForkDone(t, f.stp, 1)

	_, _, ok, bound, _ := takenSet(f.stp, []*model.Block{f.block, f2})
	require.False(t, ok)
	require.Equal(t, uint64(8*fastPathSetBytesPerHash), bound, "the built set that did not match")
	require.Empty(t, forkEntries(f.stp))

	f.gated.hold()
	defer f.gated.release()

	f.stp.PrepareBlock(f.block)

	entries := forkEntries(f.stp)
	require.Len(t, entries, 1)

	took := make(chan bool, 1)
	go func() {
		_, _, ok, _, _ := takenSet(f.stp, []*model.Block{f.block, f2})
		took <- ok
	}()

	select {
	case ok = <-took:
		require.False(t, ok)
	case <-time.After(10 * time.Second):
		require.FailNow(t, "the reorg waits for the unmatched build to end, so it must have been cancelled")
	}

	select {
	case <-entries[0].done:
	default:
		require.FailNow(t, "the build of the unmatched set was still running when the reorg went on")
	}

	// while the reorg waits for a cancelled build to end, the entry is already retired: a fork hint's
	// gate meanwhile charges it and waits for it
	unfinished := &forkPrepared{blocks: []chainhash.Hash{*f2.Hash()}, done: make(chan struct{}), cancel: func() {}}
	unfinished.charge = &forkCharge{done: unfinished.done}

	f.stp.preparedMu.Lock()
	f.stp.preparedFork = append(f.stp.preparedFork, unfinished)
	f.stp.preparedMu.Unlock()

	// an observer that takes the lock sees the entry in the slot or in the retired list, never in
	// neither: the hand-off is one lock hold
	var gap atomic.Bool

	stopObserving := make(chan struct{})
	observed := make(chan struct{})

	go func() {
		defer close(observed)

		for {
			select {
			case <-stopObserving:
				return
			default:
			}

			f.stp.preparedMu.Lock()
			inSlot := slices.Contains(f.stp.preparedFork, unfinished)
			retired := slices.ContainsFunc(f.stp.retiredFork, func(r *retiredForkSet) bool { return r.charge == unfinished.charge })
			f.stp.preparedMu.Unlock()

			if !inSlot && !retired {
				gap.Store(true)
			}
		}
	}()

	taken := make(chan struct{})
	go func() {
		defer close(taken)
		takenSet(f.stp, []*model.Block{f.block})
	}()

	require.Eventually(t, func() bool {
		f.stp.preparedMu.Lock()
		defer f.stp.preparedMu.Unlock()

		return slices.ContainsFunc(f.stp.retiredFork, func(r *retiredForkSet) bool { return r.charge == unfinished.charge })
	}, 5*time.Second, time.Millisecond, "the entry is retired before its build has ended")

	close(stopObserving)
	<-observed
	require.False(t, gap.Load(), "the entry was in neither the slot nor the retired list while its build ran")

	close(unfinished.done)
	<-taken
}

// The length of a middle subtree is read from its header, not from its nodes, which the build reads
// anyway.
func TestPrepareForkBlock_MiddleLengthCheckReadsOnlyTheHeader(t *testing.T) {
	f := newForkFixture(t)
	block := f.withSubtrees(t, f.subtrees[0].RootHash(), f.subtrees[1].RootHash(), f.spare.RootHash())
	key := f.subtrees[1].RootHash().CloneBytes()

	require.NoError(t, f.stp.checkMiddleLengths(context.Background(), block, 4))
	require.LessOrEqual(t, f.gated.bytesRead(key), int64(56), "the file's header: root, fees, size and leaf count")

	require.ErrorContains(t, f.stp.checkMiddleLengths(context.Background(), block, 8), "middle subtree 1 has length 4, expected 8")

	// a file whose header names another root is not the key's subtree, whatever length it claims
	body, err := f.store.Get(context.Background(), key, fileformat.FileTypeSubtree)
	require.NoError(t, err)
	body[0] ^= 0xff
	require.NoError(t, f.store.Del(context.Background(), key, fileformat.FileTypeSubtree))
	require.NoError(t, f.store.Set(context.Background(), key, fileformat.FileTypeSubtree, body))
	require.ErrorContains(t, f.stp.checkMiddleLengths(context.Background(), block, 4), "does not hash to its key")
}

// The sets belong to the tip they were prepared against: when the tip moves they are let go, whether
// the next block is added on top of the tip or a reorg is applied, and one that is asked for after the
// tip moved is not given.
func TestPrepareForkBlock_DroppedWhenTheTipMoves(t *testing.T) {
	f := newForkFixture(t)

	// the tip moves while the block is bound: no set is built
	f.gated.hold()

	reads := f.gated.reads.Load()

	f.stp.PrepareBlock(f.block)
	require.Eventually(t, func() bool { return f.gated.reads.Load() > reads }, 10*time.Second, time.Millisecond)

	f.stp.currentBlockHeader.Store(f.block.Header)
	f.gated.release()

	require.Eventually(t, func() bool { return len(forkEntries(f.stp)) == 0 }, 10*time.Second, 5*time.Millisecond)
	require.Equal(t, int32(2), f.gated.reads.Load()-reads, "only the bind read the subtrees, no set was built")

	// the tip moves at the memory gate, the last step before the build: the built set is not kept
	old := reorgMemoryStats
	reorgMemoryStats = func() (uint64, int64) {
		f.stp.currentBlockHeader.Store(f.block.Header)
		return 0, 0
	}

	reads = f.gated.reads.Load()

	f.stp.currentBlockHeader.Store(f.tip)
	f.stp.PrepareBlock(f.block)
	require.Eventually(t, func() bool { return len(forkEntries(f.stp)) == 0 }, 10*time.Second, 5*time.Millisecond)
	reorgMemoryStats = old
	require.Greater(t, f.gated.reads.Load()-reads, int32(2), "the set was built before it was let go")

	f.stp.currentBlockHeader.Store(f.tip)
	f.stp.PrepareBlock(f.block)
	waitForkDone(t, f.stp, 1)

	// a block added on top of the tip lets go of them
	_, _, err := f.stp.createTransactionMapIfNeeded(context.Background(), f.block, map[chainhash.Hash]int{})
	require.NoError(t, err)
	require.Empty(t, forkEntries(f.stp))

	f.stp.PrepareBlock(f.block)
	waitForkDone(t, f.stp, 1)

	// the tip moved some other way: the set is not given, and a hint for another block lets go of it
	f.stp.currentBlockHeader.Store(f.block.Header)

	set, _, ok, _, _ := takenSet(f.stp, []*model.Block{f.block})
	require.False(t, ok)
	require.Nil(t, set)

	f.stp.currentBlockHeader.Store(f.tip)
	f.stp.PrepareBlock(f.block)
	stale := waitForkDone(t, f.stp, 1)[0]

	f.stp.currentBlockHeader.Store(f.block.Header)

	f.stp.PrepareBlock(f.child(t, model.GenesisBlockHeader.Hash())) // a competitor of the new tip
	entries := waitForkDone(t, f.stp, 1)
	require.NotSame(t, stale, entries[0], "the set prepared against the old tip is gone")
	require.Equal(t, *f.block.Hash(), entries[0].tip)

	// a hint that read the old tip and then waited for the slot is the older one: it does not drop a
	// set prepared against the new tip
	f.stp.currentBlockHeader.Store(f.tip)
	f.stp.preparedMu.Lock()

	hinted := make(chan struct{})
	go func() {
		defer close(hinted)
		f.stp.PrepareBlock(f.block)
	}()

	// the hint has read the tip and waits for the slot: its goroutine is blocked on the mutex
	require.Eventually(t, func() bool {
		// every goroutine's stack, grown until it fits: a package run leaves more than 1 MiB of them
		buf := make([]byte, 1<<20)
		for n := runtime.Stack(buf, true); ; n = runtime.Stack(buf, true) {
			if n < len(buf) {
				buf = buf[:n]
				break
			}

			buf = make([]byte, 2*len(buf))
		}

		for _, g := range bytes.Split(buf, []byte("\n\n")) {
			if bytes.Contains(g, []byte("prepareForkBlock")) && bytes.Contains(g, []byte("sync.(*Mutex).Lock")) &&
				(bytes.Contains(g, []byte("[sync.Mutex.Lock")) || bytes.Contains(g, []byte("[semacquire"))) {
				return true
			}
		}

		return false
	}, 10*time.Second, time.Millisecond)

	f.stp.currentBlockHeader.Store(f.block.Header)
	f.stp.preparedMu.Unlock()
	<-hinted

	kept := forkEntries(f.stp)
	require.Len(t, kept, 1)
	require.Same(t, entries[0], kept[0], "the set prepared against the new tip stays")
}

// A set is built only if the live heap, two sets and the pending set's 48 bytes a transaction fit in
// three quarters of the memory limit. Sized from the bound body, not the block's claimed count.
func TestPrepareForkBlock_NotBuiltWhenTheMemoryGateFails(t *testing.T) {
	const txCount = 8 // the fixture block's two subtrees

	need := uint64(2*txCount*fastPathSetBytesPerHash + 5*fastPathBytesPerPending)

	cases := []struct {
		name  string
		live  uint64
		limit int64
		built bool
	}{
		{"exactly at three quarters", 999, int64((999 + need) / 3 * 4), true},
		{"a little short", 999, int64((999+need)/3*4) - 4, false},
		{"limit unset", 1 << 60, 1 << 62, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newForkFixture(t)

			f.stp.txCount.Store(5)

			reads := f.gated.reads.Load()

			old := reorgMemoryStats
			reorgMemoryStats = func() (uint64, int64) { return tc.live, tc.limit }

			defer func() { reorgMemoryStats = old }()

			// the claimed count says a billion: the gate sizes from the bound body
			f.block.TransactionCount = 1 << 30

			f.stp.PrepareBlock(f.block)

			if tc.built {
				entries := waitForkDone(t, f.stp, 1)
				require.NoError(t, entries[0].err)
				require.NotNil(t, entries[0].txMap)

				return
			}

			require.Eventually(t, func() bool { return len(forkEntries(f.stp)) == 0 }, 10*time.Second, 5*time.Millisecond)
			require.Equal(t, int32(2), f.gated.reads.Load()-reads, "only the bind read the subtrees, no set was built")

			// a set that was never built is charged nothing once its build has ended
			retired, err := f.stp.retiredForkBytes(context.Background(), 0, nil)
			require.NoError(t, err)
			require.Zero(t, retired)
		})
	}
}

// Fork preparation must check every subtree's length before using the bound body's count
// to size a set. A larger middle subtree otherwise makes the count too small.
func TestPrepareForkBlock_RejectsOversizedMiddleSubtreeBeforeBuilding(t *testing.T) {
	f := newForkFixture(t)
	ctx := context.Background()

	middle, err := subtreepkg.NewTreeByLeafCount(16)
	require.NoError(t, err)
	for i := 0; i < 16; i++ {
		require.NoError(t, middle.AddNode(chainhash.HashH([]byte(fmt.Sprintf("middle-%d", i))), 1, 1))
	}

	body, err := middle.Serialize()
	require.NoError(t, err)
	require.NoError(t, f.store.Set(ctx, middle.RootHash().CloneBytes(), fileformat.FileTypeSubtree, body))

	root0, err := f.subtrees[0].RootHashWithReplaceRootNode(f.block.CoinbaseTx.TxIDChainHash(), 0, uint64(f.block.CoinbaseTx.Size()))
	require.NoError(t, err)
	root, err := model.ComposeSubtreeRootsToMerkleRoot("test", []chainhash.Hash{*root0, *middle.RootHash(), *f.subtrees[1].RootHash()})
	require.NoError(t, err)
	header := *f.block.Header
	header.HashMerkleRoot = root
	block, err := model.NewBlock(&header, f.block.CoinbaseTx,
		[]*chainhash.Hash{f.subtrees[0].RootHash(), middle.RootHash(), f.subtrees[1].RootHash()}, 24, 1000, 2, 0)
	require.NoError(t, err)

	f.stp.PrepareBlock(block)
	entries := forkEntries(f.stp)
	require.Len(t, entries, 1)
	select {
	case <-entries[0].done:
	case <-time.After(10 * time.Second):
		t.Fatal("fork preparation did not finish")
	}
	require.ErrorContains(t, entries[0].err, "middle subtree")
	require.Nil(t, entries[0].txMap)
}

// The set is built on a quarter of the cores at most, so a prepare leaves the rest to intake.
func TestForkPrepareWorkers_IsAQuarterOfTheCores(t *testing.T) {
	require.Equal(t, max(1, runtime.GOMAXPROCS(0)/4), forkPrepareWorkers())

	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))

	require.Equal(t, 1, forkPrepareWorkers())
	runtime.GOMAXPROCS(16)
	require.Equal(t, 4, forkPrepareWorkers())
}

// A subtree that is only in the to-check state is verified before it goes into a set: a body whose
// leaf was changed, under the right root, is not prepared. The bind hashes the first and last subtree
// and not the middle one, which is the one changed here.
func TestPrepareForkBlock_ToCheckSubtreeWithChangedLeafIsRejected(t *testing.T) {
	f := newForkFixture(t)
	ctx := context.Background()

	// a block of three subtrees, so that the one changed is neither the first nor the last
	root0, err := f.subtrees[0].RootHashWithReplaceRootNode(f.block.CoinbaseTx.TxIDChainHash(), 0, uint64(f.block.CoinbaseTx.Size()))
	require.NoError(t, err)

	left := chainhash.DoubleHashH(append(root0.CloneBytes(), f.subtrees[1].RootHash().CloneBytes()...))
	right := chainhash.DoubleHashH(append(f.spare.RootHash().CloneBytes(), f.spare.RootHash().CloneBytes()...))
	merkleRoot := chainhash.DoubleHashH(append(left.CloneBytes(), right.CloneBytes()...))
	header := *f.block.Header
	header.HashMerkleRoot = &merkleRoot

	block, err := model.NewBlock(&header, f.block.CoinbaseTx, []*chainhash.Hash{f.subtrees[0].RootHash(), f.subtrees[1].RootHash(), f.spare.RootHash()}, 12, 1000, 1, 0)
	require.NoError(t, err)

	key := f.subtrees[1].RootHash().CloneBytes()
	body, err := f.store.Get(ctx, key, fileformat.FileTypeSubtree)
	require.NoError(t, err)

	body[56+48+3] ^= 0xff // the second leaf's hash

	require.NoError(t, f.store.Del(ctx, key, fileformat.FileTypeSubtree))
	require.NoError(t, f.store.Set(ctx, key, fileformat.FileTypeSubtreeToCheck, body))

	f.stp.PrepareBlock(block)

	require.Eventually(t, func() bool { return len(forkEntries(f.stp)) == 0 }, 10*time.Second, 5*time.Millisecond)

	// the same body in the subtree store was checked before it was written there
	require.NoError(t, f.store.Del(ctx, key, fileformat.FileTypeSubtreeToCheck))
	require.NoError(t, f.store.Set(ctx, key, fileformat.FileTypeSubtree, body))

	f.stp.PrepareBlock(block)
	entries := waitForkDone(t, f.stp, 1)
	require.NoError(t, entries[0].err)
}

// The check recomputes the root from the leaves and also holds the header's root to the key: a body
// whose leaves hash to the key under another root at its head is not a body of that key.
func TestVerifyToCheckSubtree_HeaderRootMustBeTheKey(t *testing.T) {
	f := newForkFixture(t)
	ctx := context.Background()

	key := f.subtrees[1].RootHash().CloneBytes()
	body, err := f.store.Get(ctx, key, fileformat.FileTypeSubtree)
	require.NoError(t, err)

	hash := *f.subtrees[1].RootHash()

	reader, err := verifyToCheckSubtree(io.NopCloser(bytes.NewReader(body)), hash, 1<<20)
	require.NoError(t, err)
	require.NoError(t, reader.Close())

	body[0] ^= 0xff // the root at the head of the file

	_, err = verifyToCheckSubtree(io.NopCloser(bytes.NewReader(body)), hash, 1<<20)
	require.Error(t, err)
}

// Root verification during fork preparation must stay within the worker budget even for
// a large subtree: the default go-subtree builder fans out one goroutine per 1,024 nodes.
func TestVerifyToCheckSubtree_DoesNotFanOutMerkleHashing(t *testing.T) {
	const leaves = 1 << 18

	subtree, err := subtreepkg.NewTreeByLeafCount(leaves)
	require.NoError(t, err)
	subtree.Nodes = make([]subtreepkg.Node, leaves)
	for i := range subtree.Nodes {
		binary.LittleEndian.PutUint64(subtree.Nodes[i].Hash[:8], uint64(i)+1)
	}
	key := *subtree.RootHash()
	body, err := subtree.Serialize()
	require.NoError(t, err)

	// only workers the verifying goroutine starts count: CI runs other tests' goroutines alongside
	baseline := runtime.NumGoroutine()
	verifier := make(chan []byte, 1)
	merkleWorkers := 0
	done := make(chan error, 1)
	go func() {
		self := make([]byte, 64)
		verifier <- bytes.Fields(self[:runtime.Stack(self, false)])[1]
		reader, verifyErr := verifyToCheckSubtree(io.NopCloser(bytes.NewReader(body)), key, int64(len(body)))
		if verifyErr == nil {
			verifyErr = reader.Close()
		}
		done <- verifyErr
	}()
	createdByVerifier := append([]byte("go-subtree.BuildMerkleTreeStoreFromBytes in goroutine "), <-verifier...)

	for {
		select {
		case err = <-done:
			require.NoError(t, err)
			require.Zero(t, merkleWorkers, "Merkle verification spawned workers outside the fork budget")
			return
		default:
			if runtime.NumGoroutine() > baseline+1 { // the verifier itself
				stacks := make([]byte, 2<<20)
				n := runtime.Stack(stacks, true)
				merkleWorkers = max(merkleWorkers, bytes.Count(stacks[:n], append(createdByVerifier, '\n')))
			}
			runtime.Gosched()
		}
	}
}

// Binding a large first subtree during fork preparation must not start go-subtree's
// unbounded Merkle workers before the preparation worker limit is applied.
func TestPrepareForkBlock_FirstSubtreeHashingStaysWithinWorkerBudget(t *testing.T) {
	const leaves = 1 << 18

	f := newForkFixture(t)
	first, err := subtreepkg.NewTreeByLeafCount(leaves)
	require.NoError(t, err)
	first.Nodes = make([]subtreepkg.Node, leaves)
	first.Nodes[0].Hash = subtreepkg.CoinbasePlaceholder
	for i := 1; i < leaves; i++ {
		binary.LittleEndian.PutUint64(first.Nodes[i].Hash[:8], uint64(i))
	}
	firstKey := first.RootHash()
	body, err := first.Serialize()
	require.NoError(t, err)
	require.NoError(t, f.store.Set(context.Background(), firstKey.CloneBytes(), fileformat.FileTypeSubtree, body))

	root0, err := first.RootHashWithReplaceRootNode(f.block.CoinbaseTx.TxIDChainHash(), 0, uint64(f.block.CoinbaseTx.Size()))
	require.NoError(t, err)
	last := f.subtrees[1]
	liftedLast, err := last.RootHashPadded(first.Height)
	require.NoError(t, err)
	root := chainhash.DoubleHashH(append(root0.CloneBytes(), liftedLast.CloneBytes()...))
	header := *f.block.Header
	header.HashMerkleRoot = &root
	block, err := model.NewBlock(&header, f.block.CoinbaseTx,
		[]*chainhash.Hash{firstKey, last.RootHash()}, leaves+4, 1000, 2, 0)
	require.NoError(t, err)

	baseline := runtime.NumGoroutine()
	peakMerkleWorkers := 0
	f.stp.PrepareBlock(block)
	entries := forkEntries(f.stp)
	require.Len(t, entries, 1)
	for {
		select {
		case <-entries[0].done:
			require.NoError(t, entries[0].err)
			require.LessOrEqual(t, peakMerkleWorkers, forkPrepareWorkers(), "first-subtree hashing spawned workers outside the fork budget")
			return
		default:
			if runtime.NumGoroutine() > baseline {
				stacks := make([]byte, 2<<20)
				n := runtime.Stack(stacks, true)
				peakMerkleWorkers = max(peakMerkleWorkers, bytes.Count(stacks[:n], []byte("go-subtree.BuildMerkleTreeStoreFromBytes.func1")))
			}
			runtime.Gosched()
		}
	}
}

// The child's gate reserves room for the competitor's set even if a newer GC sample predates
// its allocation. A sample that includes the set can be conservatively charged again.
func TestPrepareForkBlock_ChildGateCountsTheCompetitorsSetUntilAGCFreesIt(t *testing.T) {
	const (
		blockTxs = 8
		pending  = 5
	)

	solo := uint64(blockTxs * fastPathSetBytesPerHash)
	union := uint64(2 * blockTxs * fastPathSetBytesPerHash)

	for _, tc := range []struct {
		name               string
		extra              int64 // limit above what the union needs alone
		lastGCIncludesSolo bool
		gcIncrease         uint64
		gcDecrease         uint64
		built              bool
	}{
		{"the last GC includes the competitor's set", 0, true, 0, 0, false},
		{"the last GC predates the competitor's set", 0, false, 0, 0, false},
		{"a newer GC sampled more before the set was allocated", 400, false, 100, 0, false},
		{"a newer GC sampled less before the set was allocated", 0, false, 0, solo + 36, false},
		{"ample headroom includes the competitor's set", int64((2*solo+2)/3*4) + 4, true, 0, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newForkFixture(t)
			f2 := f.child(t, f.block.Hash())
			f.stp.txCount.Store(pending)

			// the live heap holds the competitor's set once it is built
			const base = 999
			need := base + union + pending*fastPathBytesPerPending
			require.Zero(t, need%3)

			var competitorBuilt atomic.Bool

			old := reorgMemoryStats
			reorgMemoryStats = func() (uint64, int64) {
				if competitorBuilt.Load() && tc.lastGCIncludesSolo {
					return base + solo, int64(need/3*4) + tc.extra
				}
				if competitorBuilt.Load() {
					return base + tc.gcIncrease - tc.gcDecrease, int64(need/3*4) + tc.extra
				}

				return base, int64(need/3*4) + tc.extra
			}

			defer func() { reorgMemoryStats = old }()

			// the competitor's own gate passes: 2 sets, 999 + 528 + 240
			f.stp.settings.BlockAssembly.ReorgFastPath = true
			f.stp.PrepareBlock(f.block)
			waitForkDone(t, f.stp, 1)
			competitorBuilt.Store(true)

			f.stp.PrepareBlock(f2)

			if tc.built {
				require.Eventually(t, func() bool { e := forkEntries(f.stp); return len(e) == 1 && len(e[0].blocks) == 2 }, 10*time.Second, 5*time.Millisecond)
				require.NoError(t, waitForkDone(t, f.stp, 1)[0].err)

				return
			}

			// the child failed its gate, and the competitor's set stays
			require.Eventually(t, func() bool {
				e := forkEntries(f.stp)
				return len(e) == 1 && len(e[0].blocks) == 1
			}, 10*time.Second, 5*time.Millisecond)
		})
	}
}

// The competitor is hinted again after its child's set has replaced its own, which happens whenever
// block validation retries, and the child's set stays.
func TestPrepareForkBlock_HintForTheCompetitorAgainKeepsTheChildsSet(t *testing.T) {
	f := newForkFixture(t)
	f2 := f.child(t, f.block.Hash())

	f.stp.PrepareBlock(f.block)
	waitForkDone(t, f.stp, 1)
	f.stp.PrepareBlock(f2)
	require.Eventually(t, func() bool { e := forkEntries(f.stp); return len(e) == 1 && len(e[0].blocks) == 2 }, 10*time.Second, 5*time.Millisecond)

	union := waitForkDone(t, f.stp, 1)[0]

	f.stp.PrepareBlock(f.block)
	f.stp.PrepareBlock(f2)

	entries := forkEntries(f.stp)
	require.Len(t, entries, 1)
	require.Same(t, union, entries[0])
}

// A hint for the competitor with a list its header does not commit to does not keep the real list
// out of the slot: the unbound one fails to bind, and the hint for the real list is prepared.
func TestPrepareForkBlock_HintWithTheRealListReplacesAnUnboundOne(t *testing.T) {
	f := newForkFixture(t)
	doctored := f.withSubtrees(t, f.subtrees[0].RootHash(), f.spare.RootHash())

	f.gated.hold()

	f.stp.PrepareBlock(doctored)
	f.stp.PrepareBlock(f.block)
	f.gated.release()

	require.Eventually(t, func() bool {
		e := forkEntries(f.stp)
		return len(e) == 1 && sameSubtrees(e[0].subtrees[0], f.block.Subtrees)
	}, 10*time.Second, 5*time.Millisecond)
	require.NoError(t, waitForkDone(t, f.stp, 1)[0].err)
}

// Hints for one block hash with other subtree lists do not each start a bind: one runs at a time, and
// the last list heard is the next one bound.
func TestPrepareForkBlock_OtherListHintsRunOneBindAtATime(t *testing.T) {
	f := newForkFixture(t)
	doctored := f.withSubtrees(t, f.subtrees[0].RootHash(), f.spare.RootHash())

	f.gated.hold()
	f.stp.PrepareBlock(doctored) // in the slot, its bind waiting on the store

	for i := 0; i < 50; i++ {
		bogus := chainhash.HashH([]byte(fmt.Sprintf("bogus-%d", i)))
		f.stp.PrepareBlock(f.withSubtrees(t, f.subtrees[0].RootHash(), &bogus))
	}

	f.stp.PrepareBlock(f.block)

	// the slot's bind and one replacement bind have each read once and wait at the gate
	require.Eventually(t, func() bool { return f.gated.reads.Load() >= 2 }, 10*time.Second, time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, int32(2), f.gated.reads.Load(), "one replacement bind at a time")

	f.gated.release()

	// the last list heard is the real one, and it is prepared
	require.Eventually(t, func() bool {
		e := forkEntries(f.stp)
		return len(e) == 1 && sameSubtrees(e[0].subtrees[0], f.block.Subtrees)
	}, 10*time.Second, 5*time.Millisecond)
	require.NoError(t, waitForkDone(t, f.stp, 1)[0].err)
}

// A bound hint lets go of the slot's entries for its block with another list, built or still
// building, and keeps them charged until their builds end and a GC has run.
func TestPrepareForkBlock_ABoundHintRetiresTheEntriesItReplaces(t *testing.T) {
	for _, built := range []bool{true, false} {
		t.Run(fmt.Sprintf("built %v", built), func(t *testing.T) {
			stp := &SubtreeProcessor{}
			hash := chainhash.HashH([]byte("block"))
			cancelled := false
			e := &forkPrepared{blocks: []chainhash.Hash{hash}, subtrees: [][]chainhash.Hash{{chainhash.HashH([]byte("listed"))}}, done: make(chan struct{}), cancel: func() { cancelled = true }}
			e.charge = &forkCharge{done: e.done}

			if built {
				close(e.done)
			}

			stp.preparedFork = []*forkPrepared{e}

			stp.preparedMu.Lock()
			stp.replaceForkWithOtherListLocked(hash, []chainhash.Hash{chainhash.HashH([]byte("other"))}, true)
			stp.preparedMu.Unlock()

			require.True(t, cancelled)
			require.Empty(t, stp.preparedFork)
			require.True(t, slices.ContainsFunc(stp.retiredFork, func(r *retiredForkSet) bool { return r.charge == e.charge }), "the replaced entry stays charged")
		})
	}
}

// A bind that goes stale while it reads the store ends there, and its result is dropped: another
// competitor replaced the slot, or a block on the tip let the slot go.
func TestPrepareForkBlock_ABindThatGoesStaleEndsAndIsDropped(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		competing bool // another competitor replaces the slot; else a block on the tip lets it go
		queued    bool // another list for the block is heard while the bind runs
	}{
		{"another competitor replaces the slot", true, false},
		{"a block on the tip lets the slot go", false, false},
		{"a hint queued behind the bind ends with it", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newForkFixture(t)
			doctored := f.withSubtrees(t, f.subtrees[0].RootHash(), f.spare.RootHash())

			f.gated.hold()
			defer f.gated.release()

			f.stp.PrepareBlock(doctored) // in the slot, its bind waiting on the store
			f.stp.PrepareBlock(f.block)  // the real list, bound off the hint's path
			require.Eventually(t, func() bool { return f.gated.reads.Load() >= 2 }, 10*time.Second, time.Millisecond)

			if tc.queued {
				bogus := chainhash.HashH([]byte("queued"))
				f.stp.PrepareBlock(f.withSubtrees(t, f.subtrees[0].RootHash(), &bogus))
			}

			other := f.child(t, model.GenesisBlockHeader.Hash())
			if tc.competing {
				f.stp.PrepareBlock(other)
			} else {
				f.stp.releaseForkPrepared()
			}

			hash := *f.block.Hash()
			require.Eventually(t, func() bool {
				f.stp.preparedMu.Lock()
				defer f.stp.preparedMu.Unlock()

				_, binding := f.stp.forkBinding[hash]

				return !binding
			}, 10*time.Second, time.Millisecond, "the bind ended with the store still held")

			f.gated.release()

			if !tc.competing {
				require.Empty(t, forkEntries(f.stp))
				require.Never(t, func() bool { return len(forkEntries(f.stp)) > 0 }, 200*time.Millisecond, 10*time.Millisecond, "a queued hint started a competitor")

				return
			}

			entries := waitForkDone(t, f.stp, 1)
			require.Equal(t, *other.Hash(), entries[0].blocks[0], "the newer competitor stays prepared")
		})
	}
}

// A bind whose read ended before another competitor took the slot is not cancelled, so only the slot's
// generation, which moved on since its hint was heard, keeps it from replacing the newer competitor.
func TestPrepareForkBlock_ABindFromAnOlderSlotGenerationIsDropped(t *testing.T) {
	f := newForkFixture(t)

	f.stp.preparedMu.Lock()
	gen := f.stp.forkGen
	f.stp.preparedMu.Unlock()

	other := f.child(t, model.GenesisBlockHeader.Hash())
	f.stp.PrepareBlock(other)
	waitForkDone(t, f.stp, 1)

	f.stp.startForkBlock(f.block, true, gen)

	entries := forkEntries(f.stp)
	require.Len(t, entries, 1)
	require.Equal(t, *other.Hash(), entries[0].blocks[0], "the newer competitor stays prepared")
}

// A reorg waits for every let-go build to end, so each step a build can block in ends with its
// context: a cancel while any of the build's store reads is held ends the build there.
func TestPrepareForkBlock_ACancelledBuildEndsAtEveryRead(t *testing.T) {
	t.Parallel()

	f := newForkFixture(t)
	start := f.gated.reads.Load()
	f.stp.PrepareBlock(f.block)
	waitForkDone(t, f.stp, 1)
	reads := f.gated.reads.Load() - start
	require.GreaterOrEqual(t, reads, int32(4), "the bind reads the first and last subtree, the build reads both")

	for held := int32(1); held <= reads; held++ {
		t.Run(fmt.Sprintf("read %d of %d", held, reads), func(t *testing.T) {
			f := newForkFixture(t)
			f.gated.from.Store(f.gated.reads.Load() + held)
			f.gated.hold()
			defer f.gated.release()

			f.stp.PrepareBlock(f.block)
			entries := forkEntries(f.stp)
			require.Len(t, entries, 1)
			require.Eventually(t, func() bool { return f.gated.reads.Load() >= f.gated.from.Load() }, 10*time.Second, time.Millisecond)

			f.stp.releaseForkPrepared()

			select {
			case <-entries[0].done:
			case <-time.After(10 * time.Second):
				t.Fatal("the build did not end with the store still held")
			}
		})
	}
}

// The child keeps the competitor's set for the first-winner mask only if the memory still fits when
// the child's set is built, with the probe's delta and the mask charged: the heap is sampled again
// after the child's own gate has passed.
func TestPrepareForkBlock_ChildDropsTheProbeWhenTheKeptSetDoesNotFit(t *testing.T) {
	for _, tc := range []struct {
		name  string
		grows bool // the live heap has grown past the limit by the second sample
		delta bool // by the second sample, the sets fit and the probe's delta does not
		kept  bool
	}{
		{"the heap grew since the child's own gate", true, false, false},
		{"the probe's delta does not fit beside the sets", false, true, false},
		{"both fit", false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newForkFixture(t)
			f.serveTip(f.child(t, model.GenesisBlockHeader.Hash()))
			f2 := f.child(t, f.block.Hash())

			const limitHashes = 1000

			var (
				armed   atomic.Bool
				samples atomic.Int32
				second  atomic.Uint64
			)

			old := reorgMemoryStats
			reorgMemoryStats = func() (uint64, int64) {
				live := uint64(0)
				if (tc.grows || tc.delta) && armed.Load() && samples.Add(1) > 1 {
					live = second.Load()
				}

				return live, int64(limitHashes * fastPathSetBytesPerHash / 3 * 4)
			}

			defer func() { reorgMemoryStats = old }()

			f.stp.PrepareBlock(f.block)
			competitor := waitForkDone(t, f.stp, 1)[0]
			waitLostDelta(t, competitor.lost)
			require.True(t, competitor.lost.ready())

			second.Store(limitHashes * fastPathSetBytesPerHash)
			if tc.delta {
				// one byte over: the child's set (the competitor's hashes and as many again) beside the
				// competitor's, the delta's D1 and D2 and the mask, so leaving out any one of them keeps the set
				childTxCount := 2 * competitor.txCount
				kept := uint64(cap(competitor.lost.delta.D1))*forkLostNodeBytes + uint64(cap(competitor.lost.delta.D2))*chainhash.HashSize + (childTxCount+63)/64*8
				require.NotZero(t, len(competitor.lost.delta.D1))
				require.NotZero(t, len(competitor.lost.delta.D2))
				second.Store(limitHashes*fastPathSetBytesPerHash - (competitor.txCount+childTxCount)*fastPathSetBytesPerHash - f.stp.TxCount()*fastPathBytesPerPending - kept + 1)
			}

			armed.Store(true)

			f.stp.PrepareBlock(f2)
			require.Eventually(t, func() bool { e := forkEntries(f.stp); return len(e) == 1 && len(e[0].blocks) == 2 }, 10*time.Second, 5*time.Millisecond)

			child := waitForkDone(t, f.stp, 1)[0]
			require.NoError(t, child.err)
			require.Equal(t, 2*competitor.txCount, child.txCount)
			require.Equal(t, tc.kept, child.firstMask != nil)
			require.Equal(t, tc.kept, child.lost != nil)

			// a dropped probe is charged with the competitor's set until a GC; one the child keeps is
			// charged when the child goes too, and once
			probe := uint64(cap(competitor.lost.delta.D1))*forkLostNodeBytes + uint64(cap(competitor.lost.delta.D2))*chainhash.HashSize
			set := competitor.txCount * fastPathSetBytesPerHash

			retired, err := f.stp.retiredForkBytes(context.Background(), 0, nil)
			require.NoError(t, err)

			if tc.kept {
				require.Equal(t, set, retired, "the child still holds the probe")
			} else {
				require.Equal(t, set+probe, retired, "the dropped probe is charged")
			}

			f.stp.releaseForkPrepared()

			retired, err = f.stp.retiredForkBytes(context.Background(), 0, nil)
			require.NoError(t, err)
			require.Equal(t, set+probe+child.txCount*fastPathSetBytesPerHash+uint64(len(child.firstMask))*8, retired, "the probe is charged once")
		})
	}
}

// A second child of the competitor does not get a set of its own: the slot holds the competitor and one
// child, and the first child's stays.
func TestPrepareForkBlock_SlotHoldsOneChild(t *testing.T) {
	f := newForkFixture(t)
	first, second := f.child(t, f.block.Hash()), f.child(t, f.block.Hash())

	f.stp.PrepareBlock(f.block)
	waitForkDone(t, f.stp, 1)

	f.gated.hold()
	defer f.gated.release()

	f.stp.PrepareBlock(first)
	f.stp.PrepareBlock(second)

	entries := forkEntries(f.stp)
	require.LessOrEqual(t, len(entries), 2)

	for _, e := range entries {
		require.NotEqual(t, *second.Hash(), e.blocks[len(e.blocks)-1], "the second child has no set")
	}
}

// The build runs on forkPrepareWorkers, not on the setting's reads: on one core it reads one subtree at a
// time, where the unbounded build reads both of the block's at once.
func TestPrepareForkBlock_BuildReadsOnTheBoundedWorkers(t *testing.T) {
	f := newForkFixture(t)

	counting := &concurrencyStore{Store: f.stp.subtreeStore}
	f.stp.subtreeStore = counting

	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))

	f.stp.PrepareBlock(f.block)
	waitForkDone(t, f.stp, 1)

	require.Equal(t, int32(1), counting.peak.Load())

	counting.peak.Store(0)

	_, _, err := f.stp.createTransactionMap(context.Background(), map[chainhash.Hash]int{*f.block.Subtrees[0]: 0, *f.block.Subtrees[1]: 1}, 2, 8, txMapBuild{})
	require.NoError(t, err)
	require.Equal(t, int32(2), counting.peak.Load(), "control: the unbounded build reads both at once")
}

// countCancels wraps the cancel of a prepared set and counts its calls: a set that is let go has its
// build cancelled, or it goes on reading subtrees and holding a set nobody will take.
func countCancels(stp *SubtreeProcessor, e *forkPrepared) *atomic.Int32 {
	var n atomic.Int32

	stp.preparedMu.Lock()
	defer stp.preparedMu.Unlock()

	orig := e.cancel
	e.cancel = func() {
		n.Add(1)
		orig()
	}

	return &n
}

// A set that is let go has its build cancelled, whichever way it goes: replaced by another competitor,
// prepared against a tip that moved, or in the slot when a reorg asks for other blocks.
func TestPrepareForkBlock_LetGoSetsHaveTheirBuildCancelled(t *testing.T) {
	t.Run("replaced by another competitor", func(t *testing.T) {
		gcCycle := uint64(1)
		oldCycles := reorgGCCycles
		reorgGCCycles = func() uint64 { return gcCycle }
		defer func() { reorgGCCycles = oldCycles }()

		f := newForkFixture(t)

		f.stp.PrepareBlock(f.block)
		prepared := waitForkDone(t, f.stp, 1)[0]
		cancels := countCancels(f.stp, prepared)

		f.stp.PrepareBlock(f.child(t, model.GenesisBlockHeader.Hash()))
		require.Equal(t, int32(1), cancels.Load())
		waitForkDone(t, f.stp, 1)

		f.stp.PrepareBlock(f.child(t, model.GenesisBlockHeader.Hash()))
		waitForkDone(t, f.stp, 1)
		retiredBytes, err := f.stp.retiredForkBytes(context.Background(), gcCycle, nil)
		require.NoError(t, err)
		require.Equal(t, uint64(16*fastPathSetBytesPerHash), retiredBytes, "both replaced competitors remain charged")
		gcCycle++
		retiredBytes, err = f.stp.retiredForkBytes(context.Background(), gcCycle, nil)
		require.NoError(t, err)
		require.Zero(t, retiredBytes, "a later GC sample includes the retired sets")
	})

	t.Run("bound alternate list retires the built set at the preparation gate", func(t *testing.T) {
		f := newForkFixture(t)
		combined, err := subtreepkg.NewTreeByLeafCount(8)
		require.NoError(t, err)
		for i, subtree := range f.subtrees {
			for j, node := range subtree.Nodes {
				if i == 0 && j == 0 {
					require.NoError(t, combined.AddCoinbaseNode())
				} else {
					require.NoError(t, combined.AddNode(node.Hash, node.Fee, node.SizeInBytes))
				}
			}
		}
		body, err := combined.Serialize()
		require.NoError(t, err)
		require.NoError(t, f.store.Set(context.Background(), combined.RootHash().CloneBytes(), fileformat.FileTypeSubtree, body))
		alternate := f.withSubtrees(t, combined.RootHash())
		count, _, err := f.stp.bindPreparedBlock(context.Background(), alternate, true)
		require.NoError(t, err, "both subtree partitions bind to the same header")
		require.Equal(t, uint64(8), count)

		f.stp.PrepareBlock(f.block)
		prepared := waitForkDone(t, f.stp, 1)[0]
		require.NoError(t, prepared.err)

		f.stp.preparedMu.Lock()
		needsBinding := f.stp.replaceForkWithOtherListLocked(*alternate.Hash(), []chainhash.Hash{*combined.RootHash()}, true)
		f.stp.preparedMu.Unlock()
		require.False(t, needsBinding)

		oldStats := reorgMemoryStats
		reorgMemoryStats = func() (uint64, int64) { return 100, 484 } // three-quarter budget: 363 bytes
		defer func() { reorgMemoryStats = oldStats }()
		fits, _, err := f.stp.forkSetFits(context.Background(), 0, nil, nil)
		require.NoError(t, err)
		require.False(t, fits, "the discarded eight-hash set adds 264 bytes to the gate")
	})

	// a builder retired while its memory gate waits on another retired build must end with its
	// cancellation, not wait on a done channel that may close only after its own
	t.Run("retired at its gate, the builder ends with its cancellation", func(t *testing.T) {
		atGate := make(chan struct{}, 1)
		oldStats := reorgMemoryStats
		reorgMemoryStats = func() (uint64, int64) {
			select {
			case atGate <- struct{}{}:
			default:
			}

			return 1 << 20, 1 << 40
		}
		defer func() { reorgMemoryStats = oldStats }()

		f := newForkFixture(t)

		other := &forkPrepared{cancel: func() {}, done: make(chan struct{})}
		var release sync.Once
		defer release.Do(func() { close(other.done) })
		f.stp.preparedMu.Lock()
		f.stp.retiredFork = append(f.stp.retiredFork, &retiredForkSet{charge: &forkCharge{done: other.done}})
		f.stp.preparedMu.Unlock()

		f.stp.PrepareBlock(f.block)
		require.Len(t, forkEntries(f.stp), 1)
		first := forkEntries(f.stp)[0]
		<-atGate

		f.stp.PrepareBlock(f.child(t, model.GenesisBlockHeader.Hash())) // another competitor retires it

		select {
		case <-first.done:
			require.ErrorIs(t, first.err, context.Canceled)
		case <-time.After(5 * time.Second):
			t.Fatal("the retired builder still waits at its gate")
		}

		// the replacement waits on the same build: end it before the sampler is restored
		release.Do(func() { close(other.done) })
		waitForkDone(t, f.stp, 1)
	})

	// the charge outlives the set: a retired set is collectable once its build ends, with no later
	// fork hint or reorg to prune it
	t.Run("released, a built set is held only for its charge", func(t *testing.T) {
		f := newForkFixture(t)

		f.stp.PrepareBlock(f.block)
		set, txCount := func() (weak.Pointer[SortedHashSet], uint64) {
			e := waitForkDone(t, f.stp, 1)[0]

			return weak.Make(e.txMap), e.txCount
		}()
		require.NotZero(t, txCount)

		f.stp.releaseForkPrepared()

		require.Eventually(t, func() bool { runtime.GC(); return set.Value() == nil }, 5*time.Second, 10*time.Millisecond,
			"a retired set stays reachable")

		retiredBytes, err := f.stp.retiredForkBytes(context.Background(), 0, nil)
		require.NoError(t, err)
		require.Equal(t, txCount*fastPathSetBytesPerHash, retiredBytes, "its charge stays until a later GC sample")
	})

	t.Run("unlimited memory gate prunes retired sets after GC", func(t *testing.T) {
		gcCycle := uint64(1)
		oldCycles, oldStats := reorgGCCycles, reorgMemoryStats
		reorgGCCycles = func() uint64 { return gcCycle }
		reorgMemoryStats = func() (uint64, int64) { return 0, 1 << 62 }
		defer func() { reorgGCCycles, reorgMemoryStats = oldCycles, oldStats }()

		f := newForkFixture(t)
		f.stp.PrepareBlock(f.block)
		waitForkDone(t, f.stp, 1)
		f.stp.releaseForkPrepared()

		_, _, err := f.stp.forkSetFits(context.Background(), 0, nil, nil)
		require.NoError(t, err)
		require.Len(t, f.stp.retiredFork, 1, "the first sample records the retired set")

		gcCycle++
		_, _, err = f.stp.forkSetFits(context.Background(), 0, nil, nil)
		require.NoError(t, err)
		require.Empty(t, f.stp.retiredFork, "the later sample must prune the retired record")
	})

	t.Run("prepared against a tip that moved", func(t *testing.T) {
		oldCycles := reorgGCCycles
		reorgGCCycles = func() uint64 { return 1 } // no GC: the stale set stays charged
		defer func() { reorgGCCycles = oldCycles }()

		f := newForkFixture(t)

		f.stp.PrepareBlock(f.block)
		prepared := waitForkDone(t, f.stp, 1)[0]
		cancels := countCancels(f.stp, prepared)

		f.stp.currentBlockHeader.Store(f.block.Header)
		f.stp.PrepareBlock(f.child(t, model.GenesisBlockHeader.Hash())) // a competitor of the new tip
		require.Equal(t, int32(1), cancels.Load())
		waitForkDone(t, f.stp, 1) // its build reads reorgGCCycles, restored when this returns

		f.stp.preparedMu.Lock()
		retired := slices.ContainsFunc(f.stp.retiredFork, func(r *retiredForkSet) bool { return r.charge == prepared.charge })
		f.stp.preparedMu.Unlock()
		require.True(t, retired, "the stale set is charged until a GC")
	})

	t.Run("not the blocks a reorg asks for", func(t *testing.T) {
		f := newForkFixture(t)

		f.stp.PrepareBlock(f.block)
		prepared := waitForkDone(t, f.stp, 1)[0]
		cancels := countCancels(f.stp, prepared)

		_, _, ok, _, _ := takenSet(f.stp, []*model.Block{f.child(t, model.GenesisBlockHeader.Hash())})
		require.False(t, ok)
		require.Equal(t, int32(1), cancels.Load())
	})
}

// The reorg's gate and a fork build's gate sample the same heap. Each reserves what it is about to
// allocate until that is done, and the other charges it, so the two cannot both pass on one sample.
func TestForkAndReorgGates_ChargeWhatTheOtherReserved(t *testing.T) {
	const live, setBytes = uint64(1 << 20), uint64(1 << 20)

	// room for one of the two allocations, not for both
	limit := int64((live + setBytes + setBytes/2) / 3 * 4)
	room := uint64(limit)/4*3 - live

	old := reorgMemoryStats
	reorgMemoryStats = func() (uint64, int64) { return live, limit }
	defer func() { reorgMemoryStats = old }()

	// no real GC between a build and the gate that charges it: the tests move the cycle themselves
	var cycle atomic.Uint64

	oldCycles := reorgGCCycles
	reorgGCCycles = cycle.Load
	defer func() { reorgGCCycles = oldCycles }()

	ctx := context.Background()

	t.Run("a reorg's reservation refuses a fork build until the reorg ends", func(t *testing.T) {
		f := newForkFixture(t)
		require.True(t, f.stp.reserveReorgMemory(setBytes, 0))

		fits, _, err := f.stp.forkSetFits(ctx, setBytes, nil, &forkPrepared{})
		require.NoError(t, err)
		require.False(t, fits)

		f.stp.endReorgReservation()

		fits, _, err = f.stp.forkSetFits(ctx, setBytes, nil, &forkPrepared{})
		require.NoError(t, err)
		require.True(t, fits)
	})

	t.Run("a fork build's reservation refuses the reorg until the build ends", func(t *testing.T) {
		f := newForkFixture(t)
		e := &forkPrepared{}

		fits, _, err := f.stp.forkSetFits(ctx, setBytes, nil, e)
		require.NoError(t, err)
		require.True(t, fits)
		require.False(t, f.stp.reserveReorgMemory(setBytes, 0))

		f.stp.endForkReservation(e)
		require.True(t, f.stp.reserveReorgMemory(setBytes, 0))
	})

	t.Run("a second gate of one build raises its reservation to the build's total", func(t *testing.T) {
		f := newForkFixture(t)
		e := &forkPrepared{}

		for _, total := range []uint64{setBytes / 2, setBytes/2 + setBytes/4} {
			fits, _, err := f.stp.forkSetFits(ctx, total, nil, e)
			require.NoError(t, err)
			require.True(t, fits)
			require.Equal(t, total, e.reserved)
			require.Equal(t, total, f.stp.forkReserved)
		}

		f.stp.endForkReservation(e)
		require.Zero(t, f.stp.forkReserved)
	})

	t.Run("a prepared build ends its reservation", func(t *testing.T) {
		f := newForkFixture(t)

		cycle.Store(7) // the build ends in a cycle other than 0, so the cycle it records is observable

		f.stp.PrepareBlock(f.block)
		entries := waitForkDone(t, f.stp, 1)
		require.NoError(t, entries[0].err)
		require.Zero(t, f.stp.forkReserved)

		// the set is resident and the last GC may predate it: the reorg gate charges it until it is taken.
		// The charge is exactly the set's size: that much less room admits, one byte more does not.
		kept := entries[0].txCount * fastPathSetBytesPerHash
		require.NotZero(t, kept)
		require.False(t, f.stp.reserveReorgMemory(room-kept+1, 0), "a completed set in the slot stays charged in full")
		require.True(t, f.stp.reserveReorgMemory(room-kept, 0))
		f.stp.endReorgReservation()

		// still charged while no GC has sampled it, and not once a GC after the build has
		require.False(t, f.stp.reserveReorgMemory(room-kept+1, 0), "the charge holds in the cycle of the build")
		cycle.Add(1)
		require.True(t, f.stp.reserveReorgMemory(room-kept+1, 0), "a GC after the build sampled the set")
		f.stp.endReorgReservation()
		cycle.Store(7)

		_, _, _, _, snapshot := takenSet(f.stp, []*model.Block{f.block})
		require.True(t, f.stp.reserveReorgMemory(room, snapshot), "the whole room is free once the set is taken")
	})

	t.Run("a set completed after the reorg took the prepared sets is charged", func(t *testing.T) {
		f := newForkFixture(t)

		// the reorg's snapshot of the prepared sets, then a build completes before its admission
		_, _, _, _, snapshot := takenSet(f.stp, []*model.Block{f.block})
		f.stp.PrepareBlock(f.block)
		waitForkDone(t, f.stp, 1)
		require.False(t, f.stp.reserveReorgMemory(room-100, snapshot), "the completed set is charged")

		cycle.Add(1) // a GC after the build sampled the set
		require.True(t, f.stp.reserveReorgMemory(room-100, snapshot))
	})

	t.Run("a completed set retired after the reorg takes its snapshot is charged", func(t *testing.T) {
		f := newForkFixture(t)
		_, _, _, cancelled, snapshot := takenSet(f.stp, []*model.Block{f.block})
		require.Zero(t, cancelled)

		f.stp.PrepareBlock(f.block)
		first := waitForkDone(t, f.stp, 1)[0]
		require.NoError(t, first.err)

		second := f.child(t, model.GenesisBlockHeader.Hash())
		f.gated.hold()
		defer f.gated.release()
		f.stp.PrepareBlock(second)
		require.Eventually(t, func() bool {
			entries := forkEntries(f.stp)
			return len(entries) == 1 && entries[0].blocks[0] == *second.Hash()
		}, 10*time.Second, time.Millisecond)
		require.Zero(t, f.stp.forkReserved)

		require.False(t, f.stp.reserveReorgMemory(room-100, snapshot), "the retired set was absent from the snapshot")
		cycle.Add(1) // a later GC sample includes the retired set
		require.True(t, f.stp.reserveReorgMemory(room-100, snapshot))

		entry := forkEntries(f.stp)[0]
		f.gated.release()
		select {
		case <-entry.done:
		case <-time.After(10 * time.Second):
			t.Fatal("the replacement build did not finish")
		}
	})

	t.Run("a built child's first-winner mask is charged with its set", func(t *testing.T) {
		f := newForkFixture(t)

		const txCount, maskWords = uint64(1000), 16
		setKept, maskKept := txCount*fastPathSetBytesPerHash, uint64(maskWords)*8

		e := &forkPrepared{txCount: txCount, firstMask: make([]atomic.Uint64, maskWords)}
		f.stp.preparedMu.Lock()
		f.stp.preparedFork = append(f.stp.preparedFork, e)
		f.stp.preparedMu.Unlock()
		f.stp.endForkReservation(e)

		// room for the set but not for the set and its mask
		sample := reorgMemoryStats
		defer func() { reorgMemoryStats = sample }()

		tight := int64((live + setKept + maskKept/2) / 3 * 4)
		reorgMemoryStats = func() (uint64, int64) { return live, tight }

		require.False(t, f.stp.reserveReorgMemory(0, 0), "the set and its mask are charged")

		cycle.Add(1) // a GC after the build sampled them
		require.True(t, f.stp.reserveReorgMemory(0, 0))
	})

	t.Run("a fork builder held past its gate is charged by the reorg", func(t *testing.T) {
		f := newForkFixture(t)

		var once sync.Once

		sample := reorgMemoryStats
		defer func() { reorgMemoryStats = sample }()

		reorgMemoryStats = func() (uint64, int64) {
			once.Do(f.gated.hold) // the first sample is the gate's: the build that follows reads the store
			return live, limit
		}
		defer f.gated.release()

		f.stp.PrepareBlock(f.block)
		require.Eventually(t, func() bool {
			f.stp.preparedMu.Lock()
			defer f.stp.preparedMu.Unlock()

			return f.stp.forkReserved > 0
		}, 10*time.Second, time.Millisecond)
		require.False(t, f.stp.reserveReorgMemory(room-400, 0), "the builder past its gate is charged")

		f.gated.release()
		waitForkDone(t, f.stp, 1)
	})

	t.Run("a set retired while its build runs is charged until a GC after the build ends", func(t *testing.T) {
		f := newForkFixture(t)
		_, _, _, _, snapshot := takenSet(f.stp, []*model.Block{f.block})

		var once sync.Once

		sample := reorgMemoryStats
		defer func() { reorgMemoryStats = sample }()

		reorgMemoryStats = func() (uint64, int64) {
			once.Do(f.gated.hold) // the first sample is the fork gate's: its build then waits on the store
			return live, limit
		}
		defer f.gated.release()

		f.stp.PrepareBlock(f.block)
		require.Eventually(t, func() bool {
			f.stp.preparedMu.Lock()
			defer f.stp.preparedMu.Unlock()

			return f.stp.forkReserved > 0
		}, 10*time.Second, time.Millisecond)

		entry := forkEntries(f.stp)[0]
		f.stp.releaseForkPrepared() // retired after the reorg's snapshot, while its build still runs
		require.False(t, f.stp.reserveReorgMemory(room-400, snapshot), "the builder past its gate is charged")

		cycle.Add(1) // a GC while the retired build still runs
		f.gated.release()
		select {
		case <-entry.done:
		case <-time.After(10 * time.Second):
			t.Fatal("the retired build did not end")
		}

		require.False(t, f.stp.reserveReorgMemory(room-100, snapshot), "a GC during the build did not sample its set")
		cycle.Add(1) // a GC after the build ended
		require.True(t, f.stp.reserveReorgMemory(room-100, snapshot))
	})

	t.Run("a set whose reservation ended before its build closed done stays charged", func(t *testing.T) {
		f := newForkFixture(t)
		cycle.Add(1) // any sample cycle: the set is charged whatever it is until its build ends

		// endForkReservation has published the count and released the reservation; done is not closed yet
		f.stp.preparedMu.Lock()
		f.stp.retireForkLocked(&forkPrepared{charge: &forkCharge{done: make(chan struct{}), txCount: 8}})
		f.stp.preparedMu.Unlock()

		require.False(t, f.stp.reserveReorgMemory(room-100, 0), "the set is charged between its reservation and done")
	})

	t.Run("an admitted reorg refuses a fork gate until the reorg ends", func(t *testing.T) {
		sc := newReorgScenario(t, smallScenarioConfig())
		forkBytes := uint64(1 << 10)

		sample := reorgMemoryStats
		defer func() { reorgMemoryStats = sample }()

		base := sc.lost.TransactionCount*fastPathSetBytesPerHash +
			2*uint64(installedNodeCount(sc.stp.installedSubtrees()))*fastPathBytesPerPending
		for _, block := range sc.forward {
			base += block.TransactionCount * fastPathSetBytesPerHash
		}

		// room for the reorg alone, then for a fork build alone
		reorgMemoryStats = func() (uint64, int64) { return live, int64((live + base + forkBytes/2) / 3 * 4) }

		plan, reason := sc.stp.planFastReorg(ctx, []*model.Block{sc.lost}, sc.forward, [][]chainhash.Hash{nil})
		require.NotNil(t, plan, "declined: %s", reason)

		fits, _, err := sc.stp.forkSetFits(ctx, forkBytes, nil, &forkPrepared{})
		require.NoError(t, err)
		require.False(t, fits, "the admitted reorg's reservation is charged")

		sc.stp.endReorgReservation()

		fits, _, err = sc.stp.forkSetFits(ctx, forkBytes, nil, &forkPrepared{})
		require.NoError(t, err)
		require.True(t, fits)
	})
}

// cancelOnCloseStore cancels when the last of n readers is closed: the reads are over, and the build is
// in its tail, the wait for the inserters and the freeze.
type cancelOnCloseStore struct {
	blob.Store
	cancel context.CancelFunc
	left   atomic.Int32
}

func (c *cancelOnCloseStore) GetIoReader(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (io.ReadCloser, error) {
	r, err := c.Store.GetIoReader(ctx, key, fileType, opts...)
	if err != nil {
		return nil, err
	}

	return &cancelOnClose{ReadCloser: r, c: c}, nil
}

type cancelOnClose struct {
	io.ReadCloser
	c *cancelOnCloseStore
}

func (r *cancelOnClose) Close() error {
	err := r.ReadCloser.Close()
	if r.c.left.Add(-1) == 0 {
		r.c.cancel()
	}

	return err
}

// A build cancelled after its reads, or during its freeze, ends with the cancellation, not with a frozen
// set: the tail of the build is what a reorg waits for, and the wait is bounded.
func TestPrepareForkBlock_BuildCancelledInItsTailEnds(t *testing.T) {
	f := newForkFixture(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store := &cancelOnCloseStore{Store: f.stp.subtreeStore, cancel: cancel}
	store.left.Store(int32(len(f.block.Subtrees)))
	f.stp.subtreeStore = store

	subtrees := make(map[chainhash.Hash]int)
	for _, st := range f.block.Subtrees {
		subtrees[*st] = len(subtrees)
	}

	set, _, err := f.stp.createTransactionMap(ctx, subtrees, len(subtrees), f.block.TransactionCount, txMapBuild{workers: 1})
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, set)

	// cancelled after the check before the freeze: the freeze itself ends. A build that is not cancelled
	// counts the Err calls; the freeze makes one on entry, one per partition and one after its layout.
	f.stp.subtreeStore = store.Store
	counting := &cancelAfterCtx{Context: context.Background(), n: math.MaxInt32}

	set, _, err = f.stp.createTransactionMap(counting, subtrees, len(subtrees), f.block.TransactionCount, txMapBuild{workers: 1})
	require.NoError(t, err)

	beforeFreeze := counting.calls.Load() - int32(set.Partitions()+2)
	require.Positive(t, beforeFreeze)

	freezeCtx := &cancelAfterCtx{Context: context.Background(), n: beforeFreeze}

	set, _, err = f.stp.createTransactionMap(freezeCtx, subtrees, len(subtrees), f.block.TransactionCount, txMapBuild{workers: 1})
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorContains(t, err, "error freezing transaction map")
	require.Nil(t, set)
}
