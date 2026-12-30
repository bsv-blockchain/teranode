package subtreeprocessor

import (
	"context"
	"fmt"
	"math/rand"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"weak"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// forkLeaves lays out one block of two subtrees of 64 leaves, the first led by the coinbase
// placeholder. Each slot takes a hash of the shared pool with probability overlap, so blocks that
// draw from one pool overlap, and a block that draws the same hash twice holds a duplicate; the
// other slots get hashes nobody else has.
func forkLeaves(r *rand.Rand, pool []chainhash.Hash, overlap float64, fresh *int) [][]chainhash.Hash {
	leaves := [][]chainhash.Hash{{subtreepkg.CoinbasePlaceholderHashValue}, {}}

	for s := range leaves {
		for len(leaves[s]) < 64 {
			if r.Float64() < overlap {
				leaves[s] = append(leaves[s], pool[r.Intn(len(pool))])
				continue
			}

			*fresh++
			leaves[s] = append(leaves[s], chainhash.HashH([]byte(fmt.Sprintf("fork-fresh-%d", *fresh))))
		}
	}

	return leaves
}

// With the lost block probed against the first winner's set alone, and a mask of that set's hashes in
// the union, the delta against the union is exactly what computeReorgDelta finds by reading the lost
// block again: D1 with its indices, D2 in order, and the hits. With one winner the probe is the answer.
func TestReorgScenario_ForkLostDeltaMatchesComputeReorgDelta(t *testing.T) {
	t.Parallel()

	stp, store := newTxMapTestProcessor(t)
	ctx := context.Background()
	pool := randHashes(150, 7)
	fresh := 0
	seed := int64(0)

	for _, winners := range []int{1, 2} {
		for _, oLost := range []float64{0, 0.3, 0.7, 1} {
			for _, oFirst := range []float64{0, 0.5, 1} {
				for _, oSecond := range []float64{0, 0.5, 1} {
					seed++

					t.Run(fmt.Sprintf("winners=%d/lost=%.1f/first=%.1f/second=%.1f", winners, oLost, oFirst, oSecond), func(t *testing.T) {
						r := rand.New(rand.NewSource(seed)) //nolint:gosec // deterministic test data
						lost := storeDeltaBlock(t, store, forkLeaves(r, pool, oLost, &fresh))
						blocks := []*model.Block{storeDeltaBlock(t, store, forkLeaves(r, pool, oFirst, &fresh))}

						if winners == 2 {
							blocks = append(blocks, storeDeltaBlock(t, store, forkLeaves(r, pool, oSecond, &fresh)))
						}

						first, _, err := stp.buildUnionSet(ctx, blocks[:1])
						require.NoError(t, err)

						union, _, err := stp.buildUnionSet(ctx, blocks)
						require.NoError(t, err)

						pre, err := stp.computeReorgDelta(ctx, []*model.Block{lost}, first, 4)
						require.NoError(t, err)

						want, err := stp.computeReorgDelta(ctx, []*model.Block{lost}, union, 4)
						require.NoError(t, err)

						got := pre
						if winners == 2 {
							mask, ok := markFirstSet(ctx, first, union, 4)
							require.True(t, ok)

							got = deriveForkDelta(pre, mask, union, 4)
							require.NotNil(t, got)
						}

						require.Equal(t, want.Hits, got.Hits)
						require.True(t, slices.Equal(want.D1, got.D1), "D1: want %d got %d", len(want.D1), len(got.D1))
						require.True(t, slices.Equal(want.D2, got.D2), "D2: want %d got %d", len(want.D2), len(got.D2))
					})
				}
			}
		}
	}
}

// lostBytesRead is how many bytes have been read from the lost block's subtrees.
func (s *keyLogStore) lostBytesRead(sc *reorgScenario) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	n := 0
	for _, st := range sc.lost.Subtrees {
		n += s.read[*st]
	}

	return n
}

// lostFileBytes is the size of the lost block's subtree files.
func lostFileBytes(t testing.TB, sc *reorgScenario) int {
	t.Helper()

	n := 0

	for _, st := range sc.lost.Subtrees {
		b, err := sc.blobStore.Get(context.Background(), st[:], fileformat.FileTypeSubtree)
		require.NoError(t, err)

		n += len(b)
	}

	return n
}

// reorgReadingTheLostBlock runs the fast path after prepare and returns the bytes it read from the lost
// block's subtrees. The reorg must end as the slow path does.
func reorgReadingTheLostBlock(t *testing.T, cfg reorgScenarioConfig, prepare func(*reorgScenario)) (read, fileBytes int) {
	t.Helper()

	requireReorgEquivalent(t, cfg, slowReference, func(t testing.TB, sc *reorgScenario) error {
		prepare(sc)

		log := logSubtreeReads(sc)
		err := fastReorgPath(t, sc)
		read, fileBytes = log.lostBytesRead(sc), lostFileBytes(t, sc)

		return err
	})

	return read, fileBytes
}

// With the lost block probed while it was the tip, computeReorgDelta's read of every lost subtree goes.
// The conflicting-node read and readEffectiveD1's read stay: they exist without the probe.
func TestReorgScenario_ForkLostDeltaSavesTheReadOfTheLostBlock(t *testing.T) {
	t.Parallel()

	for _, forward := range []int{1, 2} {
		for _, inWinners := range []float64{1, 0.9, 0.2} {
			// `make test` runs one winner with no effective D1 and two winners with most of the lost block
			// D1; heavy tests (`make test-heavy`, the mutant script) run every pair.
			if !heavyTests() && !(forward == 1 && inWinners == 1) && !(forward == 2 && inWinners == 0.2) {
				continue
			}

			t.Run(fmt.Sprintf("forward=%d/lostInWinners=%.1f", forward, inWinners), func(t *testing.T) {
				cfg := smallScenarioConfig()
				cfg.forwardBlocks, cfg.lostInWinners = forward, inWinners

				if inWinners == 1 {
					// nothing of the lost block is raw D1, pending or not
					cfg.lostAlsoPending, cfg.pendingSpendsLost, cfg.pendingChains = 0, 0, 0
				}

				control, fileBytes := reorgReadingTheLostBlock(t, cfg, func(sc *reorgScenario) { sc.prepareForwardSet(t, forward) })
				withDelta, _ := reorgReadingTheLostBlock(t, cfg, func(sc *reorgScenario) { sc.prepareForwardSetWithLostDelta(t, forward) })

				require.Equal(t, control-fileBytes, withDelta, "the delta's read of every lost subtree is gone")

				if inWinners == 1 {
					require.Equal(t, fileBytes, withDelta, "no effective D1: only the conflicting-node read is left, one pass")
				}
			})
		}
	}
}

// A probe for other blocks is not used: the reorg reads the lost block as without one.
func TestReorgScenario_ForkLostDeltaIgnoredForOtherWinners(t *testing.T) {
	t.Parallel()

	cfg := smallScenarioConfig()
	cfg.forwardBlocks = 2

	control, _ := reorgReadingTheLostBlock(t, cfg, func(sc *reorgScenario) { sc.prepareForwardSet(t, 2) })
	other, _ := reorgReadingTheLostBlock(t, cfg, func(sc *reorgScenario) { sc.prepareForwardSetWithLostDelta(t, 1) })

	require.Equal(t, control, other, "the set is of the first winner only: the winners are not taken, nor is the probe")

	// the probe of another lost block, or against another first winner, is not used either
	requireReorgEquivalent(t, cfg, slowReference, func(t testing.TB, sc *reorgScenario) error {
		sc.prepareForwardSetWithLostDelta(t, 2)

		e := forkEntries(sc.stp)[0]
		require.NotNil(t, e.lostDelta(sc.lost, e.txMap, 2))

		l := e.lost
		l.lost = chainhash.Hash{1}
		require.Nil(t, e.lostDelta(sc.lost, e.txMap, 2), "another lost block")

		l.lost, l.first = *sc.lost.Hash(), chainhash.Hash{2}
		require.Nil(t, e.lostDelta(sc.lost, e.txMap, 2), "another first winner")

		// the same lost block under another subtree list: the probe read other subtrees
		l.first = e.blocks[0]
		other, err := model.NewBlock(sc.lost.Header, sc.lost.CoinbaseTx, sc.lost.Subtrees[:len(sc.lost.Subtrees)-1], sc.lost.TransactionCount, sc.lost.SizeInBytes, sc.lost.Height, 0)
		require.NoError(t, err)
		require.Nil(t, e.lostDelta(other, e.txMap, 2), "another subtree list for the lost block")

		e.firstMask = nil
		require.Nil(t, e.lostDelta(sc.lost, e.txMap, 2), "a second winner without the mask")

		return fastReorgPath(t, sc)
	})
}

// The probe is kept only if the lost block is still the tip when it finishes.
func TestReorgScenario_ForkLostDeltaDiscardedWhenTheTipMoves(t *testing.T) {
	t.Parallel()

	requireReorgEquivalent(t, smallScenarioConfig(), slowReference, func(t testing.TB, sc *reorgScenario) error {
		sc.prepareForwardSet(t, 1)

		first := forkEntries(sc.stp)[0]
		first.lost = newForkLostDelta()

		sc.stp.currentBlockHeader.Store(sc.forward[0].Header)
		require.Error(t, sc.stp.probeLostAgainstFirst(context.Background(), first, sc.lost))
		require.Nil(t, first.lost.delta)

		sc.stp.currentBlockHeader.Store(sc.lost.Header)

		return fastReorgPath(t, sc)
	})
}

// waitLostDelta waits until the probe of the lost block has finished.
func waitLostDelta(t *testing.T, l *forkLostDelta) {
	t.Helper()

	select {
	case <-l.done:
	case <-time.After(10 * time.Second):
		require.FailNow(t, "the probe of the lost block did not finish")
	}
}

// preparedAs prepares the competitor and its child through PrepareBlock while the tip's block is
// served, and returns the child's entry once built.
func (f *forkFixture) preparedAs(t *testing.T, lost *model.Block) (competitor, child *forkPrepared, childBlock *model.Block) {
	t.Helper()

	f.serveTip(lost)
	childBlock = f.child(t, f.block.Hash())

	f.stp.PrepareBlock(f.block)
	competitor = waitForkDone(t, f.stp, 1)[0]
	waitLostDelta(t, competitor.lost)

	f.stp.PrepareBlock(childBlock)
	require.Eventually(t, func() bool { e := forkEntries(f.stp); return len(e) == 1 && len(e[0].blocks) == 2 }, 10*time.Second, 5*time.Millisecond)

	return competitor, waitForkDone(t, f.stp, 1)[0], childBlock
}

// The competitor's set is probed with the tip's block, and its child's entry takes the probe with a
// mask of the competitor's hashes, so a reorg onto both has the delta without reading the tip.
func TestForkLostDelta_CompetitorAndChildCarryTheProbe(t *testing.T) {
	f := newForkFixture(t)
	lost := f.child(t, model.GenesisBlockHeader.Hash())

	competitor, child, childBlock := f.preparedAs(t, lost)

	require.True(t, competitor.lost.ready())
	require.Same(t, competitor.lost, child.lost)
	require.NotNil(t, child.firstMask)

	taken, _, _, _ := f.stp.takePreparedFork([]*model.Block{f.block, childBlock})
	require.Same(t, child, taken)

	got := taken.lostDelta(lost, taken.txMap, 2)
	require.NotNil(t, got)

	want, err := f.stp.computeReorgDelta(context.Background(), []*model.Block{lost}, taken.txMap, 2)
	require.NoError(t, err)
	require.Equal(t, want.Hits, got.Hits)
	require.True(t, slices.Equal(want.D1, got.D1))
	require.True(t, slices.Equal(want.D2, got.D2))
}

// A child whose competitor's probe has not finished does not wait for it and does not keep it: the
// probe is stopped and the child is prepared as without one.
func TestForkLostDelta_ChildDoesNotWaitForTheProbe(t *testing.T) {
	f := newForkFixture(t)
	lost := f.child(t, model.GenesisBlockHeader.Hash())

	gate := make(chan struct{})
	client := &blockchain.Mock{}
	client.On("GetBlock", mock.Anything, mock.Anything).Run(func(mock.Arguments) { <-gate }).Return(lost, nil)
	f.stp.blockchainClient = client

	childBlock := f.child(t, f.block.Hash())

	f.stp.PrepareBlock(f.block)
	competitor := waitForkDone(t, f.stp, 1)[0]

	f.stp.PrepareBlock(childBlock)
	require.Eventually(t, func() bool { e := forkEntries(f.stp); return len(e) == 1 && len(e[0].blocks) == 2 }, 10*time.Second, 5*time.Millisecond)

	child := waitForkDone(t, f.stp, 1)[0]
	require.NoError(t, child.err)
	require.Nil(t, child.lost)
	require.Nil(t, child.firstMask)
	require.Error(t, competitor.lost.ctx.Err(), "the probe is stopped")

	close(gate)
	waitLostDelta(t, competitor.lost)
	require.False(t, competitor.lost.ready())
	require.Nil(t, child.lostDelta(lost, child.txMap, 2))
}

// The probe is let go with the slot: when the tip moves and another competitor is hinted, when the
// slot is released, and not while the child's entry still holds it after the competitor's entry is gone.
func TestForkLostDelta_LetGoWithTheSlot(t *testing.T) {
	f := newForkFixture(t)
	lost := f.child(t, model.GenesisBlockHeader.Hash())

	competitor, child, _ := f.preparedAs(t, lost)
	require.NoError(t, competitor.lost.ctx.Err(), "the competitor's entry is gone, its child holds the probe")

	f.stp.releaseForkPrepared()
	require.Error(t, child.lost.ctx.Err())

	// the tip moves: a hint for a competitor of the new tip lets go of the old fork's probe
	f.stp.currentBlockHeader.Store(f.tip)
	f.stp.PrepareBlock(f.block)

	stale := waitForkDone(t, f.stp, 1)[0]
	waitLostDelta(t, stale.lost)

	f.stp.currentBlockHeader.Store(f.block.Header)
	f.stp.PrepareBlock(f.child(t, model.GenesisBlockHeader.Hash()))
	waitForkDone(t, f.stp, 1)
	require.Error(t, stale.lost.ctx.Err())
}

// A probe past its memory gate can hold what it allocated until a GC, after it was cancelled. A take
// or a let-go before it finishes charges its gate's bound: the reorg's gate and the fork gates see it.
func TestForkLostDelta_ARunningProbeIsChargedItsBound(t *testing.T) {
	for _, tc := range []struct {
		name    string
		charged func(f *forkFixture) uint64
	}{
		{"taken by the reorg", func(f *forkFixture) uint64 {
			taken, _, _, _ := f.stp.takePreparedFork([]*model.Block{f.block})
			return taken.keptLostBytes()
		}},
		{"let go with the slot", func(f *forkFixture) uint64 {
			f.stp.releaseForkPrepared()
			f.stp.preparedMu.Lock()
			defer f.stp.preparedMu.Unlock()

			return f.stp.retiredFork[0].lostBytes
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newForkFixture(t)
			lost := f.child(t, model.GenesisBlockHeader.Hash())

			// the probe reads the tip's block after the build: every store read from then on is held
			var heldFrom atomic.Int32

			heldFrom.Store(-1)

			client := &blockchain.Mock{}
			client.On("GetBlock", mock.Anything, mock.Anything).Run(func(mock.Arguments) {
				heldFrom.Store(f.gated.reads.Load())
				f.gated.hold()
			}).Return(lost, nil)
			f.stp.blockchainClient = client

			defer f.gated.release()

			f.stp.PrepareBlock(f.block)
			competitor := waitForkDone(t, f.stp, 1)[0]
			require.Eventually(t, func() bool { h := heldFrom.Load(); return h >= 0 && f.gated.reads.Load() > h }, 10*time.Second, 5*time.Millisecond)

			bound := 3*lost.TransactionCount*forkLostNodeBytes + 4*competitor.txCount*32
			require.Equal(t, bound, tc.charged(f))

			f.gated.release()
			waitLostDelta(t, competitor.lost)
		})
	}

	// on purpose: a probe cancelled by the reorg's own take must still be charged when the reorg reads it
	t.Run("a probe that failed after its gate stays charged its bound", func(t *testing.T) {
		f := newForkFixture(t)
		lost := f.child(t, model.GenesisBlockHeader.Hash())

		var heldFrom atomic.Int32

		heldFrom.Store(-1)

		client := &blockchain.Mock{}
		client.On("GetBlock", mock.Anything, mock.Anything).Run(func(mock.Arguments) {
			heldFrom.Store(f.gated.reads.Load())
			f.gated.hold()
		}).Return(lost, nil)
		f.stp.blockchainClient = client

		defer f.gated.release()

		f.stp.PrepareBlock(f.block)
		competitor := waitForkDone(t, f.stp, 1)[0]
		require.Eventually(t, func() bool { h := heldFrom.Load(); return h >= 0 && f.gated.reads.Load() > h }, 10*time.Second, 5*time.Millisecond)

		bound := 3*lost.TransactionCount*forkLostNodeBytes + 4*competitor.txCount*32

		// the tip moves while the probe reads: it fails after its gate
		f.stp.currentBlockHeader.Store(f.block.Header)
		f.gated.release()
		waitLostDelta(t, competitor.lost)
		require.ErrorContains(t, competitor.lost.err, "tip moved")

		require.Equal(t, bound, competitor.keptLostBytes())

		f.stp.releaseForkPrepared()
		f.stp.preparedMu.Lock()
		defer f.stp.preparedMu.Unlock()

		require.Equal(t, bound, f.stp.retiredFork[0].lostBytes)
	})

	t.Run("the child's first gate charges the running probe", func(t *testing.T) {
		f := newForkFixture(t)
		lost := f.child(t, model.GenesisBlockHeader.Hash())
		childBlock := f.child(t, f.block.Hash())

		// only the probe's reads are held: the child's build reads both blocks' subtrees
		for _, h := range append(slices.Clone(f.block.Subtrees), childBlock.Subtrees...) {
			f.gated.free.Store(string(h.CloneBytes()), struct{}{})
		}

		var heldFrom atomic.Int32

		heldFrom.Store(-1)

		client := &blockchain.Mock{}
		client.On("GetBlock", mock.Anything, mock.Anything).Run(func(mock.Arguments) {
			heldFrom.Store(f.gated.reads.Load())
			f.gated.hold()
		}).Return(lost, nil)
		f.stp.blockchainClient = client

		defer f.gated.release()

		const live = uint64(1 << 20)

		var limit atomic.Int64

		limit.Store(1 << 40)

		old := reorgMemoryStats

		// the child's gate samples the heap with its entry in the slot: take the entry there
		var child atomic.Pointer[forkPrepared]

		reorgMemoryStats = func() (uint64, int64) {
			for _, e := range forkEntries(f.stp) {
				if len(e.blocks) == 2 {
					child.Store(e)
				}
			}

			return live, limit.Load()
		}
		t.Cleanup(func() { reorgMemoryStats = old })

		f.stp.PrepareBlock(f.block)
		competitor := waitForkDone(t, f.stp, 1)[0]
		require.Eventually(t, func() bool { h := heldFrom.Load(); return h >= 0 && f.gated.reads.Load() > h }, 10*time.Second, 5*time.Millisecond)
		require.False(t, competitor.lost.ready())

		// room for the child's set without the probe's bound, not with it
		bound := competitor.lost.gateBytes.Load()
		require.NotZero(t, bound)

		childSet := uint64(2*competitor.txCount) * fastPathSetBytesPerHash
		need := live + competitor.txCount*fastPathSetBytesPerHash + childSet + f.stp.TxCount()*fastPathBytesPerPending
		limit.Store(int64((need+bound/2)/3*4 + 8))

		f.stp.PrepareBlock(childBlock)
		require.Eventually(t, func() bool { return child.Load() != nil }, 10*time.Second, time.Millisecond)

		select {
		case <-child.Load().done:
		case <-time.After(10 * time.Second):
			require.FailNow(t, "the child's build did not end")
		}

		require.ErrorContains(t, child.Load().err, "not enough memory")
	})

	t.Run("the child's first gate went first, the probe refuses at its own", func(t *testing.T) {
		f := newForkFixture(t)
		lost := f.child(t, model.GenesisBlockHeader.Hash())
		childBlock := f.child(t, f.block.Hash())

		// the probe is held after it read the tip, before it stores its bound
		probeGate := make(chan struct{})
		client := &blockchain.Mock{}
		client.On("GetBlock", mock.Anything, mock.Anything).Run(func(mock.Arguments) { <-probeGate }).Return(lost, nil)
		f.stp.blockchainClient = client

		// the child is held in its first gate, after it read the probe's bound and before it cancels the probe
		inGate := make(chan struct{})
		childGate := make(chan struct{})

		var held atomic.Bool

		old := reorgMemoryStats
		reorgMemoryStats = func() (uint64, int64) {
			for _, e := range forkEntries(f.stp) {
				if len(e.blocks) == 2 && held.CompareAndSwap(false, true) {
					close(inGate)
					<-childGate
				}
			}

			return 0, 1 << 40
		}
		t.Cleanup(func() { reorgMemoryStats = old })

		var closeProbe, closeChild sync.Once

		defer closeProbe.Do(func() { close(probeGate) })
		defer closeChild.Do(func() { close(childGate) })

		f.stp.PrepareBlock(f.block)
		competitor := waitForkDone(t, f.stp, 1)[0]
		require.Zero(t, competitor.lost.gateBytes.Load(), "the probe has stored no bound yet")

		f.stp.PrepareBlock(childBlock)
		select {
		case <-inGate:
		case <-time.After(10 * time.Second):
			require.FailNow(t, "the child did not reach its gate")
		}

		closeProbe.Do(func() { close(probeGate) })
		waitLostDelta(t, competitor.lost)
		require.ErrorContains(t, competitor.lost.err, "child's gate went before")
		require.Zero(t, competitor.lost.gateBytes.Load(), "the refused probe holds no bound")

		closeChild.Do(func() { close(childGate) })
		require.NoError(t, waitForkDone(t, f.stp, 1)[0].err)
	})

	t.Run("let go before its gate, it stops there", func(t *testing.T) {
		f := newForkFixture(t)
		lost := f.child(t, model.GenesisBlockHeader.Hash())

		gate := make(chan struct{})
		client := &blockchain.Mock{}
		client.On("GetBlock", mock.Anything, mock.Anything).Run(func(mock.Arguments) { <-gate }).Return(lost, nil)
		f.stp.blockchainClient = client

		f.stp.PrepareBlock(f.block)
		competitor := waitForkDone(t, f.stp, 1)[0]
		f.stp.releaseForkPrepared()

		close(gate)
		waitLostDelta(t, competitor.lost)
		require.ErrorContains(t, competitor.lost.err, "let go before its memory gate")
		require.Zero(t, competitor.lost.gateBytes.Load())
	})
}

// The gate charges append capacity, both copies of D2 and the competitor's set while the probe
// runs, not only the exact-sized D1 copies or the kept result. The gate's rounding leaves 4 to 6
// bytes of slack, so the boundary rows sit 7 bytes under and exactly at the full charge.
func TestReorgScenario_ForkLostDeltaMemoryGateChargesThePeakOfTheDelta(t *testing.T) {
	full := func(n uint64) uint64 { return 8*33 + 3*n*56 + 4*8*32 }

	for _, tc := range []struct {
		name     string
		budget   func(uint64) uint64
		admitted bool
	}{
		{"kept result", func(n uint64) uint64 { return n*56 + 8*32 }, false},
		{"D1 append capacity", func(n uint64) uint64 { return 2*n*56 + 4*8*32 }, false},
		{"D2 append and flat copies", func(n uint64) uint64 { return 3*n*56 + 8*32 }, false},
		{"competitor's set", func(n uint64) uint64 { return full(n) - 7 }, false},
		{"full charge", full, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newForkFixture(t)
			lost := f.child(t, model.GenesisBlockHeader.Hash())
			f.serveTip(lost)

			budget := tc.budget(lost.TransactionCount) + f.stp.TxCount()*fastPathBytesPerPending
			old := reorgMemoryStats
			reorgMemoryStats = func() (uint64, int64) { return 0, int64(budget/3*4 + 8) }
			t.Cleanup(func() { reorgMemoryStats = old })

			f.stp.PrepareBlock(f.block)

			competitor := waitForkDone(t, f.stp, 1)[0]
			require.NoError(t, competitor.err)
			waitLostDelta(t, competitor.lost)

			if tc.admitted {
				require.NoError(t, competitor.lost.err)
				require.True(t, competitor.lost.ready())

				return
			}

			require.False(t, competitor.lost.ready())
			require.ErrorContains(t, competitor.lost.err, "not enough memory")
			require.Nil(t, competitor.lostDelta(f.block, competitor.txMap, 2), "the competitor stays prepared, with no delta for the reorg")
		})
	}
}

// debugLogger records Debugf and Warnf lines; everything else is dropped as by TestLogger.
type debugLogger struct {
	ulogger.TestLogger

	mu    sync.Mutex
	lines []string
}

func (l *debugLogger) Debugf(format string, args ...interface{}) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.lines = append(l.lines, fmt.Sprintf(format, args...))
}

func (l *debugLogger) Warnf(format string, args ...interface{}) {
	l.Debugf(format, args...)
}

func (l *debugLogger) recorded() []string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return append([]string(nil), l.lines...)
}

// Whichever way the probe ends without a delta, it says why: the reorg then reads the lost block, which
// is the slowdown an operator looks into.
func TestForkLostDelta_LogsWhyItDidNotProbe(t *testing.T) {
	tests := map[string]struct {
		setup func(f *forkFixture)
		want  string
	}{
		"the tip cannot be read": {setup: func(f *forkFixture) { f.serveTip(nil) }, want: "cannot read the tip"},
		"no blockchain client":   {setup: func(f *forkFixture) { f.stp.blockchainClient = nil }, want: "no blockchain client"},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f := newForkFixture(t)
			logger := &debugLogger{}
			f.stp.logger = logger
			tc.setup(f)

			f.stp.PrepareBlock(f.block)

			competitor := waitForkDone(t, f.stp, 1)[0]
			waitLostDelta(t, competitor.lost)
			require.Error(t, competitor.lost.err)
			require.Contains(t, strings.Join(logger.recorded(), "\n"), tc.want)
		})
	}
}

// A hash of the first winner that the union lacks cannot happen with sets built from the same blocks, so
// it means something is wrong: the mask and the derivation refuse, and the reorg reads the lost block.
func TestReorgScenario_ForkLostDeltaRefusesWhenTheUnionMissesAHash(t *testing.T) {
	stp, store := newTxMapTestProcessor(t)
	ctx := context.Background()
	pool := randHashes(150, 9)
	fresh := 0
	r := rand.New(rand.NewSource(5)) //nolint:gosec // deterministic test data

	lost := storeDeltaBlock(t, store, forkLeaves(r, pool, 0.5, &fresh))
	first := storeDeltaBlock(t, store, forkLeaves(r, pool, 0.5, &fresh))
	second := storeDeltaBlock(t, store, forkLeaves(r, pool, 0.5, &fresh))

	firstSet, _, err := stp.buildUnionSet(ctx, []*model.Block{first})
	require.NoError(t, err)

	// a union of the second block alone lacks the first's hashes
	secondOnly, _, err := stp.buildUnionSet(ctx, []*model.Block{second})
	require.NoError(t, err)

	mask, ok := markFirstSet(ctx, firstSet, secondOnly, 2)
	require.False(t, ok)
	require.Nil(t, mask)

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	mask, ok = markFirstSet(cancelled, firstSet, firstSet, 2)
	require.False(t, ok)
	require.Nil(t, mask)

	// the child's build logs the broken invariant, and not a cancellation, and keeps no mask
	logger := &debugLogger{}
	stp.logger = logger
	child := &forkPrepared{blocks: []chainhash.Hash{*first.Hash(), *second.Hash()}, txMap: secondOnly}

	stp.markFirstWinner(cancelled, child, firstSet)
	require.Empty(t, logger.recorded(), "a cancelled build is not a broken invariant")

	stp.markFirstWinner(ctx, child, firstSet)
	require.Nil(t, child.firstMask)
	require.Len(t, logger.recorded(), 1)
	require.Contains(t, logger.recorded()[0], "lacks a hash of the competitor's set")

	pre, err := stp.computeReorgDelta(ctx, []*model.Block{lost}, firstSet, 2)
	require.NoError(t, err)
	require.NotEmpty(t, pre.D2)

	// pre.D2 holds hashes of the first block, which this union lacks
	require.Nil(t, deriveForkDelta(pre, make([]atomic.Uint64, (secondOnly.Positions()+63)/64), secondOnly, 2))
}

type cancelDuringMaskScanContext struct {
	context.Context
	cancel context.CancelFunc
	checks atomic.Int32
}

func (c *cancelDuringMaskScanContext) Err() error {
	if c.checks.Add(1) == 3 {
		c.cancel()
	}

	return c.Context.Err()
}

// Cancellation after the scan starts stops it without returning a partial mask.
func TestReorgScenario_ForkLostDeltaStopsFirstSetScanOnCancellation(t *testing.T) {
	set := buildSet(t, randHashes(128, 17), 128, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	scanCtx := &cancelDuringMaskScanContext{Context: ctx, cancel: cancel}
	mask, ok := markFirstSet(scanCtx, set, set, 1)
	require.False(t, ok)
	require.Nil(t, mask)
}

// The tests run the derivation over several chunks of candidates: the concatenation keeps the order.
func TestReorgScenario_ForkLostDeltaKeepsOrderAcrossChunks(t *testing.T) {
	old := forkDeltaChunk
	forkDeltaChunk = 7

	defer func() { forkDeltaChunk = old }()

	stp, store := newTxMapTestProcessor(t)
	pool := randHashes(150, 11)
	fresh := 0

	for seed := int64(1); seed <= 6; seed++ {
		r := rand.New(rand.NewSource(seed)) //nolint:gosec // deterministic test data
		lost := storeDeltaBlock(t, store, forkLeaves(r, pool, 0.4, &fresh))
		blocks := []*model.Block{
			storeDeltaBlock(t, store, forkLeaves(r, pool, 0.5, &fresh)),
			storeDeltaBlock(t, store, forkLeaves(r, pool, 0.5, &fresh)),
		}

		requireDerivedMatches(t, stp, lost, blocks)
	}
}

// The two winners share a subtree: its root is one key, read once into the union, and its hashes belong to
// both blocks.
func TestReorgScenario_ForkLostDeltaWithASubtreeBothWinnersHold(t *testing.T) {
	stp, store := newTxMapTestProcessor(t)
	pool := randHashes(150, 13)
	fresh := 0

	for seed := int64(1); seed <= 6; seed++ {
		r := rand.New(rand.NewSource(seed)) //nolint:gosec // deterministic test data
		lost := storeDeltaBlock(t, store, forkLeaves(r, pool, 0.6, &fresh))
		firstLeaves := forkLeaves(r, pool, 0.5, &fresh)
		secondLeaves := [][]chainhash.Hash{forkLeaves(r, pool, 0.5, &fresh)[0], firstLeaves[1]}

		first, second := storeDeltaBlock(t, store, firstLeaves), storeDeltaBlock(t, store, secondLeaves)
		require.Equal(t, *first.Subtrees[1], *second.Subtrees[1], "one root in both blocks")

		requireDerivedMatches(t, stp, lost, []*model.Block{first, second})
	}
}

// requireDerivedMatches checks the derivation for two winners against computeReorgDelta over the union.
func requireDerivedMatches(t *testing.T, stp *SubtreeProcessor, lost *model.Block, blocks []*model.Block) {
	t.Helper()

	ctx := context.Background()

	first, _, err := stp.buildUnionSet(ctx, blocks[:1])
	require.NoError(t, err)

	union, _, err := stp.buildUnionSet(ctx, blocks)
	require.NoError(t, err)

	pre, err := stp.computeReorgDelta(ctx, []*model.Block{lost}, first, 4)
	require.NoError(t, err)

	want, err := stp.computeReorgDelta(ctx, []*model.Block{lost}, union, 4)
	require.NoError(t, err)

	mask, ok := markFirstSet(ctx, first, union, 4)
	require.True(t, ok)

	got := deriveForkDelta(pre, mask, union, 4)
	require.NotNil(t, got)
	require.Greater(t, len(want.D1), 14, "several chunks")
	require.Equal(t, want.Hits, got.Hits)
	require.True(t, slices.Equal(want.D1, got.D1))
	require.True(t, slices.Equal(want.D2, got.D2))
	require.Equal(t, len(got.D1), cap(got.D1), "D1 is sized to the chunks, not grown by append: the gate charges capacity")
}

// heldByTheEntry is where the test keeps a hold, on the heap, as an entry's cancel is kept.
var heldByTheEntry context.CancelFunc

// An entry holds the probe through a closure that must not keep its result alive: a child that drops the
// probe because its gate failed keeps the closure for the entry's life.
func TestForkLostDelta_HoldDoesNotKeepTheResultAlive(t *testing.T) {
	l := newForkLostDelta()
	l.delta = &reorgDelta{D1: make([]reorgDeltaNode, 1000)}
	hold := l.holdBy(func() {})
	heldByTheEntry = hold
	w := weak.Make(l.delta)

	l = nil

	for range 3 {
		runtime.GC()
	}

	require.Nil(t, w.Value(), "the delta is let go while the hold is alive")

	heldByTheEntry()
	heldByTheEntry = nil
}
