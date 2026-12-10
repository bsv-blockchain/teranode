package subtreeprocessor

import (
	"context"
	"fmt"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/settings"
	blockchainoptions "github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util/testutil/blobfault"
	"github.com/stretchr/testify/require"
)

// These tests pin the scenario builder that the issue 2269 reorg tests and benchmarks share, and
// through it the order today's slow path produces for a fork reorg of one block back and two
// forward (design section 1): the transactions only the lost block had, in its order, then the
// pending transactions the winning blocks do not contain, in their order.

func smallScenarioConfig() reorgScenarioConfig {
	return reorgScenarioConfig{
		seed:              1,
		pending:           2000,
		lost:              1000,
		lostInWinners:     0.9,
		pendingInWinners:  0.3,
		winnerOnly:        50,
		forwardBlocks:     2,
		lostAlsoPending:   5,
		pendingChains:     40,
		pendingSpendsLost: 20,
		subtreeSize:       64,
	}
}

func TestReorgScenario_SetsMatchTheConfig(t *testing.T) {
	sc := newReorgScenario(t, smallScenarioConfig())

	require.Len(t, sc.pendingOrder(), 2000)
	require.Len(t, sc.lostOrder(), 1000)
	require.Len(t, sc.forward, 2)
	require.Len(t, sc.rawD1(), 100, "10% of the lost block is not in the winners")
	require.Len(t, sc.hits(), 600, "30% of the pending set is in the winners")

	inPending := 0
	for _, h := range sc.rawD1() {
		if sc.inPending(h) {
			inPending++
		}
	}

	require.Equal(t, 5, inPending, "lostAlsoPending transactions are in the lost block and pending, not in the winners")
}

func TestReorgScenario_StartsValid(t *testing.T) {
	sc := newReorgScenario(t, smallScenarioConfig())

	requireAssemblyValid(t, sc.stp, sc.onChainBefore)
	require.Equal(t, sc.lost.Header.Hash(), sc.stp.GetCurrentBlockHeader().Hash())
	require.Equal(t, sc.pendingOrder(), txHashes(assemblyNodes(sc.stp)))
}

// configuredWinners is how many transactions the winning blocks hold: the lost ones they share,
// the hits and the winner-only ones.
func configuredWinners(cfg reorgScenarioConfig) int {
	return int(math.Round(float64(cfg.lost)*cfg.lostInWinners)) +
		int(math.Round(float64(cfg.pending)*cfg.pendingInWinners)) + cfg.winnerOnly
}

// The order, the marks and the maps of a fork reorg do not depend on the tx map backend, how many
// blocks the winner has, where the hits sit, or which remainder branch runs (node by node below the
// parallel threshold, parallel insert and compaction at or above it).
func TestReorgScenario_SlowPathKeepsTheOrder(t *testing.T) {
	type shape struct {
		name          string
		diskTxMap     bool
		forwardBlocks int
		hitsAtFront   bool
		parallel      bool
	}

	shapes := []shape{
		{name: "in-memory map", forwardBlocks: 2},
		{name: "disk map", diskTxMap: true, forwardBlocks: 2},
	}

	for _, forwardBlocks := range []int{1, 2, 3} {
		for _, hitsAtFront := range []bool{false, true} {
			for _, parallel := range []bool{false, true} {
				shapes = append(shapes, shape{
					name:          fmt.Sprintf("forward blocks %d, hits at front %t, parallel remainder %t", forwardBlocks, hitsAtFront, parallel),
					forwardBlocks: forwardBlocks,
					hitsAtFront:   hitsAtFront,
					parallel:      parallel,
				})
			}
		}
	}

	for _, tc := range shapes {
		t.Run(tc.name, func(t *testing.T) {
			cfg := smallScenarioConfig()
			cfg.diskTxMap = tc.diskTxMap
			cfg.forwardBlocks = tc.forwardBlocks
			cfg.hitsAtFront = tc.hitsAtFront

			if tc.parallel {
				cfg.parallelThreshold = 1
			}

			sc := newReorgScenario(t, cfg)

			// A reorder of the winners must not shrink them, or the hits among them.
			require.Len(t, sc.winnerIDs, configuredWinners(cfg), "the winners the config asks for")
			require.Len(t, sc.hits(), int(math.Round(float64(cfg.pending)*cfg.pendingInWinners)), "the hits the config asks for")

			logger := &phaseLogger{}
			sc.stp.logger = logger

			require.NoError(t, sc.run(t))

			branch, other := "remainder_add_nodes", "remainder_map_insert"
			if tc.parallel {
				branch, other = other, branch
			}

			require.Contains(t, logger.phases("reorgBlocks"), branch, "the remainder pass ran the branch under test")
			require.NotContains(t, logger.phases("reorgBlocks"), other)

			require.Equal(t, sc.forward[len(sc.forward)-1].Header.Hash(), sc.stp.GetCurrentBlockHeader().Hash())
			requireAssemblyValid(t, sc.stp, sc.onChainAfter)
			require.Equal(t, sc.expectedOrderAfter(), txHashes(assemblyNodes(sc.stp)),
				"effective D1 in the lost block's order, then the pending set minus the winners in its order")
			require.Equal(t, len(sc.expectedOrderAfter()), sc.stp.GetCurrentTxMap().Length(), "the tx map holds exactly what the subtrees hold")
			require.Zero(t, sc.stp.GetRemoveMapLength())
			require.ElementsMatch(t, sc.rawD1(), sc.utxo.marked(false))
			require.ElementsMatch(t, sc.winnerNotLost(), sc.utxo.marked(true))
		})
	}
}

func TestReorgScenario_SlowPathMarks(t *testing.T) {
	sc := newReorgScenario(t, smallScenarioConfig())

	require.NoError(t, sc.run(t))

	require.ElementsMatch(t, sc.rawD1(), sc.utxo.marked(false), "raw D1 is marked not on the longest chain")
	require.ElementsMatch(t, sc.winnerNotLost(), sc.utxo.marked(true), "D2, the winners minus the lost block, is marked on the longest chain")
}

func TestReorgScenario_IsDeterministic(t *testing.T) {
	a := newReorgScenario(t, smallScenarioConfig())
	b := newReorgScenario(t, smallScenarioConfig())

	require.Equal(t, a.pendingOrder(), b.pendingOrder())
	require.Equal(t, a.lostOrder(), b.lostOrder())
	require.Equal(t, a.lost.Header.Hash(), b.lost.Header.Hash())
}

func txHashes(nodes []subtreepkg.Node) []chainhash.Hash {
	out := make([]chainhash.Hash, 0, len(nodes))

	for _, n := range nodes {
		if n.Hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) {
			continue
		}

		out = append(out, n.Hash)
	}

	return out
}

func TestReorgScenario_IntakeFeedsTheQueueAtItsRate(t *testing.T) {
	sc := newReorgScenario(t, smallScenarioConfig())

	const tps = 100_000

	start := time.Now()
	stop := sc.startIntake(tps)

	require.Eventually(t, func() bool { return sc.stp.QueueLength() > 0 }, 10*time.Second, 5*time.Millisecond)

	sent := stop()
	elapsed := time.Since(start)

	require.Positive(t, sent, "intake sends while it runs")
	// One batch of slack: the ticker sends a batch per 1000/tps seconds and drops ticks when late.
	require.LessOrEqual(t, sent, int(tps*elapsed.Seconds())+1000, "and not faster than its rate")
	require.Equal(t, int64(sent), sc.stp.QueueLength(), "nothing dequeues while the processor is not started")
}

func TestReorgScenario_SkipStoreMarksCountsThem(t *testing.T) {
	cfg := smallScenarioConfig()
	cfg.skipStoreMarks = true
	sc := newReorgScenario(t, cfg)

	require.NoError(t, sc.run(t))

	require.Equal(t, len(sc.rawD1()), sc.utxo.markCount(false))
	require.Equal(t, len(sc.winnerNotLost()), sc.utxo.markCount(true))
	require.Empty(t, sc.utxo.marked(true), "counted, not recorded")
}

// inAssemblyParentEdges counts the transactions in assembly with a parent that is also in assembly.
func inAssemblyParentEdges(stp *SubtreeProcessor) int {
	nodes := txHashes(assemblyNodes(stp))
	inAssembly := make(map[chainhash.Hash]struct{}, len(nodes))

	for _, h := range nodes {
		inAssembly[h] = struct{}{}
	}

	edges := 0

	for _, h := range nodes {
		p, ok := stp.GetCurrentTxMap().Get(h)
		if !ok {
			continue
		}

		for _, parent := range p.ParentTxHashes {
			if _, ok := inAssembly[parent]; ok {
				edges++
			}
		}
	}

	return edges
}

// The order oracle can only catch an ordering bug if some transactions in assembly have parents in
// assembly: pending chains, and pending children of lost-block transactions (D1 must come first).
func TestReorgScenario_HasParentEdgesInsideTheAssembly(t *testing.T) {
	sc := newReorgScenario(t, smallScenarioConfig())
	require.Positive(t, inAssemblyParentEdges(sc.stp), "before the reorg")

	require.NoError(t, sc.run(t))
	require.Greater(t, inAssemblyParentEdges(sc.stp), 20, "after the reorg the D1 parents are in assembly too")
}

// The winning blocks are what the network accepted, so a chain child is never before its parent,
// in the same block or in an earlier one. The blocks are consecutive slices of the winners.
func TestReorgScenario_WinningBlocksPutEachChainChildAfterItsParent(t *testing.T) {
	cfg := smallScenarioConfig()
	cfg.hitsAtFront = true
	cfg.forwardBlocks = 4

	for seed := uint64(1); seed <= 20; seed++ {
		cfg.seed = seed
		sc := newReorgScenario(t, cfg)
		require.Equal(t, configuredWinners(cfg), len(sc.winnerIDs), "seed %d: parent ordering preserves every winner", seed)

		position := make(map[scenarioID]int, len(sc.winnerIDs))
		for i, id := range sc.winnerIDs {
			position[id] = i
		}

		chained := 0

		for i, id := range sc.winnerIDs {
			extra, ok := sc.extraParent[id]
			if !ok {
				continue
			}

			parentPos, inWinners := position[extra.parent]
			if !inWinners {
				continue
			}

			chained++

			require.Less(t, parentPos, i, "seed %d: a chain child comes after its parent", seed)
		}

		require.Positive(t, chained, "seed %d: the winners hold chains", seed)
	}
}

func TestReorgScenario_OracleCatchesAParentMovedAfterItsChild(t *testing.T) {
	sc := newReorgScenario(t, smallScenarioConfig())
	require.NoError(t, sc.run(t))

	nodes := assemblyNodes(sc.stp)
	txMap := sc.stp.GetCurrentTxMap()
	position := make(map[chainhash.Hash]int, len(nodes))

	for i, n := range nodes {
		position[n.Hash] = i
	}

	for i, n := range nodes {
		p, ok := txMap.Get(n.Hash)
		if !ok {
			continue
		}

		for _, parent := range p.ParentTxHashes {
			at, inAssembly := position[parent]
			if !inAssembly {
				continue
			}

			moved := slices.Clone(nodes)
			parentNode := moved[at]
			moved = slices.Delete(moved, at, at+1)
			moved = slices.Insert(moved, i, parentNode) // the child is now at i-1, the parent at i

			require.ErrorContains(t, checkAssemblyOrder(moved, txMap.Get, sc.onChainAfter), "before its parent")

			return
		}
	}

	t.Fatal("no transaction in assembly has a parent in assembly")
}

// The cases below are the ones plan PR 6 (the in-place fast path) must match today's slow path on,
// each pinned here on the slow path (design section 5, equivalence items 1 to 10). They run through
// reorgBlocks, so the fast path's differential test reuses the scenario configs unchanged.

func removeMapScenarioConfig() reorgScenarioConfig {
	cfg := smallScenarioConfig()
	cfg.removeMapPending = 20
	cfg.removeMapHits = 10
	cfg.removeMapLost = 3
	cfg.removeMapD1 = 5

	return cfg
}

// A transaction in the removeMap (pending, a hit, X or lost-block only) is absent from the assembly
// and the tx map afterwards, and its removeMap entry is consumed.
func TestReorgScenario_SlowPathConsumesRemoveMapEntries(t *testing.T) {
	for _, parallel := range []bool{false, true} {
		name := map[bool]string{false: "sequential remainder", true: "parallel remainder"}[parallel]

		t.Run(name, func(t *testing.T) {
			cfg := removeMapScenarioConfig()
			if parallel {
				cfg.parallelThreshold = 1
			}

			sc := newReorgScenario(t, cfg)
			require.Len(t, sc.removeIDs, 38)
			require.Equal(t, 38, sc.stp.GetRemoveMapLength(), "every chosen transaction is in the removeMap before the reorg")

			require.NoError(t, sc.run(t))

			requireAssemblyValid(t, sc.stp, sc.onChainAfter)
			require.Equal(t, sc.expectedOrderAfter(), txHashes(assemblyNodes(sc.stp)))
			require.Equal(t, sc.expectedRemoveMapLength(), sc.stp.GetRemoveMapLength(), "every entry is consumed")

			txMap := sc.stp.GetCurrentTxMap()
			require.Equal(t, len(sc.expectedOrderAfter()), txMap.Length())

			for _, id := range sc.removeIDs {
				require.False(t, txMap.Exists(sc.hash(id)), "removed transaction %x is out of the tx map", id)
				require.NotContains(t, txHashes(assemblyNodes(sc.stp)), sc.hash(id))
			}

			require.ElementsMatch(t, sc.expectedMarkFalse(), sc.utxo.marked(false),
				"a removed lost-block transaction is not marked: the marks cover what the assembly still holds")
			require.Less(t, len(sc.expectedMarkFalse()), len(sc.rawD1()))
			require.ElementsMatch(t, sc.winnerNotLost(), sc.utxo.marked(true))
		})
	}
}

// Pending children of the lost block's coinbase are deleted with it and every other pending
// transaction keeps its order. Their removeMap entries stay: removeCoinbaseUtxos adds them and then
// takes the children out of the subtrees itself, so no remainder pass meets them.
func TestReorgScenario_SlowPathRemovesCoinbaseChildren(t *testing.T) {
	cfg := smallScenarioConfig()
	cfg.coinbaseChildren = 4
	sc := newReorgScenario(t, cfg)

	require.Equal(t, sc.pendingOrder(), txHashes(assemblyNodes(sc.stp)), "the children are pending before the reorg")
	requireAssemblyValid(t, sc.stp, sc.onChainBefore)

	require.NoError(t, sc.run(t))

	requireAssemblyValid(t, sc.stp, sc.onChainAfter)
	require.Equal(t, sc.expectedOrderAfter(), txHashes(assemblyNodes(sc.stp)))
	require.Equal(t, len(sc.expectedOrderAfter()), sc.stp.GetCurrentTxMap().Length())
	// This pins a quirk, not a rule: the entries are left behind. A fast path may legitimately clean
	// them up, and this assertion, which is all that kills the coinbase_children_stay_in_subtrees
	// mutant, then moves with it.
	require.Equal(t, 4, sc.stp.GetRemoveMapLength(), "one leftover removeMap entry per coinbase child")

	for _, tx := range sc.cbChildTxs {
		h := *tx.TxIDChainHash()

		require.False(t, sc.stp.GetCurrentTxMap().Exists(h))
		require.NotContains(t, txHashes(assemblyNodes(sc.stp)), h)
		require.True(t, sc.stp.removeMap.Exists(h))

		_, err := sc.utxo.Get(t.Context(), &h)
		require.Error(t, err, "the child is deleted from the UTXO store")
	}

	_, err := sc.utxo.Get(t.Context(), sc.lost.CoinbaseTx.TxIDChainHash())
	require.Error(t, err, "and so is B's coinbase")

	require.ElementsMatch(t, sc.winnerNotLost(), sc.utxo.marked(true))
}

// A pending hash sitting twice in the subtrees is built once, at its first position, and both
// copies of a hit are dropped, below and above the parallel threshold alike.
func TestReorgScenario_SlowPathLeavesADuplicatePendingHashOnce(t *testing.T) {
	for _, parallel := range []bool{false, true} {
		name := map[bool]string{false: "sequential remainder", true: "parallel remainder"}[parallel]

		t.Run(name, func(t *testing.T) {
			cfg := smallScenarioConfig()
			cfg.duplicateInPending = 6

			if parallel {
				cfg.parallelThreshold = 1
			}

			sc := newReorgScenario(t, cfg)
			require.Len(t, sc.dupIDs, 6)

			logger := &phaseLogger{}
			sc.stp.logger = logger

			before := txHashes(assemblyNodes(sc.stp))
			require.Len(t, before, len(sc.pendingOrder())+6, "the duplicates are in the subtrees before the reorg")

			require.NoError(t, sc.run(t))

			branch := map[bool]string{false: "remainder_add_nodes", true: "remainder_map_insert"}[parallel]
			require.Contains(t, logger.phases("reorgBlocks"), branch)

			after := txHashes(assemblyNodes(sc.stp))
			requireAssemblyValid(t, sc.stp, sc.onChainAfter)
			require.Equal(t, sc.expectedOrderAfter(), after, "each duplicate is left once, at its first position, or not at all when it is a hit")
			require.Equal(t, len(after), sc.stp.GetCurrentTxMap().Length())

			survivors := 0

			for _, id := range sc.dupIDs {
				if !sc.inWinners(sc.hash(id)) {
					survivors++
					require.Equal(t, 1, countHash(after, sc.hash(id)))
				} else {
					require.Zero(t, countHash(after, sc.hash(id)))
				}
			}

			require.Equal(t, 3, survivors)
		})
	}
}

func countHash(hashes []chainhash.Hash, h chainhash.Hash) int {
	n := 0

	for _, x := range hashes {
		if x == h {
			n++
		}
	}

	return n
}

// An empty forward block returns before resetSubtreeState, so the last forward block with subtrees
// resizes, or the last move-back when none has any; every earlier step stays at 1M leaves.
func TestReorgScenario_SlowPathWithEmptyForwardBlocks(t *testing.T) {
	for _, tc := range []struct {
		name          string
		first, last   bool
		forwardBlocks int
		wantSize      int
		noWinners     bool
		extraBack     bool
	}{
		{"empty first", true, false, 2, 64, false, false},
		{"empty first, one block with winners", true, false, 1, 64, false, false},
		{"empty last", false, true, 2, 64, false, false},
		{"empty last, one block with winners", false, true, 1, 64, false, false},
		{"empty first and last", true, true, 2, 64, false, false},
		{"every forward block empty", true, true, 0, 64, true, false},
		{"every forward block empty, two blocks back", true, true, 0, 64, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := smallScenarioConfig()
			cfg.forwardBlocks = tc.forwardBlocks
			cfg.emptyForwardFirst, cfg.emptyForwardLast = tc.first, tc.last

			var (
				scPtr    atomic.Pointer[reorgScenario]
				storeErr *atomic.Pointer[error]
			)

			if tc.noWinners {
				cfg.noWinnerBlocks, cfg.lostInWinners, cfg.pendingInWinners, cfg.winnerOnly = true, 0, 0, 0
				cfg.storeConsumer, storeErr = storingConsumer(&scPtr)
			}
			sc := newReorgScenario(t, cfg)
			scPtr.Store(sc)

			require.Len(t, sc.forward, tc.forwardBlocks+btoi(tc.first)+btoi(tc.last))

			if tc.first {
				require.Empty(t, sc.forward[0].Subtrees)
			}

			if tc.last {
				require.Empty(t, sc.forward[len(sc.forward)-1].Subtrees)
			}

			// The open subtree's size at each progress beat: the beat after a step shows what that
			// step left behind.
			sizeAfter := map[chainhash.Hash]int{}
			sizesAtTip := []int{}
			tip := *sc.stp.currentBlockHeader.Load().Hash()

			sc.stp.SetProgressHook(func() {
				h := *sc.stp.currentBlockHeader.Load().Hash()
				if _, ok := sizeAfter[h]; !ok {
					sizeAfter[h] = sc.stp.GetCurrentSubtree().Size()
				}

				if h == tip {
					sizesAtTip = append(sizesAtTip, sc.stp.GetCurrentSubtree().Size())
				}
			})

			back := []*model.Block{sc.lost}

			if tc.extraBack {
				// An empty block on top of the lost one, moved back first.
				top := &model.Block{
					Height:           sc.lost.Height + 1,
					Header:           childHeader(sc.lost.Header, 777),
					CoinbaseTx:       scenarioCoinbase(t, sc.lost.Height+1, 777, 1),
					TransactionCount: 1,
					SizeInBytes:      200,
					Subtrees:         []*chainhash.Hash{},
				}
				require.NoError(t, sc.client.AddBlock(t.Context(), top, "", blockchainoptions.WithMinedSet(true)))
				sc.stp.InitCurrentBlockHeader(top.Header)
				tip = *top.Header.Hash()

				back = []*model.Block{top, sc.lost}
			}

			require.NoError(t, sc.stp.reorgBlocks(t.Context(), back, sc.forward))

			lastWithSubtrees := -1

			for i, block := range sc.forward {
				if len(block.Subtrees) > 0 {
					lastWithSubtrees = i
				}
			}

			// The steps before the resizing one leave 1M-leaf subtrees.
			for i, block := range sc.forward[:max(lastWithSubtrees, 0)] {
				require.Equal(t, 1<<20, sizeAfter[*block.Header.Hash()], "forward step %d is not the resizing one", i)
			}

			if tc.extraBack {
				// The header moves back only after the last move-back, so these beats are all before it.
				require.Contains(t, sizesAtTip, 1<<20, "a move-back that is not the last one is rebuilt")
			}

			require.Equal(t, sc.forward[len(sc.forward)-1].Header.Hash(), sc.stp.GetCurrentBlockHeader().Hash())
			requireAssemblyValid(t, sc.stp, sc.onChainAfter)
			require.Equal(t, sc.expectedOrderAfter(), txHashes(assemblyNodes(sc.stp)))
			require.Equal(t, len(sc.expectedOrderAfter()), sc.stp.GetCurrentTxMap().Length())
			require.Zero(t, sc.stp.GetRemoveMapLength())
			require.ElementsMatch(t, sc.expectedMarkFalse(), sc.utxo.marked(false))
			require.ElementsMatch(t, sc.winnerNotLost(), sc.utxo.marked(true))

			for _, block := range sc.forward {
				_, err := sc.utxo.Get(t.Context(), block.CoinbaseTx.TxIDChainHash())
				require.NoError(t, err, "every forward block's coinbase is created, an empty block's too")
			}

			// Only this size kills the forward_resize_on_last_block_only mutant.
			require.Equal(t, tc.wantSize, sc.stp.GetCurrentSubtree().Size(), "the subtree size the reorg leaves behind")

			if tc.noWinners {
				// The move-back's subtrees are the first write the reorg's store wait sees: each must
				// be readable, with its meta, and hold its leaves. release() drains the consumer.
				type chainedSubtree struct {
					root   chainhash.Hash
					length int
				}

				var chained []chainedSubtree

				for _, st := range sc.stp.GetChainedSubtrees() {
					chained = append(chained, chainedSubtree{*st.RootHash(), st.Length()})
				}

				require.NotEmpty(t, chained)
				sc.release()
				require.Nil(t, storeErr.Load(), "the store consumer failed a write")

				for i, st := range chained {
					root := st.root[:]

					subtreeBytes, err := sc.blobStore.Get(t.Context(), root, fileformat.FileTypeSubtree)
					require.NoError(t, err, "chained subtree %d is not in the store", i)

					stored, err := subtreepkg.NewSubtreeFromBytes(subtreeBytes)
					require.NoError(t, err)
					require.Equal(t, tc.wantSize, stored.Length(), "chained subtree %d leaf count", i)
					require.Equal(t, st.length, stored.Length())

					metaBytes, err := sc.blobStore.Get(t.Context(), root, fileformat.FileTypeSubtreeMeta)
					require.NoError(t, err, "chained subtree %d has no meta in the store", i)

					_, err = subtreepkg.NewSubtreeMetaFromBytes(stored, metaBytes)
					require.NoError(t, err)
				}
			}
		})
	}
}

// A nil forward block is rejected before the move-back changes anything: an error, not a panic,
// and the lost block's coinbase is still in the UTXO store.
func TestReorgScenario_SlowPathRejectsNilForwardBlock(t *testing.T) {
	sc := newReorgScenario(t, smallScenarioConfig())

	require.NotPanics(t, func() {
		err := sc.stp.reorgBlocks(t.Context(), []*model.Block{sc.lost}, []*model.Block{sc.forward[0], nil})
		require.Error(t, err)
		require.Contains(t, err.Error(), "moveForward block 1 is nil")
		require.NotContains(t, err.Error(), "moveBackBlock")
	})

	_, err := sc.utxo.Get(t.Context(), sc.lost.CoinbaseTx.TxIDChainHash())
	require.NoError(t, err, "nothing was moved back, so the lost block's coinbase is not deleted")
}

func btoi(b bool) int {
	if b {
		return 1
	}

	return 0
}

// The head drain places a batch queued before the reorg after the pending set, and each forward step
// drains the queue after its remainder pass, filtering what its block mined. The mid-reorg arrival
// is injected at the progress beat before the second forward block, so it is deterministic.
func TestReorgScenario_SlowPathDrainsTheQueueAroundTheReorg(t *testing.T) {
	sc := newReorgScenario(t, smallScenarioConfig())
	require.Zero(t, sc.stp.settings.BlockAssembly.DoubleSpendWindow, "with a window the drains would hold recent batches back")

	// Every batch is stamped a millisecond before any drain, so each drain is free to take it.
	enqueueAt := time.Now()
	sc.stp.queue.clock = fixedClock{t: enqueueAt}
	sc.stp.clock = fixedClock{t: enqueueAt.Add(time.Millisecond)}

	var (
		nodes    []subtreepkg.Node
		inpoints []*subtreepkg.TxInpoints
	)

	add := func(node subtreepkg.Node, p subtreepkg.TxInpoints) {
		nodes = append(nodes, node)
		inpoints = append(inpoints, &p)
	}

	newTx := func(k int) (scenarioID, chainhash.Hash) {
		id := kindIntake | scenarioID(1<<30+k)
		add(subtreepkg.Node{Hash: sc.hash(id), Fee: 200, SizeInBytes: 250}, voutZeroInpoints(sc.confirmedParent(id)))

		return id, sc.hash(id)
	}

	// Queued before the reorg: a lost-block transaction no one else has, new transactions and one
	// that is also in the removeMap.
	d1Queued := sc.rawD1()[0]
	require.False(t, sc.inPending(d1Queued))

	for _, id := range sc.lostIDs {
		if sc.hash(id) == d1Queued {
			tx := sc.tx(t, id)
			add(tx.node, tx.inpoints)

			break
		}
	}

	wantTail := []chainhash.Hash{d1Queued}

	for k := range 40 {
		_, h := newTx(k)
		wantTail = append(wantTail, h)
	}

	_, removed := newTx(40)
	require.NoError(t, sc.stp.removeMap.Put(removed, 1))

	sc.stp.AddBatch(nodes, inpoints)

	// Arriving between the two forward steps: new transactions, each next to one the second forward
	// block mined.
	secondBlock := sc.winnerIDs[len(sc.winnerIDs)/2:]
	minedInSecond := make([]scenarioID, 0, 5)

	for _, id := range secondBlock {
		if id.kind() == kindWinnerOnly && len(minedInSecond) < 5 {
			minedInSecond = append(minedInSecond, id)
		}
	}

	require.Len(t, minedInSecond, 5)

	nodes, inpoints = nil, nil

	var arrivals []chainhash.Hash

	for k := range 5 {
		_, h := newTx(100 + k)
		arrivals = append(arrivals, h)

		tx := sc.tx(t, minedInSecond[k])
		add(tx.node, tx.inpoints)
	}

	fired := beforeForwardBlockOn(sc.stp, sc.forward[0].Header, func() { sc.stp.AddBatch(nodes, inpoints) })

	require.NoError(t, sc.run(t))
	require.True(t, *fired, "the batch arrived between the forward steps")

	after := txHashes(assemblyNodes(sc.stp))
	requireAssemblyValid(t, sc.stp, sc.onChainAfter)

	effectiveD1 := filter(sc.lostOrder(), func(h chainhash.Hash) bool {
		return !sc.inWinners(h) && !sc.inPending(h) && h != d1Queued
	})
	want := append(effectiveD1, filter(sc.pendingOrder(), func(h chainhash.Hash) bool { return !sc.inWinners(h) })...)
	want = append(want, wantTail...)
	want = append(want, arrivals...)

	require.Equal(t, want, after, "effective D1, the pending set, the head-drained batch in queue order (the lost-block "+
		"transaction keeps its queue position), then the batch that arrived between the steps, in order")

	for _, id := range minedInSecond {
		require.NotContains(t, after, sc.hash(id), "a queued transaction the second forward block mined is filtered out")
	}

	require.NotContains(t, after, removed)
	require.Zero(t, sc.stp.QueueLength(), "the last forward step drained everything")
	require.Equal(t, len(after), sc.stp.GetCurrentTxMap().Length())
	require.Zero(t, sc.stp.GetRemoveMapLength(), "the queued transaction in the removeMap was consumed")
	require.ElementsMatch(t, sc.rawD1(), sc.utxo.marked(false), "the queued lost-block transaction is in the assembly, so it is marked like the rest of raw D1")
}

// Transactions that arrive during the reorg are never lost or placed twice: what the drains took
// follows the remainder in send order, and the rest is still queued, in send order too.
func TestReorgScenario_SlowPathKeepsEveryTransactionSentDuringTheReorg(t *testing.T) {
	sc := newReorgScenario(t, smallScenarioConfig())
	require.Zero(t, sc.stp.settings.BlockAssembly.DoubleSpendWindow)

	stop := sc.startIntake(50_000)
	require.Eventually(t, func() bool { return sc.stp.QueueLength() > 0 }, 5*time.Second, time.Millisecond)

	require.NoError(t, sc.run(t))

	sent := stop()
	after := txHashes(assemblyNodes(sc.stp))
	requireAssemblyValid(t, sc.stp, sc.onChainAfter)

	prefix := sc.expectedOrderAfter()
	require.Equal(t, prefix, after[:len(prefix)])

	arrived := after[len(prefix):]
	require.NotEmpty(t, arrived)

	for i, h := range arrived {
		require.Equal(t, sc.hash(kindIntake|scenarioID(i)), h, "arrivals follow in the order they were sent")
	}

	require.Equal(t, int64(sent-len(arrived)), sc.stp.QueueLength(), "everything else is still queued")
	require.Equal(t, len(after), sc.stp.GetCurrentTxMap().Length())

	// The undrained tail is exactly the rest, in send order: drain it and compare every hash.
	require.NoError(t, sc.stp.dequeueDuringBlockMovement(nil, nil, nil, true))
	require.Zero(t, sc.stp.QueueLength())

	all := txHashes(assemblyNodes(sc.stp))
	require.Len(t, all, len(prefix)+sent)

	for i, h := range all[len(prefix):] {
		require.Equal(t, sc.hash(kindIntake|scenarioID(i)), h, "arrival %d of %d sent", i, sent)
	}
}

// A winning block's conflicting node demotes the pending transaction that spends the same output,
// and the assembly's own parent links drop its pending child (dropConflictingDescendants), not the
// store's cascade. The fast path declines these, so the slow path is the reference.
func TestReorgScenario_SlowPathDemotesPendingLosersOfAWinnerConflict(t *testing.T) {
	for _, parallel := range []bool{false, true} {
		name := map[bool]string{false: "sequential remainder", true: "parallel remainder"}[parallel]

		t.Run(name, func(t *testing.T) {
			cfg := smallScenarioConfig()
			cfg.conflictsInWinner = 3

			if parallel {
				cfg.parallelThreshold = 1
			}

			sc := newReorgScenario(t, cfg)
			require.Len(t, sc.loserIDs, 3)
			require.Equal(t, sc.pendingOrder(), txHashes(assemblyNodes(sc.stp)))
			requireAssemblyValid(t, sc.stp, sc.onChainBefore)

			require.NoError(t, sc.run(t))

			after := txHashes(assemblyNodes(sc.stp))
			requireAssemblyValid(t, sc.stp, sc.onChainAfter)
			require.Equal(t, sc.expectedOrderAfter(), after)
			require.Equal(t, len(after), sc.stp.GetCurrentTxMap().Length())
			require.Zero(t, sc.stp.GetRemoveMapLength())

			for _, id := range sc.droppedIDs {
				require.NotContains(t, after, sc.hash(id), "L' and D' are gone")
				require.False(t, sc.stp.GetCurrentTxMap().Exists(sc.hash(id)))
			}

			require.ElementsMatch(t, sc.expectedMarkFalse(), sc.utxo.marked(false), "L' is marked off the longest chain with raw D1; D' has no record and is not")
			require.ElementsMatch(t, sc.winnerNotLost(), sc.utxo.marked(true), "W' is marked with the rest of D2")

			for _, pair := range sc.winnerPairs {
				loser, err := sc.utxo.Get(t.Context(), pair.loser.TxIDChainHash(), fields.Conflicting)
				require.NoError(t, err)
				require.True(t, loser.Conflicting)

				winner, err := sc.utxo.Get(t.Context(), pair.winner.TxIDChainHash(), fields.Conflicting)
				require.NoError(t, err)
				require.False(t, winner.Conflicting)
			}
		})
	}
}

// The move-back reverses a conflict the lost block won: the winner is evicted through the removeMap
// (entry consumed, not marked) and the loser it displaced is not re-added to the assembly, the
// documented gap in reorgBlocks.
func TestReorgScenario_SlowPathReversesAConflictWonInTheLostBlock(t *testing.T) {
	cfg := smallScenarioConfig()
	cfg.conflictsInLost = 2
	sc := newReorgScenario(t, cfg)

	for _, pair := range sc.lostPairs {
		w, err := sc.utxo.Get(t.Context(), pair.winner.TxIDChainHash(), fields.Conflicting)
		require.NoError(t, err)
		require.False(t, w.Conflicting, "before the reorg W won")
	}

	require.NoError(t, sc.run(t))

	after := txHashes(assemblyNodes(sc.stp))
	requireAssemblyValid(t, sc.stp, sc.onChainAfter)
	require.Equal(t, sc.expectedOrderAfter(), after)
	require.Equal(t, len(after), sc.stp.GetCurrentTxMap().Length())
	require.Zero(t, sc.stp.GetRemoveMapLength())

	require.ElementsMatch(t, sc.expectedMarkFalse(), sc.utxo.marked(false))
	require.ElementsMatch(t, sc.winnerNotLost(), sc.utxo.marked(true))

	for _, pair := range sc.lostPairs {
		w := *pair.winner.TxIDChainHash()
		l := *pair.loser.TxIDChainHash()

		require.NotContains(t, after, w)
		require.NotContains(t, after, l)

		wMeta, err := sc.utxo.Get(t.Context(), &w, fields.Conflicting)
		require.NoError(t, err)
		require.True(t, wMeta.Conflicting, "W is conflicting again")

		lMeta, err := sc.utxo.Get(t.Context(), &l, fields.Conflicting)
		require.NoError(t, err)
		require.False(t, lMeta.Conflicting, "L is restored")
	}
}

// C is in the moved-back block and spends X, which the move-back keeps at its pending position, but
// X never comes out of the pending loops: it is in no subtree, or keepPrevious drops it. C and its
// child D must not be emitted without X, so the move-back drops them (dropStrandedHeld) from the assembly and the tx map.
func TestReorgScenario_SlowPathDropsStrandedLostChildOfAParentThatIsNotEmitted(t *testing.T) {
	for _, tt := range []struct {
		name string
		// setup puts X in the tx map and returns the previous current subtree, if any.
		setup func(t *testing.T, stp *SubtreeProcessor, x chainhash.Hash, onChain chainhash.Hash) *subtreepkg.Subtree
		// blockHasDroppedTx adds a block transaction that spends a dropped parent.
		blockHasDroppedTx bool
	}{
		{
			name: "X is in the tx map and in no subtree",
			setup: func(t *testing.T, stp *SubtreeProcessor, x, onChain chainhash.Hash) *subtreepkg.Subtree {
				_, wasSet := stp.currentTxMap.SetIfNotExists(x, inpointsWithParent(onChain))
				require.True(t, wasSet)

				return nil
			},
		},
		{
			name: "keepPrevious drops X",
			setup: func(t *testing.T, stp *SubtreeProcessor, x, _ chainhash.Hash) *subtreepkg.Subtree {
				dropped := chainhash.HashH([]byte("flush-dropped-parent"))

				stp.droppedMu.Lock()
				stp.recordDroppedLocked(dropped)
				stp.droppedMu.Unlock()

				_, wasSet := stp.currentTxMap.SetIfNotExists(x, inpointsWithParent(dropped))
				require.True(t, wasSet)

				st, err := subtreepkg.NewTreeByLeafCount(8)
				require.NoError(t, err)
				require.NoError(t, st.AddNode(x, 1, 1))

				return st
			},
			blockHasDroppedTx: true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			stp, _ := lanePoolProcessor(t, false, false)

			x := chainhash.HashH([]byte("flush-x"))
			c := chainhash.HashH([]byte("flush-c"))
			onChain := chainhash.HashH([]byte("flush-on-chain"))
			previous := tt.setup(t, stp, x, onChain)

			st, err := subtreepkg.NewTreeByLeafCount(8)
			require.NoError(t, err)
			require.NoError(t, st.AddCoinbaseNode())
			require.NoError(t, st.AddNode(x, 1, 1))
			require.NoError(t, st.AddNode(c, 1, 1))

			d := chainhash.HashH([]byte("flush-d"))
			inpoints := []subtreepkg.TxInpoints{{}, *inpointsWithParent(onChain), *inpointsWithParent(x)}

			if tt.blockHasDroppedTx {
				e := chainhash.HashH([]byte("flush-e"))
				require.NoError(t, st.AddNode(e, 1, 1))

				inpoints = append(inpoints, *inpointsWithParent(chainhash.HashH([]byte("flush-dropped-parent"))))
			}

			require.NoError(t, st.AddNode(d, 1, 1))

			inpoints = append(inpoints, *inpointsWithParent(c))

			block := &model.Block{Header: prevBlockHeader, Subtrees: []*chainhash.Hash{st.RootHash()}}

			_, _, err = stp.moveBackBlockBulkBuild(t.Context(), block, true, nil, previous, [][]subtreepkg.Node{st.Nodes}, [][]subtreepkg.TxInpoints{inpoints}, nil)
			require.NoError(t, err)

			require.Empty(t, txHashes(assemblyNodes(stp)), "X is not emitted, so neither are C and D")

			for _, hash := range []chainhash.Hash{c, d} {
				_, inMap := stp.currentTxMap.Get(hash)
				require.False(t, inMap, "tx %s is out of the tx map", hash)

				stp.droppedMu.Lock()
				_, dropped := stp.droppedTxs[hash]
				stp.droppedMu.Unlock()
				require.True(t, dropped, "tx %s is recorded as dropped", hash)
			}
		})
	}
}

// C is in the moved-back block and spends X, which is in the tx map but in no subtree, so C is dropped
// from the template. Its record must still leave the longest chain, unless a winning block mines C.
func TestReorgScenario_SlowPathMarksDroppedLostChildNotOnLongestChain(t *testing.T) {
	for _, minedByWinner := range []bool{false, true} {
		t.Run(fmt.Sprintf("minedByWinner=%v", minedByWinner), func(t *testing.T) {
			cfg := smallScenarioConfig()
			cfg.lostChildOfPending = 1
			cfg.lostChildrenInWinners = minedByWinner
			sc := newReorgScenario(t, cfg)

			x := sc.hash(kindRawD1)
			c := sc.hash(kindRawD1 | scenarioID(cfg.lostAlsoPending+cfg.pendingSpendsLost))

			// X leaves the subtrees and stays in the tx map.
			subtrees := append([]*subtreepkg.Subtree{sc.stp.currentSubtree.Load()}, sc.stp.chainedSubtrees...)
			removed := false

			for _, st := range subtrees {
				for i, n := range st.Nodes {
					if n.Hash == x {
						require.NoError(t, st.RemoveNodeAtIndex(i))

						removed = true

						break
					}
				}

				if removed {
					break
				}
			}

			require.True(t, removed, "X was in a subtree")
			require.True(t, sc.stp.currentTxMap.Exists(x), "X stays in the tx map")

			// The scenario stores raw D1 as unmined; B mined C.
			require.NoError(t, sc.utxo.MarkTransactionsOnLongestChain(t.Context(), []chainhash.Hash{c}, true))

			before, err := sc.utxo.Get(t.Context(), &c, fields.UnminedSince)
			require.NoError(t, err)
			require.Zero(t, before.UnminedSince, "precondition: C is mined in the lost block")

			require.NoError(t, sc.run(t))

			require.NotContains(t, txHashes(assemblyNodes(sc.stp)), c, "C is out of the template")
			require.False(t, sc.stp.currentTxMap.Exists(c), "C is out of the tx map")

			after, err := sc.utxo.Get(t.Context(), &c, fields.UnminedSince)
			require.NoError(t, err)

			if minedByWinner {
				require.Zero(t, after.UnminedSince, "a winning block mined C")
				require.NotContains(t, sc.utxo.marked(false), c)
			} else {
				require.NotZero(t, after.UnminedSince, "no winning block mined C, so it is off the longest chain")
				require.Contains(t, sc.utxo.marked(false), c)
			}
		})
	}
}

// A pending Q that spends the lost-block child C sits ahead of C's parent X, so C waits for X and Q
// for C. With X also in the winning blocks, X leaves the assembly and C and Q keep X's place.
func TestReorgScenario_SlowPathKeepsPendingSpenderBehindLostChild(t *testing.T) {
	for _, xInWinners := range []bool{false, true} {
		t.Run(fmt.Sprintf("xInWinners=%v", xInWinners), func(t *testing.T) {
			cfg := smallScenarioConfig()
			cfg.lostChildOfPending = 3
			cfg.pendingSpendsLostChild = true
			cfg.lostChildParentsInWinners = xInWinners
			sc := newReorgScenario(t, cfg)

			require.NoError(t, sc.run(t))

			nodes := assemblyNodes(sc.stp)
			requireEveryPrefixResolves(t, sc, nodes)
			require.Equal(t, sc.expectedOrderAfter(), txHashes(nodes))
			requireAssemblyValid(t, sc.stp, sc.onChainAfter)

			position := make(map[chainhash.Hash]int, len(nodes))
			for i, n := range nodes {
				position[n.Hash] = i
			}

			c := sc.hash(kindRawD1 | scenarioID(cfg.lostAlsoPending+cfg.pendingSpendsLost+cfg.lostChildOfPending-1))

			spenders := 0

			for id, e := range sc.extraParent {
				if sc.hash(e.parent) != c {
					continue
				}

				spenders++

				if at, ok := position[sc.hash(id)]; ok {
					require.Greater(t, at, position[c], "Q is behind C")
				}
			}

			require.Equal(t, 1, spenders)
		})
	}
}

// Design section 5 item 2c, plan PR 9a (bsv-blockchain/teranode#2268): a lost-block child C of a
// pending X is emitted after its last pending parent, not into the prefix ahead of X, so no subtree
// boundary gives a miner C without its parent.
func TestReorgScenario_SlowPathPublishesLostChildAfterItsPendingParents(t *testing.T) {
	// childID is the scenario id of lost-block child j.
	childID := func(cfg reorgScenarioConfig, j int) scenarioID {
		return scenarioID(cfg.lostAlsoPending + cfg.pendingSpendsLost + j)
	}

	for _, tt := range []struct {
		name string
		cfg  func(cfg *reorgScenarioConfig)
		// before runs on the assembly before the reorg.
		before func(t *testing.T, sc *reorgScenario)
		// check pins where the children land, given every node's position.
		check func(t *testing.T, sc *reorgScenario, position map[chainhash.Hash]int)
	}{
		{
			name: "C comes right after its parent X",
			cfg:  func(cfg *reorgScenarioConfig) { cfg.lostChildOfPending = 3 },
			check: func(t *testing.T, sc *reorgScenario, position map[chainhash.Hash]int) {
				for j := range sc.cfg.lostChildOfPending {
					x := sc.hash(kindRawD1 | scenarioID(j))
					c := sc.hash(kindRawD1 | childID(sc.cfg, j))

					require.Equal(t, position[x]+1, position[c], "C %d is right after its parent X", j)
				}
			},
		},
		{
			name: "a chain of children follows X in order",
			cfg: func(cfg *reorgScenarioConfig) {
				cfg.lostChildOfPending = 3
				cfg.lostChildChain = true
			},
			check: func(t *testing.T, sc *reorgScenario, position map[chainhash.Hash]int) {
				x := position[sc.hash(kindRawD1)]

				for j := range sc.cfg.lostChildOfPending {
					require.Equal(t, x+1+j, position[sc.hash(kindRawD1|childID(sc.cfg, j))], "link %d follows the one before it", j)
				}
			},
		},
		{
			name: "C follows the later of its two parents",
			cfg: func(cfg *reorgScenarioConfig) {
				cfg.lostChildOfPending = 2
				cfg.lostChildTwoParents = true
				cfg.lostAlsoPending = 6
			},
			check: func(t *testing.T, sc *reorgScenario, position map[chainhash.Hash]int) {
				for j := range sc.cfg.lostChildOfPending {
					first := position[sc.hash(kindRawD1|scenarioID(j))]
					last := position[sc.hash(kindRawD1|scenarioID(sc.cfg.lostChildOfPending+j))]

					require.Less(t, first+1, last, "the two parents of child %d are apart", j)
					require.Equal(t, last+1, position[sc.hash(kindRawD1|childID(sc.cfg, j))], "child %d follows its last parent", j)
				}
			},
		},
		{
			// X is in the open current subtree, so C is released from the second pending loop.
			name: "X is in the open subtree",
			cfg: func(cfg *reorgScenarioConfig) {
				cfg.pending = 100
				cfg.pendingChains = 5
				cfg.pendingSpendsLost = 5
				cfg.lostChildOfPending = 5
				cfg.pendingSpendsLostChild = true
			},
			before: func(t *testing.T, sc *reorgScenario) {
				x := sc.hash(kindRawD1 | scenarioID(sc.cfg.lostChildOfPending-1))
				inOpen := false

				for _, n := range sc.stp.GetCurrentSubtree().Nodes {
					inOpen = inOpen || n.Hash == x
				}

				require.True(t, inOpen, "the last X starts in the open subtree")
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := smallScenarioConfig()
			tt.cfg(&cfg)
			sc := newReorgScenario(t, cfg)

			if tt.before != nil {
				tt.before(t, sc)
			}

			require.NoError(t, sc.run(t))

			nodes := assemblyNodes(sc.stp)
			requireEveryPrefixResolves(t, sc, nodes)
			require.Equal(t, sc.expectedOrderAfter(), txHashes(nodes), "effective D1 without the children, then the pending set with each child after its parents")

			if tt.check != nil {
				position := make(map[chainhash.Hash]int, len(nodes))
				for i, n := range nodes {
					position[n.Hash] = i
				}

				tt.check(t, sc, position)
			}

			requireAssemblyValid(t, sc.stp, sc.onChainAfter)
			require.ElementsMatch(t, sc.expectedMarkFalse(), sc.utxo.marked(false), "C and X are both marked off the longest chain")
		})
	}
}

// requireEveryPrefixResolves checks the order rule on each prefix a miner could be given, one
// ending at every subtree boundary: each transaction's parents are on chain or inside the prefix.
func requireEveryPrefixResolves(t *testing.T, sc *reorgScenario, nodes []subtreepkg.Node) {
	t.Helper()

	size := sc.cfg.subtreeSize
	require.Greater(t, len(nodes), size, "the assembly spans more than one subtree")

	for end := size; ; end += size {
		end = min(end, len(nodes))
		require.NoError(t, checkAssemblyOrder(nodes[:end], sc.stp.GetCurrentTxMap().Get, sc.onChainAfter), "prefix of %d nodes", end)

		if end == len(nodes) {
			return
		}
	}
}

// Issue 2269, plan PR 2b: a fork reorg stores the subtrees it built before it writes any
// longest-chain mark, and announces them only after the marks. With blockassembly_reorgStoreDeadline
// set, a store that fails or does not finish in time fails the reorg before the marks; a reset
// follows (failedForkReorgNeedsReset). With the deadline at 0 the reorg waits as it always did and a
// write that failed and went to the retry path does not fail it.

// storeRecorder answers store requests and records, for each request, whether it asked to
// announce and how many longest-chain marks had been written when it arrived.
type storeRecorder struct {
	mu        sync.Mutex
	sc        atomic.Pointer[reorgScenario]
	awaited   []int // marks written when each request with a Result arrived
	announced []int // marks written when each request that announces arrived
	answer    func(req NewSubtreeRequest)
}

func (r *storeRecorder) consume(req NewSubtreeRequest) {
	marks := 0
	if sc := r.sc.Load(); sc != nil {
		marks = sc.utxo.markCount(true) + sc.utxo.markCount(false)
	}

	r.mu.Lock()
	if req.Result != nil {
		r.awaited = append(r.awaited, marks)
	}

	if !req.SkipNotification {
		r.announced = append(r.announced, marks)
	}
	r.mu.Unlock()

	r.answer(req)
}

func newAwaitedStoreScenario(t *testing.T, deadline time.Duration, answer func(req NewSubtreeRequest)) (*reorgScenario, *storeRecorder, *phaseLogger) {
	t.Helper()

	r := &storeRecorder{answer: answer}
	cfg := smallScenarioConfig()
	cfg.reorgStoreDeadline = deadline
	cfg.storeConsumer = r.consume

	sc := newReorgScenario(t, cfg)
	r.sc.Store(sc)

	logger := &phaseLogger{}
	sc.stp.logger = logger

	return sc, r, logger
}

// failAwaited answers a store the reorg waits for as failed, and every other one as stored.
func failAwaited(req NewSubtreeRequest) {
	if req.Result != nil {
		req.Result <- StoreResult{Err: errors.NewStorageError("injected store failure")}

		if req.ErrChan != nil {
			req.ErrChan <- nil
		}

		return
	}

	answerStored(req)
}

func TestReorgScenario_AwaitedStore_StoresBeforeTheMarksAndAnnouncesAfter(t *testing.T) {
	sc, r, _ := newAwaitedStoreScenario(t, 5*time.Second, answerStored)

	require.NoError(t, sc.run(t))

	// nothing waits for the announcing send, so the listener may take it after the reorg returns
	require.Eventually(t, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()

		return len(r.announced) > 0
	}, 5*time.Second, 10*time.Millisecond, "the reorg announces its subtrees")

	// Copy under the lock and assert outside it: a failed require must not leave r.mu held.
	r.mu.Lock()
	awaited := slices.Clone(r.awaited)
	announced := slices.Clone(r.announced)
	r.mu.Unlock()

	require.NotEmpty(t, awaited, "the reorg waits for the stores of the subtrees it built")

	for _, marks := range awaited {
		require.Zero(t, marks, "every awaited store is sent before the first longest-chain mark")
	}

	for _, marks := range announced {
		require.Positive(t, marks, "nothing is announced before the marks")
	}
}

func TestReorgScenario_AwaitedStore_FailedStoreFailsTheReorgBeforeTheMarks(t *testing.T) {
	sc, r, logger := newAwaitedStoreScenario(t, 5*time.Second, failAwaited)

	require.Error(t, sc.run(t))

	require.Zero(t, sc.utxo.markCount(true)+sc.utxo.markCount(false), "no longest-chain mark is written")
	require.True(t, sc.stp.failedForkReorgNeedsReset.Load(), "only a reset may follow")
	require.NotContains(t, logger.phases("reorgBlocks"), "processed_at", "no forward block is marked processed")

	r.mu.Lock()
	defer r.mu.Unlock()

	require.Empty(t, r.announced, "nothing is announced")
}

func TestReorgScenario_AwaitedStore_StoreThatDoesNotFinishInTimeFailsTheReorg(t *testing.T) {
	never := func(req NewSubtreeRequest) {
		if req.Result != nil {
			// the write never settles: answer ErrChan only, as a store whose write hangs does not
			if req.ErrChan != nil {
				req.ErrChan <- nil
			}

			return
		}

		answerStored(req)
	}

	sc, _, _ := newAwaitedStoreScenario(t, 200*time.Millisecond, never)

	err := sc.run(t)
	require.ErrorContains(t, err, "did not finish")
	require.Zero(t, sc.utxo.markCount(true)+sc.utxo.markCount(false))
}

// At deadline 0 no request carries a Result, so a write that failed and went to the retry path is
// invisible to the reorg, as on main: the wait is on ErrChan, which such a write answers with nil.
func TestReorgScenario_AwaitedStore_NoDeadlineWaitsOnErrChanAsBefore(t *testing.T) {
	// Every subtree write really fails, in a blobfault store over the scenario's blob store. Like
	// the store's retry path, the consumer answers a Result request with the failure and ErrChan with nil.
	var (
		failures atomic.Int32
		once     sync.Once
		fault    *blobfault.Store
		built    atomic.Pointer[reorgScenario]
	)

	failingWrites := func(req NewSubtreeRequest) {
		// a request sent while the scenario is built, before it is published, is only answered
		owner := built.Load()
		if owner == nil {
			answerStored(req)

			return
		}

		once.Do(func() {
			fault = blobfault.New(owner.blobStore)
			fault.OnSetAny(fileformat.FileTypeSubtree, blobfault.Rule{FailTimes: blobfault.Always})
		})

		serialized, err := req.Subtree.Serialize()
		if err != nil {
			t.Error(err) // not require: this is not the test goroutine
			answerStored(req)

			return
		}

		if err = fault.Set(t.Context(), req.Subtree.RootHash()[:], fileformat.FileTypeSubtree, serialized); err == nil {
			answerStored(req)
			return
		}

		failures.Add(1)

		if req.Result != nil {
			req.Result <- StoreResult{Err: err}
		}

		if req.ErrChan != nil {
			req.ErrChan <- nil
		}
	}

	sc, r, _ := newAwaitedStoreScenario(t, 0, failingWrites)
	built.Store(sc)

	require.NoError(t, sc.run(t))
	require.Positive(t, failures.Load(), "the subtree writes failed")
	require.Positive(t, sc.utxo.markCount(true)+sc.utxo.markCount(false))

	r.mu.Lock()
	awaited := slices.Clone(r.awaited)
	announced := slices.Clone(r.announced)
	r.mu.Unlock()

	require.Empty(t, awaited, "with the deadline at 0 the reorg waits on ErrChan as before")

	for _, marks := range announced {
		require.Positive(t, marks, "nothing is announced before the marks")
	}
}

// Issue 2269, plan PR 7: with the stored-prefix cut on, a fork reorg waits for the stores of the first
// K0 chained subtrees only (blockassembly_reorgAwaitedSubtrees). The rest store behind the template,
// which the cut keeps valid. With the cut off the wait is for every subtree, as it was.

const awaitedK0 = 3

// gatedStores are workers that take requests from a StoreQueue the way the block assembly listener
// does. A request for one of the first k0 subtrees of the chain is answered at once; any other waits
// for a token on tail, so a test lets the tail store one subtree at a time. result decides what a
// store reports, from the subtree's index in the chain and the number of times it was taken.
type gatedStores struct {
	stp    *SubtreeProcessor
	set    *StoredSet
	k0     int
	tail   chan struct{}
	result func(i, attempt int) StoreResult

	mu        sync.Mutex
	index     map[chainhash.Hash]int
	attempts  map[chainhash.Hash]int
	announced map[chainhash.Hash]int
	taken     []chainhash.Hash // roots of the stores taken, in order
	cuts      []int            // subtrees in the template after each store settled
}

// startGatedStores starts workers for the chain stp holds now.
func startGatedStores(t testing.TB, stp *SubtreeProcessor, q *StoreQueue, set *StoredSet, k0, workers int, result func(i, attempt int) StoreResult) *gatedStores {
	t.Helper()

	g := &gatedStores{stp: stp, set: set, k0: k0, tail: make(chan struct{}, 1<<16), result: result,
		index: make(map[chainhash.Hash]int), attempts: make(map[chainhash.Hash]int), announced: make(map[chainhash.Hash]int)}

	for i, st := range stp.chainedSubtrees {
		g.index[*st.RootHash()] = i
	}

	ctx, cancel := context.WithCancel(context.Background())

	var wg sync.WaitGroup

	for range workers {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for {
				req, _, ok := q.Take(ctx)
				if !ok {
					return
				}

				g.serve(ctx, req)
			}
		}()
	}

	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})

	return g
}

func (g *gatedStores) serve(ctx context.Context, req NewSubtreeRequest) {
	if req.AnnounceOnly || req.Class == StoreClassSnapshot {
		if req.AnnounceOnly {
			g.noteAnnounced(*req.Subtree.RootHash())
		}

		answerFromQueue(req, g.set, StoreResult{SubtreeStored: true, MetaNotApplicable: true})

		return
	}

	root := *req.Subtree.RootHash()

	g.mu.Lock()
	i, inChain := g.index[root]
	g.attempts[root]++
	attempt := g.attempts[root]
	g.taken = append(g.taken, root)
	g.mu.Unlock()

	if inChain && i >= g.k0 {
		select {
		case <-g.tail:
		case <-ctx.Done():
			return
		}
	}

	res := StoreResult{SubtreeStored: true, MetaNotApplicable: true}
	if inChain && g.result != nil {
		res = g.result(i, attempt)
	}

	// the way the block assembly worker settles: with the result, and announcing when the queue says so
	if !res.OK() {
		req.Failing()
	}

	g.set.Finish(root, res, false)

	if req.Result != nil {
		req.Result <- res
	}

	req.ErrChan <- nil
	req.Answered(nil)

	if req.SettledFunc()(res) || (res.OK() && !req.SkipNotification) {
		g.noteAnnounced(root)
	}

	cut := 0
	if data := g.stp.GetPrecomputedMiningData(); data != nil {
		cut = len(data.Subtrees)
	}

	g.mu.Lock()
	g.cuts = append(g.cuts, cut)
	g.mu.Unlock()
}

func (g *gatedStores) noteAnnounced(root chainhash.Hash) {
	g.mu.Lock()
	defer g.mu.Unlock()

	g.announced[root]++
}

// announcements is how many times the subtree was announced: by an announce-only request, by a store
// that announces, or by a store the queue told to announce when it settled.
func (g *gatedStores) announcements(root chainhash.Hash) int {
	g.mu.Lock()
	defer g.mu.Unlock()

	return g.announced[root]
}

func (g *gatedStores) takes(root chainhash.Hash) int {
	g.mu.Lock()
	defer g.mu.Unlock()

	return g.attempts[root]
}

func (g *gatedStores) templateSizes() []int {
	g.mu.Lock()
	defer g.mu.Unlock()

	return append([]int(nil), g.cuts...)
}

func (g *gatedStores) takenRoots() []chainhash.Hash {
	g.mu.Lock()
	defer g.mu.Unlock()

	return append([]chainhash.Hash(nil), g.taken...)
}

// releaseTail lets n stores of the tail finish.
func (g *gatedStores) releaseTail(n int) {
	for range n {
		g.tail <- struct{}{}
	}
}

// awaitedScenario is a scenario with the cut on: a store queue, a stored set and K0 awaited
// subtrees. Nothing takes a request until the reorg has sent its subtrees; start does that.
type awaitedScenario struct {
	sc     *reorgScenario
	q      *StoreQueue
	set    *StoredSet
	logger *phaseLogger

	// reorged is how many of the scenario's forward blocks the reorg moves forward
	reorged int
}

func newAwaitedScenario(t *testing.T, k0 int, deadline time.Duration, cut bool, mutate ...func(*reorgScenarioConfig)) *awaitedScenario {
	t.Helper()

	a := &awaitedScenario{q: NewStoreQueue(1 << 40), set: NewStoredSet(), logger: &phaseLogger{}}
	cfg := smallScenarioConfig()

	for _, m := range mutate {
		m(&cfg)
	}

	cfg.storeQueue, cfg.reorgAwaitedSubtrees, cfg.reorgStoreDeadline = a.q, k0, deadline

	if cut {
		cfg.storedSet = a.set
	}

	a.sc = newReorgScenario(t, cfg)
	a.sc.stp.logger = a.logger
	a.reorged = len(a.sc.forward)

	return a
}

// start runs the reorg and returns its result channel and the workers, which start once the reorg has
// built its chain and is about to wait for the stores.
func (a *awaitedScenario) start(t *testing.T, workers int, result func(i, attempt int) StoreResult) (<-chan error, *gatedStores) {
	t.Helper()

	done := make(chan error, 1)

	go func() { done <- a.sc.stp.reorgBlocks(t.Context(), []*model.Block{a.sc.lost}, a.sc.forward[:a.reorged]) }()

	require.Eventually(t, func() bool {
		for _, phase := range a.logger.phases("reorgBlocks") {
			if phase == "mark_sets" {
				return true
			}
		}

		return false
	}, 60*time.Second, 2*time.Millisecond)

	g := startGatedStores(t, a.sc.stp, a.q, a.set, awaitedK0, workers, result)

	return done, g
}

func requireStillRunning(t *testing.T, done <-chan error, d time.Duration, msg string) {
	t.Helper()

	select {
	case err := <-done:
		t.Fatalf("%s: the reorg returned (%v)", msg, err)
	case <-time.After(d):
	}
}

func requireDone(t *testing.T, done <-chan error) error {
	t.Helper()

	select {
	case err := <-done:
		return err
	case <-time.After(60 * time.Second):
		t.Fatal("the reorg never finished")

		return nil
	}
}

// With the cut off the reorg waits for every subtree whatever the setting says: a template published
// over subtrees that are not stored would name files nothing can read.
func TestReorgScenario_AwaitedSubtrees_CutOffWaitsForEverySubtree(t *testing.T) {
	a := newAwaitedScenario(t, awaitedK0, 0, false)

	done, g := a.start(t, 4, nil)

	requireStillRunning(t, done, 500*time.Millisecond, "the tail is held and the cut is off, so the reorg waits for it")
	require.Greater(t, len(a.sc.stp.chainedSubtrees), awaitedK0)

	g.releaseTail(len(a.sc.stp.chainedSubtrees))
	require.NoError(t, requireDone(t, done))
}

func TestReorgScenario_AwaitedSubtrees_AwaitedSubtreesCoupledToTheCut(t *testing.T) {
	chain := func(sizes ...uint64) []*subtreepkg.Subtree {
		out := make([]*subtreepkg.Subtree, len(sizes))

		for i, size := range sizes {
			out[i] = testQueueSubtree(t, byte(i))
			out[i].SizeInBytes = size
		}

		return out
	}

	const header = 80 // model.BlockHeaderSize

	tests := []struct {
		name     string
		k0       int
		cut      bool
		queue    bool
		maxBlock int
		chain    []*subtreepkg.Subtree
		want     int
	}{
		{"cut off", 3, false, false, 0, chain(1, 1, 1, 1, 1, 1), 6},
		{"queue without the stored set", 3, false, true, 0, chain(1, 1, 1, 1, 1, 1), 6},
		{"setting 0", 0, true, true, 0, chain(1, 1, 1, 1, 1, 1), 6},
		{"the setting", 3, true, true, 0, chain(1, 1, 1, 1, 1, 1), 3},
		{"the chain is shorter", 8, true, true, 0, chain(1, 1, 1), 3},
		{"the block-size prefix is shorter", 5, true, true, header + 250, chain(100, 100, 100, 100, 100, 100), 2},
		{"the prefix fills the budget exactly", 5, true, true, header + 200, chain(100, 100, 100, 100, 100, 100), 2},
		{"no subtree fits a block: the first is still awaited", 5, true, true, header + 50, chain(100, 100, 100), 1},
		{"an empty chain", 3, true, true, 0, nil, 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tSettings := settings.NewSettings()
			tSettings.BlockAssembly.ReorgAwaitedSubtrees = tt.k0
			tSettings.Policy.BlockMaxSize = tt.maxBlock

			stp := &SubtreeProcessor{settings: tSettings, chainedSubtrees: tt.chain}
			if tt.cut {
				stp.storedSet = NewStoredSet()
			}

			if tt.queue {
				stp.storeQueue = NewStoreQueue(1 << 30)
			}

			require.Equal(t, tt.want, stp.reorgAwaitedSubtrees())
		})
	}
}

// With the cut on the reorg commits when the first K0 subtrees are stored: the marks are written, the
// reorg returns, and the template is those K0 subtrees. The rest store behind it, one finished store
// at a time, and the template only grows, always as a prefix of the chain.
func TestReorgScenario_AwaitedSubtrees_CutOnAwaitsOnlyK0AndTheTemplateGrows(t *testing.T) {
	for _, fast := range []bool{false, true} {
		t.Run(map[bool]string{false: "slow", true: "fast"}[fast], func(t *testing.T) { requireK0WaitAndGrowth(t, fast) })
	}
}

func requireK0WaitAndGrowth(t *testing.T, fast bool) {
	t.Helper()

	a := newAwaitedScenario(t, awaitedK0, 0, true)
	a.sc.stp.settings.BlockAssembly.ReorgFastPath = fast

	before := readFastPathCounts()

	done, g := a.start(t, 1, nil)
	require.NoError(t, requireDone(t, done), "the tail is held and the reorg still commits")

	if fast {
		after := readFastPathCounts()
		require.Greater(t, after.applied, before.applied, "the fast path applied: %v", after.declinedSince(before))
	}

	chain := a.sc.stp.chainedSubtrees
	require.Greater(t, len(chain), awaitedK0+4, "the chain has a tail")
	require.Equal(t, awaitedK0, a.set.PrefixLen(chain), "only the awaited subtrees are stored")
	require.Positive(t, a.sc.utxo.markCount(true)+a.sc.utxo.markCount(false), "the marks were written")

	data := a.sc.stp.GetPrecomputedMiningData()
	require.NotNil(t, data)
	require.Len(t, data.Subtrees, awaitedK0, "the template is the awaited subtrees")

	last := awaitedK0

	for i := awaitedK0; i < len(chain); i++ {
		g.releaseTail(1)

		require.Eventually(t, func() bool { return a.set.PrefixLen(chain) > i }, 10*time.Second, time.Millisecond)

		data = a.sc.stp.GetPrecomputedMiningData()
		require.NotNil(t, data)
		require.GreaterOrEqual(t, len(data.Subtrees), last, "the template never shrinks")

		for j, st := range data.Subtrees {
			require.Same(t, chain[j], st, "the template is a prefix of the chain")
		}

		last = len(data.Subtrees)
	}

	require.Len(t, data.Subtrees, len(chain), "every store done, the template is the whole chain")

	sizes := g.templateSizes()
	for i := 1; i < len(sizes); i++ {
		require.GreaterOrEqual(t, sizes[i], sizes[i-1], "no store ever saw a smaller template than the one before")
	}
}

// An awaited store that fails fails the reorg before any mark, as it does for the full wait.
func TestReorgScenario_AwaitedSubtrees_AFailureWithinK0FailsTheReorg(t *testing.T) {
	a := newAwaitedScenario(t, awaitedK0, 30*time.Second, true)

	done, _ := a.start(t, 1, func(i, _ int) StoreResult {
		if i == awaitedK0-1 {
			return StoreResult{Err: context.DeadlineExceeded}
		}

		return StoreResult{SubtreeStored: true, MetaNotApplicable: true}
	})

	require.Error(t, requireDone(t, done), "the store within K0 failed")
	require.Zero(t, a.sc.utxo.markCount(true)+a.sc.utxo.markCount(false), "before any longest-chain mark")
	require.True(t, a.sc.stp.failedForkReorgNeedsReset.Load(), "a failed fork reorg waits for the reset")
}

// A store beyond K0 that fails after the commit does not fail the reorg and never resets: the chain
// stays, the template stays at the stored prefix, and the watch sends the subtree to the store again,
// as many times as it fails, and the store that succeeds announces it once.
func TestReorgScenario_AwaitedSubtrees_AFailureBeyondK0ReEnqueuesAndNeverResets(t *testing.T) {
	for _, failures := range []int{1, 2} {
		t.Run(fmt.Sprintf("fails %d times", failures), func(t *testing.T) {
			a := newAwaitedScenario(t, awaitedK0, 30*time.Second, true)

			const failing = awaitedK0 + 1

			done, g := a.start(t, 1, func(i, attempt int) StoreResult {
				if i == failing && attempt <= failures {
					return StoreResult{Err: context.DeadlineExceeded}
				}

				return StoreResult{SubtreeStored: true, MetaNotApplicable: true}
			})
			require.NoError(t, requireDone(t, done), "a store beyond K0 is not awaited")

			stp := a.sc.stp
			chain := append([]*subtreepkg.Subtree(nil), stp.chainedSubtrees...)
			root := *chain[failing].RootHash()

			g.releaseTail(failing - awaitedK0 + 1)

			require.Eventually(t, func() bool { return a.set.HasFailed(root) }, 10*time.Second, time.Millisecond, "the store beyond K0 failed")
			require.False(t, stp.failedForkReorgNeedsReset.Load(), "no reset")
			require.NotNil(t, stp.GetPrecomputedMiningData(), "the template is still served")
			require.Equal(t, chain, stp.chainedSubtrees, "the chain was not rebuilt")
			require.Len(t, stp.GetPrecomputedMiningData().Subtrees, failing, "the template stops before the failed subtree")

			stp.prefixWatch.reenqueueGap = 0

			for resend := 1; resend <= failures; resend++ {
				g.releaseTail(len(chain))

				require.Eventually(t, func() bool {
					stp.maintainStoredPrefix(time.Now())

					return g.takes(root) > resend
				}, 10*time.Second, time.Millisecond, "the subtree was sent again")
			}

			g.releaseTail(len(chain))

			require.Eventually(t, func() bool { return a.set.PrefixLen(chain) == len(chain) }, 10*time.Second, time.Millisecond, "the subtree is stored by its last request")
			require.Equal(t, failures+1, g.takes(root), "the failed subtree was sent again after each failure")
			require.Eventually(t, func() bool { return g.announcements(root) >= 1 }, 10*time.Second, time.Millisecond, "the subtree is announced when it is stored again")
			time.Sleep(50 * time.Millisecond)
			require.Equal(t, 1, g.announcements(root), "and announced once")
			require.False(t, stp.failedForkReorgNeedsReset.Load(), "still no reset")
		})
	}
}

// The next block, while the tail of a reorg is still in the queue, is stored ahead of the tail's
// stale requests: its subtrees are what the template needs, and nothing of the old chain's tail is
// stored for it.
func TestReorgScenario_AwaitedSubtrees_TheNextBlockIsNotStarvedByTheBacklog(t *testing.T) {
	a := newAwaitedScenario(t, awaitedK0, 0, true, func(cfg *reorgScenarioConfig) {
		cfg.forwardBlocks, cfg.hitsAtFront = 3, true
	})

	// the reorg moves forward over all but the last block, which is the next block
	next := a.sc.forward[len(a.sc.forward)-1]
	a.reorged--

	done, g := a.start(t, 2, nil)
	require.NoError(t, requireDone(t, done))

	stp := a.sc.stp
	old := append([]*subtreepkg.Subtree(nil), stp.chainedSubtrees...)
	require.Greater(t, len(old), awaitedK0+4)

	// both workers hold a tail request; the rest of the tail waits in the queue
	require.Eventually(t, func() bool { return len(g.takenRoots()) >= awaitedK0+2 }, 10*time.Second, time.Millisecond)

	_, _, err := stp.moveForwardBlock(t.Context(), next, false, map[chainhash.Hash]struct{}{}, true, false)
	require.NoError(t, err)

	fresh := make(map[chainhash.Hash]struct{}, len(stp.chainedSubtrees))
	for _, st := range stp.chainedSubtrees {
		fresh[*st.RootHash()] = struct{}{}
	}

	stale := 0

	for _, st := range old {
		if _, kept := fresh[*st.RootHash()]; !kept {
			stale++
		}
	}

	require.Greater(t, stale, awaitedK0, "the block rebuilt the chain, so the queued tail is stale")

	before := len(g.takenRoots())

	g.releaseTail(len(old) + len(fresh))

	require.Eventually(t, func() bool { return a.set.PrefixLen(stp.chainedSubtrees) == len(stp.chainedSubtrees) }, 30*time.Second, 5*time.Millisecond,
		"the new chain is stored while the old tail is still queued")

	for _, root := range g.takenRoots()[before:] {
		_, ok := fresh[root]
		require.True(t, ok, "after the block a worker took a request of the old chain's tail")
	}
}

// In mmap mode a fork reorg whose wait for the stores times out leaves requests in flight, and the
// reset that follows must not unmap a subtree one of them still reads before its Done.
func TestReorgScenario_AwaitedStore_ATimedOutWaitKeepsInFlightSubtreesMappedThroughTheReset(t *testing.T) {
	var (
		mu       sync.Mutex
		inFlight []NewSubtreeRequest
	)

	// the awaited stores never answer, as writes that hang; the others finish as a worker would
	hold := func(req NewSubtreeRequest) {
		if req.Result != nil {
			mu.Lock()
			inFlight = append(inFlight, req)
			mu.Unlock()

			return
		}

		answerStored(req)
		req.Done()
	}

	cfg := smallScenarioConfig()
	cfg.reorgStoreDeadline = 100 * time.Millisecond
	cfg.mmapDir = t.TempDir()
	cfg.storeConsumer = hold

	sc := newReorgScenario(t, cfg)

	require.ErrorContains(t, sc.run(t), "did not finish")
	require.True(t, sc.stp.failedForkReorgNeedsReset.Load())

	mu.Lock()
	requests := slices.Clone(inFlight)
	mu.Unlock()

	var reading []*subtreepkg.Subtree

	for _, req := range requests {
		if req.Subtree.IsMmapBacked() {
			reading = append(reading, req.Subtree)
		}
	}

	require.NotEmpty(t, reading, "the timed-out wait must leave mmap-backed requests in flight")

	require.NoError(t, sc.stp.reset(&model.BlockHeader{Version: 1, HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}}, nil, nil, false, func() error { return nil }))

	// a subtree that was unmapped is on no list any more; compared by pointer, as one must not be printed
	for _, st := range reading {
		require.True(t, slices.Contains(sc.stp.retiredSubtrees, st), "a subtree an in-flight request reads was closed by the reset")
	}

	for _, req := range requests {
		req.Done()
	}

	require.Empty(t, sc.stp.storagePins.Pinned(), "a pin outlived its request")

	sc.stp.closeRetiredSubtrees()

	for _, st := range reading {
		require.False(t, slices.Contains(sc.stp.retiredSubtrees, st), "a subtree stayed mapped after its request was done")
	}
}
