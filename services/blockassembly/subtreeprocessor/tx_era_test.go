package subtreeprocessor

import (
	"context"
	"math"
	"net/url"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// txEraFixture names a parent validated under the previous rules, its in-era child and
// grandchild, an unrelated in-era tx and an untagged tx. Regtest: Genesis at 100,
// Chronicle at 200, so next height 150 shares rules with [100, 199].
type txEraFixture struct {
	parent, child, grandchild, inEra, untagged chainhash.Hash
}

func newTxEraFixture() txEraFixture {
	return txEraFixture{
		parent:     chainhash.HashH([]byte("tx-era-parent")),
		child:      chainhash.HashH([]byte("tx-era-child")),
		grandchild: chainhash.HashH([]byte("tx-era-grandchild")),
		inEra:      chainhash.HashH([]byte("tx-era-in-era")),
		untagged:   chainhash.HashH([]byte("tx-era-untagged")),
	}
}

// unminedSinceHeights tags reloaded transactions with their unmined_since, as block
// assembly does for those never mined.
func unminedSinceHeights(txs []*utxostore.UnminedTransaction) []uint32 {
	heights := make([]uint32, len(txs))
	for i, tx := range txs {
		heights[i] = uint32(tx.UnminedSince) //nolint:gosec // test heights
	}

	return heights
}

// filterUnmined runs FilterUnminedTxEra with unmined_since heights.
func filterUnmined(stp *SubtreeProcessor, txs []*utxostore.UnminedTransaction) []*utxostore.UnminedTransaction {
	return stp.FilterUnminedTxEra(txs, unminedSinceHeights(txs))
}

func inpointsWithParent(parent chainhash.Hash) *subtreepkg.TxInpoints {
	return &subtreepkg.TxInpoints{ParentTxHashes: []chainhash.Hash{parent}}
}

func (f txEraFixture) requireOnlyAdmitted(t *testing.T, stp *SubtreeProcessor) {
	t.Helper()

	for _, h := range []chainhash.Hash{f.inEra, f.untagged} {
		_, ok := stp.currentTxMap.Get(h)
		require.True(t, ok, "an in-era or untagged tx must enter the template: %s", h)
	}

	for _, h := range []chainhash.Hash{f.parent, f.child, f.grandchild} {
		_, ok := stp.currentTxMap.Get(h)
		require.False(t, ok, "a tx validated under other rules, or a descendant of one, must not enter the template: %s", h)
	}
}

// TestTxEra_DequeueDropsOtherRulesAndDescendants pins the queue path: a tx tagged
// with a height under other consensus rules than the next block's is dropped at dequeue,
// and so is every queued descendant of it, and the drop asks block assembly for the reload that rechecks it.
func TestTxEra_DequeueDropsOtherRulesAndDescendants(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stp := newTestSubtreeProcessorForDequeueStaleness(t, ctx)
	stp.SetTxEra(150)

	f := newTxEraFixture()

	require.Equal(t, Admitted, stp.AddBatchBounded(
		[]subtreepkg.Node{{Hash: f.parent, Fee: 1, SizeInBytes: 1}, {Hash: f.inEra, Fee: 1, SizeInBytes: 1}, {Hash: f.untagged, Fee: 1, SizeInBytes: 1}},
		[]*subtreepkg.TxInpoints{{}, {}, {}},
		false,
		[]uint32{99, 150, 0},
	))
	require.Equal(t, Admitted, stp.AddBatchBounded(
		[]subtreepkg.Node{{Hash: f.child, Fee: 1, SizeInBytes: 1}, {Hash: f.grandchild, Fee: 1, SizeInBytes: 1}},
		[]*subtreepkg.TxInpoints{inpointsWithParent(f.parent), inpointsWithParent(f.child)},
		false,
		[]uint32{150, 150},
	))

	stp.Start(ctx)
	t.Cleanup(func() { stp.Stop(ctx) })

	require.Eventually(t, func() bool {
		_, ok := stp.currentTxMap.Get(f.untagged)
		return stp.queue.length() == 0 && ok
	}, 2*time.Second, 5*time.Millisecond)

	f.requireOnlyAdmitted(t, stp)
	require.True(t, stp.TakeTxEraRecheckRequested(), "a tx validated under an earlier era's rules asks for a recheck")
	require.False(t, stp.TakeTxEraRecheckRequested(), "taking the request clears it")
}

// TestTxEra_DequeueReadsTheRecheckVerdicts pins which dequeue drops ask block assembly for a
// recheck: only one below the era with no verdict. A late copy of a transaction the recheck passed,
// or one already in the template, is admitted, so its descendants are not dropped with it.
func TestTxEra_DequeueReadsTheRecheckVerdicts(t *testing.T) {
	tests := []struct {
		name string
		// height is the dequeued parent's; passed, failed and held its verdict for the era; inMap
		// that the template holds it already.
		height        uint32
		passed        bool
		failed        bool
		held          bool
		inMap         bool
		wantAdmitted  bool
		wantRequested bool
	}{
		{name: "below the era, no verdict: dropped, recheck asked", height: 99, wantRequested: true},
		{name: "above the era: dropped, no recheck", height: 250},
		{name: "below the era, refused: dropped, not asked again", height: 99, failed: true},
		{name: "below the era, passed: a late copy is admitted", height: 99, passed: true, wantAdmitted: true},
		{name: "below the era, held for block assembly's probe: dropped, not asked again", height: 99, held: true},
		{name: "below the era, in the template: a late copy is admitted", height: 99, inMap: true, wantAdmitted: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stp := newTestSubtreeProcessorForDequeueStaleness(t, t.Context())
			stp.SetTxEra(150)

			f := newTxEraFixture()

			gen := stp.TxEraVerdicts().NextGen(100)

			switch {
			case tt.passed || tt.failed:
				stp.TxEraVerdicts().Record(100, gen, f.parent, tt.passed)
			case tt.held:
				stp.TxEraVerdicts().Hold(100, gen, f.parent)
			}

			if tt.inMap {
				stp.currentTxMap.Set(f.parent, &subtreepkg.TxInpoints{})
			}

			batch := &TxBatch{
				nodes:            []subtreepkg.Node{{Hash: f.parent}, {Hash: f.child}},
				txInpoints:       []*subtreepkg.TxInpoints{{}, inpointsWithParent(f.parent)},
				validatedHeights: []uint32{tt.height, 150},
			}

			stp.filterTxEra([]*TxBatch{batch})

			if tt.wantAdmitted {
				require.Len(t, batch.nodes, 2, "the transaction and its child are admitted")
			} else {
				require.Empty(t, batch.nodes, "the transaction and its child are dropped")
			}

			require.Equal(t, tt.wantRequested, stp.TakeTxEraRecheckRequested())
		})
	}

	t.Run("verdicts are per era and pruned to the transactions the last reload met", func(t *testing.T) {
		var v TxEraVerdicts

		a, b, c := chainhash.Hash{1}, chainhash.Hash{2}, chainhash.Hash{3}

		v.Record(100, 0, a, true)
		require.Zero(t, v.Len(), "no reload started an era: nothing is recorded")

		gen := v.NextGen(100)
		v.Record(100, gen, a, true)
		v.Record(100, gen, b, false)
		v.Record(100, gen, c, true)

		ok, seen := v.Lookup(100, a)
		require.True(t, ok && seen)

		_, seen = v.Lookup(200, a)
		require.False(t, seen, "another era has no verdicts")

		// the next reload meets b, and records c again
		next := v.NextGen(100)

		ok, known := v.Mark(100, next, b)
		require.True(t, known)
		require.False(t, ok)

		_, known = v.Mark(100, next, chainhash.Hash{4})
		require.False(t, known, "no verdict to mark")

		v.Record(100, next, c, true)
		v.Prune(100, next)
		require.Equal(t, 2, v.Len(), "a, not met, is forgotten")

		_, seen = v.Lookup(100, a)
		require.False(t, seen)

		// writes for another era than the latest reload's are dropped, and leave its verdicts
		v.Record(200, next, a, true)
		v.Hold(200, next, a)
		require.False(t, v.Resolve(200, b, true))
		v.Prune(200, next)
		require.Equal(t, 2, v.Len())

		v.Prune(200, v.NextGen(200))
		require.Zero(t, v.Len(), "a new era starts empty")
	})

	t.Run("a held verdict: seen by the dequeue, unknown to a reload, resolved by the probe", func(t *testing.T) {
		var v TxEraVerdicts

		held, other := chainhash.Hash{1}, chainhash.Hash{2}
		gen := v.NextGen(100)
		v.Hold(100, gen, held)

		ok, seen := v.Lookup(100, held)
		require.True(t, seen && !ok, "the dequeue drops a late copy without asking")

		_, known := v.Mark(100, gen, held)
		require.False(t, known, "a reload checks it again")

		require.False(t, v.Resolve(100, other, true), "only a held one is resolved")

		// a reload starts while the probe checks: the probe's pass is stamped as that reload, so
		// its prune keeps it
		next := v.NextGen(100)
		require.True(t, v.Resolve(100, held, true))
		v.Prune(100, next)

		ok, seen = v.Lookup(100, held)
		require.True(t, ok && seen)
		require.False(t, v.Resolve(100, held, false), "resolved once")
	})

	t.Run("a reload takes the recheck request before its scan, and a failed one puts it back", func(t *testing.T) {
		stp := newTestSubtreeProcessorForDequeueStaleness(t, t.Context())

		stp.txEraRecheckRequested.Store(true)
		finish := stp.RestartDroppedTxs()
		require.False(t, stp.TakeTxEraRecheckRequested(), "taken by the reload, which meets it")

		// a dequeue after the reload's scan asks again: it stays for block assembly
		stp.txEraRecheckRequested.Store(true)
		finish(true)
		require.True(t, stp.TakeTxEraRecheckRequested())

		stp.txEraRecheckRequested.Store(true)
		finish = stp.RestartDroppedTxs()
		finish(false)
		require.True(t, stp.TakeTxEraRecheckRequested(), "a failed reload met nothing")
	})
}

// TestTxEra_ReloadDropsOtherRulesAndDescendants pins the reload path: an unmined tx is
// tagged with the height it was created at (unmined_since), so a reload after the rules
// change drops the txs validated under the previous rules and their descendants.
func TestTxEra_ReloadDropsOtherRulesAndDescendants(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stp := newTestSubtreeProcessorForDequeueStaleness(t, ctx)
	stp.SetTxEra(150)

	f := newTxEraFixture()

	unmined := func(hash chainhash.Hash, inpoints *subtreepkg.TxInpoints, unminedSince int) *utxostore.UnminedTransaction {
		return &utxostore.UnminedTransaction{Node: &subtreepkg.Node{Hash: hash, Fee: 1, SizeInBytes: 1}, TxInpoints: inpoints, UnminedSince: unminedSince}
	}

	require.NoError(t, stp.AddNodesDirectly(filterUnmined(stp, []*utxostore.UnminedTransaction{
		unmined(f.parent, &subtreepkg.TxInpoints{}, 99),
		unmined(f.inEra, &subtreepkg.TxInpoints{}, 150),
		unmined(f.untagged, &subtreepkg.TxInpoints{}, 0),
		unmined(f.child, inpointsWithParent(f.parent), 150),
		unmined(f.grandchild, inpointsWithParent(f.child), 150),
	}), true))

	f.requireOnlyAdmitted(t, stp)
}

// TestTxEra_FollowsTheNextHeight pins the range SetTxEra installs.
func TestTxEra_FollowsTheNextHeight(t *testing.T) {
	stp := newTestSubtreeProcessorForDequeueStaleness(t, context.Background())

	_, _, ok := stp.TxEra()
	require.False(t, ok, "no era before one is set")

	stp.SetTxEra(150)
	lo, hi, ok := stp.TxEra()
	require.True(t, ok)
	require.Equal(t, []uint32{100, 199}, []uint32{lo, hi})

	stp.SetTxEra(200)
	lo, hi, _ = stp.TxEra()
	require.Equal(t, []uint32{200, 575}, []uint32{lo, hi}, "Chronicle to CSV")
}

// TestTxEra_ReadmittedParentReleasesItsDescendants pins that a transaction refused once and
// admitted later (validated again under the next block's rules, e.g. from a block) is
// forgotten, so its descendants are admitted with it.
func TestTxEra_ReadmittedParentReleasesItsDescendants(t *testing.T) {
	stp := newTestSubtreeProcessorForDequeueStaleness(t, context.Background())
	stp.SetTxEra(150)

	f := newTxEraFixture()

	unmined := func(hash chainhash.Hash, inpoints *subtreepkg.TxInpoints, unminedSince int) *utxostore.UnminedTransaction {
		return &utxostore.UnminedTransaction{Node: &subtreepkg.Node{Hash: hash, Fee: 1, SizeInBytes: 1}, TxInpoints: inpoints, UnminedSince: unminedSince}
	}

	kept := filterUnmined(stp, []*utxostore.UnminedTransaction{unmined(f.parent, &subtreepkg.TxInpoints{}, 99)})
	require.Empty(t, kept)

	kept = filterUnmined(stp, []*utxostore.UnminedTransaction{
		unmined(f.parent, &subtreepkg.TxInpoints{}, 150),
		unmined(f.child, inpointsWithParent(f.parent), 150),
	})
	require.Len(t, kept, 2, "the parent, now in era, and its child are both admitted")
	require.Zero(t, stp.droppedCount.Load())
}

// TestTxEra_BlockMovementDrainDropsOtherRulesAndDescendants pins the drain a block move
// runs over the queue (forEachDrainChunk), which bypasses the dequeue loop.
func TestTxEra_BlockMovementDrainDropsOtherRulesAndDescendants(t *testing.T) {
	stp := newTestSubtreeProcessorForDequeueStaleness(t, context.Background())
	stp.SetTxEra(150)

	f := newTxEraFixture()

	require.Equal(t, Admitted, stp.AddBatchBounded(
		[]subtreepkg.Node{{Hash: f.parent, Fee: 1, SizeInBytes: 1}, {Hash: f.inEra, Fee: 1, SizeInBytes: 1}, {Hash: f.untagged, Fee: 1, SizeInBytes: 1}},
		[]*subtreepkg.TxInpoints{{}, {}, {}},
		false,
		[]uint32{99, 150, 0},
	))
	require.Equal(t, Admitted, stp.AddBatchBounded(
		[]subtreepkg.Node{{Hash: f.child, Fee: 1, SizeInBytes: 1}, {Hash: f.grandchild, Fee: 1, SizeInBytes: 1}},
		[]*subtreepkg.TxInpoints{inpointsWithParent(f.parent), inpointsWithParent(f.child)},
		false,
		[]uint32{150, 150},
	))

	// The queue's double-spend window holds back batches younger than it.
	stp.settings.BlockAssembly.DoubleSpendWindow = 0
	time.Sleep(2 * time.Millisecond)

	require.NoError(t, stp.dequeueDuringBlockMovement(nil, nil, nil, true))

	f.requireOnlyAdmitted(t, stp)
}

// TestTxEra_MoveBackKeepsOutABlockUnderOtherRules pins the reorg path: a block moved back
// returns its transactions to the template, and they were validated at its height. A
// block below the next block's rules (a reorg that keeps the next height past an
// activation height) must not return them, and asks for the recheck that can, unless rechecked.
func TestTxEra_MoveBackKeepsOutABlockUnderOtherRules(t *testing.T) {
	for _, tt := range []struct {
		name        string
		blockHeight uint32
		returned    bool
		// verdict is the recheck's for the block's transactions: nil none, else whether they passed.
		verdict   *bool
		requested bool
	}{
		{name: "block under the next block's rules", blockHeight: 150, returned: true},
		{name: "block below Genesis, next block past it", blockHeight: 99, requested: true},
		{name: "block above the era, after a reorg to a lower tip", blockHeight: 250},
		{name: "block below Genesis, its transactions rechecked and passed", blockHeight: 99, verdict: new(true), returned: true},
		{name: "block below Genesis, its transactions rechecked and refused", blockHeight: 99, verdict: new(false)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			stp := newTestSubtreeProcessorForDequeueStaleness(t, context.Background())
			stp.SetTxEra(150)

			blockchainClient := &blockchain.Mock{}
			blockchainClient.On("SetBlockProcessedAt", mock.Anything, mock.Anything, mock.Anything).Return(nil)
			stp.blockchainClient = blockchainClient

			utxoStoreURL, err := url.Parse("sqlitememory:///test")
			require.NoError(t, err)
			utxoStore, err := sql.New(t.Context(), ulogger.TestLogger{}, test.CreateBaseTestSettings(t), utxoStoreURL)
			require.NoError(t, err)
			stp.utxoStore = utxoStore

			st := createSubtree(t, 4, true)
			subtreeBytes, err := st.Serialize()
			require.NoError(t, err)
			require.NoError(t, stp.subtreeStore.Set(t.Context(), st.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

			metaBytes, err := createSubtreeMeta(t, st).Serialize()
			require.NoError(t, err)
			require.NoError(t, stp.subtreeStore.Set(t.Context(), st.RootHash()[:], fileformat.FileTypeSubtreeMeta, metaBytes))

			_, _ = utxoStore.Create(t.Context(), coinbaseTx, 0)
			stp.InitCurrentBlockHeader(blockHeader)

			if tt.verdict != nil {
				for _, node := range st.Nodes[1:] {
					stp.TxEraVerdicts().Record(100, stp.TxEraVerdicts().NextGen(100), node.Hash, *tt.verdict)
				}
			}

			// A child of one of the block's transactions, already in the template: if its
			// parent is kept out, it must go too.
			child := chainhash.HashH([]byte("tx-era-template-child-of-moved-back"))
			require.NoError(t, stp.AddNodesDirectly([]*utxostore.UnminedTransaction{
				{Node: &subtreepkg.Node{Hash: child, Fee: 1, SizeInBytes: 1}, TxInpoints: inpointsWithParent(st.Nodes[1].Hash)},
			}, true))

			_, _, err = stp.moveBackBlock(t.Context(), &model.Block{
				Header:     prevBlockHeader,
				Height:     tt.blockHeight,
				Subtrees:   []*chainhash.Hash{st.RootHash()},
				CoinbaseTx: coinbaseTx,
			}, true)
			require.NoError(t, err)

			for _, node := range st.Nodes[1:] {
				_, ok := stp.currentTxMap.Get(node.Hash)
				require.Equal(t, tt.returned, ok, "tx %s", node.Hash)
			}

			_, ok := stp.currentTxMap.Get(child)
			require.Equal(t, tt.returned, ok, "the template child of a moved-back transaction")
			require.Equal(t, tt.returned, templateHolds(stp, child), "the template child of a moved-back transaction")
			require.Equal(t, tt.requested, stp.TakeTxEraRecheckRequested(), "a recheck is asked for")
		})
	}
}

// TestTxEra_MinedDroppedParentReleasesItsDescendants pins that a dropped transaction a block
// then mines is forgotten. Its descendants are validated against the confirmed parent under
// the next block's rules, and must not stay out of the template because of the drop.
func TestTxEra_MinedDroppedParentReleasesItsDescendants(t *testing.T) {
	f := newCatchUpQueueFixture(t, true)
	f.stp.SetTxEra(150)

	// Only the block may clear the record: drop the fixture's queued copy of txA, whose
	// re-admission would.
	for {
		if _, ok := f.stp.queue.dequeueBatch(math.MaxInt64); !ok {
			break
		}
	}

	unmined := func(hash chainhash.Hash, inpoints *subtreepkg.TxInpoints, unminedSince int) *utxostore.UnminedTransaction {
		return &utxostore.UnminedTransaction{Node: &subtreepkg.Node{Hash: hash, Fee: 1, SizeInBytes: 1}, TxInpoints: inpoints, UnminedSince: unminedSince}
	}

	// txA validated under other rules, then mined by another miner in block1.
	require.Empty(t, filterUnmined(f.stp, []*utxostore.UnminedTransaction{unmined(f.txA, &subtreepkg.TxInpoints{}, 99)}))

	require.NoError(t, f.stp.reorgBlocks(t.Context(), []*model.Block{}, []*model.Block{f.block1, f.block2}))

	child := chainhash.HashH([]byte("tx-era-child-of-mined"))
	require.Len(t, filterUnmined(f.stp, []*utxostore.UnminedTransaction{unmined(child, inpointsWithParent(f.txA), 150)}), 1,
		"a child of a dropped parent that has since been mined must be admitted")
}

// TestTxEra_RestartDroppedTxs pins the reload's handling of the dropped set: a reload
// re-derives it from the UTXO store, so records it does not find again (a parent mined
// meanwhile) are gone after a successful reload, and kept after a failed one.
func TestTxEra_RestartDroppedTxs(t *testing.T) {
	for _, reloaded := range []bool{true, false} {
		stp := newTestSubtreeProcessorForDequeueStaleness(t, context.Background())
		stp.SetTxEra(150)

		f := newTxEraFixture()

		require.Empty(t, filterUnmined(stp, []*utxostore.UnminedTransaction{
			{Node: &subtreepkg.Node{Hash: f.parent}, TxInpoints: &subtreepkg.TxInpoints{}, UnminedSince: 99},
		}))

		dropsBefore := promtestutil.ToFloat64(prometheusSubtreeProcessorTxEraDropped)

		finish := stp.RestartDroppedTxs()
		finish(reloaded)

		require.Equal(t, dropsBefore, promtestutil.ToFloat64(prometheusSubtreeProcessorTxEraDropped),
			"putting the old records back is not a drop")

		kept := filterUnmined(stp, []*utxostore.UnminedTransaction{
			{Node: &subtreepkg.Node{Hash: f.child}, TxInpoints: inpointsWithParent(f.parent), UnminedSince: 150},
		})

		if reloaded {
			require.Len(t, kept, 1, "a reload that did not find the parent again forgets it")
		} else {
			require.Empty(t, kept, "a failed reload keeps the records it was replacing")
		}
	}
}

// TestReset_RemoveMapReadDuringReset pins that a reset empties the remove map in place: the
// block assembly state endpoint reads its length from another goroutine, and a reset
// replacing the field raced with it (a smoke run caught it once era changes made resets
// routine on regtest).
func TestReset_RemoveMapReadDuringReset(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stp := newTestSubtreeProcessorForDequeueStaleness(t, ctx)
	stp.InitCurrentBlockHeader(blockHeader)
	stp.Start(ctx)
	t.Cleanup(func() { stp.Stop(ctx) })

	require.NoError(t, stp.removeMap.Put(chainhash.HashH([]byte("to-remove")), 1))

	done := make(chan struct{})
	go func() {
		defer close(done)

		for ctx.Err() == nil {
			_ = stp.GetRemoveMapLength()
		}
	}()

	for i := 0; i < 5; i++ {
		require.NoError(t, stp.Reset(stp.GetCurrentBlockHeader(), nil, nil, false, nil).Err)
	}

	cancel()
	<-done

	require.Zero(t, stp.GetRemoveMapLength(), "the reset empties the remove map")
}

// templateHolds reports whether hash is in one of the template's subtrees.
func templateHolds(stp *SubtreeProcessor, hash chainhash.Hash) bool {
	subtrees := append([]*subtreepkg.Subtree{}, stp.chainedSubtrees...)
	if cs := stp.currentSubtree.Load(); cs != nil {
		subtrees = append(subtrees, cs)
	}

	for _, st := range subtrees {
		for _, node := range st.Nodes {
			if node.Hash.Equal(hash) {
				return true
			}
		}
	}

	return false
}

// TestNothingToReload_AnswersWhateverTheProcessorState pins that NothingToReload never waits on a
// processor that is not serving requests: block assembly asks it after every block move, and a
// processor not started, or stopped, would otherwise hold it for good. It answers false there,
// so the caller rebuilds as before.
func TestNothingToReload_AnswersWhateverTheProcessorState(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stp := newTestSubtreeProcessorForDequeueStaleness(t, ctx)
	stp.InitCurrentBlockHeader(blockHeader)

	answer := func() bool {
		done := make(chan bool, 1)
		go func() { done <- stp.NothingToReload() }()

		select {
		case empty := <-done:
			return empty
		case <-time.After(5 * time.Second):
			require.FailNow(t, "NothingToReload did not answer")
			return false
		}
	}

	require.False(t, answer(), "a processor not started answers false")

	stp.Start(ctx)
	require.True(t, answer(), "a running processor with nothing in the template answers true")

	stp.Stop(ctx)
	require.False(t, answer(), "a stopped processor answers false")
}

// BenchmarkFilterTxEra measures the era filter on a dequeued 1024-transaction batch with
// nothing kept out: untagged, as an older sender sends, and tagged under the next block's rules,
// as the validator sends.
func BenchmarkFilterTxEra(b *testing.B) {
	stp := newTestSubtreeProcessorForDequeueStaleness(b, context.Background())
	stp.SetTxEra(150)

	nodes := make([]subtreepkg.Node, 1024)
	inpoints := make([]*subtreepkg.TxInpoints, 1024)
	heights := make([]uint32, 1024)

	for i := range nodes {
		nodes[i] = subtreepkg.Node{Hash: chainhash.HashH([]byte{byte(i), byte(i >> 8)}), Fee: 1, SizeInBytes: 1}
		inpoints[i] = &subtreepkg.TxInpoints{}
		heights[i] = 150
	}

	for _, tagged := range []bool{false, true} {
		name := "untagged"
		if tagged {
			name = "tagged"
		}

		b.Run(name, func(b *testing.B) {
			batch := &TxBatch{}

			b.ReportAllocs()

			for b.Loop() {
				batch.nodes, batch.txInpoints, batch.validatedHeights = nodes, inpoints, nil
				if tagged {
					batch.validatedHeights = heights
				}

				stp.filterTxEra([]*TxBatch{batch})
			}
		})
	}

	// At shadow, positioned arrivals against no cap, a cap none is below, and a count-only cap a
	// tenth of them are below (running_cap.go).
	positions := make([]uint64, len(nodes))
	for i := range positions {
		positions[i] = lane.Pack(3, uint64(i+1)) //nolint:gosec // i < 1024
	}

	for _, c := range []struct {
		name  string
		first uint64
		cap   bool
	}{{"positioned/no-cap", 0, false}, {"positioned/cap=none-over", 1, true}, {"positioned/cap=tenth-over", 103, true}} {
		b.Run(c.name, func(b *testing.B) {
			stp.settings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
			stp.laneCap.Store(nil)

			if c.cap {
				stp.laneCap.Store(newLaneCapView(1_000, &lane.Cap{Grants: []lane.CapGrant{{Lane: 3, First: c.first}}}))
			}

			batch := &TxBatch{}

			b.ReportAllocs()

			for b.Loop() {
				batch.nodes, batch.txInpoints, batch.validatedHeights, batch.positions = nodes, inpoints, nil, positions
				stp.filterTxEra([]*TxBatch{batch})
			}
		})
	}
}

// TestTxEra_FailedMoveKeepsTheDropsItWouldForget pins that a block move forgets the drops of the
// transactions its block mines only if the move completes. A move that fails after the forget
// leaves the block unapplied, so a child of such a transaction must still be kept out.
func TestTxEra_FailedMoveKeepsTheDropsItWouldForget(t *testing.T) {
	f := newStepRestoreFixture(t, stepRestoreOptions{})

	// f1, mined in the fork block F, was kept out of the template.
	f.stp.droppedMu.Lock()
	f.stp.recordDroppedLocked(f.f1)
	f.stp.droppedMu.Unlock()

	f.store.failCoinbaseOf.Store(f.blockF.CoinbaseTx.TxIDChainHash())
	defer f.store.failCoinbaseOf.Store(nil)

	err := f.stp.Reorg([]*model.Block{f.blockA}, []*model.Block{f.blockF, f.blockF2})
	require.Error(t, err)
	require.Contains(t, err.Error(), "error processing coinbase utxos")

	f.stp.droppedMu.Lock()
	_, stillDropped := f.stp.droppedTxs[f.f1]
	f.stp.droppedMu.Unlock()

	require.True(t, stillDropped, "the move that would have mined f1 failed")
	require.Equal(t, int64(1), f.stp.droppedCount.Load())
}
