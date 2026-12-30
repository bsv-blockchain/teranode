// Package blockassembly startup & recovery tests.
//
// These tests close coverage gaps for the BA-STARTUP contract:
//
//   - BA-STARTUP-008: CheckBlockAssemblyValidateInputs read-only check —
//     including the guarantee that detecting an invalid tx does NOT mutate
//     state, and that already-mined and skipped txs are excluded from the count.
//   - BA-STARTUP-003 / BA-STARTUP-011: the unmined-loading guard on the
//     ResetBlockAssemblyValidateInputs and CheckBlockAssemblyValidateInputs
//     endpoints (the two guarded operations not exercised in server_test.go).
//   - BA-STARTUP-007: validateUnminedTxInputs marks a transaction conflicting
//     and cascades eviction of its descendants. Both corrupted-state
//     conditions ((a) input spent by a different tx, (b) input spent by self
//     but a counter-conflicting tx is confirmed on chain) are covered.
package blockassembly

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	bt "github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockassembly/blockassembly_api"
	"github.com/bsv-blockchain/teranode/services/blockassembly/subtreeprocessor"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/lanereader/lanetest"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// hashPtrMatcher matches a *chainhash.Hash argument equal to h.
func hashPtrMatcher(h chainhash.Hash) interface{} {
	want := h
	return mock.MatchedBy(func(p *chainhash.Hash) bool {
		return p != nil && p.IsEqual(&want)
	})
}

// fieldsContain matches a []fields.FieldName argument that contains want.
func fieldsContain(want fields.FieldName) interface{} {
	return mock.MatchedBy(func(fs []fields.FieldName) bool {
		for _, f := range fs {
			if f == want {
				return true
			}
		}
		return false
	})
}

// txSpending builds a minimal transaction with a single input spending parent:0.
func txSpending(parent chainhash.Hash) *bt.Tx {
	tx := bt.NewTx()
	in := &bt.Input{PreviousTxOutIndex: 0}
	_ = in.PreviousTxIDAdd(&parent)
	tx.Inputs = []*bt.Input{in}
	return tx
}

func validationTestInpoints(t *testing.T, parent chainhash.Hash) subtreepkg.TxInpoints {
	t.Helper()
	inpoints, err := subtreepkg.NewTxInpointsFromInputs(txSpending(parent).Inputs)
	require.NoError(t, err)
	return inpoints
}

// ----------------------------------------------------------------------------
// BA-STARTUP-008 — CheckBlockAssemblyValidateInputs / CheckInputValidation
// ----------------------------------------------------------------------------

// CheckInputValidation is the read-only scan behind the
// CheckBlockAssemblyValidateInputs gRPC endpoint. It must report the number of
// unmined transactions whose inputs no longer validate, without mutating state.
func TestBlockAssembly_CheckInputValidation(t *testing.T) {
	initPrometheusMetrics()

	t.Run("no unmined transactions yields zero invalid", func(t *testing.T) {
		mockStore := new(utxostore.MockUtxostore)
		mockBC := &blockchain.Mock{}
		mockBC.On("GetBlockHeaderIDs", mock.Anything, mock.Anything, mock.Anything).Return([]uint32{0}, nil)

		iter := new(utxostore.MockUnminedTxIterator)
		iter.On("Next", mock.Anything).Return(nil, nil).Once()
		iter.On("Close").Return(nil)
		mockStore.On("GetUnminedTxIterator").Return(iter, nil)

		ba := &BlockAssembler{
			logger:           ulogger.TestLogger{},
			settings:         createTestSettings(t),
			utxoStore:        mockStore,
			blockchainClient: mockBC,
		}
		ba.setBestBlockHeader(model.GenesisBlockHeader, 0)

		invalid, err := ba.CheckInputValidation(context.Background())
		require.NoError(t, err)
		assert.Equal(t, 0, invalid, "a clean unmined set must report zero invalid transactions")

		mockStore.AssertExpectations(t)
		iter.AssertExpectations(t)
	})

	t.Run("transaction with unreadable inputs counts as invalid", func(t *testing.T) {
		mockStore := new(utxostore.MockUtxostore)
		mockBC := &blockchain.Mock{}
		mockBC.On("GetBlockHeaderIDs", mock.Anything, mock.Anything, mock.Anything).Return([]uint32{0}, nil)

		txHash := chainhash.HashH([]byte("ba-startup-008-invalid"))
		unmined := []*utxostore.UnminedTransaction{{
			Node: &subtreepkg.Node{Hash: txHash, Fee: 100, SizeInBytes: 250},
		}}

		iter := new(utxostore.MockUnminedTxIterator)
		iter.On("Next", mock.Anything).Return(unmined, nil).Once()
		iter.On("Next", mock.Anything).Return(nil, nil).Once()
		iter.On("Close").Return(nil)
		mockStore.On("GetUnminedTxIterator").Return(iter, nil)

		// validateUnminedTxInputs(dryRun=true) bails out (invalid) when the tx
		// metadata cannot be read.
		mockStore.On("Get", mock.Anything, mock.Anything, mock.Anything).
			Return(nil, errors.NewProcessingError("simulated metadata read failure"))

		ba := &BlockAssembler{
			logger:           ulogger.TestLogger{},
			settings:         createTestSettings(t),
			utxoStore:        mockStore,
			blockchainClient: mockBC,
		}
		ba.setBestBlockHeader(model.GenesisBlockHeader, 0)

		invalid, err := ba.CheckInputValidation(context.Background())
		require.NoError(t, err)
		assert.Equal(t, 1, invalid, "an unmined tx with unverifiable inputs must be counted invalid")
	})

	t.Run("genuinely conflicting tx is counted invalid without mutating state", func(t *testing.T) {
		// BA-STARTUP-008: the read-only check runs the SAME corrupted-state
		// detection as BA-STARTUP-007(a) — input spent by a different tx — but
		// MUST NOT mark the tx conflicting or evict anything. This is the
		// guarantee the "unreadable inputs" case above cannot prove, because
		// that path bails out before reaching any mutating branch.
		parentHash := chainhash.HashH([]byte("ba-startup-008-parent"))
		txHash := chainhash.HashH([]byte("ba-startup-008-loser"))
		winnerHash := chainhash.HashH([]byte("ba-startup-008-winner"))

		mockStore := new(utxostore.MockUtxostore)
		mockBC := &blockchain.Mock{}
		mockBC.On("GetBlockHeaderIDs", mock.Anything, mock.Anything, mock.Anything).Return([]uint32{0}, nil)

		unmined := []*utxostore.UnminedTransaction{{
			Node: &subtreepkg.Node{Hash: txHash, Fee: 100, SizeInBytes: 250},
		}}
		iter := new(utxostore.MockUnminedTxIterator)
		iter.On("Next", mock.Anything).Return(unmined, nil).Once()
		iter.On("Next", mock.Anything).Return(nil, nil).Once()
		iter.On("Close").Return(nil)
		mockStore.On("GetUnminedTxIterator").Return(iter, nil)

		// T spends parent:0, not yet conflicting.
		mockStore.On("Get", mock.Anything, hashPtrMatcher(txHash), mock.Anything).
			Return(&meta.Data{TxInpoints: validationTestInpoints(t, parentHash), Conflicting: false}, nil)
		// parent:0 is recorded as spent by a different ("winner") tx.
		mockStore.On("Get", mock.Anything, hashPtrMatcher(parentHash), mock.Anything).
			Return(&meta.Data{SpendingDatas: []*spend.SpendingData{spend.NewSpendingData(&winnerHash, 0)}}, nil)

		// No SetConflicting expectation is registered: testify will fail the
		// test if the read-only check attempts to mutate. The subtree processor
		// is likewise asserted untouched below.
		mockStp := &subtreeprocessor.MockSubtreeProcessor{}

		ba := &BlockAssembler{
			logger:           ulogger.TestLogger{},
			settings:         createTestSettings(t),
			utxoStore:        mockStore,
			blockchainClient: mockBC,
			subtreeProcessor: mockStp,
		}
		ba.setBestBlockHeader(model.GenesisBlockHeader, 0)

		invalid, err := ba.CheckInputValidation(context.Background())
		require.NoError(t, err)
		assert.Equal(t, 1, invalid, "a genuinely conflicting unmined tx must be counted invalid")

		mockStore.AssertExpectations(t)
		mockStore.AssertNotCalled(t, "SetConflicting", mock.Anything, mock.Anything, mock.Anything)
		mockStp.AssertNotCalled(t, "Remove", mock.Anything, mock.Anything)
	})

	t.Run("skipped and already-mined transactions are excluded from the count", func(t *testing.T) {
		// BA-STARTUP-008: only genuinely-unmined transactions are validated.
		// A tx flagged Skip, or one whose BlockIDs intersect the current chain,
		// MUST be excluded before validation runs. No per-tx Get expectations are
		// registered, so any attempt to validate either tx would panic the mock.
		const bestBlockID = uint32(7)

		skippedHash := chainhash.HashH([]byte("ba-startup-008-skipped"))
		minedHash := chainhash.HashH([]byte("ba-startup-008-mined"))

		mockStore := new(utxostore.MockUtxostore)
		mockBC := &blockchain.Mock{}
		mockBC.On("GetBlockHeaderIDs", mock.Anything, mock.Anything, mock.Anything).
			Return([]uint32{bestBlockID}, nil)

		unmined := []*utxostore.UnminedTransaction{
			{Node: &subtreepkg.Node{Hash: skippedHash}, Skip: true},
			{Node: &subtreepkg.Node{Hash: minedHash}, BlockIDs: []uint32{bestBlockID}},
		}
		iter := new(utxostore.MockUnminedTxIterator)
		iter.On("Next", mock.Anything).Return(unmined, nil).Once()
		iter.On("Next", mock.Anything).Return(nil, nil).Once()
		iter.On("Close").Return(nil)
		mockStore.On("GetUnminedTxIterator").Return(iter, nil)

		ba := &BlockAssembler{
			logger:           ulogger.TestLogger{},
			settings:         createTestSettings(t),
			utxoStore:        mockStore,
			blockchainClient: mockBC,
		}
		ba.setBestBlockHeader(model.GenesisBlockHeader, 0)

		invalid, err := ba.CheckInputValidation(context.Background())
		require.NoError(t, err)
		assert.Equal(t, 0, invalid, "skipped and already-mined txs must not be validated or counted")

		mockStore.AssertExpectations(t)
		mockStore.AssertNotCalled(t, "Get", mock.Anything, mock.Anything, mock.Anything)
	})

	for _, tc := range []struct {
		name       string
		position   uint64
		index      bool
		wantCount  int
		wantError  string
		readInputs bool
		noWindow   bool
		cappedSkip bool
		notCarried bool
		lateIndex  bool
	}{
		{name: "lanes: mined transaction with pruned parent", position: lane.Pack(1, 5), index: true},
		{name: "lanes: unmined transaction with unreadable inputs", position: lane.Pack(1, 9), index: true, wantCount: 1, readInputs: true},
		{name: "lanes: position below index coverage", position: lane.Pack(1, 3), index: true, wantError: "cannot determine"},
		{name: "lanes: missing position", index: true, wantError: "no valid lane position"},
		{name: "lanes: index unavailable", position: lane.Pack(1, 5), wantError: "did not reach the reload target"},
		{name: "lanes: a store that cannot read the window", position: lane.Pack(1, 9), index: true, noWindow: true, wantError: "cannot read"},
		{name: "lanes: a capped record its read left Skip is not checked", position: lane.Pack(1, 9), index: true, cappedSkip: true},
		{name: "lanes: a record with more parents than it carries is checked", position: lane.Pack(1, 9), index: true, wantCount: 1, readInputs: true, notCarried: true},
		{name: "lanes: the index arrives while the check waits for it", position: lane.Pack(1, 9), index: true, wantCount: 1, readInputs: true, lateIndex: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shortLaneWindowWait(t)

			lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil)
			t.Cleanup(func() { lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil) })
			if tc.index {
				rows, err := lane.BuildMapRows(1, roaring64.BitmapOf(5))
				require.NoError(t, err)
				idx := lane.NewIndex(lanetest.Depth)
				best := model.GenesisBlockHeader
				// The window load needs the rows of every block of the chain, height 0 included.
				require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: 6, Height: 0, Hash: *best.HashPrevBlock, TxCount: 1}, nil))
				require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: 7, Height: 1, Hash: *best.Hash(), Parent: *best.HashPrevBlock, TxCount: 1}, rows))
				require.NoError(t, idx.SetTip(*best.Hash()))
				if tc.lateIndex {
					view := laneReloadIndexView
					t.Cleanup(func() { laneReloadIndexView = view })
					laneReloadIndexView = func(height uint32, ids map[uint32]bool) *lane.ChainView {
						lanereader.InstallIndex(ulogger.TestLogger{}, idx)

						return view(height, ids)
					}
				} else {
					lanereader.InstallIndex(ulogger.TestLogger{}, idx)
				}
			}

			mockStore := new(utxostore.MockUtxostore)
			mockBC := &blockchain.Mock{}
			// The whole chain's block IDs, height+1 of them.
			mockBC.On("GetBlockHeaderIDs", mock.Anything, mock.Anything, uint64(2)).Return([]uint32{7, 6}, nil).Once()
			// With no index the check waits for one, asking each time round whether the target is on the best chain.
			if !tc.index {
				mockBC.On("GetBlockHeader", mock.Anything, model.GenesisBlockHeader.Hash()).Return(model.GenesisBlockHeader, &model.BlockHeaderMeta{ID: 7, Height: 1}, nil)
				mockBC.On("CheckBlockIsInCurrentChain", mock.Anything, []uint32{7}).Return(true, nil)
			}
			txHash := chainhash.HashH([]byte(tc.name))
			record := laneCheckRecord(txHash, tc.position)
			record.ParentsNotCarried = tc.notCarried
			// GetUnminedTxIterator has no expectation, so a call to it fails the test.
			var store utxostore.Store = &laneWindowStore{Store: mockStore, records: []utxostore.LaneWindowRecord{record}}
			if tc.noWindow {
				store = mockStore
			}
			if tc.readInputs {
				mockStore.On("Get", mock.Anything, mock.Anything, mock.Anything).Return(nil, errors.NewProcessingError("missing parent")).Once()
			}
			t.Cleanup(func() { mockBC.AssertExpectations(t); mockStore.AssertExpectations(t) })
			cfg := createTestSettings(t)
			cfg.UtxoStore.LaneMigration = settings.LaneMigrationLanes
			// On, so only the input check's own choice keeps the parent check's rules off the load.
			cfg.BlockAssembly.OnRestartValidateParentChain = true
			if tc.cappedSkip {
				record.Tx.Skip = true
				cfg.UtxoStore.UnminedTxRetention = 0
				mockBC.On("LaneCap", mock.Anything, mock.Anything, uint32(1)).
					Return(&lane.Cap{Grants: []lane.CapGrant{{Lane: 1, First: 100}}}, nil).Once()
			}
			ba := &BlockAssembler{logger: ulogger.TestLogger{}, settings: cfg, utxoStore: store, blockchainClient: mockBC}
			ba.setBestBlockHeader(model.GenesisBlockHeader, 1)
			// The check runs beside the main loop, so it leaves the loop's fork transaction set alone:
			// marking it loaded would drop transactions no pool reload has read.
			loaded := &map[chainhash.Hash]struct{}{}
			ba.skippedForkPoolable = map[chainhash.Hash]struct{}{chainhash.HashH([]byte("skipped fork")): {}}
			ba.skippedForkPoolableLoaded.Store(loaded)
			count, err := ba.CheckInputValidation(t.Context())
			require.Same(t, loaded, ba.skippedForkPoolableLoaded.Load())
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.wantCount, count)
			}
		})
	}

	t.Run("lanes: depth 1000 keeps the floor anchor in the counter-conflict check", func(t *testing.T) {
		lanereader.Start(t.Context(), nil, test.CreateBaseTestSettings(t), nil)
		t.Cleanup(func() { lanereader.Start(t.Context(), nil, test.CreateBaseTestSettings(t), nil) })

		const depth = uint32(1000)
		idx := lane.NewIndex(depth)
		for h := uint32(1); h <= depth+1; h++ {
			var rows []lane.MapRow
			hash := laneTestHash(h)
			if h == depth+1 {
				hash = *model.GenesisBlockHeader.Hash()
			}
			if h == 1 {
				var err error
				rows, err = lane.BuildMapRows(1, roaring64.BitmapOf(1, 2, 3, 4, 5, 6, 7, 8, 9, 10))
				require.NoError(t, err)
			}
			require.NoError(t, idx.AddBlock(lane.IndexBlock{
				ID: counterBlockID(h), Height: h, Hash: hash, Parent: laneTestHash(h - 1), TxCount: 1,
			}, rows))
		}
		require.NoError(t, idx.SetTip(*model.GenesisBlockHeader.Hash()))
		require.Equal(t, uint32(1), idx.Snapshot().AnchorHeight())
		lanereader.InstallIndex(ulogger.TestLogger{}, idx)
		shortLaneWindowWait(t)
		// The check reads every ID. The first 1000 alone stop at height 2, one short of the folded anchor.
		ids := make([]uint32, 0, depth+1)
		for h := depth + 1; h > 0; h-- {
			ids = append(ids, counterBlockID(h))
		}

		txHash := chainhash.HashH([]byte("depth-1000-valid-tx"))
		parentHash := chainhash.HashH([]byte("depth-1000-parent"))
		counterHash := chainhash.HashH([]byte("depth-1000-unmined-rival"))
		mockStore := new(utxostore.MockUtxostore)
		mockBC := &blockchain.Mock{}
		call := mockBC.On("GetBlockHeaderIDs", mock.Anything, mock.Anything, mock.Anything).Return([]uint32(nil), nil).Once()
		call.Run(func(args mock.Arguments) {
			call.ReturnArguments[0] = ids[:min(args.Get(2).(uint64), uint64(len(ids)))]
		})
		mockBC.On("LaneCap", mock.Anything, mock.Anything, mock.Anything).Return(&lane.Cap{}, nil).Once()
		store := &laneWindowStore{Store: mockStore, records: []utxostore.LaneWindowRecord{laneCheckRecord(txHash, lane.Pack(1, 70))}}
		mockStore.On("Get", mock.Anything, hashPtrMatcher(txHash), mock.Anything).
			Return(&meta.Data{TxInpoints: validationTestInpoints(t, parentHash)}, nil).Once()
		mockStore.On("Get", mock.Anything, hashPtrMatcher(parentHash), fieldsContain(fields.Utxos)).
			Return(&meta.Data{SpendingDatas: []*spend.SpendingData{spend.NewSpendingData(&txHash, 0)}}, nil).Once()
		mockStore.On("Get", mock.Anything, hashPtrMatcher(parentHash), fieldsContain(fields.ConflictingChildren)).
			Return(&meta.Data{ConflictingChildren: []chainhash.Hash{counterHash}}, nil).Once()
		mockStore.On("Get", mock.Anything, hashPtrMatcher(counterHash), fieldsContain(fields.LanePosition)).
			Return(&meta.Data{LanePosition: lane.Pack(1, 61)}, nil).Once()
		t.Cleanup(func() { mockBC.AssertExpectations(t); mockStore.AssertExpectations(t) })

		cfg := createTestSettings(t)
		cfg.UtxoStore.LaneMigration = settings.LaneMigrationLanes
		cfg.GlobalBlockHeightRetention = depth
		require.Equal(t, depth, cfg.LaneDepth())
		ba := &BlockAssembler{logger: ulogger.TestLogger{}, settings: cfg, utxoStore: store, blockchainClient: mockBC}
		ba.setBestBlockHeader(model.GenesisBlockHeader, depth+1)

		count, err := ba.CheckInputValidation(t.Context())
		require.NoError(t, err)
		require.Zero(t, count, "an unmined rival must not make a valid transaction appear invalid")
		mockBC.AssertCalled(t, "GetBlockHeaderIDs", mock.Anything, mock.Anything, uint64(depth+2))
	})
}

// laneCheckRecord is a lane window record of a transaction with no parents at pos.
func laneCheckRecord(hash chainhash.Hash, pos uint64) utxostore.LaneWindowRecord {
	return utxostore.LaneWindowRecord{Hash: hash, LanePosition: pos, Tx: &utxostore.UnminedTransaction{
		Node: &subtreepkg.Node{Hash: hash}, TxInpoints: &subtreepkg.TxInpoints{}, LanePosition: pos,
	}}
}

// CheckBlockAssemblyValidateInputs surfaces the invalid count as a gRPC error
// and is gated by the unmined-loading guard (BA-STARTUP-003 / BA-STARTUP-011).
func TestBlockAssembly_CheckBlockAssemblyValidateInputs_GRPC(t *testing.T) {
	t.Run("clean state returns ok", func(t *testing.T) {
		server, _ := setupServer(t)
		require.NoError(t, server.blockAssembler.Start(t.Context()))

		_, err := server.CheckBlockAssemblyValidateInputs(t.Context(), &blockassembly_api.EmptyMessage{})
		require.NoError(t, err, "BA-STARTUP-008: a clean unmined set must validate without error")
	})

	t.Run("rejected while unmined transactions are loading", func(t *testing.T) {
		server, _ := setupServer(t)
		server.blockAssembler.unminedTransactionsLoading.Store(true)

		_, err := server.CheckBlockAssemblyValidateInputs(t.Context(), &blockassembly_api.EmptyMessage{})
		require.Error(t, err, "BA-STARTUP-011: CheckBlockAssemblyValidateInputs must reject while loading")
		require.Contains(t, err.Error(),
			"service not ready - unmined transactions are still being loaded")
	})
}

// ResetBlockAssemblyValidateInputs is the third reset variant and is likewise
// gated by the unmined-loading guard (BA-STARTUP-003 / BA-STARTUP-011).
func TestBlockAssembly_ResetBlockAssemblyValidateInputs_LoadingGuard(t *testing.T) {
	server, _ := setupServer(t)
	server.blockAssembler.unminedTransactionsLoading.Store(true)

	_, err := server.ResetBlockAssemblyValidateInputs(t.Context(), &blockassembly_api.EmptyMessage{})
	require.Error(t, err, "BA-STARTUP-011: ResetBlockAssemblyValidateInputs must reject while loading")
	require.Contains(t, err.Error(),
		"service not ready - unmined transactions are still being loaded")
}

// ----------------------------------------------------------------------------
// BA-STARTUP-007 — validateUnminedTxInputs marks conflicting + cascades
// ----------------------------------------------------------------------------

// Case (a): an unmined transaction whose input is recorded in the UTXO store as
// spent by a DIFFERENT transaction must be marked conflicting, and the marking
// must cascade to its descendants, evicting each cascaded tx from the subtree
// processor.
func TestBlockAssembly_ValidateUnminedTxInputs_CaseA_SpentByDifferentTxCascades(t *testing.T) {
	ctx := context.Background()

	parentHash := chainhash.HashH([]byte("case-a-parent"))
	winnerHash := chainhash.HashH([]byte("case-a-winner"))
	txHash := chainhash.HashH([]byte("case-a-loser"))
	childHash := chainhash.HashH([]byte("case-a-child"))
	grandchildHash := chainhash.HashH([]byte("case-a-grandchild"))

	mockStore := new(utxostore.MockUtxostore)
	// T metadata: one input spending parentHash:0, not yet conflicting.
	mockStore.On("Get", mock.Anything, hashPtrMatcher(txHash), mock.Anything).
		Return(&meta.Data{TxInpoints: validationTestInpoints(t, parentHash), Conflicting: false}, nil)
	// parent:0 is spent by a different ("winner") tx.
	mockStore.On("Get", mock.Anything, hashPtrMatcher(parentHash), mock.Anything).
		Return(&meta.Data{SpendingDatas: []*spend.SpendingData{spend.NewSpendingData(&winnerHash, 0)}}, nil)
	// MarkConflictingRecursively BFS: T -> child -> grandchild -> (none).
	mockStore.On("SetConflicting", mock.Anything, []chainhash.Hash{txHash}, true).
		Return([]*utxostore.Spend{{TxID: &txHash, Vout: 0}}, []chainhash.Hash{childHash}, nil)
	mockStore.On("SetConflicting", mock.Anything, []chainhash.Hash{childHash}, true).
		Return([]*utxostore.Spend{{TxID: &childHash, Vout: 0}}, []chainhash.Hash{grandchildHash}, nil)
	mockStore.On("SetConflicting", mock.Anything, []chainhash.Hash{grandchildHash}, true).
		Return([]*utxostore.Spend{{TxID: &grandchildHash, Vout: 0}}, []chainhash.Hash{}, nil)

	mockStp := &subtreeprocessor.MockSubtreeProcessor{}
	mockStp.On("Remove", mock.Anything, txHash).Return(nil).Once()
	mockStp.On("Remove", mock.Anything, childHash).Return(nil).Once()
	mockStp.On("Remove", mock.Anything, grandchildHash).Return(nil).Once()

	ba := &BlockAssembler{
		logger:           ulogger.TestLogger{},
		settings:         createTestSettings(t),
		utxoStore:        mockStore,
		subtreeProcessor: mockStp,
	}

	ok, err := ba.validateUnminedTxInputs(ctx, txHash, map[uint32]bool{0: true}, false)
	require.NoError(t, err)
	assert.False(t, ok, "BA-STARTUP-007(a): tx whose input is spent by another tx must be invalid")

	mockStore.AssertExpectations(t)
	mockStp.AssertExpectations(t)
	mockStp.AssertNumberOfCalls(t, "Remove", 3)
}

// Case (b): a tx spending its own input, whose parent has a counter-conflicting child confirmed
// on the current chain, is marked conflicting. At utxostore_laneMigration lanes the counter is
// confirmed when a lane row of the chain takes its position.
func TestBlockAssembly_ValidateUnminedTxInputs_CaseB_CounterConflictingOnChain(t *testing.T) {
	ctx := context.Background()

	parentHash := chainhash.HashH([]byte("case-b-parent"))
	txHash := chainhash.HashH([]byte("case-b-tx"))
	counterHash := chainhash.HashH([]byte("case-b-counter"))
	earlierHash := chainhash.HashH([]byte("case-b-earlier"))
	const confirmedBlockID = uint32(42)

	takes := map[uint32][]uint64{905: {1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, 1003: {20}, 1004: {61}}
	rowsIdx := func(t *testing.T) *lane.Index { return counterLaneIndex(t, lanetest.Depth, nil, takes, 0) }
	// Settle depth 5: blocks up to 1005 are folded, so the floors are anchored above block 1003.
	foldedIdx := func(t *testing.T) *lane.Index { return counterLaneIndex(t, 5, nil, takes, 0) }
	// Block 1009 took 40 and 42; its row's hole at 41 spills and cannot be read back.
	unreadIdx := func(t *testing.T) *lane.Index {
		return counterLaneIndex(t, lanetest.Depth, lane.NewOverflow(0, func(context.Context, uint32) ([]lane.MapRow, error) {
			return nil, context.DeadlineExceeded
		}, time.Second), map[uint32][]uint64{1009: {40, 42}}, 0)
	}
	// Block 1006's rows have not come.
	pendingIdx := func(t *testing.T) *lane.Index { return counterLaneIndex(t, lanetest.Depth, nil, takes, 1006) }
	// Block 1009 took 40 and 42; its row's hole at 41 spills, and nothing has read it back since the
	// restart.
	coldIdx := func(t *testing.T) *lane.Index {
		return counterLaneIndex(t, lanetest.Depth, lane.NewOverflow(0, func(_ context.Context, id uint32) ([]lane.MapRow, error) {
			if id != counterBlockID(1009) {
				return nil, nil
			}

			return lane.BuildMapRows(1, roaring64.BitmapOf(40, 42))
		}, time.Second), map[uint32][]uint64{1009: {40, 42}}, 0)
	}

	for _, tc := range []struct {
		name        string
		step        settings.LaneMigration
		index       func(t *testing.T) *lane.Index
		best        uint32
		counter     *meta.Data
		earlier     *meta.Data
		chain       map[uint32]bool
		wantInvalid bool
		wantErr     string
		route       string // validateUnminedTxInputs by default, or its dry run, or the reload's retrying check
		wantBeat    bool
	}{
		{"off: block IDs on the chain", settings.LaneMigrationOff, nil, 0,
			&meta.Data{BlockIDs: []uint32{confirmedBlockID}}, nil, map[uint32]bool{confirmedBlockID: true}, true, "", "", false},
		{"lanes: a row of the chain takes the position", settings.LaneMigrationLanes, rowsIdx, 1010,
			&meta.Data{LanePosition: lane.Pack(1, 20)}, nil, counterChainIDs(900, 1010), true, "", "", false},
		{"lanes: block IDs alone do not confirm it", settings.LaneMigrationLanes, rowsIdx, 1003,
			&meta.Data{BlockIDs: []uint32{counterBlockID(1003)}, LanePosition: lane.Pack(1, 61)}, nil, counterChainIDs(900, 1003), false, "", "", false},
		{"off: a second rival on the chain confirms it", settings.LaneMigrationOff, nil, 0,
			&meta.Data{BlockIDs: []uint32{confirmedBlockID}}, &meta.Data{BlockIDs: []uint32{7}}, map[uint32]bool{confirmedBlockID: true}, true, "", "", false},
		{"lanes: a second rival taken by a row confirms it", settings.LaneMigrationLanes, rowsIdx, 1010,
			&meta.Data{LanePosition: lane.Pack(1, 20)}, &meta.Data{LanePosition: lane.Pack(1, 70)}, counterChainIDs(900, 1010), true, "", "", false},
		{"lanes: no rival needs no lane index", settings.LaneMigrationLanes, nil, 1010,
			nil, nil, counterChainIDs(900, 1010), false, "", "", false},
		{"lanes: no lane index fails closed", settings.LaneMigrationLanes, nil, 1010,
			&meta.Data{LanePosition: lane.Pack(1, 20)}, nil, counterChainIDs(900, 1010), false, "not ready", "", false},
		{"lanes: an index behind the best block fails closed", settings.LaneMigrationLanes, rowsIdx, 1011,
			&meta.Data{LanePosition: lane.Pack(1, 70)}, nil, counterChainIDs(900, 1011), false, "has not loaded the best block", "", false},
		{"lanes: a counter with no lane position fails closed", settings.LaneMigrationLanes, rowsIdx, 1010,
			&meta.Data{}, nil, counterChainIDs(900, 1010), false, "has no lane position", "", false},
		{"lanes: an unread spilled row fails closed", settings.LaneMigrationLanes, unreadIdx, 1010,
			&meta.Data{LanePosition: lane.Pack(1, 41)}, nil, counterChainIDs(900, 1010), false, "is not loaded", "", false},
		{"lanes: a cold cache is read back", settings.LaneMigrationLanes, coldIdx, 1010,
			&meta.Data{LanePosition: lane.Pack(1, 41)}, nil, counterChainIDs(900, 1010), false, "", "", true},
		{"lanes: a cold cache is read back in the dry run, which does not beat", settings.LaneMigrationLanes, coldIdx, 1010,
			&meta.Data{LanePosition: lane.Pack(1, 41)}, nil, counterChainIDs(900, 1010), false, "", "dry run", false},
		{"lanes: a cold cache is read back by the reload's retrying check, which beats", settings.LaneMigrationLanes, coldIdx, 1010,
			&meta.Data{LanePosition: lane.Pack(1, 41)}, nil, counterChainIDs(900, 1010), false, "", "reload", true},
		{"lanes: a position below what the index saw fails closed", settings.LaneMigrationLanes, rowsIdx, 1010,
			&meta.Data{LanePosition: lane.Pack(5, 20)}, nil, counterChainIDs(900, 1010), false, "below what the lane index holds", "", false},
		{"lanes: floors anchored above the best block fail closed", settings.LaneMigrationLanes, foldedIdx, 1003,
			&meta.Data{LanePosition: lane.Pack(1, 20)}, nil, counterChainIDs(900, 1003), false, "floors are not on the chain judged", "", false},
		{"lanes: a main-chain block with no rows fails closed", settings.LaneMigrationLanes, pendingIdx, 1010,
			&meta.Data{LanePosition: lane.Pack(1, 70)}, nil, counterChainIDs(900, 1010), false, "main-chain block with no rows", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil)
			t.Cleanup(func() { lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil) })

			if tc.index != nil {
				lanereader.InstallIndex(ulogger.TestLogger{}, tc.index(t))
			}

			mockStore := new(utxostore.MockUtxostore)
			// T metadata.
			mockStore.On("Get", mock.Anything, hashPtrMatcher(txHash), mock.Anything).
				Return(&meta.Data{TxInpoints: validationTestInpoints(t, parentHash), Conflicting: false}, nil)
			// parent:0 is spent by T itself (matches) -> fall through to case 2.
			mockStore.On("Get", mock.Anything, hashPtrMatcher(parentHash), fieldsContain(fields.Utxos)).
				Return(&meta.Data{SpendingDatas: []*spend.SpendingData{spend.NewSpendingData(&txHash, 0)}}, nil)
			// parent has a counter-conflicting child (not T).
			// A row with no counter has only T itself in the contest.
			children := []chainhash.Hash{counterHash}
			if tc.earlier != nil {
				// A rival that does not confirm is judged first, so the check must go on to the next.
				children = []chainhash.Hash{earlierHash, counterHash}
			}

			if tc.counter == nil {
				children = []chainhash.Hash{txHash}
			} else {
				// Only the field the step judges by is answered: block IDs at off, the lane position at lanes.
				counterField := fields.BlockIDs
				if tc.step == settings.LaneMigrationLanes {
					counterField = fields.LanePosition
				}

				mockStore.On("Get", mock.Anything, hashPtrMatcher(counterHash), fieldsContain(counterField)).Return(tc.counter, nil)

				if tc.earlier != nil {
					mockStore.On("Get", mock.Anything, hashPtrMatcher(earlierHash), fieldsContain(counterField)).Return(tc.earlier, nil)
				}
			}

			mockStore.On("Get", mock.Anything, hashPtrMatcher(parentHash), fieldsContain(fields.ConflictingChildren)).
				Return(&meta.Data{ConflictingChildren: children}, nil)

			mockStp := &subtreeprocessor.MockSubtreeProcessor{}

			if tc.wantInvalid {
				// markAsConflicting(T): no descendants.
				mockStore.On("SetConflicting", mock.Anything, []chainhash.Hash{txHash}, true).
					Return([]*utxostore.Spend{{TxID: &txHash, Vout: 0}}, []chainhash.Hash{}, nil)
				mockStp.On("Remove", mock.Anything, txHash).Return(nil).Once()
			}

			tSettings := createTestSettings(t)
			tSettings.UtxoStore.LaneMigration = tc.step

			ba := &BlockAssembler{
				logger:           ulogger.TestLogger{},
				settings:         tSettings,
				utxoStore:        mockStore,
				subtreeProcessor: mockStp,
			}
			ba.bestBlock.Store(&BestBlockInfo{Header: &model.BlockHeader{}, Height: tc.best})

			ba.heartbeat.SetLastBeatForTest(time.Now().Add(-time.Hour))

			var (
				ok  bool
				err error
			)

			if tc.route == "reload" {
				var conflicting bool
				ok, conflicting, err = ba.checkUnminedTxInputsRetrying(ctx, txHash, tc.chain, &atomic.Bool{})
				ok = ok && !conflicting
			} else {
				ok, err = ba.validateUnminedTxInputs(ctx, txHash, tc.chain, tc.route == "dry run")
			}
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)

				return
			}

			require.NoError(t, err)
			require.Equal(t, !tc.wantInvalid, ok)
			require.Equal(t, tc.wantBeat, ba.heartbeat.Age() < time.Minute, "a wait for a spilled row beats outside the dry run only")

			mockStore.AssertExpectations(t)
			mockStp.AssertExpectations(t)
		})
	}
}

// counterBlockID is the ID of the fixture's block at height h, kept apart from h so that a height
// read where an ID belongs fails.
func counterBlockID(h uint32) uint32 { return h + 5000 }

// counterChainIDs is the fixture's chain from height from to height to, as block IDs.
func counterChainIDs(from, to uint32) map[uint32]bool {
	return laneTestIDs(counterBlockID(from), counterBlockID(to))
}

// counterLaneIndex holds blocks at heights 900 to 1010 on one chain, each with a coinbase and the
// ID counterBlockID gives it, and takes lane 1 positions as takes says, by height. Blocks depth
// below 1010 fold into the floors; over, when set, is the spill budget; pending, when set, is the
// height of a block whose rows have not come.
func counterLaneIndex(t *testing.T, depth uint32, over *lane.Overflow, takes map[uint32][]uint64, pending uint32) *lane.Index {
	t.Helper()

	idx := lane.NewIndex(depth)
	if over != nil {
		idx = lane.NewIndexWithOverflow(depth, over)
	}

	for h := uint32(900); h <= 1010; h++ {
		var rows []lane.MapRow

		if ps, ok := takes[h]; ok {
			var err error

			rows, err = lane.BuildMapRows(1, roaring64.BitmapOf(ps...))
			require.NoError(t, err)
		}

		block := lane.IndexBlock{ID: counterBlockID(h), Height: h, Hash: laneTestHash(h), Parent: laneTestHash(h - 1), TxCount: 1}
		if h == pending {
			block.TxCount, block.RowsPending = 5, true
		}

		require.NoError(t, idx.AddBlock(block, rows))
	}

	require.NoError(t, idx.SetTip(laneTestHash(1010)))

	return idx
}

// A tx spending several outputs of one parent reads the parent's spends and its
// conflicting children once each, not once per output.
func TestBlockAssembly_ValidateUnminedTxInputs_ReadsEachParentOnce(t *testing.T) {
	ctx := context.Background()

	parentHash := chainhash.HashH([]byte("one-read-parent"))
	txHash := chainhash.HashH([]byte("one-read-tx"))

	const outputs = 5

	tx := bt.NewTx()
	spendingDatas := make([]*spend.SpendingData, outputs)

	for i := uint32(0); i < outputs; i++ {
		in := &bt.Input{PreviousTxOutIndex: i}
		require.NoError(t, in.PreviousTxIDAdd(&parentHash))
		tx.Inputs = append(tx.Inputs, in)
		spendingDatas[i] = spend.NewSpendingData(&txHash, int(i))
	}

	inpoints, err := subtreepkg.NewTxInpointsFromInputs(tx.Inputs)
	require.NoError(t, err)

	mockStore := new(utxostore.MockUtxostore)
	mockStore.On("Get", mock.Anything, hashPtrMatcher(txHash), mock.Anything).
		Return(&meta.Data{TxInpoints: inpoints}, nil)
	mockStore.On("Get", mock.Anything, hashPtrMatcher(parentHash), fieldsContain(fields.Utxos)).
		Return(&meta.Data{SpendingDatas: spendingDatas}, nil).Once()
	// Two conflicting children, neither confirmed: each is read once, not once per output.
	counterA := chainhash.HashH([]byte("one-read-counter-a"))
	counterB := chainhash.HashH([]byte("one-read-counter-b"))
	mockStore.On("Get", mock.Anything, hashPtrMatcher(parentHash), fieldsContain(fields.ConflictingChildren)).
		Return(&meta.Data{ConflictingChildren: []chainhash.Hash{counterA, counterB}}, nil).Once()
	mockStore.On("Get", mock.Anything, hashPtrMatcher(counterA), fieldsContain(fields.BlockIDs)).
		Return(&meta.Data{BlockIDs: []uint32{7}}, nil).Once()
	mockStore.On("Get", mock.Anything, hashPtrMatcher(counterB), fieldsContain(fields.BlockIDs)).
		Return(&meta.Data{}, nil).Once()

	ba := &BlockAssembler{
		logger:    ulogger.TestLogger{},
		settings:  createTestSettings(t),
		utxoStore: mockStore,
	}

	ok, err := ba.validateUnminedTxInputs(ctx, txHash, map[uint32]bool{0: true}, true)
	require.NoError(t, err)
	require.True(t, ok)

	mockStore.AssertExpectations(t)
	mockStore.AssertNumberOfCalls(t, "Get", 5)
}

// warnCapturingLogger records every Warnf message so a test can assert on its content.
type warnCapturingLogger struct {
	ulogger.TestLogger
	warns []string
}

func (l *warnCapturingLogger) Warnf(format string, args ...interface{}) {
	l.warns = append(l.warns, fmt.Sprintf(format, args...))
}

// Issue 1768 diagnostics gap: when the parent lookup fails, validateUnminedTxInputs
// used to return false silently, so CheckBlockAssemblyValidateInputs could only report
// "found N unmined transactions with invalid inputs" with no indication of which ones
// or why. The offending transaction and parent must be logged at WARN.
func TestBlockAssembly_ValidateUnminedTxInputs_MissingParentIsLogged(t *testing.T) {
	ctx := context.Background()

	parentHash := chainhash.HashH([]byte("missing-parent"))
	txHash := chainhash.HashH([]byte("orphaned-child"))

	t.Run("store error", func(t *testing.T) {
		mockStore := new(utxostore.MockUtxostore)
		mockStore.On("Get", mock.Anything, hashPtrMatcher(txHash), mock.Anything).
			Return(&meta.Data{TxInpoints: validationTestInpoints(t, parentHash), Conflicting: false}, nil)
		mockStore.On("Get", mock.Anything, hashPtrMatcher(parentHash), mock.Anything).
			Return(nil, errors.NewTxNotFoundError("%s not found", parentHash.String()))

		logger := &warnCapturingLogger{}

		ba := &BlockAssembler{
			logger:    logger,
			settings:  createTestSettings(t),
			utxoStore: mockStore,
		}

		ok, err := ba.validateUnminedTxInputs(ctx, txHash, map[uint32]bool{0: true}, true)
		require.NoError(t, err, "a parent that is not found is a verdict, not a store failure")
		assert.False(t, ok, "tx whose parent cannot be loaded must be invalid")

		require.Len(t, logger.warns, 1, "missing parent must be logged exactly once")
		assert.Contains(t, logger.warns[0], txHash.String())
		assert.Contains(t, logger.warns[0], parentHash.String())
		assert.Contains(t, logger.warns[0], "not found")

		mockStore.AssertExpectations(t)
	})

	t.Run("nil parent without error", func(t *testing.T) {
		mockStore := new(utxostore.MockUtxostore)
		mockStore.On("Get", mock.Anything, hashPtrMatcher(txHash), mock.Anything).
			Return(&meta.Data{TxInpoints: validationTestInpoints(t, parentHash), Conflicting: false}, nil)
		mockStore.On("Get", mock.Anything, hashPtrMatcher(parentHash), mock.Anything).
			Return(nil, nil)

		logger := &warnCapturingLogger{}

		ba := &BlockAssembler{
			logger:    logger,
			settings:  createTestSettings(t),
			utxoStore: mockStore,
		}

		// A store answering with no record and no error has failed to answer, so
		// this reports an error naming both hashes rather than a verdict: calling
		// the transaction invalid would drop it from the candidate on a store fault.
		ok, err := ba.validateUnminedTxInputs(ctx, txHash, map[uint32]bool{0: true}, true)
		require.Error(t, err)
		assert.False(t, ok)
		assert.Contains(t, err.Error(), txHash.String())
		assert.Contains(t, err.Error(), parentHash.String())

		mockStore.AssertExpectations(t)
	})
}
