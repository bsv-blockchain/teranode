package blockvalidation

import (
	"context"
	"net/url"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	bec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	"github.com/bsv-blockchain/teranode/services/blockassembly/blockassembly_api"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/blockvalidation/blockvalidation_api"
	"github.com/bsv-blockchain/teranode/services/subtreevalidation"
	"github.com/bsv-blockchain/teranode/stores/blob"
	blobmemory "github.com/bsv-blockchain/teranode/stores/blob/memory"
	bloboptions "github.com/bsv-blockchain/teranode/stores/blob/options"
	blockchain_store "github.com/bsv-blockchain/teranode/stores/blockchain"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/test/utils/transactions"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/test/fault"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// These tests pin processBlockFound on the unified below-checkpoint route now that legacy
// blocks are applied one at a time: a block whose parent is stored is quick-validated and
// committed inline, and a legacy block whose parent is not stored comes back as a local fault
// rather than a silent nil from the catch-up divert.
//
// The routing tests use coinbase-only blocks, which need no subtree files on disk. The
// provenance tests below use a block that spends a stored parent, because "never reaches
// SpendAndCreate" has to be read off the UTXO store.

type unifiedRouteServer struct {
	s *Server
	// calls logs every call to the real blockchain client (LocalClient over a sqlitememory
	// store); the tests read the blocks that reached AddBlock off it.
	calls *fault.Plan
	// client is the real blockchain client behind the fault plan, for tests that read or change
	// the chain directly.
	client       blockchain.ClientI
	utxoStore    *sql.Store
	subtreeStore blob.Store
	// subtreeValidation is a testify mock with no expectations: the quick route must never
	// call it, and a call with no expectation panics, which is the point. A test that drives
	// the full route adds the one expectation it wants first.
	subtreeValidation *subtreevalidation.MockSubtreeValidation
	genesis           chainhash.Hash
	bits              model.NBit
}

// addedBlocks returns the hashes of the blocks that reached AddBlock, in call order. A call the
// plan failed (Fail) never reached the store and is left out.
func (us *unifiedRouteServer) addedBlocks() []chainhash.Hash {
	var added []chainhash.Hash

	for _, c := range us.calls.CallsTo("AddBlock") {
		if c.Injected {
			continue
		}

		added = append(added, *c.Args[0].(*model.Block).Hash())
	}

	return added
}

// newUnifiedRouteServer builds a Server wired for the unified below-checkpoint route: real
// sqlitememory blockchain and UTXO stores, a checkpoint above every test height, no
// block-assembly client so the gate is skipped, no p2p client, and a subtree validation
// mock that panics on any call nobody expected.
func newUnifiedRouteServer(t *testing.T, name string) *unifiedRouteServer {
	t.Helper()

	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	logger := ulogger.TestLogger{}
	tSettings := test.CreateBaseTestSettings(t)

	genesisHash := tSettings.ChainCfgParams.GenesisHash
	tSettings.ChainCfgParams.Checkpoints = []chaincfg.Checkpoint{{Height: 1000, Hash: genesisHash}}

	tSettings.BlockValidation.QuickValidateBelowCheckpoint = true
	tSettings.BlockValidation.OutpointOnlyBelowCheckpoint = true
	tSettings.BlockValidation.QuickValidateSkipUtxoLock = true

	utxoStoreURL, err := url.Parse("sqlitememory:///" + name)
	require.NoError(t, err)

	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(t, err)
	t.Cleanup(func() { _ = utxoStore.Close(context.Background()) })
	require.NoError(t, utxoStore.SetBlockHeight(1))

	blockchainStore, err := blockchain_store.NewStore(logger, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)

	localClient, err := blockchain.NewLocalClient(logger, tSettings, blockchainStore, nil, utxoStore)
	require.NoError(t, err)

	calls := fault.NewPlan()
	client := fault.NewBlockchainClient(localClient, calls)

	subtreeStore := blobmemory.New()
	txStore := blobmemory.New()
	subtreeValidation := &subtreevalidation.MockSubtreeValidation{}

	s := New(logger, tSettings, subtreeStore, txStore, utxoStore, nil, client, nil, nil, nil)
	s.blockValidation = NewBlockValidation(ctx, logger, tSettings, client, subtreeStore, txStore, utxoStore, nil, subtreeValidation)

	bits, err := model.NewNBitFromString("207fffff")
	require.NoError(t, err)

	return &unifiedRouteServer{
		s: s, calls: calls, client: client, utxoStore: utxoStore, subtreeStore: subtreeStore,
		subtreeValidation: subtreeValidation, genesis: *genesisHash, bits: *bits,
	}
}

// unifiedRouteSpendingBlock builds a block at height 1 on genesis whose one subtree holds a
// transaction spending output 0 of a parent that is genuinely in the UTXO store: the
// coinbase placeholder at slot 0 and the child at slot 1, written as the files netsync
// writes (.subtreeToCheck and .subtreeData), with the header's merkle root composed from the
// coinbase-substituted subtree root and the header ground to its own target. The child is
// unextended and its unlocking script is nonsense, which is exactly what the outpoint-only
// quick route accepts without a script check and what makes "did it spend the parent" the
// question this fixture answers.
func unifiedRouteSpendingBlock(t *testing.T, us *unifiedRouteServer, seed byte) (block *model.Block, parent, child *bt.Tx) {
	t.Helper()

	return unifiedRouteSpendingBlockPaying(t, us, seed, 0)
}

// unifiedRouteSpendingBlockPaying is unifiedRouteSpendingBlock with the coinbase paying
// coinbaseSatoshis instead of preBindCoinbase's 50 BTC; 0 keeps the 50 BTC.
func unifiedRouteSpendingBlockPaying(t *testing.T, us *unifiedRouteServer, seed byte, coinbaseSatoshis uint64) (block *model.Block, parent, child *bt.Tx) {
	t.Helper()

	ctx := context.Background()

	parent = genuineParentTx(t, seed)

	_, err := us.utxoStore.Create(ctx, parent, 1, utxo.WithSkipExtendedInputs(true))
	require.NoError(t, err)

	child = preBindSpendOf(t, parent, 9_000)
	coinbase := preBindCoinbase(t, seed)
	if coinbaseSatoshis != 0 {
		coinbase.Outputs[0].Satoshis = coinbaseSatoshis
	}

	st := buildSubtreeOver(t, true, []*bt.Tx{child})

	structureBytes, err := st.Serialize()
	require.NoError(t, err)

	require.NoError(t, us.subtreeStore.Set(ctx, st.RootHash()[:], fileformat.FileTypeSubtreeToCheck, structureBytes, bloboptions.WithAllowOverwrite(true)))
	require.NoError(t, us.subtreeStore.Set(ctx, st.RootHash()[:], fileformat.FileTypeSubtreeData, serializeSubtreeData(t, st, true, coinbase, []*bt.Tx{child}), bloboptions.WithAllowOverwrite(true)))

	merkleRoot := coinbaseSubstitutedRoot(t, st, coinbase)
	prev := us.genesis

	header := &model.BlockHeader{
		Version:        1,
		HashPrevBlock:  &prev,
		HashMerkleRoot: &merkleRoot,
		Timestamp:      1_700_000_000,
		Bits:           us.bits,
	}

	for {
		if ok, _, _ := header.HasMetTargetDifficulty(); ok {
			break
		}

		header.Nonce++
	}

	block = &model.Block{
		Header:           header,
		CoinbaseTx:       coinbase,
		TransactionCount: 2,
		Subtrees:         []*chainhash.Hash{st.RootHash()},
		Height:           1,
	}

	return block, parent, child
}

// genuineParentTx is a transaction with one 10,000 satoshi P2PKH output and a fabricated
// input, the honest parent a forged block would want to spend.
func genuineParentTx(t *testing.T, seed byte) *bt.Tx {
	t.Helper()

	parent := bt.NewTx()

	in := &bt.Input{PreviousTxOutIndex: 0, SequenceNumber: 0xffffffff, UnlockingScript: bscript.NewFromBytes([]byte{0x00})}
	require.NoError(t, in.PreviousTxIDAdd(&chainhash.Hash{seed, 0xee}))
	parent.Inputs = append(parent.Inputs, in)
	require.NoError(t, parent.AddP2PKHOutputFromAddress(preBindPayToAddress, 10_000))

	return parent
}

// parentSpendStatus reads output 0 of parent back from the UTXO store.
func parentSpendStatus(t *testing.T, us *unifiedRouteServer, parent *bt.Tx) int {
	t.Helper()

	utxoHash, err := util.UTXOHashFromOutput(parent.TxIDChainHash(), parent.Outputs[0], 0)
	require.NoError(t, err)

	resp, err := us.utxoStore.GetSpend(context.Background(), &utxo.Spend{TxID: parent.TxIDChainHash(), Vout: 0, UTXOHash: utxoHash})
	require.NoError(t, err)

	return resp.Status
}

// requireNothingApplied is the end state every unproven case shares: the block is not in
// the chain under any mark, nothing reached AddBlock, the parent output is still unspent
// and no record exists for the child.
func requireNothingApplied(t *testing.T, us *unifiedRouteServer, block *model.Block, parent, child *bt.Tx) {
	t.Helper()

	ctx := context.Background()

	exists, err := us.s.blockchainClient.GetBlockExists(ctx, block.Hash())
	require.NoError(t, err)
	require.False(t, exists, "the block must not be stored, valid or invalid")
	require.Empty(t, us.addedBlocks(), "nothing may reach AddBlock")

	require.Equal(t, int(utxo.Status_OK), parentSpendStatus(t, us, parent), "the parent output must still be unspent")

	_, err = us.utxoStore.Get(ctx, child.TxIDChainHash())
	require.Error(t, err, "no record may exist for the child")
	require.True(t, errors.Is(err, errors.ErrTxNotFound), "expected not-found, got %v", err)
}

// unifiedRouteCoinbaseOnlyBlock builds a block with a coinbase and no subtrees on prev, with
// height written into block.Height the way the legacy client writes the request height.
func unifiedRouteCoinbaseOnlyBlock(t *testing.T, us *unifiedRouteServer, prev chainhash.Hash, height uint32) *model.Block {
	t.Helper()

	_, publicKey := bec.PrivateKeyFromBytes([]byte("unified-route-server"))

	coinbase := transactions.Create(t,
		transactions.WithCoinbaseData(height, "/unified-route-server/"),
		transactions.WithP2PKHOutputs(1, 5_000_000_000, publicKey),
	)

	prevHash := prev

	return &model.Block{
		Header: &model.BlockHeader{
			Version:        1,
			HashPrevBlock:  &prevHash,
			HashMerkleRoot: coinbase.TxIDChainHash(),
			Timestamp:      1_700_000_000 + height,
			Bits:           us.bits,
			Nonce:          height,
		},
		CoinbaseTx:       coinbase,
		TransactionCount: 1,
		Subtrees:         []*chainhash.Hash{},
		Height:           height,
	}
}

// A proven legacy block whose parent is stored is quick-validated and committed by this call,
// inline, with nothing else in flight to wait for.
func TestProcessBlockFound_UnifiedRouteBlockWithAStoredParentIsCommitted(t *testing.T) {
	us := newUnifiedRouteServer(t, "unified_route_committed")

	block := unifiedRouteCoinbaseOnlyBlock(t, us, us.genesis, 1)

	require.NoError(t, us.s.processBlockFound(context.Background(), block.Hash(), "peer-1", "legacy", true, block))

	exists, err := us.s.blockchainClient.GetBlockExists(context.Background(), block.Hash())
	require.NoError(t, err)
	require.True(t, exists, "the block is stored when processBlockFound returns")
	require.Equal(t, []chainhash.Hash{*block.Hash()}, us.addedBlocks())
}

// A legacy block on the unified route whose parent is not stored must never come back nil:
// the catch-up divert returns nil, and legacy sync would record the block as accepted with
// nothing stored. Legacy hands a block over only once its parent has committed, so this is a
// local fault, returned as a transient local error. Proven or not: the guard reads
// eligibility, because an unproven legacy orphan is still a legacy orphan, and diverting it
// to catch-up would report it accepted.
func TestProcessBlockFound_UnifiedRouteBlockWithNoStoredParentIsALocalFault(t *testing.T) {
	t.Parallel()

	for _, headerProven := range []bool{true, false} {
		t.Run(map[bool]string{true: "proven", false: "unproven"}[headerProven], func(t *testing.T) {
			us := newUnifiedRouteServer(t, "unified_route_unknown_parent")

			orphan := unifiedRouteCoinbaseOnlyBlock(t, us, chainhash.Hash{0x01, 0x02, 0x03}, 2)

			err := us.s.processBlockFound(context.Background(), orphan.Hash(), "peer-1", "legacy", headerProven, orphan)
			require.Error(t, err, "a legacy block with no stored parent must never come back nil")
			require.True(t, errors.IsTransientLocalError(err), "the failure is ours, not the peer's: %v", err)
			require.Contains(t, err.Error(), "has no stored parent")

			require.Empty(t, us.addedBlocks(), "nothing may be stored for a block whose parent is unknown")
			require.Empty(t, us.s.catchupCh, "a legacy block never takes the catch-up divert")
		})
	}
}

// TestProcessBlockFound_UnprovenBelowCheckpointBlockNeverReachesSpendAndCreate is the
// block-validation half of GHSA-gggq-8f59-4jm9. A legacy block below the checkpoint whose
// parent is stored, served with headerProven false, must not take the quick route: the
// route spends by outpoint with no script or value check, so a block nobody has tied to a
// pinned checkpoint hash must never reach SpendAndCreate.
//
// With the proof absent the block takes full validation instead, which is the correct
// slow path for a .subtreeToCheck record (subtree validation creates the transactions and
// rebuilds the fees before the reward check) and the defence in depth behind netsync's own
// refusal. Full validation is where subtree validation is called, so the mock expects
// exactly one CheckBlockSubtrees and answers with a ServiceError, which
// ValidateBlockWithOptions returns as it stands (no revalidation, no invalid mark). That
// one expected call is the proof the full route was taken; the quick route makes none and
// would panic the expectation-free mock. The end state is read off the real stores: the
// block is not in the chain, nothing reached AddBlock, the parent output is unspent and
// the child has no record.
//
// Reverting the `headerProven &&` conjunct in Server.legacyUnifiedRoute sends the block
// down the quick route: the parent is spent, the child is created, the block is added, and
// the mock is never called.
func TestProcessBlockFound_UnprovenBelowCheckpointBlockNeverReachesSpendAndCreate(t *testing.T) {
	us := newUnifiedRouteServer(t, "unified_route_unproven")

	block, parent, child := unifiedRouteSpendingBlock(t, us, 0x11)

	us.subtreeValidation.On("CheckBlockSubtrees", mock.Anything, mock.Anything, "peer-1", "legacy").
		Return(errors.NewServiceError("no subtree validation in this harness")).Once()

	err := us.s.processBlockFound(context.Background(), block.Hash(), "peer-1", "legacy", false, block)
	require.Error(t, err, "an unproven eligible block must not commit through this harness")
	require.True(t, errors.IsTransientLocalError(err), "the full route's ServiceError comes back as retry-later: %v", err)

	us.subtreeValidation.AssertExpectations(t)
	require.Len(t, us.subtreeValidation.Calls, 1, "exactly one subtree validation call: the full route, never the quick route")

	requireNothingApplied(t, us, block, parent, child)
}

// TestProcessBlockFound_ProvenBelowCheckpointBlockIsAppliedByTheQuickRoute is the positive
// control for the test above: the same fixture with the proof present reaches
// SpendAndCreate. Without it the unproven test could pass because the fixture never
// reaches the route at all.
func TestProcessBlockFound_ProvenBelowCheckpointBlockIsAppliedByTheQuickRoute(t *testing.T) {
	us := newUnifiedRouteServer(t, "unified_route_proven")

	block, parent, child := unifiedRouteSpendingBlock(t, us, 0x12)

	require.NoError(t, us.s.processBlockFound(context.Background(), block.Hash(), "peer-1", "legacy", true, block))

	require.Equal(t, int(utxo.Status_SPENT), parentSpendStatus(t, us, parent), "the quick route spends the parent output by outpoint")

	_, err := us.utxoStore.Get(context.Background(), child.TxIDChainHash())
	require.NoError(t, err, "the quick route creates the child")

	require.Equal(t, []chainhash.Hash{*block.Hash()}, us.addedBlocks())
	require.Empty(t, us.subtreeValidation.Calls, "the quick route never calls subtree validation")
}

// TestServer_ProcessBlock_ForwardsHeaderProvenToTheRoute drives the gRPC handler rather than
// processBlockFound, so the request field is what decides the route. Two servers, because a
// block applied by the first would already exist for the second.
func TestServer_ProcessBlock_ForwardsHeaderProvenToTheRoute(t *testing.T) {
	t.Run("proven takes the quick route", func(t *testing.T) {
		us := newUnifiedRouteServer(t, "unified_route_rpc_proven")
		block, parent, _ := unifiedRouteSpendingBlock(t, us, 0x13)

		blockBytes, err := block.Bytes()
		require.NoError(t, err)

		_, err = us.s.ProcessBlock(context.Background(), &blockvalidation_api.ProcessBlockRequest{
			Block: blockBytes, Height: 1, BaseUrl: "legacy", PeerId: "peer-1", HeaderProven: true,
		})
		require.NoError(t, err)

		require.Equal(t, int(utxo.Status_SPENT), parentSpendStatus(t, us, parent))
		require.Equal(t, []chainhash.Hash{*block.Hash()}, us.addedBlocks())
	})

	t.Run("unproven takes full validation", func(t *testing.T) {
		us := newUnifiedRouteServer(t, "unified_route_rpc_unproven")
		block, parent, child := unifiedRouteSpendingBlock(t, us, 0x14)

		us.subtreeValidation.On("CheckBlockSubtrees", mock.Anything, mock.Anything, "peer-1", "legacy").
			Return(errors.NewServiceError("no subtree validation in this harness")).Once()

		blockBytes, err := block.Bytes()
		require.NoError(t, err)

		_, err = us.s.ProcessBlock(context.Background(), &blockvalidation_api.ProcessBlockRequest{
			Block: blockBytes, Height: 1, BaseUrl: "legacy", PeerId: "peer-1", HeaderProven: false,
		})
		require.Error(t, err)

		us.subtreeValidation.AssertExpectations(t)
		requireNothingApplied(t, us, block, parent, child)
	})
}

// Only a legacy block is refused. Any other block with a missing parent still goes to
// catch-up, which is how the native path resolves an orphan, and still returns nil.
func TestProcessBlockFound_NonLegacyBlockKeepsTheCatchupDivert(t *testing.T) {
	us := newUnifiedRouteServer(t, "unified_route_native")

	orphan := unifiedRouteCoinbaseOnlyBlock(t, us, chainhash.Hash{0x06, 0x05, 0x04}, 2)

	err := us.s.processBlockFound(context.Background(), orphan.Hash(), "peer-1", "http://peer:8000", false, orphan)
	require.NoError(t, err, "a non-legacy block with a missing parent still takes the catch-up divert")

	require.Eventually(t, func() bool { return len(us.s.catchupCh) == 1 }, 5*time.Second, 10*time.Millisecond,
		"the block must have been handed to catch-up")
	require.Empty(t, us.addedBlocks())
}

// TestProcessBlock_ABlockAssemblyGateFailureIsALocalFaultForEveryLegacyBlock pins that block
// validation's block-assembly wait, ended by a deadline or given up on fake time, is a ServiceError
// for every legacy block. The bare give-up makes legacy sync's park delete its only copy.
func TestProcessBlock_ABlockAssemblyGateFailureIsALocalFaultForEveryLegacyBlock(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name            string
		headerProven    bool
		quickValidate   bool
		aboveCheckpoint bool
		deadline        bool
		baseURL         string // "legacy" when empty
	}{
		{name: "eligible and proven, deadline", headerProven: true, quickValidate: true, deadline: true},
		{name: "eligible and unproven, deadline", quickValidate: true, deadline: true},
		{name: "eligible and proven, gives up", headerProven: true, quickValidate: true},
		// Also the BV-QUICK-028 mismatch: legacy sync with the setting on, block validation off.
		{name: "below the checkpoint with quick validation off, gives up", headerProven: true},
		{name: "above the checkpoint, gives up", headerProven: true, quickValidate: true, aboveCheckpoint: true},
		// Only a legacy block is wrapped; any other caller gets the wait's own error.
		{name: "a non-legacy block, gives up", quickValidate: true, baseURL: "http://peer:8000"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			us := newUnifiedRouteServer(t, "unified_route_ba_behind")

			// Block assembly reports height 0 and the gate allows nothing behind it,
			// so a block at height 1 is refused by the gate for as long as it is asked.
			ba := blockassembly.NewMock()
			ba.On("GetBlockAssemblyState", mock.Anything).Return(&blockassembly_api.StateMessage{CurrentHeight: 0}, nil)
			us.s.blockAssemblyClient = ba
			us.s.settings.BlockValidation.MaxBlocksBehindBlockAssembly = 0
			us.s.settings.BlockValidation.QuickValidateBelowCheckpoint = tc.quickValidate

			var (
				block         *model.Block
				parent, child *bt.Tx
				height        = uint32(1)
			)

			if tc.aboveCheckpoint {
				// A block at height 2 on a stored parent that is the checkpoint at height 1.
				storedParent := unifiedRouteCoinbaseOnlyBlock(t, us, us.genesis, 1)
				require.NoError(t, us.client.AddBlock(context.Background(), storedParent, "legacy"))
				us.s.settings.ChainCfgParams.Checkpoints = []chaincfg.Checkpoint{{Height: 1, Hash: storedParent.Hash()}}

				block = unifiedRouteCoinbaseOnlyBlock(t, us, *storedParent.Hash(), 2)
				for ok, _, _ := block.Header.HasMetTargetDifficulty(); !ok; ok, _, _ = block.Header.HasMetTargetDifficulty() {
					block.Header.Nonce++
				}

				height = 2
			} else {
				block, parent, child = unifiedRouteSpendingBlock(t, us, 0x15)
			}

			block.Height = height

			baseURL := tc.baseURL
			if baseURL == "" {
				baseURL = "legacy"
			}

			require.Equal(t, tc.quickValidate && !tc.aboveCheckpoint && baseURL == "legacy", us.s.legacyUnifiedEligible(block, baseURL), "precondition: eligibility")

			blockBytes, err := block.Bytes()
			require.NoError(t, err)

			synctest.Test(t, func(t *testing.T) {
				ctx := context.Background()
				if tc.deadline {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, 300*time.Millisecond)
					defer cancel()
				}

				_, err = us.s.ProcessBlock(ctx, &blockvalidation_api.ProcessBlockRequest{
					Block: blockBytes, Height: height, BaseUrl: baseURL, PeerId: "peer-1", HeaderProven: tc.headerProven,
				})
			})

			require.Error(t, err)
			err = errors.UnwrapGRPC(err)

			if !tc.deadline {
				require.False(t, errors.IsContextError(err), "precondition: the wait gave up, no deadline ended it: %v", err)
				require.Contains(t, err.Error(), "block assembly is behind")
			}

			if baseURL != "legacy" {
				require.True(t, errors.Is(err, errors.ErrProcessing), "a non-legacy caller gets the wait's own error: %v", err)
				require.False(t, errors.IsTransientLocalError(err), "a non-legacy caller's error is not wrapped: %v", err)
				requireNothingApplied(t, us, block, parent, child)

				return
			}

			require.True(t, errors.IsTransientLocalError(err), "a block assembly that is behind is a local condition for every legacy block: %v", err)
			require.Contains(t, err.Error(), "block assembly not ready")

			if tc.aboveCheckpoint {
				exists, err := us.client.GetBlockExists(context.Background(), block.Hash())
				require.NoError(t, err)
				require.False(t, exists, "the block must not be stored, valid or invalid")

				return
			}

			requireNothingApplied(t, us, block, parent, child)
		})
	}
}

// With Block Validation's route setting off and Legacy's on, Legacy skips the parent-mined wait
// (BV-QUICK-028). A parent still not mined when full validation gives up must leave the block
// unjudged and retry-later, not invalid.
func TestProcessBlockFound_AnUnminedParentOnTheLegacyFullRouteIsRetryLater(t *testing.T) {
	us := newUnifiedRouteServer(t, "unified_route_parent_not_mined")

	ctx := context.Background()

	us.s.settings.BlockValidation.QuickValidateBelowCheckpoint = false
	us.s.settings.BlockValidation.IsParentMinedRetryMaxRetry = 1
	us.s.settings.BlockValidation.IsParentMinedRetryBackoffDuration = time.Millisecond

	// Full validation asks the setMined worker for the parent before it gives up; drop that
	// request, as a worker busy with earlier blocks would not reach it in time.
	us.s.blockValidation.setMinedDisabled = true

	parent := unifiedRouteCoinbaseOnlyBlock(t, us, us.genesis, 1)
	require.NoError(t, us.client.AddBlock(ctx, parent, "legacy"))

	mined, err := us.client.GetBlockIsMined(ctx, parent.Hash())
	require.NoError(t, err)
	require.False(t, mined, "precondition: the parent is in the chain and not mined")

	block := unifiedRouteCoinbaseOnlyBlock(t, us, *parent.Hash(), 2)
	for ok, _, _ := block.Header.HasMetTargetDifficulty(); !ok; ok, _, _ = block.Header.HasMetTargetDifficulty() {
		block.Header.Nonce++
	}

	err = us.s.processBlockFound(ctx, block.Hash(), "peer-1", "legacy", true, block)
	require.Error(t, err)
	require.Contains(t, err.Error(), "given up waiting on previous blocks")
	require.True(t, errors.IsTransientLocalError(err), "an unmined parent is a local condition the park keeps the block for: %v", err)
	require.False(t, errors.Is(err, errors.ErrBlockInvalid), "an unmined parent is not a verdict on the block: %v", err)

	exists, err := us.client.GetBlockExists(ctx, block.Hash())
	require.NoError(t, err)
	require.False(t, exists, "the block must not be stored, valid or invalid")
	require.Equal(t, []chainhash.Hash{*parent.Hash()}, us.addedBlocks(), "only the parent reached AddBlock")
}

// TestProcessBlockFound_AKeyMismatchingLocalSubtreeFileIsACorruptRecordOnTheLegacyRoute pins the
// unified branch's treatment of a structure file that does not hash to the key it is stored under.
// The read that rejects it returns a bare ProcessingError carrying only a data marker, which the
// legacy caller's commit table cannot key on and would read as a judgement on the block: the only
// copy deleted, the hash frozen for ten minutes, a reject sent to an honest peer. The route is
// legacy, so the file is this node's own and the sink has already verified the bytes it was written
// from; once the quarantine has removed the blob, the verdict comes back as corrupt, the code the
// caller's RecordCorrupt row reads (drop the record, no mark, no blame, download again). The end
// state is read off the real stores: the mismatching file is gone, and nothing was applied.
func TestProcessBlockFound_AKeyMismatchingLocalSubtreeFileIsACorruptRecordOnTheLegacyRoute(t *testing.T) {
	us := newUnifiedRouteServer(t, "unified_route_key_mismatch")

	ctx := context.Background()

	block, parent, child := unifiedRouteSpendingBlock(t, us, 0x13)
	key := block.Subtrees[0]

	// Another valid subtree, over a different spend of the same parent, written under THIS
	// block's key: a local file that does not hash to the name it is stored under.
	other := buildSubtreeOver(t, true, []*bt.Tx{preBindSpendOf(t, parent, 8_000)})
	require.NotEqual(t, *key, *other.RootHash(), "sanity: the substitute must hash to a different root")

	otherBytes, err := other.Serialize()
	require.NoError(t, err)
	require.NoError(t, us.subtreeStore.Set(ctx, key[:], fileformat.FileTypeSubtreeToCheck, otherBytes, bloboptions.WithAllowOverwrite(true)))

	err = us.s.processBlockFound(ctx, block.Hash(), "peer-1", "legacy", true, block)
	require.Error(t, err, "a structure file that does not hash to its key must not commit")
	require.True(t, errors.IsBlockCorrupt(err), "the verdict must be corrupt so the legacy caller drops the record and downloads it again, got: %v", err)
	require.False(t, errors.Is(err, errors.ErrBlockInvalid), "a damaged local file is never a judgement on the block: %v", err)
	require.False(t, errors.IsTransientLocalError(err), "a quarantined file is not a retry-later fault: %v", err)

	exists, err := us.subtreeStore.Exists(ctx, key[:], fileformat.FileTypeSubtreeToCheck)
	require.NoError(t, err)
	require.False(t, exists, "the mismatching file must have been quarantined, or the re-download could not rewrite it")

	requireNothingApplied(t, us, block, parent, child)
}

// TestProcessBlockFound_AnInvalidTransactionOnTheLegacyFullRouteIsAJudgementNotACorruptRecord
// pins the full route's answer for a legacy block with a consensus-invalid transaction.
// ValidateBlockWithOptions reclassifies that verdict as corrupt because, on the p2p route,
// nothing has bound the subtree list to the header and the body may be the serving peer's
// own. On the legacy route the list IS bound: the pipeline sink checked the merkle root
// against the header before the record existed and derived every subtree hash from the
// bytes it wrote. A corrupt verdict there lands on the legacy caller's RecordCorrupt row,
// which drops the record with no mark and no blame, so the same block is downloaded,
// validated in full and dropped again on every wanted-range pass. A judgement must come
// back as one: ErrBlockInvalid, which the caller's BlockRejected row marks and rejects.
//
// The control drives the same verdict with a p2p baseURL and requires corrupt, so the gate
// is proven to be the route and not the fixture. headerProven is false so the block takes
// full validation, which is where subtree validation is called.
func TestProcessBlockFound_AnInvalidTransactionOnTheLegacyFullRouteIsAJudgementNotACorruptRecord(t *testing.T) {
	txInvalid := func() error {
		// The shape processTransactionsInLevels raises: the per-transaction invalid under
		// subtree validation's processing wrap.
		return errors.NewProcessingError("[CheckBlockSubtrees] failed to process transactions",
			errors.NewTxInvalidError("transaction in subtree is invalid"))
	}

	t.Run("legacy route", func(t *testing.T) {
		us := newUnifiedRouteServer(t, "unified_route_legacy_tx_invalid")

		block, parent, child := unifiedRouteSpendingBlock(t, us, 0x14)

		us.subtreeValidation.On("CheckBlockSubtrees", mock.Anything, mock.Anything, "peer-1", "legacy").
			Return(txInvalid()).Once()

		err := us.s.processBlockFound(context.Background(), block.Hash(), "peer-1", "legacy", false, block)
		require.Error(t, err, "a block with an invalid transaction must not commit")
		require.False(t, errors.IsBlockCorrupt(err), "the sink bound the subtree list, so this is a judgement, not a corrupt record: %v", err)
		require.True(t, errors.Is(err, errors.ErrBlockInvalid), "the legacy caller's BlockRejected row keys on ErrBlockInvalid: %v", err)
		require.True(t, errors.Is(err, errors.ErrTxInvalid), "the cause must still be in the chain: %v", err)
		require.False(t, errors.IsTransientLocalError(err), "a judgement must not come back as retry-later: %v", err)

		us.subtreeValidation.AssertExpectations(t)
		require.Len(t, us.subtreeValidation.Calls, 1, "exactly one subtree validation call: the full route, never the quick route")

		requireNothingApplied(t, us, block, parent, child)
	})

	t.Run("p2p control keeps the corrupt verdict", func(t *testing.T) {
		us := newUnifiedRouteServer(t, "unified_route_p2p_tx_invalid")

		block, parent, child := unifiedRouteSpendingBlock(t, us, 0x15)

		us.subtreeValidation.On("CheckBlockSubtrees", mock.Anything, mock.Anything, "peer-1", "http://peer:8000").
			Return(txInvalid()).Once()

		err := us.s.blockValidation.ValidateBlockWithOptions(context.Background(), block, "http://peer:8000", &ValidateBlockOptions{PeerID: "peer-1"})
		require.Error(t, err)
		require.True(t, errors.IsBlockCorrupt(err), "on the p2p route the list is unbound, so the verdict stays corrupt: %v", err)
		require.False(t, errors.Is(err, errors.ErrBlockInvalid), "a corrupt verdict never carries the invalid code: %v", err)

		us.subtreeValidation.AssertExpectations(t)
		requireNothingApplied(t, us, block, parent, child)
	})
}

// TestRevalidateBlock_ReconsideredFastPathBlockLinkedToTheCheckpointIsValid pins reconsiderblock
// for a block the outpoint-only quick route committed with zero fees in its .subtree file. Two
// blocks are committed that way and the checkpoint is pinned at the second. Invalidating the first
// rolls the main chain back to genesis. Revalidating the first must still accept it: its stored
// headers lead to the pinned checkpoint hash, which vouches for its coinbase, so the zero fees must
// not be summed against the coinbase.
func TestRevalidateBlock_ReconsideredFastPathBlockLinkedToTheCheckpointIsValid(t *testing.T) {
	us := newUnifiedRouteServer(t, "unified_route_reconsider_linked")

	ctx := context.Background()

	subsidy := util.GetBlockSubsidyForHeight(1, us.s.settings.ChainCfgParams)
	first, _, _ := unifiedRouteSpendingBlockPaying(t, us, 0x17, subsidy+1_000)
	second := unifiedRouteCoinbaseOnlyBlock(t, us, *first.Hash(), 2)

	us.s.settings.ChainCfgParams.Checkpoints = []chaincfg.Checkpoint{{Height: 2, Hash: second.Hash()}}

	require.NoError(t, us.s.processBlockFound(ctx, first.Hash(), "peer-1", "legacy", true, first))
	require.NoError(t, us.s.processBlockFound(ctx, second.Hash(), "peer-1", "legacy", true, second))

	_, err := us.client.InvalidateBlock(ctx, first.Hash())
	require.NoError(t, err)

	// The .subtree files exist, so subtree validation has nothing to do.
	us.subtreeValidation.On("CheckBlockSubtrees", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()

	_, err = us.s.RevalidateBlock(ctx, &blockvalidation_api.RevalidateBlockRequest{Hash: first.Hash()[:]})
	require.NoError(t, err, "a reconsidered block linked to the pinned checkpoint must be accepted")

	_, meta, err := us.client.GetBlockHeader(ctx, first.Hash())
	require.NoError(t, err)
	require.False(t, meta.Invalid, "the reconsidered block must no longer be marked invalid")
}

// TestRevalidateBlock_ReconsideredFastPathBlockWithAForkAtItsHeightIsValid is the same reconsider
// as above with a second block stored at the reconsidered block's height first. The ancestry
// check must follow the stored headers back from the pinned checkpoint, not take whichever block
// the store lists first at that height: here the first one listed is the fork, and reading it
// would sum the reconsidered block's zero fees against its coinbase.
func TestRevalidateBlock_ReconsideredFastPathBlockWithAForkAtItsHeightIsValid(t *testing.T) {
	us := newUnifiedRouteServer(t, "unified_route_reconsider_fork")

	ctx := context.Background()

	fork := unifiedRouteCoinbaseOnlyBlock(t, us, us.genesis, 1)

	subsidy := util.GetBlockSubsidyForHeight(1, us.s.settings.ChainCfgParams)
	first, _, _ := unifiedRouteSpendingBlockPaying(t, us, 0x18, subsidy+1_000)
	second := unifiedRouteCoinbaseOnlyBlock(t, us, *first.Hash(), 2)

	us.s.settings.ChainCfgParams.Checkpoints = []chaincfg.Checkpoint{{Height: 2, Hash: second.Hash()}}

	// The fork is stored before the tip reaches the checkpoint: once it has, a block that forks
	// below the checkpoint is refused (bad-fork-prior-to-checkpoint).
	require.NoError(t, us.s.processBlockFound(ctx, first.Hash(), "peer-1", "legacy", true, first))
	require.NoError(t, us.s.processBlockFound(ctx, fork.Hash(), "peer-1", "legacy", true, fork))
	require.NoError(t, us.s.processBlockFound(ctx, second.Hash(), "peer-1", "legacy", true, second))

	_, err := us.client.InvalidateBlock(ctx, first.Hash())
	require.NoError(t, err)

	hdrs, _, err := us.client.GetBlockHeadersFromHeight(ctx, 1, 1)
	require.NoError(t, err)
	require.NotEmpty(t, hdrs)
	require.Equal(t, fork.Hash(), hdrs[0].Hash(), "precondition: the store lists the fork first at height 1")

	us.subtreeValidation.On("CheckBlockSubtrees", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()

	_, err = us.s.RevalidateBlock(ctx, &blockvalidation_api.RevalidateBlockRequest{Hash: first.Hash()[:]})
	require.NoError(t, err, "a reconsidered block linked to the pinned checkpoint must be accepted whatever else is stored at its height")

	_, meta, err := us.client.GetBlockHeader(ctx, first.Hash())
	require.NoError(t, err)
	require.False(t, meta.Invalid, "the reconsidered block must no longer be marked invalid")
}

// TestQuickValidateBlock_AFailedAttemptRemovesTheZeroFeeSubtreeFileItWrote pins the cleanup in
// quickValidateBlock. The outpoint-only quick route writes the block's .subtree file with every fee
// 0. When the attempt then fails with the block not stored (here at AddBlock), that file must not
// stay: full validation reuses an existing .subtree file as it stands, so any later full validation
// of the block (a retry without the header proof, the route turned off, the same block from a p2p
// peer) would sum zero fees against a coinbase that collects 1,000 satoshis and mark the valid block
// invalid. Netsync's .subtreeToCheck and .subtreeData files must stay, because every retry reads
// them. A proven retry then commits the block.
//
// Removing the cleanup leaves the .subtree file in place, and the first require.False fails.
func TestQuickValidateBlock_AFailedAttemptRemovesTheZeroFeeSubtreeFileItWrote(t *testing.T) {
	us := newUnifiedRouteServer(t, "unified_route_fee_zero_cleanup")

	ctx := context.Background()

	subsidy := util.GetBlockSubsidyForHeight(1, us.s.settings.ChainCfgParams)
	block, _, _ := unifiedRouteSpendingBlockPaying(t, us, 0x16, subsidy+1_000)
	key := block.Subtrees[0]

	us.calls.On("AddBlock").Nth(1).Fail(errors.NewServiceError("injected AddBlock failure"))

	err := us.s.processBlockFound(ctx, block.Hash(), "peer-1", "legacy", true, block)
	require.Error(t, err, "the first, proven attempt fails at AddBlock")
	require.Empty(t, us.addedBlocks())

	exists, err := us.subtreeStore.Exists(ctx, key[:], fileformat.FileTypeSubtree)
	require.NoError(t, err)
	require.False(t, exists, "the failed attempt must remove the zero-fee .subtree file it wrote")

	for _, fileType := range []fileformat.FileType{fileformat.FileTypeSubtreeToCheck, fileformat.FileTypeSubtreeData} {
		exists, err = us.subtreeStore.Exists(ctx, key[:], fileType)
		require.NoError(t, err)
		require.True(t, exists, "netsync's %s file must stay for the retry", fileType)
	}

	require.NoError(t, us.s.processBlockFound(ctx, block.Hash(), "peer-1", "legacy", true, block))
	require.Equal(t, []chainhash.Hash{*block.Hash()}, us.addedBlocks())

	exists, err = us.subtreeStore.Exists(ctx, key[:], fileformat.FileTypeSubtree)
	require.NoError(t, err)
	require.True(t, exists, "a committed block keeps its .subtree file")
}

// A proven legacy block whose failed quick attempt left fee-0 records must pass full validation on
// the header proof; without the proof the coinbase check rejects it.
func TestProcessBlockFound_FullValidationOfAProvenBlockAfterAFailedQuickAttemptIsValid(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name         string
		headerProven bool
		freshCopy    bool
		baseURL      string
	}{
		{name: "header proven: committed", headerProven: true},
		{name: "no header proof: the coinbase check runs and rejects", headerProven: false},
		// Legacy sends a new copy with no id, so the store is refused and quick validation finishes it.
		{name: "a fresh copy: refused, then finished by quick validation", headerProven: true, freshCopy: true},
		// The coinbase check's verdict comes from the fee-0 file the quick attempt left, so it is not
		// stored; with no header proof the block waits for one rather than going to quick validation.
		{name: "a fresh copy with no header proof: the invalid verdict is refused and not finished here", headerProven: false, freshCopy: true},
		// Only legacy's copy is handed to quick validation; a peer's copy gets the refusal back.
		{name: "a fresh copy from a peer: refused and not finished here", headerProven: true, freshCopy: true, baseURL: "http://peer:8000"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			us := newUnifiedRouteServer(t, "unified_route_full_after_failed_quick")

			ctx := context.Background()

			subsidy := util.GetBlockSubsidyForHeight(1, us.s.settings.ChainCfgParams)
			block, _, child := unifiedRouteSpendingBlockPaying(t, us, 0x19, subsidy+1_000)
			key := block.Subtrees[0]

			us.calls.On("AddBlock").Nth(1).Fail(errors.NewServiceError("injected AddBlock failure"))
			require.Error(t, us.s.processBlockFound(ctx, block.Hash(), "peer-1", "legacy", true, block))

			childMeta, err := us.utxoStore.Get(ctx, child.TxIDChainHash())
			require.NoError(t, err)
			require.Zero(t, childMeta.Fee, "precondition: the failed quick attempt left the child stored with fee 0")

			// The route is off now, so the block takes full validation. Real subtree validation
			// would reuse the child's stored fee of 0; the mock writes the .subtree file it would.
			us.s.settings.BlockValidation.QuickValidateBelowCheckpoint = false

			baseURL := "legacy"
			if tc.baseURL != "" {
				baseURL = tc.baseURL
			}

			us.subtreeValidation.On("CheckBlockSubtrees", mock.Anything, mock.Anything, "peer-1", baseURL).
				Run(func(mock.Arguments) {
					st, err := subtreepkg.NewIncompleteTreeByLeafCount(2)
					require.NoError(t, err)
					require.NoError(t, st.AddCoinbaseNode())
					require.NoError(t, st.AddNode(*child.TxIDChainHash(), 0, uint64(child.Size())))

					stBytes, err := st.Serialize()
					require.NoError(t, err)
					require.NoError(t, us.subtreeStore.Set(ctx, key[:], fileformat.FileTypeSubtree, stBytes, bloboptions.WithAllowOverwrite(true)))
				}).
				Return(nil).Once()

			sent := block
			if tc.freshCopy {
				sent = blockForQuickValidationRetry(block)
			}

			producer := &SafeMockKafkaProducer{}
			us.s.blockValidation.invalidBlockKafkaProducer = producer

			err = us.s.processBlockFound(ctx, block.Hash(), "peer-1", baseURL, tc.headerProven, sent)
			us.subtreeValidation.AssertExpectations(t)

			producer.Lock()
			published := producer.publishCalled
			producer.Unlock()

			if tc.freshCopy && (tc.baseURL != "" || !tc.headerProven) {
				require.ErrorIs(t, err, errors.ErrBlockQuickValidationUnfinished)
				require.Equal(t, []chainhash.Hash{*block.Hash()}, us.addedBlocks(), "only full validation's refused store")
				require.False(t, published, "a refused invalid store announces nothing")

				exists, existsErr := us.client.GetBlockExists(ctx, block.Hash())
				require.NoError(t, existsErr)
				require.False(t, exists, "only legacy's header-proven copy is finished by quick validation")

				return
			}

			if tc.freshCopy {
				require.NoError(t, err)
				require.Equal(t, []chainhash.Hash{*block.Hash(), *block.Hash()}, us.addedBlocks(), "full validation's store, refused, then quick validation's")

				stored, err := us.client.GetBlock(ctx, block.Hash())
				require.NoError(t, err)
				require.NotZero(t, sent.SizeInBytes, "precondition: full validation measured the block")
				require.Equal(t, sent.SizeInBytes, stored.SizeInBytes, "the hand-back keeps the size full validation measured")
				require.Equal(t, block.TransactionCount, stored.TransactionCount, "the hand-back keeps the block's transaction count")

				_, meta, err := us.client.GetBlockHeader(ctx, block.Hash())
				require.NoError(t, err)
				require.False(t, meta.Invalid, "quick validation stores the block valid")
				require.False(t, published, "a refused invalid store announces nothing")

				return
			}

			if tc.headerProven {
				require.NoError(t, err, "a header-proven block must not be judged on fees an earlier quick attempt recorded as 0")
				require.Equal(t, []chainhash.Hash{*block.Hash()}, us.addedBlocks())

				return
			}

			require.Error(t, err)
			require.True(t, errors.Is(err, errors.ErrBlockInvalid), "expected the coinbase check to reject, got %v", err)
			require.True(t, published, "an invalid block stored under its id is announced")
			require.Contains(t, err.Error(), "greater than the fees + block subsidy")
		})
	}
}
