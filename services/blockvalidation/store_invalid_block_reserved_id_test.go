package blockvalidation

import (
	"context"
	"net/url"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/subtreevalidation"
	blockchain_store "github.com/bsv-blockchain/teranode/stores/blockchain"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// Quick validation reserves a block id, stamps the block's transactions with it
// in the UTXO store, and only then writes the blocks row. When the block turns
// out invalid, storeInvalidBlock writes that row. It used to ask the store for a
// fresh id, so the row landed under a new id and every transaction stamped with
// the reserved one pointed at an id with no blocks row. The row must carry the
// reserved id.
func TestStoreInvalidBlock_KeepsTheReservedBlockID(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	utxoStore, _, _, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	tSettings := test.CreateBaseTestSettings(t)

	blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)

	blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockChainStore, nil, nil)
	require.NoError(t, err)

	coinbaseTx := shortScriptSigCoinbaseForService(t)
	hdr := minedBIP34Header(t, 4, tSettings.ChainCfgParams.GenesisHash, &chainhash.Hash{0x01})

	block, err := model.NewBlock(hdr, coinbaseTx, []*chainhash.Hash{}, 1, uint64(coinbaseTx.Size()), 1, 0) //nolint:gosec
	require.NoError(t, err)

	reserved, err := blockchainClient.AssignBlockID(ctx, block.Hash())
	require.NoError(t, err)

	// A second reservation for an unrelated hash moves the id sequence on, so an
	// auto-increment INSERT could not land on the reserved id by coincidence.
	otherHash := chainhash.HashH([]byte("unrelated block"))
	_, err = blockchainClient.AssignBlockID(ctx, &otherHash)
	require.NoError(t, err)

	block.ID = uint32(reserved) //nolint:gosec

	bv := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, blockchainClient, subtreeStore, txStore, utxoStore, nil, &subtreevalidation.MockSubtreeValidation{})

	require.NoError(t, bv.storeInvalidBlock(ctx, block, "", "", "test: block failed validation after its id was reserved"))

	_, meta, err := blockchainClient.GetBlockHeader(ctx, block.Header.Hash())
	require.NoError(t, err, "storeInvalidBlock must have written the row")
	require.True(t, meta.Invalid, "the row must carry the invalid verdict")
	require.Equal(t, uint32(reserved), meta.ID, "the row must carry the id the block's transactions were stamped with") //nolint:gosec
	require.NotNil(t, meta.TxsWithoutRecord, "a revalidated block is fully validated first, so it holds no transaction without a record")
	require.Equal(t, uint64(0), *meta.TxsWithoutRecord)
}

// A block stored invalid without its id gets a fresh one, unless quick validation still holds a
// reservation for it: then the store refuses, and catch-up must read the refusal as a local fault.
func TestStoreInvalidBlock_WithoutTheBlockID(t *testing.T) {
	for _, tc := range []struct {
		name        string
		reserved    bool
		storeFailed bool
		replyLost   bool
	}{
		{name: "no reservation: stored invalid under a fresh id"},
		{name: "a reservation held: refused as a local fault", reserved: true},
		{name: "store fails: retry without an invalid verdict", storeFailed: true},
		{name: "stored but the reply is lost: the verdict is still announced", replyLost: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			initPrometheusMetrics()

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			utxoStore, _, _, txStore, subtreeStore, deferFunc := setup(t)
			defer deferFunc()

			tSettings := test.CreateBaseTestSettings(t)
			tSettings.ChainCfgParams.Checkpoints = []chaincfg.Checkpoint{{Height: 1000}} // quick validation runs at the block's height

			blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
			require.NoError(t, err)

			blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockChainStore, nil, nil)
			require.NoError(t, err)

			coinbaseTx := shortScriptSigCoinbaseForService(t)
			hdr := minedBIP34Header(t, 4, tSettings.ChainCfgParams.GenesisHash, &chainhash.Hash{0x02})

			block, err := model.NewBlock(hdr, coinbaseTx, []*chainhash.Hash{}, 1, uint64(coinbaseTx.Size()), 1, 0) //nolint:gosec
			require.NoError(t, err)

			if tc.reserved {
				_, err = blockchainClient.AssignBlockID(ctx, block.Hash())
				require.NoError(t, err)
			}

			require.Zero(t, block.ID)

			var bvClient blockchain.ClientI = blockchainClient
			if tc.replyLost {
				bvClient = &gap056AmbiguousAddBlockChain{ClientI: blockchainClient, store: true}
			}

			bv := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, bvClient, subtreeStore, txStore, utxoStore, nil, &subtreevalidation.MockSubtreeValidation{})
			producer := &capturingInvalidBlockProducer{}
			bv.invalidBlockKafkaProducer = producer

			storeCtx := ctx
			if tc.storeFailed {
				var cancelStore context.CancelFunc
				storeCtx, cancelStore = context.WithCancel(ctx)
				cancelStore()
			}

			err = bv.storeInvalidBlock(storeCtx, block, "", "", "test: block failed validation without its id")
			if tc.storeFailed {
				require.Error(t, err, "a failed store must not return an invalid verdict")
				require.ErrorIs(t, err, errors.ErrStorageError)
				require.True(t, errors.IsTransientLocalError(err), "the failure must be retryable: %v", err)
				require.Empty(t, producer.messages(), "a block that was not stored must not be announced invalid")

				exists, existsErr := blockchainClient.GetBlockExists(context.Background(), block.Hash())
				require.NoError(t, existsErr)
				require.False(t, exists, "a failed store writes no row")

				return
			}

			if tc.reserved {
				require.ErrorIs(t, err, errors.ErrBlockQuickValidationUnfinished)
				require.True(t, isLocalCatchupFault(err), "catch-up must not charge the peer for the refusal: %v", err)
				require.True(t, errors.IsTransientLocalError(err), "legacy's park must read the refusal as retry-later: %v", err)

				exists, existsErr := blockchainClient.GetBlockExists(ctx, block.Hash())
				require.NoError(t, existsErr)
				require.False(t, exists, "a refused store writes no row")
				require.Empty(t, producer.messages(), "a refused store must not be announced invalid")

				return
			}

			require.NoError(t, err)

			_, meta, err := blockchainClient.GetBlockHeader(ctx, block.Header.Hash())
			require.NoError(t, err)
			require.True(t, meta.Invalid)
			require.NotZero(t, meta.ID)
			require.Len(t, producer.messages(), 1)
		})
	}
}

// Each full-validation verdict that stores the block invalid must return the store's refusal while
// an id reservation for the block is held, so the verdict is neither stored nor reported.
func TestValidateBlock_AnInvalidVerdictIsRefusedWhileAReservationIsHeld(t *testing.T) {
	type reservedCase struct {
		client      blockchain.ClientI
		chainParams *chaincfg.Params
		block       *model.Block
		validate    func(ctx context.Context) error
	}

	for _, tc := range []struct {
		name  string
		build func(ctx context.Context, t *testing.T) reservedCase
	}{
		{
			name: "parent invalid, coinbase-only body bound to its header",
			build: func(ctx context.Context, t *testing.T) reservedCase {
				fixture := newParentInvalidFixture(ctx, t)

				coinbaseTx := canaryCoinbaseAtHeight(t, 2)
				hdr := minedHeaderWithBits(t, fixture.parent.Hash(), coinbaseTx.TxIDChainHash(), fixture.childBits, fixture.childTime)

				child, err := model.NewBlock(hdr, coinbaseTx, []*chainhash.Hash{}, 1, uint64(coinbaseTx.Size()), 2, 0) //nolint:gosec
				require.NoError(t, err)

				return reservedCase{client: fixture.client, chainParams: fixture.bv.settings.ChainCfgParams, block: child, validate: func(ctx context.Context) error {
					return fixture.bv.ValidateBlockWithOptions(ctx, child, "http://localhost", &ValidateBlockOptions{PeerID: "peer-serving"})
				}}
			},
		},
		{
			name: "floater when caught up",
			build: func(ctx context.Context, t *testing.T) reservedCase {
				utxoStore, _, _, txStore, subtreeStore, deferFunc := setup(t)
				t.Cleanup(deferFunc)

				tSettings := test.CreateBaseTestSettings(t)
				tSettings.BlockValidation.OptimisticMining = false

				blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
				require.NoError(t, err)

				localClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockChainStore, nil, nil)
				require.NoError(t, err)

				subtreeValidationClient := &subtreevalidation.MockSubtreeValidation{}
				subtreeValidationClient.Mock.On("CheckBlockSubtrees", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)

				block, _ := buildFloaterBlock(t, utxoStore, subtreeStore)
				bv := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, localClient, subtreeStore, txStore, utxoStore, nil, subtreeValidationClient)

				return reservedCase{client: localClient, chainParams: tSettings.ChainCfgParams, block: block, validate: func(ctx context.Context) error {
					return bv.ValidateBlock(ctx, block, "http://localhost")
				}}
			},
		},
		{
			name: "fork block spending a parent mined only on the other branch",
			build: func(ctx context.Context, t *testing.T) reservedCase {
				fixture := newForkParentFixture(ctx, t, false, fundedInP2)

				return reservedCase{client: fixture.blockchainStore, chainParams: fixture.bv.settings.ChainCfgParams, block: fixture.blockF, validate: func(ctx context.Context) error {
					return fixture.bv.ValidateBlock(ctx, fixture.blockF, "test", true)
				}}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			initPrometheusMetrics()

			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()

			rc := tc.build(ctx, t)
			require.Zero(t, rc.block.ID)

			// A checkpoint above the block, so its height is one quick validation runs at.
			rc.chainParams.Checkpoints = []chaincfg.Checkpoint{{Height: 1000}}

			_, err := rc.client.AssignBlockID(ctx, rc.block.Hash())
			require.NoError(t, err)

			err = rc.validate(ctx)
			require.ErrorIs(t, err, errors.ErrBlockQuickValidationUnfinished)
			require.False(t, errors.Is(err, errors.ErrBlockInvalid), "the verdict must not be returned in place of the refusal: %v", err)

			exists, err := rc.client.GetBlockExists(ctx, rc.block.Hash())
			require.NoError(t, err)
			require.False(t, exists, "a refused store writes no row")
		})
	}
}
