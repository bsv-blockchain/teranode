package pruner

import (
	"context"
	"net/url"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	bec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	utxologger "github.com/bsv-blockchain/teranode/stores/utxo/logger"
	"github.com/bsv-blockchain/teranode/stores/utxo/nullstore"
	utxosql "github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/stores/utxo/utxoset"
	"github.com/bsv-blockchain/teranode/test/utils/transactions"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader/lanetest"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

// newInitTestServer builds a pruner server on the given UTXO store with a local
// blockchain client on a sqlitememory blockchain store.
func newInitTestServer(t *testing.T, ctx context.Context, utxoStore utxo.Store) *Server {
	t.Helper()

	logger := ulogger.TestLogger{}
	tSettings := test.CreateBaseTestSettings(t)

	chainURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	chainStore, err := blockchainsql.New(logger, chainURL, tSettings)
	require.NoError(t, err)
	t.Cleanup(func() { _ = chainStore.Close(context.Background()) })

	blockchainClient, err := blockchain.NewLocalClient(logger, tSettings, chainStore, nil, nil)
	require.NoError(t, err)

	return New(ctx, logger, tSettings, utxoStore, blockchainClient, nil)
}

func newSQLiteUTXOStore(t *testing.T, ctx context.Context) utxo.Store {
	t.Helper()

	utxosql.ResetPrunerServiceForTests()
	t.Cleanup(utxosql.ResetPrunerServiceForTests)

	utxoURL, err := url.Parse("sqlitememory:///" + t.Name())
	require.NoError(t, err)

	store, err := utxosql.New(ctx, ulogger.TestLogger{}, test.CreateBaseTestSettings(t), utxoURL)
	require.NoError(t, err)

	return store
}

// Turning on UTXO store logging (logging=true on the store URL) wraps the store
// in stores/utxo/logger. Init must still find the wrapped store's pruner, so
// logging stays about logging and does not stop the pruner service starting.
func TestInit_LoggedSQLStoreProvidesPrunerService(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	loggedStore := utxologger.New(ctx, ulogger.TestLogger{}, newSQLiteUTXOStore(t, ctx))

	server := newInitTestServer(t, ctx, loggedStore)

	require.NoError(t, server.Init(ctx))
	require.NotNil(t, server.prunerService)
}

// Init looks through every wrapper, not only the outermost one.
func TestInit_DoublyWrappedSQLStoreProvidesPrunerService(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	inner := utxologger.New(ctx, ulogger.TestLogger{}, newSQLiteUTXOStore(t, ctx))
	outer := utxologger.New(ctx, ulogger.TestLogger{}, inner)

	server := newInitTestServer(t, ctx, outer)

	require.NoError(t, server.Init(ctx))
	require.NotNil(t, server.prunerService)
}

// A wrapped store with no pruner still fails Init with the service error.
func TestInit_LoggedStoreWithoutPrunerFails(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	inner, err := nullstore.NewNullStore()
	require.NoError(t, err)

	loggedStore := utxologger.New(ctx, ulogger.TestLogger{}, inner)

	server := newInitTestServer(t, ctx, loggedStore)

	err = server.Init(ctx)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.ErrServiceError))
	require.Contains(t, err.Error(), "UTXO store does not provide pruner service")
	require.Nil(t, server.prunerService)
}

// belowSource hands out consecutive positions in lane 6, which the floor chain leaves empty.
type belowSource struct{ next atomic.Uint64 }

func (s *belowSource) Next(context.Context) (uint64, error) {
	return lane.Pack(6, s.next.Add(1)), nil
}

// At lanes Init gives utxoset the lane floors through the logging wrapper, so the floors the floor
// worker writes let a prune pass drop the tx_below partition they have passed.
func TestInit_LoggedUTXOSetStoreAtLanesDropsTxBelowByTheLaneFloors(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	logger := ulogger.TestLogger{}

	storeSettings := test.CreateBaseTestSettings(t)
	storeSettings.GlobalBlockHeightRetention = utxoset.ReferenceRetentionBlocks
	params := *storeSettings.ChainCfgParams
	params.Checkpoints = []chaincfg.Checkpoint{{Height: 1_000}}
	storeSettings.ChainCfgParams = &params

	dsn := freshUTXOSetDSN(t)
	storeURL, err := url.Parse(dsn)
	require.NoError(t, err)

	open := func(step settings.LaneMigration) *utxoset.Store {
		storeSettings.UtxoStore.LaneMigration = step

		store, err := utxoset.New(ctx, logger, storeSettings, storeURL)
		require.NoError(t, err)
		t.Cleanup(func() { _ = store.Close(context.Background()) })
		store.SetLanePositionSource(&belowSource{})

		return store
	}

	require.NoError(t, open(settings.LaneMigrationShadow).PrepareLaneSchema(ctx))
	store := open(settings.LaneMigrationLanes)

	// One netted list below the checkpoint, whose record goes into tx_below.
	_, publicKey := bec.PrivateKeyFromBytes([]byte("below-floor"))
	privateKey, _ := bec.PrivateKeyFromBytes([]byte("below-floor"))
	root := transactions.Create(t, transactions.WithCoinbaseData(1, "/below/"), transactions.WithP2PKHOutputs(1, 100_000, publicKey))

	_, _, err = store.SpendAndCreate(ctx, root, 0,
		utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 1, BlockHeight: 1}), utxo.WithCreateOnly())
	require.NoError(t, err)

	child := transactions.Create(t, transactions.WithPrivateKey(privateKey), transactions.WithInput(root, 0),
		transactions.WithP2PKHOutputs(1, 90_000, publicKey))

	_, err = store.SpendAndCreateMulti(ctx, []*bt.Tx{child}, 1,
		utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 1, BlockHeight: 1}), utxo.WithBelowCheckpoint(),
		utxo.WithSkipExtendedInputs(true), utxo.WithSkipUTXOHashCheck(true),
		utxo.WithBlockAttempt(chainhash.HashH([]byte("below block")), [16]byte{1}))
	require.NoError(t, err)

	db, err := pgx.Connect(ctx, dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })

	partitions := func() (n int) {
		require.NoError(t, db.QueryRow(ctx,
			`SELECT count(*) FROM pg_class WHERE relkind = 'r' AND relname ~ '^tx_below_l6_p'`).Scan(&n))

		return n
	}
	require.Equal(t, 1, partitions())

	// Lane 6 took every position up to past the partition's end in block 1.
	chain := newFloorChain(t, 150)
	taken := roaring64.New()
	taken.AddRange(1, 40_000_000)
	rows, err := lane.BuildMapRows(6, taken)
	require.NoError(t, err)

	first := mustID(t, chain, 1)
	client := &floorClient{ClientI: chain.client, moreRows: func(blockID uint32) []lane.MapRow {
		if blockID == first {
			return rows
		}

		return nil
	}}

	serverSettings := lanetest.DepthCase{Retention: lanetest.Depth}.Apply(test.CreateBaseTestSettings(t))
	serverSettings.UtxoStore.LaneMigration = settings.LaneMigrationLanes

	server := New(ctx, logger, serverSettings, utxologger.New(ctx, logger, store), client, nil)
	require.NoError(t, server.Init(ctx))

	server.startLaneFloorWorker(ctx)
	server.laneFloorNotify <- chain.sig(150)

	require.Eventually(t, func() bool {
		anchors, err := chain.store.LaneFloorAnchors(ctx, 0)

		return err == nil && slices.ContainsFunc(anchors, func(a lane.FloorAnchor) bool { return a.Lane == 6 })
	}, 30*time.Second, 10*time.Millisecond, "the floor worker stored lane 6's floor")

	// The first pass records the floor the partition is judged at, and the second is past its wait.
	// The floor's anchor is on the chain of the block the passes name.
	tip := chain.sig(150)

	for _, height := range []uint32{150, 100_000} {
		_, err = server.prunerService.Prune(ctx, height, tip.blockHash.String())
		require.NoError(t, err)
	}

	require.Zero(t, partitions(), "the partition dropped")
}
