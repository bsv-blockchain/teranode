package pruner

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockchain/blockchain_api"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	storelogger "github.com/bsv-blockchain/teranode/stores/utxo/logger"
	"github.com/bsv-blockchain/teranode/stores/utxo/utxoset"
	tpostgres "github.com/bsv-blockchain/teranode/test/utils/postgres"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// The worker against the real utxoset store on a real postgres, with the chain in the
// sqlitememory blockchain store. The worker asks the store for its stamp, one drain runs all 256
// pages of partition 0, the transaction seen at 99 and mined at 100 gets the block that the
// blockchain store actually holds at height 100 written onto its UTXO, its identity row is
// deleted, and the completion floor advances. This is the wiring the unit tests fake.
func TestStampWorkerDrainsTheRealUTXOSetStore(t *testing.T) {
	drainTheRealUTXOSetStore(t, func(store utxo.Store) utxo.Store { return store })
}

// The same drain with the store held through stores/utxo/logger, as every caller holds it when
// logging=true. The wrapper forwards Stamper like any other method, so the worker reaches the
// real store's stamp and stamps it. Nothing finds the stamp by asserting the type of the store
// it holds, which is the step a wrapper used to defeat.
func TestStampWorkerDrainsTheRealUTXOSetStoreThroughTheLoggingWrapper(t *testing.T) {
	drainTheRealUTXOSetStore(t, func(store utxo.Store) utxo.Store {
		return storelogger.New(context.Background(), ulogger.TestLogger{}, store)
	})
}

// freshUTXOSetDSN returns a DSN for an empty database. With UTXOSET_TEST_DSN set, as the utxoset
// package's own tests honour it, it creates a database of its own on that server and drops it
// afterwards, so a machine without Docker still runs these tests against a real postgres.
// Otherwise it takes one from the shared test container, and skips when Docker is absent.
func freshUTXOSetDSN(t *testing.T) string {
	t.Helper()

	if base := os.Getenv("UTXOSET_TEST_DSN"); base != "" {
		ctx := context.Background()

		admin, err := pgx.Connect(ctx, base)
		require.NoError(t, err)

		t.Cleanup(func() { _ = admin.Close(ctx) })

		name := fmt.Sprintf("stamp_worker_%d", time.Now().UnixNano())

		_, err = admin.Exec(ctx, "CREATE DATABASE "+name)
		require.NoError(t, err)

		t.Cleanup(func() { _, _ = admin.Exec(ctx, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)") })

		u, err := url.Parse(base)
		require.NoError(t, err)

		u.Path = "/" + name

		return u.String()
	}

	dsn, cleanup, err := tpostgres.SetupTestPostgresContainer()
	if err != nil {
		test.SkipIfContainerUnavailable(t, err)
		t.Fatalf("postgres container unavailable: %v", err)
	}

	t.Cleanup(func() { _ = cleanup() })

	return dsn
}

func drainTheRealUTXOSetStore(t *testing.T, wrap func(utxo.Store) utxo.Store) {
	t.Helper()

	dsn := freshUTXOSetDSN(t)

	ctx := context.Background()
	chain := newTestChain(t, 575)

	// Regtest: no checkpoints, so a create at 99 takes the identity route and is the stamp's
	// work; coinbase maturity 1, which at the default retention still rounds up to a stamp depth of
	// 288, the depth this test's heights are written for.
	tSettings := test.CreateBaseTestSettings(t)
	require.Empty(t, tSettings.ChainCfgParams.Checkpoints)
	tSettings.GlobalBlockHeightRetention = utxoset.ReferenceRetentionBlocks

	storeURL, err := url.Parse(dsn)
	require.NoError(t, err)

	store, err := utxoset.New(ctx, ulogger.TestLogger{}, tSettings, storeURL)
	require.NoError(t, err)

	t.Cleanup(func() { _ = store.Close(ctx) })

	require.Equal(t, uint32(testStampDepth), store.StampDepth())

	tx := bt.NewTx()
	require.NoError(t, tx.From("0000000000000000000000000000000000000000000000000000000000000001", 0,
		"76a914000000000000000000000000000000000000000088ac", 100000))
	script, err := bscript.NewFromHexString("76a914000000000000000000000000000000000000000088ac")
	require.NoError(t, err)
	tx.AddOutput(&bt.Output{Satoshis: 5_000, LockingScript: script})

	_, err = store.Create(ctx, tx, 99)
	require.NoError(t, err)

	_, err = store.SetMinedMulti(ctx, []*chainhash.Hash{tx.TxIDChainHash()},
		utxo.MinedBlockInfo{BlockID: chain.ids[100], BlockHeight: 100, OnLongestChain: true})
	require.NoError(t, err)
	require.NoError(t, store.SetBlockHeight(575))

	s := newStampTestServer(t, chain.client, nil)
	s.utxoStore = wrap(store)
	s.stamper = s.findStamper()
	require.Same(t, store, s.stamper, "the worker drives the utxoset store's own stamp")

	report := s.runStampDrain(s.ctx, notificationAt(chain, 575), false)

	require.Equal(t, "completed", report.outcome)
	require.Equal(t, 1, report.windows)
	require.Equal(t, 256, report.pages)
	require.Equal(t, uint32(0), report.residualLag)

	floors, err := store.Floors(ctx)
	require.NoError(t, err)
	require.Equal(t, uint32(288), floors.StampCompleteFloor)
	require.Equal(t, uint32(288), floors.StampFence)

	pool, err := pgxpool.New(ctx, dsn)
	require.NoError(t, err)

	t.Cleanup(pool.Close)

	var minedHeight, blockID int32

	err = pool.QueryRow(ctx, `SELECT mined_height, block_id FROM utxo WHERE txid = $1`, tx.TxIDChainHash()[:]).Scan(&minedHeight, &blockID)
	require.NoError(t, err)
	require.Equal(t, int32(100), minedHeight)
	require.Equal(t, int32(chain.ids[100]), blockID, "the block the blockchain store holds at 100") //nolint:gosec // small

	var identRows int

	err = pool.QueryRow(ctx, `SELECT count(*) FROM tx_ident WHERE txid = $1`, tx.TxIDChainHash()[:]).Scan(&identRows)
	require.NoError(t, err)
	require.Equal(t, 0, identRows, "the identity row is deleted by the stamp")

	var stampedAt int32

	err = pool.QueryRow(ctx, `SELECT stamped_at FROM tx_mined_stamped WHERE window_start = 0`).Scan(&stampedAt)
	require.NoError(t, err)
	require.Equal(t, int32(575+288), stampedAt, "the live tip plus one undo partition of margin")
}

// infoRecorder keeps the info lines a server logs.
type infoRecorder struct {
	ulogger.TestLogger

	mu    sync.Mutex
	lines []string
}

func (r *infoRecorder) Infof(format string, args ...interface{}) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.lines = append(r.lines, fmt.Sprintf(format, args...))
}

func (r *infoRecorder) has(part string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	for _, line := range r.lines {
		if strings.Contains(line, part) {
			return true
		}
	}

	return false
}

// The service on a real utxoset store, through Init, Start and a block notification. At lanes it
// runs no stamp worker and creates no tx_mined partition ahead, and what a shadow run left drops.
func TestPrunerServiceRunsTheStampBelowLanesOnly(t *testing.T) {
	for _, tc := range []struct {
		name string
		step settings.LaneMigration
	}{
		{"shadow", settings.LaneMigrationShadow},
		{"lanes", settings.LaneMigrationLanes},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runPrunerServiceOnShadowPartitions(t, tc.step)
		})
	}
}

// runPrunerServiceOnShadowPartitions leaves, at shadow, partition 0 completed by a drain and
// partition 1 with rows and no completion, then runs the service at step with both due at lanes.
func runPrunerServiceOnShadowPartitions(t *testing.T, step settings.LaneMigration) {
	t.Helper()

	// Partition 1 is due at lanes from 575 + 288 + 288, plus the 576 an undo copy can live.
	const pruneHeight = 1_730

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	dsn := freshUTXOSetDSN(t)
	storeURL, err := url.Parse(dsn)
	require.NoError(t, err)

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.GlobalBlockHeightRetention = utxoset.ReferenceRetentionBlocks
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	open := func(s *settings.Settings) *utxoset.Store {
		store, err := utxoset.New(ctx, ulogger.TestLogger{}, s, storeURL)
		require.NoError(t, err)

		return store
	}

	setup := open(tSettings)
	require.NoError(t, setup.PrepareLaneSchema(ctx))
	require.NoError(t, setup.Close(ctx))
	setup = open(tSettings)

	chain := newTestChain(t, 575)

	mine := func(height uint32, satoshis uint64) {
		tx := bt.NewTx()
		require.NoError(t, tx.From("0000000000000000000000000000000000000000000000000000000000000001", 0,
			"76a914000000000000000000000000000000000000000088ac", 100000))
		script, err := bscript.NewFromHexString("76a914000000000000000000000000000000000000000088ac")
		require.NoError(t, err)
		tx.AddOutput(&bt.Output{Satoshis: satoshis, LockingScript: script})

		_, err = setup.Create(ctx, tx, height-1)
		require.NoError(t, err)
		_, err = setup.SetMinedMulti(ctx, []*chainhash.Hash{tx.TxIDChainHash()},
			utxo.MinedBlockInfo{BlockID: chain.ids[height], BlockHeight: height, OnLongestChain: true})
		require.NoError(t, err)
	}

	mine(100, 5_000)
	require.NoError(t, setup.SetBlockHeight(575))

	drainer := newStampTestServer(t, chain.client, setup.Stamper())
	require.Equal(t, 1, drainer.runStampDrain(drainer.ctx, notificationAt(chain, 575), false).windows)

	mine(400, 6_000)
	require.NoError(t, setup.Close(ctx))

	extend := func() {
		height := uint32(len(chain.hashes)) //nolint:gosec // a test chain is short
		id, hash := chain.storeBlock(chain.hashes[height-1], height, 0)
		chain.hashes = append(chain.hashes, hash)
		chain.ids = append(chain.ids, id)
	}

	for len(chain.hashes) <= pruneHeight {
		extend()
	}

	serviceSettings := *tSettings
	serviceSettings.UtxoStore.LaneMigration = step
	serviceSettings.Pruner.BlockTrigger = settings.PrunerBlockTriggerOnBlockMined
	serviceSettings.Pruner.GRPCListenAddress = "localhost:0"

	store := open(&serviceSettings)
	t.Cleanup(func() { _ = store.Close(context.Background()) })
	require.NoError(t, store.SetBlockHeight(pruneHeight))

	pool, err := pgxpool.New(ctx, dsn)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	exists := func(table string) bool {
		var found bool
		require.NoError(t, pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, table).Scan(&found))

		return found
	}
	require.True(t, exists("tx_mined_w0"))
	require.True(t, exists("tx_mined_w1"))

	drains := testutil.ToFloat64(stampDrains.WithLabelValues("completed"))
	logs := &infoRecorder{}
	svc := New(ctx, logs, &serviceSettings, store, chain.client, nil)
	require.NoError(t, svc.Init(ctx))

	ready, done := make(chan struct{}), make(chan error, 1)

	go func() { done <- svc.Start(ctx, ready) }()

	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-done)
	})

	select {
	case <-ready:
	case <-time.After(30 * time.Second):
		t.Fatal("the service did not start")
	}

	// Subscribe sends the tip, so the first pass runs at pruneHeight.
	pruned := func(height uint32) {
		require.Eventually(t, func() bool { return svc.lastProcessedHeight.Load() >= height },
			60*time.Second, 10*time.Millisecond, "no prune pass reached %d", height)
	}
	pruned(pruneHeight)

	floors, err := store.Floors(ctx)
	require.NoError(t, err)

	if step.StopsMinedWrites() {
		require.True(t, logs.has("stamp worker does not run at utxostore_laneMigration=lanes"))
		require.False(t, logs.has("stamp worker started"))
		require.Equal(t, drains, testutil.ToFloat64(stampDrains.WithLabelValues("completed")), "no drain ran")
		require.False(t, exists("tx_mined_w7"), "no partition is created ahead")
		require.False(t, exists("tx_mined_w0"), "the completed partition drops")
		require.False(t, exists("tx_mined_w1"), "the partition that never completed drops")
		require.Equal(t, uint32(576), floors.DroppedFloor)
		require.Equal(t, uint32(576), floors.StampFence)
		require.Equal(t, uint32(576), floors.StampCompleteFloor)

		return
	}

	require.True(t, logs.has("stamp worker started"))
	require.Eventually(t, func() bool { return logs.has("drain completed") }, 60*time.Second, 10*time.Millisecond)

	floors, err = store.Floors(ctx)
	require.NoError(t, err)
	require.Equal(t, uint32(1_440), floors.StampCompleteFloor, "the drain reached every deep partition")
	require.True(t, exists("tx_mined_w1"), "stamped by this drain, so not due yet")

	// A drain holds its session lock while the range ahead is created, so a later block retries it.
	for i := 0; i < 20 && !exists("tx_mined_w7"); i++ {
		extend()

		height := uint32(len(chain.hashes) - 1) //nolint:gosec // a test chain is short
		require.NoError(t, chain.client.SendNotification(ctx, &blockchain_api.Notification{
			Type: model.NotificationType_Block,
			Hash: chain.hashes[height].CloneBytes(),
		}))
		pruned(height)
	}

	require.True(t, exists("tx_mined_w7"), "the next range is created ahead")
}
