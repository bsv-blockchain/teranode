package pruner_test

import (
	"context"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/packedsql"
	packedpruner "github.com/bsv-blockchain/teranode/stores/utxo/packedsql/pruner"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
	"github.com/bsv-blockchain/teranode/test/utils/postgres"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func newStoreAndPool(t *testing.T, defensive bool) (*packedsql.Store, *pgxpool.Pool, *settings.Settings) {
	t.Helper()

	dsn, cleanup, err := postgres.SetupTestPostgresContainer()
	require.NoError(t, err)

	t.Cleanup(func() { _ = cleanup() })

	storeURL, err := url.Parse(dsn)
	require.NoError(t, err)

	storeURL.Scheme = "packedsql"

	tSettings := settings.NewSettings()
	tSettings.UtxoStore.PackedSQLPartitions = 4
	tSettings.Pruner.UTXODefensiveEnabled = defensive

	store, err := packedsql.New(context.Background(), ulogger.TestLogger{}, tSettings, storeURL)
	require.NoError(t, err)

	t.Cleanup(func() { _ = store.Close(context.Background()) })

	pool, err := pgxpool.New(context.Background(), dsn)
	require.NoError(t, err)

	t.Cleanup(pool.Close)

	return store, pool, tSettings
}

func newParentTx(t *testing.T, satoshis uint64) *bt.Tx {
	t.Helper()

	tx := bt.NewTx()
	require.NoError(t, tx.FromUTXOs(&bt.UTXO{
		TxIDHash:      tests.Tx.TxIDChainHash(),
		Vout:          0,
		LockingScript: tests.Tx.Outputs[0].LockingScript,
		Satoshis:      tests.Tx.Outputs[0].Satoshis,
	}))

	tx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x00, 0x48, 0x30, 0x45})
	require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", satoshis))

	return tx
}

// createTx stores tx without spending its inputs.
func createTx(ctx context.Context, store *packedsql.Store, tx *bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) (*meta.Data, error) {
	md, _, err := store.SpendAndCreate(ctx, tx, blockHeight, append(opts, utxo.WithCreateOnly())...)

	return md, err
}

func newChildTx(t *testing.T, parent *bt.Tx) *bt.Tx {
	t.Helper()

	tx := bt.NewTx()
	require.NoError(t, tx.FromUTXOs(&bt.UTXO{
		TxIDHash:      parent.TxIDChainHash(),
		Vout:          0,
		LockingScript: parent.Outputs[0].LockingScript,
		Satoshis:      parent.Outputs[0].Satoshis,
	}))

	tx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x51})
	require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1000))

	return tx
}

func TestNewServiceValidation(t *testing.T) {
	tSettings := settings.NewSettings()

	_, err := packedpruner.NewService(tSettings, packedpruner.Options{})
	require.Error(t, err)

	_, err = packedpruner.NewService(nil, packedpruner.Options{Logger: ulogger.TestLogger{}})
	require.Error(t, err)

	_, err = packedpruner.NewService(tSettings, packedpruner.Options{Logger: ulogger.TestLogger{}})
	require.Error(t, err)
}

type countingObserver struct {
	height  atomic.Int64
	records atomic.Int64
}

func (o *countingObserver) OnPruneComplete(height uint32, recordsProcessed int64) {
	o.height.Store(int64(height))
	o.records.Store(recordsProcessed)
}

func TestPruneDeletesTombstoned(t *testing.T) {
	store, pool, tSettings := newStoreAndPool(t, false)
	ctx := context.Background()

	for i := 0; i < 5; i++ {
		tx := newParentTx(t, 810_000+uint64(i)*1000)

		_, err := createTx(ctx, store, tx, 100,
			utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: uint32(i + 1), BlockHeight: 100, OnLongestChain: true}))
		require.NoError(t, err)

		dah := int64(150)
		if i == 4 {
			dah = 900
		}

		_, err = pool.Exec(ctx,
			`UPDATE packed_txs SET delete_at_height = $2 WHERE hash = $1`, tx.TxIDChainHash()[:], dah)
		require.NoError(t, err)
	}

	svc, err := packedpruner.NewService(tSettings, packedpruner.Options{Logger: ulogger.TestLogger{}, Pool: pool})
	require.NoError(t, err)

	svc.Start(ctx)

	observer := &countingObserver{}
	svc.AddObserver(observer)

	deleted, err := svc.Prune(ctx, 200, "testblock")
	require.NoError(t, err)
	require.Equal(t, int64(4), deleted)
	require.Equal(t, int64(200), observer.height.Load())
	require.Equal(t, int64(4), observer.records.Load())

	var remaining int
	require.NoError(t, pool.QueryRow(ctx,
		`SELECT count(*) FROM packed_txs WHERE delete_at_height IS NOT NULL`).Scan(&remaining))
	require.Equal(t, 1, remaining)
}

func TestPruneDefensiveMode(t *testing.T) {
	store, pool, tSettings := newStoreAndPool(t, true)
	ctx := context.Background()

	parent := newParentTx(t, 820_000)

	_, err := createTx(ctx, store, parent, 100,
		utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 1, BlockHeight: 100, OnLongestChain: true}))
	require.NoError(t, err)

	child := newChildTx(t, parent)

	_, _, err = store.SpendAndCreate(ctx, child, 101)
	require.NoError(t, err)

	var dah *int64
	require.NoError(t, pool.QueryRow(ctx,
		`SELECT delete_at_height FROM packed_txs WHERE hash = $1`, parent.TxIDChainHash()[:]).Scan(&dah))
	require.NotNil(t, dah)

	svc, err := packedpruner.NewService(tSettings, packedpruner.Options{Logger: ulogger.TestLogger{}, Pool: pool})
	require.NoError(t, err)

	deleted, err := svc.Prune(ctx, uint32(*dah), "testblock")
	require.NoError(t, err)
	require.Zero(t, deleted)

	retention := tSettings.GetUtxoStoreSpentDeleteRetention()

	_, err = store.SetMinedMulti(ctx,
		[]*chainhash.Hash{child.TxIDChainHash()},
		utxo.MinedBlockInfo{BlockID: 2, BlockHeight: 102, OnLongestChain: true})
	require.NoError(t, err)

	deleted, err = svc.Prune(ctx, 102+retention+retention, "testblock")
	require.NoError(t, err)
	require.Equal(t, int64(1), deleted)

	var n int
	require.NoError(t, pool.QueryRow(ctx,
		`SELECT count(*) FROM packed_txs WHERE hash = $1`, parent.TxIDChainHash()[:]).Scan(&n))
	require.Zero(t, n)
}

func isStored(t *testing.T, pool *pgxpool.Pool, tx *bt.Tx) (stored bool, deleteAtHeight *int64) {
	t.Helper()

	var n int

	require.NoError(t, pool.QueryRow(context.Background(),
		`SELECT count(*), max(delete_at_height) FROM packed_txs WHERE hash = $1`, tx.TxIDChainHash()[:]).Scan(&n, &deleteAtHeight))

	return n == 1, deleteAtHeight
}

// TestPruneSkipsUnminedRows pins that a transaction moved off the main chain keeps its row, as it is
// back in the mempool. A preserved row keeps its expired delete_at_height too, so there only the
// victim filter saves the row.
func TestPruneSkipsUnminedRows(t *testing.T) {
	for _, defensive := range []bool{false, true} {
		store, pool, tSettings := newStoreAndPool(t, defensive)
		ctx := context.Background()

		stale, preserved := newParentTx(t, 840_000), newParentTx(t, 841_000)

		for _, tx := range []*bt.Tx{stale, preserved} {
			_, err := createTx(ctx, store, tx, 100,
				utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 1, BlockHeight: 100, OnLongestChain: true}))
			require.NoError(t, err)

			_, err = pool.Exec(ctx, `UPDATE packed_txs SET delete_at_height = 150 WHERE hash = $1`, tx.TxIDChainHash()[:])
			require.NoError(t, err)
		}

		_, err := pool.Exec(ctx, `UPDATE packed_txs SET preserve_until = 5000 WHERE hash = $1`, preserved.TxIDChainHash()[:])
		require.NoError(t, err)

		require.NoError(t, store.SetBlockHeight(160))
		require.NoError(t, store.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*stale.TxIDChainHash(), *preserved.TxIDChainHash()}, false))

		svc, err := packedpruner.NewService(tSettings, packedpruner.Options{Logger: ulogger.TestLogger{}, Pool: pool})
		require.NoError(t, err)

		deleted, err := svc.Prune(ctx, 1_000, "testblock")
		require.NoError(t, err)
		require.Zero(t, deleted, "defensive=%t: an unmined tx must not be pruned", defensive)

		stored, dah := isStored(t, pool, stale)
		require.True(t, stored)
		require.Nil(t, dah, "defensive=%t: the stale DAH must be cleared", defensive)

		stored, dah = isStored(t, pool, preserved)
		require.True(t, stored)
		require.Equal(t, int64(150), *dah, "defensive=%t: a preserved row is left alone", defensive)
	}
}

// TestPruneChecksVictimsAgainUnderTheirLocks changes a victim after the pruner has selected it and
// while it waits for the row lock. The pruner must judge the row again. A reorg can make the record
// necessary again, and a record that became conflicting is for the reaper alone.
func TestPruneChecksVictimsAgainUnderTheirLocks(t *testing.T) {
	store, pool, tSettings := newStoreAndPool(t, true)
	ctx := context.Background()

	cases := []struct {
		name   string
		change func(parent, child *bt.Tx) (string, []byte)
	}{
		{"delete-at height cleared", func(parent, _ *bt.Tx) (string, []byte) {
			return `UPDATE packed_txs SET delete_at_height = NULL WHERE hash = $1`, parent.TxIDChainHash()[:]
		}},
		{"spender unmined", func(_, child *bt.Tx) (string, []byte) {
			return `UPDATE packed_txs SET unmined_since = 1 WHERE hash = $1`, child.TxIDChainHash()[:]
		}},
		{"set conflicting", func(parent, _ *bt.Tx) (string, []byte) {
			return `UPDATE packed_txs SET flags = flags | 4 WHERE hash = $1`, parent.TxIDChainHash()[:]
		}},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			parent := newParentTx(t, 850_000+uint64(i)*1000) //nolint:gosec
			mined := utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 1, BlockHeight: 100, OnLongestChain: true})

			_, err := createTx(ctx, store, parent, 100, mined)
			require.NoError(t, err)

			child := newChildTx(t, parent)

			_, _, err = store.SpendAndCreate(ctx, child, 101, mined)
			require.NoError(t, err)

			_, err = pool.Exec(ctx, `UPDATE packed_txs SET delete_at_height = 150 WHERE hash = $1`, parent.TxIDChainHash()[:])
			require.NoError(t, err)

			holder, err := pool.Begin(ctx)
			require.NoError(t, err)

			defer func() { _ = holder.Rollback(ctx) }()

			_, err = holder.Exec(ctx, `SELECT 1 FROM packed_txs WHERE hash = $1 FOR UPDATE`, parent.TxIDChainHash()[:])
			require.NoError(t, err)

			sql, hash := tc.change(parent, child)

			_, err = holder.Exec(ctx, sql, hash)
			require.NoError(t, err)

			svc, err := packedpruner.NewService(tSettings, packedpruner.Options{Logger: ulogger.TestLogger{}, Pool: pool, ReapConflicting: keepConflicting})
			require.NoError(t, err)

			done := make(chan error, 1)

			go func() {
				_, pruneErr := svc.Prune(ctx, 100_000, "testblock")
				done <- pruneErr
			}()

			require.Eventually(t, func() bool {
				var waiting int

				return pool.QueryRow(ctx,
					`SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'`).Scan(&waiting) == nil && waiting > 0
			}, 10*time.Second, 10*time.Millisecond, "the pruner must wait for the victim's row lock")

			require.NoError(t, holder.Commit(ctx))

			select {
			case err = <-done:
				require.NoError(t, err)
			case <-time.After(30 * time.Second):
				t.Fatal("the prune did not finish")
			}

			stored, _ := isStored(t, pool, parent)
			require.True(t, stored)
		})
	}
}

// newShiftedParentTx builds a parent whose vout 0 is provably unspendable (OP_FALSE
// OP_RETURN) and whose vout 1 is a real UTXO. page0_count is therefore 1 while the spend
// slot that matters lives at index 1 — a defensive scan driven by page0_count would only
// look at slot 0 and never see the spender.
func newShiftedParentTx(t *testing.T, spendable int) *bt.Tx {
	t.Helper()

	tx := bt.NewTx()
	require.NoError(t, tx.FromUTXOs(&bt.UTXO{
		TxIDHash:      tests.Tx.TxIDChainHash(),
		Vout:          0,
		LockingScript: tests.Tx.Outputs[0].LockingScript,
		Satoshis:      tests.Tx.Outputs[0].Satoshis,
	}))

	tx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x00, 0x48, 0x30, 0x45})

	tx.AddOutput(&bt.Output{
		Satoshis:      0,
		LockingScript: bscript.NewFromBytes([]byte{bscript.OpFALSE, bscript.OpRETURN, 0x01, 0x02}),
	})

	for i := range spendable {
		require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 2_000+uint64(i))) //nolint:gosec
	}

	return tx
}

func newChildOfVout(t *testing.T, parent *bt.Tx, vout uint32) *bt.Tx {
	t.Helper()

	tx := bt.NewTx()
	require.NoError(t, tx.FromUTXOs(&bt.UTXO{
		TxIDHash:      parent.TxIDChainHash(),
		Vout:          vout,
		LockingScript: parent.Outputs[vout].LockingScript,
		Satoshis:      parent.Outputs[vout].Satoshis,
	}))

	tx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x51})
	require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1000))

	return tx
}

// TestPruneDefensiveScansAllSlots pins that defensive pruning inspects every spend slot, not just
// the first page0_count of them, and those of the overflow pages. A spender that is not stably mined
// holds the row back wherever it is recorded.
func TestPruneDefensiveScansAllSlots(t *testing.T) {
	store, pool, tSettings := newStoreAndPool(t, true)
	ctx := context.Background()

	pageSize := tSettings.UtxoStore.PackedSQLPageSize

	for _, tc := range []struct {
		name       string
		spendable  int
		vout       uint32
		page0Count int
	}{
		{"past an unspendable output", 1, 1, 1},
		{"on an overflow page", pageSize, uint32(pageSize), pageSize - 1}, //nolint:gosec
	} {
		t.Run(tc.name, func(t *testing.T) {
			parent := newShiftedParentTx(t, tc.spendable)

			_, err := createTx(ctx, store, parent, 100,
				utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 1, BlockHeight: 100, OnLongestChain: true}))
			require.NoError(t, err)

			var page0Count int

			require.NoError(t, pool.QueryRow(ctx,
				`SELECT page0_count FROM packed_txs WHERE hash = $1`, parent.TxIDChainHash()[:]).Scan(&page0Count))
			require.Equal(t, tc.page0Count, page0Count)

			_, _, err = store.SpendAndCreate(ctx, newChildOfVout(t, parent, tc.vout), 101)
			require.NoError(t, err)

			// Set the height directly: the point under test is the defensive scan, not the path that
			// stamps it.
			_, err = pool.Exec(ctx,
				`UPDATE packed_txs SET delete_at_height = 150 WHERE hash = $1`, parent.TxIDChainHash()[:])
			require.NoError(t, err)

			svc, err := packedpruner.NewService(tSettings, packedpruner.Options{Logger: ulogger.TestLogger{}, Pool: pool, ReapConflicting: keepConflicting})
			require.NoError(t, err)

			deleted, err := svc.Prune(ctx, 200, "testblock")
			require.NoError(t, err)
			require.Zero(t, deleted, "parent spent by an unmined child must not be deleted")

			stored, _ := isStored(t, pool, parent)
			require.True(t, stored)
		})
	}
}

// keepConflicting is a reaper that keeps every record.
func keepConflicting(context.Context, chainhash.Hash, int64, int64) (bool, error) { return false, nil }

// TestPruneOffersEachConflictingRecordOnce pins that the reaper pages through the expired
// conflicting records, and that a record it keeps does not stop it or come round again.
func TestPruneOffersEachConflictingRecordOnce(t *testing.T) {
	store, pool, tSettings := newStoreAndPool(t, true)
	ctx := context.Background()

	packedpruner.SetReapPageSize(t, 2)

	want := make(map[chainhash.Hash]int)

	for i := range 5 {
		tx := newParentTx(t, 870_000+uint64(i)*1000) //nolint:gosec

		_, err := createTx(ctx, store, tx, 100, utxo.WithConflicting(true))
		require.NoError(t, err)

		_, err = pool.Exec(ctx, `UPDATE packed_txs SET delete_at_height = 150 WHERE hash = $1`, tx.TxIDChainHash()[:])
		require.NoError(t, err)

		want[*tx.TxIDChainHash()] = 1
	}

	offered := make(map[chainhash.Hash]int)

	svc, err := packedpruner.NewService(tSettings, packedpruner.Options{
		Logger: ulogger.TestLogger{},
		Pool:   pool,
		ReapConflicting: func(_ context.Context, hash chainhash.Hash, _, _ int64) (bool, error) {
			offered[hash]++
			return false, nil
		},
	})
	require.NoError(t, err)

	deleted, err := svc.Prune(ctx, 1_000, "testblock")
	require.NoError(t, err)
	require.Zero(t, deleted)
	require.Equal(t, want, offered)
}
