package packedsql

import (
	"bytes"
	"context"
	"net/http"
	"net/url"
	"sync"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	spendpkg "github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/test/utils/postgres"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/stretchr/testify/require"
)

func newTestStore(t testing.TB) *Store {
	dsn, cleanup, err := postgres.SetupTestPostgresContainer()
	require.NoError(t, err)

	t.Cleanup(func() { _ = cleanup() })

	storeURL, err := url.Parse(dsn)
	require.NoError(t, err)

	storeURL.Scheme = "packedsql"

	tSettings := settings.NewSettings()
	tSettings.UtxoStore.PackedSQLPartitions = 4

	store, err := New(context.Background(), ulogger.TestLogger{}, tSettings, storeURL)
	require.NoError(t, err)

	t.Cleanup(func() { _ = store.Close(context.Background()) })

	return store
}

func TestNewStoreHealth(t *testing.T) {
	store := newTestStore(t)

	status, msg, err := store.Health(context.Background(), true)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, status)
	require.NotEmpty(t, msg)
	require.True(t, store.SupportsOutpointOnlySpend())
}

func TestBlockStateAtomicity(t *testing.T) {
	store := newTestStore(t)

	require.NoError(t, store.SetBlockState(10, 999))

	state := store.GetBlockState()
	require.Equal(t, uint32(10), state.Height)
	require.Equal(t, uint32(999), state.MedianTime)
	require.Equal(t, uint32(10), store.GetBlockHeight())
	require.Equal(t, uint32(999), store.GetMedianBlockTime())

	err := store.SetBlockHeight(0)
	require.ErrorIs(t, err, errors.ErrInvalidArgument)

	err = store.SetBlockState(0, 5)
	require.ErrorIs(t, err, errors.ErrInvalidArgument)

	require.NoError(t, store.SetMedianBlockTime(1234))
	require.Equal(t, uint32(1234), store.GetMedianBlockTime())
	require.Equal(t, uint32(10), store.GetBlockHeight())

	require.NoError(t, store.SetBlockState(1, 1001))

	var wg sync.WaitGroup

	stop := make(chan struct{})

	wg.Add(1)

	go func() {
		defer wg.Done()

		for h := uint32(1); ; h++ {
			select {
			case <-stop:
				return
			default:
				_ = store.SetBlockState(h, h+1000)
			}
		}
	}()

	for i := 0; i < 10000; i++ {
		s := store.GetBlockState()
		require.Equal(t, s.Height+1000, s.MedianTime)
	}

	close(stop)
	wg.Wait()
}

// TestWritersLockMastersInHashOrder holds the lower-hash master row and lets each multi-row writer,
// given the rows in the opposite order, run into it. A writer that locked the higher-hash row first
// would deadlock with one that did not, so that row must still be free.
func TestWritersLockMastersInHashOrder(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()

	low, high := newExtendedTx(t, int(store.pageSize)+1, 730_000), newExtendedTx(t, int(store.pageSize)+1, 731_000)
	if bytes.Compare(low.TxIDChainHash()[:], high.TxIDChainHash()[:]) > 0 {
		low, high = high, low
	}

	for _, tx := range []*bt.Tx{low, high} {
		_, err := createTx(ctx, store, tx, 100)
		require.NoError(t, err)
	}

	hashes := []chainhash.Hash{*high.TxIDChainHash(), *low.TxIDChainHash()}

	spendsOf := func(vout uint32) []*utxo.Spend {
		out := make([]*utxo.Spend, 0, 2)

		for _, tx := range []*bt.Tx{high, low} {
			uh, err := util.UTXOHashFromOutput(tx.TxIDChainHash(), tx.Outputs[vout], vout)
			require.NoError(t, err)

			out = append(out, &utxo.Spend{TxID: tx.TxIDChainHash(), Vout: vout, UTXOHash: uh, SpendingData: spendpkg.NewSpendingData(&chainhash.Hash{1}, 0)})
		}

		return out
	}

	children := make(map[uint32]*bt.Tx)

	for _, vout := range []uint32{0, store.pageSize} {
		child := newSpendingTx(t, high, vout)
		child.Inputs = append(child.Inputs, newSpendingTx(t, low, vout).Inputs...)
		children[vout] = child
	}

	onChain := utxo.MinedBlockInfo{BlockID: 1, BlockHeight: 100, OnLongestChain: true}
	intent := chainhash.Hash{9}

	cases := []struct {
		name  string
		write func() error
	}{
		{"SpendAndCreate, page 0", func() error { _, _, err := store.SpendAndCreate(ctx, children[0], 101); return err }},
		{"SpendAndCreate, overflow page", func() error { _, _, err := store.SpendAndCreate(ctx, children[store.pageSize], 101); return err }},
		{"Unspend, page 0", func() error { return store.Unspend(ctx, spendsOf(0)) }},
		{"Unspend, overflow page", func() error { return store.Unspend(ctx, spendsOf(store.pageSize)) }},
		{"DeleteCompleteAndUnspend", func() error {
			return store.DeleteCompleteAndUnspend(ctx, children[0].TxIDChainHash(), spendsOf(0), true)
		}},
		{"FreezeUTXOs", func() error { return store.FreezeUTXOs(ctx, spendsOf(1), store.settings) }},
		{"UnFreezeUTXOs", func() error { return store.UnFreezeUTXOs(ctx, spendsOf(1), store.settings) }},
		{"SetMinedMulti", func() error {
			_, err := store.SetMinedMulti(ctx, []*chainhash.Hash{&hashes[0], &hashes[1]}, onChain)
			return err
		}},
		{"MarkTransactionsOnLongestChain, on", func() error { return store.MarkTransactionsOnLongestChain(ctx, hashes, true) }},
		{"MarkTransactionsOnLongestChain, off", func() error { return store.MarkTransactionsOnLongestChain(ctx, hashes, false) }},
		{"SetLocked", func() error { return store.SetLocked(ctx, hashes, true) }},
		{"SetLocked, release", func() error { return store.SetLocked(ctx, hashes, false) }},
		{"LockUnmined", func() error { _, _, err := store.LockUnmined(ctx, hashes); return err }},
		{"SetLocked, release after LockUnmined", func() error { return store.SetLocked(ctx, hashes, false) }},
		{"SetConflictLocks", func() error { return store.SetConflictLocks(ctx, intent, hashes, true) }},
		{"SetConflictLocks, release", func() error { return store.SetConflictLocks(ctx, intent, hashes, false) }},
		{"ReleaseConflictLocks", func() error { return store.ReleaseConflictLocks(ctx, intent, hashes) }},
		{"SetConflicting", func() error { _, _, err := store.SetConflicting(ctx, hashes, true); return err }},
		{"PreserveTransactions", func() error { return store.PreserveTransactions(ctx, hashes, 500) }},
		{"RemoveBlockIDs", func() error {
			return store.RemoveBlockIDs(ctx, []utxo.BlockIDsRemoval{{TxHash: &hashes[0], BlockIDs: []uint32{1}}, {TxHash: &hashes[1], BlockIDs: []uint32{1}}})
		}},
		{"DeleteCompleteAndUnspend, a record that sorts before its parent", func() error {
			return store.DeleteCompleteAndUnspend(ctx, low.TxIDChainHash(), spendsOf(0)[:1], true)
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			holder, err := store.pool.Begin(ctx)
			require.NoError(t, err)

			defer func() { _ = holder.Rollback(ctx) }()

			require.NoError(t, lockMasters(ctx, holder, [][]byte{low.TxIDChainHash()[:]}))

			done := make(chan error, 1)

			go func() { done <- tc.write() }()

			waitForLockWait(t, store, "packed_tx")

			probe, err := store.pool.Begin(ctx)
			require.NoError(t, err)

			_, masterErr := probe.Exec(ctx, `SELECT 1 FROM packed_txs WHERE hash = $1 FOR UPDATE NOWAIT`, high.TxIDChainHash()[:])
			require.NoError(t, probe.Rollback(ctx))

			probe, err = store.pool.Begin(ctx)
			require.NoError(t, err)

			_, pageErr := probe.Exec(ctx, `SELECT 1 FROM packed_tx_pages WHERE hash = ANY($1) FOR UPDATE NOWAIT`,
				[][]byte{low.TxIDChainHash()[:], high.TxIDChainHash()[:]})
			require.NoError(t, probe.Rollback(ctx))
			require.NoError(t, holder.Rollback(ctx))

			require.NoError(t, awaitErr(t, done))
			require.NoError(t, masterErr, "the writer held the higher-hash row while it waited for the lower one")
			require.NoError(t, pageErr, "the writer held a page of a master it had not locked")
		})
	}
}
