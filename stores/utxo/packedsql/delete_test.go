package packedsql

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func tableCount(t *testing.T, pool *pgxpool.Pool, table string, hash []byte) int {
	t.Helper()

	var n int
	require.NoError(t, pool.QueryRow(context.Background(),
		`SELECT count(*) FROM `+table+` WHERE hash = $1`, hash).Scan(&n))

	return n
}

func TestDeleteRemovesEverything(t *testing.T) {
	store := newTestStore(t)

	tx := newExtendedTx(t, int(store.pageSize)+1, 800_000)
	_, err := createTx(context.Background(), store, tx, 100)
	require.NoError(t, err)

	utxoHash0, err := util.UTXOHashFromOutput(tx.TxIDChainHash(), tx.Outputs[0], 0)
	require.NoError(t, err)

	require.NoError(t, store.FreezeUTXOs(context.Background(),
		[]*utxo.Spend{{TxID: tx.TxIDChainHash(), Vout: 0, UTXOHash: utxoHash0}}, store.settings))

	_, err = store.pool.Exec(context.Background(),
		`INSERT INTO conflicting_children (hash, child_hash) VALUES ($1, $2)`,
		tx.TxIDChainHash()[:], make([]byte, 32))
	require.NoError(t, err)

	require.NoError(t, store.Delete(context.Background(), tx.TxIDChainHash()))

	h := tx.TxIDChainHash()[:]
	require.Zero(t, tableCount(t, store.pool, "packed_txs", h))
	require.Zero(t, tableCount(t, store.pool, "packed_tx_pages", h))
	require.Zero(t, tableCount(t, store.pool, "utxo_overrides", h))
	require.Zero(t, tableCount(t, store.pool, "conflicting_children", h))
}

// TestDeleteCompleteAndUnspendIsAtomic pins that an unwind that cannot free its spends keeps the
// record, and that a call that never ran reports what it could not establish.
func TestDeleteCompleteAndUnspendIsAtomic(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()

	cancelled, cancel := context.WithCancel(ctx)
	cancel()

	cases := []struct {
		name      string
		ctx       context.Context
		spendOnly bool
		badSpend  bool
		want      utxo.UnwindOutcome
	}{
		{name: "created, a spend cannot be freed", ctx: ctx, badSpend: true, want: utxo.UnwindDeleteFailed},
		{name: "spend-only, a spend cannot be freed", ctx: ctx, spendOnly: true, badSpend: true, want: utxo.UnwindUnspendFailed},
		{name: "created, cancelled", ctx: cancelled, want: utxo.UnwindDeleteFailed},
		{name: "spend-only, cancelled", ctx: cancelled, spendOnly: true, want: utxo.UnwindAbsenceUnverified},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			parent := newExtendedTx(t, 1, 810_000+uint64(i)*1000) //nolint:gosec
			_, _, err := store.SpendAndCreate(ctx, parent, 100, utxo.WithCreateOnly())
			require.NoError(t, err)

			var opts []utxo.CreateOption
			if tc.spendOnly {
				opts = append(opts, utxo.WithSpendOnly())
			}

			child := newSpendingTx(t, parent, 0)
			_, spends, err := store.SpendAndCreate(ctx, child, 101, opts...)
			require.NoError(t, err)

			if tc.badSpend {
				spends = append(spends, &utxo.Spend{TxID: parent.TxIDChainHash()})
			}

			unwindErr, ok := utxo.AsUnwindError(store.DeleteCompleteAndUnspend(tc.ctx, child.TxIDChainHash(), spends, !tc.spendOnly))
			require.True(t, ok)
			require.Equal(t, tc.want, unwindErr.Outcome)

			require.NotEqual(t, make([]byte, slotSpendSize), slotSpend(t, store, parent, 0), "the input stays spent")

			if !tc.spendOnly {
				require.Equal(t, 1, tableCount(t, store.pool, "packed_txs", child.TxIDChainHash()[:]), "the record stays")
			}
		})
	}
}

func TestPrunerProviderSingleton(t *testing.T) {
	store := newTestStore(t)

	ResetPrunerServiceForTests()
	t.Cleanup(ResetPrunerServiceForTests)

	svc1, err := store.GetPrunerService()
	require.NoError(t, err)
	require.NotNil(t, svc1)

	svc2, err := store.GetPrunerService()
	require.NoError(t, err)
	require.Same(t, svc1, svc2)

	deleted, err := svc1.Prune(context.Background(), 200, "testblock")
	require.NoError(t, err)
	require.Zero(t, deleted)
}

// TestDeleteCompleteAndUnspendSkipsWhatIsNotThere pins that a nil spend and a parent with no record
// do not stop the unwind: there is nothing to free, and the record must still go.
func TestDeleteCompleteAndUnspendSkipsWhatIsNotThere(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()

	parent := newExtendedTx(t, 1, 940_000)

	_, err := createTx(ctx, store, parent, 100)
	require.NoError(t, err)

	child := newSpendingTx(t, parent, 0)

	_, spends, err := store.SpendAndCreate(ctx, child, 101)
	require.NoError(t, err)

	gone := *spends[0]
	gone.TxID = &chainhash.Hash{1}

	require.NoError(t, store.DeleteCompleteAndUnspend(ctx, child.TxIDChainHash(), []*utxo.Spend{nil, &gone, spends[0]}, true))
	require.Equal(t, make([]byte, slotSpendSize), slotSpend(t, store, parent, 0))
	require.Zero(t, tableCount(t, store.pool, "packed_txs", child.TxIDChainHash()[:]))
}
