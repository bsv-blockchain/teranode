package packedsql

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/stretchr/testify/require"
)

// TestPruneReapsConflicting pins that the defensive pruner deletes an expired conflicting record
// together with the spends its parents record for it, and keeps both while a promotion may need them.
func TestPruneReapsConflicting(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()

	store.settings.Pruner.UTXODefensiveEnabled = true

	ResetPrunerServiceForTests()
	t.Cleanup(ResetPrunerServiceForTests)

	svc, err := store.GetPrunerService()
	require.NoError(t, err)

	const insertIntent = `INSERT INTO conflict_intents (intent_id, kind, block_height, block_hash, tx_hashes, started_at)
		VALUES ('\x01', 'forward', 1, '\x02', '\x', 1)`

	overflow := store.pageSize

	cases := []struct {
		name     string
		vout     uint32
		before   func(t *testing.T, child *bt.Tx)
		inFlight string
		reaped   bool
	}{
		{name: "expired", reaped: true},
		{name: "expired, spends an overflow page", vout: overflow, reaped: true},
		{name: "intent pending", before: func(t *testing.T, _ *bt.Tx) {
			_, err := store.pool.Exec(ctx, insertIntent)
			require.NoError(t, err)
		}},
		{name: "intent begins during the reap", inFlight: insertIntent},
		{name: "promoted during the reap", inFlight: `UPDATE packed_txs SET flags = flags & ~4, delete_at_height = NULL WHERE (flags & 4) <> 0`},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(func() {
				_, err := store.pool.Exec(ctx, `DELETE FROM conflict_intents`)
				require.NoError(t, err)
			})

			parent := newExtendedTx(t, int(overflow)+1, 860_000+uint64(i)*1000) //nolint:gosec

			_, err := createTx(ctx, store, parent, 100)
			require.NoError(t, err)

			child := newSpendingTx(t, parent, tc.vout)

			_, _, err = store.SpendAndCreate(ctx, child, 101)
			require.NoError(t, err)

			_, _, err = store.SetConflicting(ctx, []chainhash.Hash{*child.TxIDChainHash()}, true)
			require.NoError(t, err)

			if tc.before != nil {
				tc.before(t, child)
			}

			done := make(chan error, 1)

			prune := func() {
				_, pruneErr := svc.Prune(ctx, 1_000_000, "testblock")
				done <- pruneErr
			}

			if tc.inFlight == "" {
				prune()
			} else {
				holder, err := store.pool.Begin(ctx)
				require.NoError(t, err)

				defer func() { _ = holder.Rollback(ctx) }()

				_, err = holder.Exec(ctx, tc.inFlight)
				require.NoError(t, err)

				go prune()

				waitForLockWait(t, store, "")
				require.NoError(t, holder.Commit(ctx))
			}

			require.NoError(t, awaitErr(t, done))

			utxoHash, err := util.UTXOHashFromOutput(parent.TxIDChainHash(), parent.Outputs[tc.vout], tc.vout)
			require.NoError(t, err)

			resp, err := store.GetSpend(ctx, &utxo.Spend{TxID: parent.TxIDChainHash(), Vout: tc.vout, UTXOHash: utxoHash})
			require.NoError(t, err)

			children, err := store.GetConflictingChildren(ctx, *parent.TxIDChainHash())
			require.NoError(t, err)

			_, err = store.Get(ctx, child.TxIDChainHash())

			if tc.reaped {
				require.ErrorIs(t, err, errors.ErrTxNotFound)
				require.Equal(t, int(utxo.Status_OK), resp.Status, "the parent output must be free again")
				require.Empty(t, children)

				return
			}

			require.NoError(t, err)
			require.Equal(t, int(utxo.Status_SPENT), resp.Status)
			require.Contains(t, children, *child.TxIDChainHash())
		})
	}
}
