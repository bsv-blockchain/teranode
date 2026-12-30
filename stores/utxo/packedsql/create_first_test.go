package packedsql

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/stretchr/testify/require"
)

// TestCreateFirstContractWithoutTentativeState pins the no-tentative-state contract: the store
// declines create-first, every record is final, and no rollback call marks or removes one.
func TestCreateFirstContractWithoutTentativeState(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)

	require.False(t, store.SupportsCreateFirst())

	tx := newExtendedTx(t, 2, 5_000)
	hash := tx.TxIDChainHash()

	_, _, err := store.SpendAndCreate(ctx, tx, 100, utxo.WithCreateOnly())
	require.NoError(t, err)

	require.NoError(t, store.FinalizeTransaction(ctx, tx, nil, nil))

	stale, err := store.QueryStaleCreatingTxs(ctx, 1_000, 0)
	require.NoError(t, err)
	require.Empty(t, stale)

	creating, err := store.QueryCreatingTxsInRange(ctx, 0, 1_000)
	require.NoError(t, err)
	require.Empty(t, creating)

	began, err := store.BeginCreateFirstRollback(ctx, hash, nil)
	require.NoError(t, err)
	require.False(t, began)

	took, err := store.TakeRollbackHold(ctx, hash, nil)
	require.NoError(t, err)
	require.False(t, took, "no record is rolling back, so no hold can be taken")
	require.NoError(t, store.ReleaseRollbackHold(ctx, hash, nil))

	lease, leased, err := store.TakeSpendLease(ctx, hash, nil)
	require.NoError(t, err)
	require.False(t, leased, "no record is creating, so no spend needs a lease")
	require.Nil(t, lease)
	require.NoError(t, store.ReleaseSpendLease(ctx, hash, nil, []byte{1}))

	live, err := store.SpendLeasesLive(ctx, hash, nil)
	require.NoError(t, err)
	require.False(t, live, "the store never holds a lease")

	cleared, err := store.ClearCreateFirstHold(ctx, hash, true)
	require.NoError(t, err)
	require.False(t, cleared, "the store never leaves a hold")
	require.NoError(t, store.GetMeta(ctx, hash, &meta.Data{}), "a final record must survive")

	require.NoError(t, store.EndCreateFirstRollback(ctx, hash, nil))
	require.ErrorIs(t, store.GetMeta(ctx, hash, &meta.Data{}), errors.ErrTxNotFound)
}
