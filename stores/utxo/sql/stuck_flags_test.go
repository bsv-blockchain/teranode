package sql

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
	"github.com/stretchr/testify/require"
)

// TestStuckLockedFlag runs the shared stuck-lock tests on SQLite and Postgres, whose clears take the
// row's lock differently: a move-back's lock written while the clear holds the row must survive it.
// Each case's context ends after two minutes, so a lock wait that hangs fails by name.
func TestStuckLockedFlag(t *testing.T) {
	parallelPostgres(t)

	for _, backend := range heightBackends() {
		t.Run(backend.name, func(t *testing.T) {
			store, buildCtx := backend.build(t)

			ctx, cancel := context.WithTimeout(buildCtx, 2*time.Minute)
			defer cancel()

			tests.StuckLockedFlag(t, ctx, store)
			tests.StuckLockedFlagByLaneRow(t, ctx, store)
			clearIsTheStoresUnlock(t, ctx, store)
		})
	}
}

// onChain puts every block on the main chain.
type onChain struct{}

func (onChain) CheckBlockIsInCurrentChain(context.Context, []uint32) (bool, error) { return true, nil }

// clearIsTheStoresUnlock pins that the clear does what SetLocked(false) does on this store: the
// conflict owner goes, and a mined, fully spent transaction gets back the delete-at height its lock
// took away, so the pruner can delete it again.
func clearIsTheStoresUnlock(t *testing.T, ctx context.Context, store *Store) {
	t.Helper()

	parent := newTwoOutputParent(t, 0x5c)
	hash := *parent.TxIDChainHash()

	_, err := store.Create(ctx, parent, 1000)
	require.NoError(t, err)

	_, err = store.SetMinedMulti(ctx, []*chainhash.Hash{&hash}, utxo.MinedBlockInfo{BlockID: 3, BlockHeight: 1000, OnLongestChain: true})
	require.NoError(t, err)

	_, err = store.Spend(ctx, newSpenderOf(t, parent, 0x5c, 0, 1), 1001)
	require.NoError(t, err)

	row := func() (deleteAt sql.NullInt64, owner []byte) {
		t.Helper()
		require.NoError(t, store.db.QueryRowContext(ctx, "SELECT delete_at_height, conflict_owner FROM transactions WHERE hash = $1", hash[:]).Scan(&deleteAt, &owner))

		return deleteAt, owner
	}

	deleteAt, _ := row()
	require.True(t, deleteAt.Valid, "pre-condition: a mined, fully spent transaction has a delete-at height")

	require.NoError(t, store.SetLocked(ctx, []chainhash.Hash{hash}, true))

	_, err = store.db.ExecContext(ctx, "UPDATE transactions SET conflict_owner = $1 WHERE hash = $2", []byte{0x01}, hash[:])
	require.NoError(t, err)

	locked, _ := row()
	require.False(t, locked.Valid, "pre-condition: the lock takes the delete-at height away")

	res, err := utxo.CheckAndClearStuckFlags(ctx, store, utxo.BlockIDJudge{Chain: onChain{}}, hash, utxo.StuckFlagOptions{Caller: "test"})
	require.NoError(t, err)
	require.Len(t, res.Cleared, 1)

	cleared, owner := row()
	require.Equal(t, deleteAt, cleared)
	require.Nil(t, owner)
}
