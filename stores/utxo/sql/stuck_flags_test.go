package sql

import (
	"context"
	"database/sql"
	"net/url"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// TestStuckLockedFlag runs the shared stuck-lock tests on SQLite and Postgres, whose clears take the
// row's lock differently: a move-back's lock written while the clear holds the row must survive it.
// Each case's context ends after two minutes, so a lock wait that hangs fails by name.
func TestStuckLockedFlag(t *testing.T) {
	parallelPostgres(t)

	backends := append(heightBackends(), heightBackend{"sqlite_file", newFileSQLiteStore})

	for _, backend := range backends {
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

// newFileSQLiteStore is the store on a SQLite file rather than the in-memory shared cache, whose
// table locks make writers wait in ways a file does not.
func newFileSQLiteStore(t *testing.T) (*Store, context.Context) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.DBTimeout = 30 * time.Second
	tSettings.BatcherDrainMode = true

	u, err := url.Parse("sqlite:///stuck_flags")
	require.NoError(t, err)

	store, err := New(ctx, ulogger.TestLogger{}, tSettings, u)
	require.NoError(t, err)

	return store, ctx
}

// onChain puts every block on the main chain.
type onChain struct{}

func (onChain) CheckBlockIsInCurrentChain(context.Context, []uint32) (bool, error) { return true, nil }

// clearIsTheStoresUnlock pins two things the SQL store adds. A lock a conflict resolution owns is
// refused, since the resolution may still be working under it. Any other lock is cleared as
// SetLocked(false) clears it: a mined, fully spent transaction gets back the delete-at height its
// lock took away, so the pruner can delete it again.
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

	locked, _ := row()
	require.False(t, locked.Valid, "pre-condition: the lock takes the delete-at height away")

	_, err = store.db.ExecContext(ctx, "UPDATE transactions SET conflict_owner = $1 WHERE hash = $2", []byte{0x01}, hash[:])
	require.NoError(t, err)

	check := func() *utxo.StuckFlagResult {
		t.Helper()

		res, checkErr := utxo.CheckAndClearStuckFlags(ctx, store, utxo.BlockIDJudge{Chain: onChain{}}, hash, utxo.StuckFlagOptions{Caller: "test"})
		require.NoError(t, checkErr)

		return res
	}

	res := check()
	require.Equal(t, utxo.StuckFlagConflictLockHeld, res.Refusal)

	_, owner := row()
	require.Equal(t, []byte{0x01}, owner, "the resolution keeps its lock")

	_, err = store.db.ExecContext(ctx, "UPDATE transactions SET conflict_owner = NULL WHERE hash = $1", hash[:])
	require.NoError(t, err)

	res = check()
	require.Len(t, res.Cleared, 1)

	cleared, _ := row()
	require.Equal(t, deleteAt, cleared)
}
