package sql

import (
	"context"
	"database/sql"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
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
			clearJudgesUnderTheRowLock(t, ctx, store)
			cleanClearTakesNoRowLock(t, ctx, store)
			sqliteClearLetsGoOfTheWriteLock(t, ctx, store)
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

// rowsWithoutNone is a lane index on which every position but lane.None is mined.
type rowsWithoutNone struct{}

func (rowsWithoutNone) MinedOnMainChain(_ context.Context, pos uint64) (bool, string) {
	return pos != lane.None, utxo.StuckFlagNoPosition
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

	// A row with no lane position is judged as having none, not as position 0.
	require.NoError(t, store.SetLocked(ctx, []chainhash.Hash{hash}, true))

	res, err = utxo.CheckAndClearStuckFlags(ctx, store, utxo.RowJudge{Rows: rowsWithoutNone{}}, hash, utxo.StuckFlagOptions{Caller: "test"})
	require.NoError(t, err)
	require.Equal(t, utxo.StuckFlagNoPosition, res.Refusal)

	res, err = utxo.CheckAndClearStuckFlags(ctx, store, utxo.BlockIDJudge{Chain: onChain{}}, chainhash.Hash{0x5e}, utxo.StuckFlagOptions{Caller: "test"})
	require.NoError(t, err)
	require.Equal(t, utxo.StuckFlagNotFound, res.Refusal)
}

// cleanClearTakesNoRowLock: a transaction with no flag is answered without the locked read, and on
// Postgres its clear does not wait for a writer holding the row. SQLite's shared cache can block the
// unlocked read itself, so the wait is checked on Postgres only.
func cleanClearTakesNoRowLock(t *testing.T, ctx context.Context, store *Store) {
	t.Helper()

	parent := newTwoOutputParent(t, 0x5e)
	hash := *parent.TxIDChainHash()

	_, err := store.Create(ctx, parent, 1000)
	require.NoError(t, err)

	store.stuckFlagReadHook = func() { t.Error("a clear of a row with no flag reached the locked read") }
	_, err = utxo.CheckAndClearStuckFlags(ctx, store, utxo.BlockIDJudge{Chain: onChain{}}, hash, utxo.StuckFlagOptions{Caller: "test"})
	store.stuckFlagReadHook = nil
	require.NoError(t, err)

	if store.engine != "postgres" {
		return
	}

	holder, err := store.db.BeginTx(ctx, nil)
	require.NoError(t, err)

	defer func() { _ = holder.Rollback() }()

	var id int
	require.NoError(t, holder.QueryRowContext(ctx, "SELECT id FROM transactions WHERE hash = $1 FOR UPDATE", hash[:]).Scan(&id))

	clearCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	res, err := utxo.CheckAndClearStuckFlags(clearCtx, store, utxo.BlockIDJudge{Chain: onChain{}}, hash, utxo.StuckFlagOptions{Caller: "test"})
	require.NoError(t, err, "a clear of a row with no flag must not wait for its lock")
	require.Empty(t, res.Cleared)
	require.Empty(t, res.Refusal)
}

// hangingJudge answers only when its context ends. It closes started, when set, as it begins.
type hangingJudge struct{ started chan struct{} }

func (j hangingJudge) MinedOnMainChain(ctx context.Context, _ *utxo.StuckFlagState) (bool, string, error) {
	if j.started != nil {
		close(j.started)
	}

	<-ctx.Done()

	return false, "", ctx.Err()
}

func (hangingJudge) Basis() string { return utxo.StuckFlagBasisBlockIDs }

// sqliteClearLetsGoOfTheWriteLock: on SQLite a clear whose judgement hangs gives up the database's
// write lock within sqliteStuckFlagHold, so a node write waiting on it does not reach its busy timeout.
func sqliteClearLetsGoOfTheWriteLock(t *testing.T, ctx context.Context, store *Store) {
	t.Helper()

	if store.engine == "postgres" {
		return
	}

	require.LessOrEqual(t, sqliteStuckFlagHold, 4*time.Second, "the hold leaves at least 1 s of util/sql.go's 5 s busy timeout for the rollback")

	defer func(hold time.Duration) { sqliteStuckFlagHold = hold }(sqliteStuckFlagHold)
	sqliteStuckFlagHold = 200 * time.Millisecond

	parent := newTwoOutputParent(t, 0x5f)
	hash := *parent.TxIDChainHash()
	other := newTwoOutputParent(t, 0x60)
	otherHash := *other.TxIDChainHash()

	for _, tx := range []*bt.Tx{parent, other} {
		_, err := store.Create(ctx, tx, 1000)
		require.NoError(t, err)
	}

	require.NoError(t, store.SetLocked(ctx, []chainhash.Hash{hash}, true))

	// A node write that starts while the clear holds the lock, during its judgement, waits for it, on a
	// SQLite file, whose connections wait up to the busy timeout.
	judging := make(chan struct{})
	written := make(chan error, 1)

	var waited time.Duration

	if store.engine == "sqlite" {
		go func() {
			<-judging

			begin := time.Now()
			err := store.SetLocked(ctx, []chainhash.Hash{otherHash}, true)
			waited = time.Since(begin)
			written <- err
		}()
	}

	clearCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	start := time.Now()
	_, err := utxo.CheckAndClearStuckFlags(clearCtx, store, hangingJudge{started: judging}, hash, utxo.StuckFlagOptions{Caller: "test"})
	require.Error(t, err)
	require.Less(t, time.Since(start), 600*time.Millisecond, "the clear held the write lock past sqliteStuckFlagHold")

	if store.engine == "sqlite" {
		require.NoError(t, <-written, "the node write waited for the clear and went through")
		require.Greater(t, waited, 100*time.Millisecond, "the node write started while the clear held the lock")
	}

	// A longer hold is waited out in full, so the deadline is the configured one, not a fixed one.
	sqliteStuckFlagHold = 600 * time.Millisecond
	start = time.Now()
	_, err = utxo.CheckAndClearStuckFlags(clearCtx, store, hangingJudge{}, hash, utxo.StuckFlagOptions{Caller: "test"})
	require.Error(t, err)
	elapsed := time.Since(start)
	require.GreaterOrEqual(t, elapsed, 600*time.Millisecond, "the clear kept to sqliteStuckFlagHold")
	require.Less(t, elapsed, time.Second, "the clear let go at sqliteStuckFlagHold")

	require.NoError(t, store.SetLocked(ctx, []chainhash.Hash{hash}, false), "the write lock is free again")
}

// clearJudgesUnderTheRowLock: a conflict resolution that unlocks the row and takes it again while the
// clear reads it waits for the clear, so its lock lands after the clear and stays. Postgres only: on
// SQLite the clear holds the whole database's write lock (sqliteClearLetsGoOfTheWriteLock covers it).
func clearJudgesUnderTheRowLock(t *testing.T, ctx context.Context, store *Store) {
	t.Helper()

	if store.engine != "postgres" {
		return
	}

	parent := newTwoOutputParent(t, 0x5d)
	hash := *parent.TxIDChainHash()
	owner := chainhash.Hash{0x77}

	_, err := store.Create(ctx, parent, 1000)
	require.NoError(t, err)

	_, err = store.SetMinedMulti(ctx, []*chainhash.Hash{&hash}, utxo.MinedBlockInfo{BlockID: 3, BlockHeight: 1000, OnLongestChain: true})
	require.NoError(t, err)
	require.NoError(t, store.SetLocked(ctx, []chainhash.Hash{hash}, true))

	resolved := make(chan error, 1)
	finished := make(chan struct{})

	var once sync.Once

	store.stuckFlagReadHook = func() {
		once.Do(func() {
			go func() {
				defer close(finished)

				if unlockErr := store.SetLocked(ctx, []chainhash.Hash{hash}, false); unlockErr != nil {
					resolved <- unlockErr

					return
				}

				resolved <- store.SetConflictLocks(ctx, owner, []chainhash.Hash{hash}, true)
			}()

			select {
			case <-finished:
			case <-time.After(500 * time.Millisecond):
			}
		})
	}

	defer func() { store.stuckFlagReadHook = nil }()

	res, err := utxo.CheckAndClearStuckFlags(ctx, store, utxo.BlockIDJudge{Chain: onChain{}}, hash, utxo.StuckFlagOptions{Caller: "test"})
	require.NoError(t, err)
	require.Len(t, res.Cleared, 1)
	require.NoError(t, <-resolved)

	var (
		locked  bool
		ownedBy []byte
	)

	require.NoError(t, store.db.QueryRowContext(ctx, "SELECT locked, conflict_owner FROM transactions WHERE hash = $1", hash[:]).Scan(&locked, &ownedBy))
	require.True(t, locked, "the resolution's lock stays")
	require.Equal(t, owner[:], ownedBy)
}
