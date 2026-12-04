package utxoset

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/stretchr/testify/require"
)

// stuckChain is the main chain the stuck-flag tests set: on or off for every block.
type stuckChain struct {
	mu sync.Mutex
	on bool
}

func (c *stuckChain) set(on bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.on = on
}

func (c *stuckChain) CheckBlockIsInCurrentChain(context.Context, []uint32) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.on, nil
}

// raceJudge judges with inner, then once runs after between the judgement and the clear, waiting up
// to two seconds for it: a writer the clear's row locks hold back finishes after the clear.
type raceJudge struct {
	inner utxo.StuckFlagJudge
	after func()
	once  sync.Once
}

func (j *raceJudge) MinedOnMainChain(ctx context.Context, state *utxo.StuckFlagState) (bool, string, error) {
	mined, reason, err := j.inner.MinedOnMainChain(ctx, state)

	j.once.Do(func() {
		finished := make(chan struct{})

		go func() {
			j.after()
			close(finished)
		}()

		select {
		case <-finished:
		case <-time.After(2 * time.Second):
		}
	})

	return mined, reason, err
}

func (j *raceJudge) Basis() string { return j.inner.Basis() }

// Stamping deletes a mined transaction's identity row, and the pruner later drops its tx_mined
// partition, so a lock may reach only its UTXO rows. A stuck lock there is cleared, and a coinbase
// move-back's lock written while the clear holds those rows waits for it and survives.
func TestStuckLockClearOnAStampedTransaction(t *testing.T) {
	parallelOnOwnDatabase(t)

	cases := []struct {
		name    string
		age     func(t *testing.T, s *Store, ctx context.Context)
		minedIn int
	}{
		{name: "identity row stamped away", age: func(t *testing.T, s *Store, ctx context.Context) {
			stampThrough(t, s, ctx, 0, map[uint32]uint32{100: 7})
		}, minedIn: 1},
		{name: "tx_mined partition dropped too", age: func(t *testing.T, s *Store, ctx context.Context) {
			require.Positive(t, retireWindows(t, s, ctx, 0, map[uint32]uint32{100: 7}))
		}, minedIn: 0},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, ctx := newUncheckpointedStore(t)
			stampedLockRace(t, s, ctx, tc.age, tc.minedIn)
		})
	}
}

func stampedLockRace(t *testing.T, s *Store, ctx context.Context, age func(t *testing.T, s *Store, ctx context.Context), minedIn int) {
	tx := mkTx(t, 2, 5_000)
	hash := *tx.TxIDChainHash()

	_, err := s.Create(ctx, tx, 99)
	require.NoError(t, err)

	_, err = s.SetMinedMulti(ctx, hashes(tx), utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 100, OnLongestChain: true})
	require.NoError(t, err)

	age(t, s, ctx)
	require.Equal(t, 0, countWhere(t, s, ctx, `SELECT count(*) FROM tx_ident WHERE txid = $1`, hash[:]), "pre-condition: stamped")
	require.Equal(t, minedIn, countWhere(t, s, ctx, `SELECT count(*) FROM tx_mined WHERE txid = $1`, hash[:]), "pre-condition: tx_mined rows")

	locked := func() bool {
		t.Helper()

		data, getErr := s.Get(ctx, &hash)
		require.NoError(t, getErr)

		return data.Locked
	}

	chain := &stuckChain{on: true}
	opts := utxo.StuckFlagOptions{Caller: "test"}

	require.NoError(t, s.SetLocked(ctx, []chainhash.Hash{hash}, true))
	require.True(t, locked())

	res, err := utxo.CheckAndClearStuckFlags(ctx, s, utxo.BlockIDJudge{Chain: chain}, hash, opts)
	require.NoError(t, err)
	require.Len(t, res.Cleared, 1)
	require.False(t, locked())

	require.NoError(t, s.SetLocked(ctx, []chainhash.Hash{hash}, true))

	lockErr := make(chan error, 1)
	judge := &raceJudge{inner: utxo.BlockIDJudge{Chain: chain}, after: func() {
		chain.set(false)

		lockErr <- s.SetLocked(ctx, []chainhash.Hash{hash}, true)
	}}

	_, err = utxo.CheckAndClearStuckFlags(ctx, s, judge, hash, opts)
	require.NoError(t, err)
	require.NoError(t, <-lockErr)
	require.True(t, locked(), "the move-back's lock must not be undone")
}

// An unlock that commits while the clear waits for the rows is seen: the clear reads the lock from the
// rows it locked, not from its earlier read, so it reports nothing stuck rather than a clear.
func TestStuckLockClearSeesAnUnlockItWaitedFor(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx, tx, hash := newCreatedStuckTx(t)

	_, err := s.SetMinedMulti(ctx, hashes(tx), utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 100, OnLongestChain: true})
	require.NoError(t, err)
	require.NoError(t, s.SetLocked(ctx, []chainhash.Hash{hash}, true))

	unlock, err := s.pool.Begin(ctx)
	require.NoError(t, err)

	defer func() { _ = unlock.Rollback(ctx) }()

	require.NoError(t, s.setLockedIn(ctx, unlock, []chainhash.Hash{hash}, false))

	type outcome struct {
		res *utxo.StuckFlagResult
		err error
	}

	done := make(chan outcome, 1)

	go func() {
		res, clearErr := utxo.CheckAndClearStuckFlags(ctx, s, utxo.BlockIDJudge{Chain: &stuckChain{on: true}}, hash, utxo.StuckFlagOptions{Caller: "test"})
		done <- outcome{res, clearErr}
	}()

	require.Eventually(t, func() bool {
		return countWhere(t, s, ctx, `SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock' AND query LIKE '%FOR NO KEY UPDATE%'`) > 0
	}, 10*time.Second, 20*time.Millisecond, "the clear waits for the unlock's rows")

	require.NoError(t, unlock.Commit(ctx))

	got := <-done
	require.NoError(t, got.err)
	require.Empty(t, got.res.Cleared)
	require.Empty(t, got.res.Refusal)
}

// A transaction with no lock is answered from the read before the row locks, so its clear does not
// wait for a writer holding them.
func TestStuckLockClearOfACleanTransactionTakesNoRowLock(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx, _, hash := newCreatedStuckTx(t)

	holder, err := s.pool.Begin(ctx)
	require.NoError(t, err)

	defer func() { _ = holder.Rollback(ctx) }()

	_, err = holder.Exec(ctx, "SELECT 1 FROM tx_ident WHERE txid = $1 FOR UPDATE", hash[:])
	require.NoError(t, err)

	clearCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	res, err := utxo.CheckAndClearStuckFlags(clearCtx, s, minedJudge{}, hash, utxo.StuckFlagOptions{Caller: "test"})
	require.NoError(t, err, "a clear of a transaction with no lock must not wait for its rows")
	require.Empty(t, res.Cleared)
	require.Empty(t, res.Refusal)
}

// minedJudge says every transaction is mined on the main chain.
type minedJudge struct{}

func (minedJudge) MinedOnMainChain(context.Context, *utxo.StuckFlagState) (bool, string, error) {
	return true, utxo.StuckFlagBasisBlockIDs, nil
}

func (minedJudge) Basis() string { return utxo.StuckFlagBasisBlockIDs }

// A transaction deleted and created again, unmined and locked, between the clear's read and its row
// locks is judged again from its new record, so the old record's block list cannot clear its lock.
func TestStuckLockClearRejudgesARecreatedTransaction(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx, tx, hash := newCreatedStuckTx(t)

	_, err := s.SetMinedMulti(ctx, hashes(tx), utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 100, OnLongestChain: true})
	require.NoError(t, err)
	require.NoError(t, s.SetLocked(ctx, []chainhash.Hash{hash}, true))

	var once sync.Once

	s.stuckFlagReadHook = func() {
		once.Do(func() {
			require.NoError(t, s.Delete(ctx, &hash))

			_, createErr := s.Create(ctx, tx, 99, utxo.WithLocked(true))
			require.NoError(t, createErr)
		})
	}

	res, err := utxo.CheckAndClearStuckFlags(ctx, s, utxo.BlockIDJudge{Chain: &stuckChain{on: true}}, hash, utxo.StuckFlagOptions{Caller: "test"})
	require.NoError(t, err)
	require.Equal(t, utxo.StuckFlagNotMined, res.Refusal)

	data, err := s.Get(ctx, &hash)
	require.NoError(t, err)
	require.True(t, data.Locked, "the new record keeps its lock")
}

// A transaction with an identity row and no UTXO or containment rows: a lock written while the clear
// holds the identity row waits for it and survives.
func TestStuckLockClearOnAnIdentityRowAlone(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx, _, hash := newCreatedStuckTx(t)

	_, err := s.pool.Exec(ctx, `DELETE FROM utxo WHERE txid = $1`, hash[:])
	require.NoError(t, err)
	require.NoError(t, s.SetLocked(ctx, []chainhash.Hash{hash}, true))

	lockErr := make(chan error, 1)
	judge := &raceJudge{inner: minedJudge{}, after: func() {
		lockErr <- s.SetLocked(ctx, []chainhash.Hash{hash}, true)
	}}

	_, err = utxo.CheckAndClearStuckFlags(ctx, s, judge, hash, utxo.StuckFlagOptions{Caller: "test"})
	require.NoError(t, err)
	require.NoError(t, <-lockErr)

	data, err := s.Get(ctx, &hash)
	require.NoError(t, err)
	require.True(t, data.Locked, "the lock written during the clear must not be undone")
}

// newCreatedStuckTx returns a store with no checkpoint and a created single-output transaction.
func newCreatedStuckTx(t *testing.T) (*Store, context.Context, *bt.Tx, chainhash.Hash) {
	t.Helper()

	s, ctx := newUncheckpointedStore(t)

	tx := mkTx(t, 1, 5_000)

	_, err := s.Create(ctx, tx, 99)
	require.NoError(t, err)

	return s, ctx, tx, *tx.TxIDChainHash()
}

// A lock left on one of the transaction's rows counts, whichever row holds it, and the clear removes it.
func TestStuckLockClearOnALockInOneRow(t *testing.T) {
	parallelOnOwnDatabase(t)

	for _, table := range []string{"tx_ident", "utxo"} {
		t.Run(table, func(t *testing.T) {
			s, ctx, _, hash := newCreatedStuckTx(t)

			_, err := s.pool.Exec(ctx, "UPDATE "+table+" SET flags = flags | $1 WHERE txid = $2", FlagLocked, hash[:])
			require.NoError(t, err)

			res, err := utxo.CheckAndClearStuckFlags(ctx, s, minedJudge{}, hash, utxo.StuckFlagOptions{Caller: "test", CheckOnly: true})
			require.NoError(t, err)
			require.Equal(t, utxo.StuckFlagCheckOnly, res.Refusal, "--check-only sees the lock the clear would remove")

			res, err = utxo.CheckAndClearStuckFlags(ctx, s, minedJudge{}, hash, utxo.StuckFlagOptions{Caller: "test"})
			require.NoError(t, err)
			require.Len(t, res.Cleared, 1)

			var anyLocked bool

			require.NoError(t, s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM tx_ident WHERE txid = $1 AND flags & $2 <> 0)
				OR EXISTS (SELECT 1 FROM utxo WHERE txid = $1 AND flags & $2 <> 0)`, hash[:], FlagLocked).Scan(&anyLocked))
			require.False(t, anyLocked)
		})
	}
}

// The judge can move the store's height, and so the lookup floor. The unlock stays at the floor the
// rows were locked at: a containment row below it, locked during the judgement by a direct write
// standing in for a lock the clear cannot see, keeps its lock.
func TestStuckLockClearKeepsItsLookupFloor(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx, tx, hash := newCreatedStuckTx(t)

	_, err := s.SetMinedMulti(ctx, hashes(tx), utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 100, OnLongestChain: true})
	require.NoError(t, err)

	// One partition above the reach, so the floor is the second partition and the row at 100 is below it.
	require.NoError(t, s.SetBlockHeight(s.lookupReach()+TxMinedPartitionBlocks))
	require.Equal(t, int32(TxMinedPartitionBlocks), s.lookupFloor())
	require.NoError(t, s.SetLocked(ctx, []chainhash.Hash{hash}, true))

	minedLocked := func() int {
		return countWhere(t, s, ctx, `SELECT count(*) FROM tx_mined WHERE txid = $1 AND (flags & $2::smallint) <> 0`, hash[:], FlagLocked)
	}

	judge := &raceJudge{inner: minedJudge{}, after: func() {
		require.NoError(t, s.SetBlockHeight(1))

		_, execErr := s.pool.Exec(ctx, `UPDATE tx_mined SET flags = flags | $2::smallint WHERE txid = $1`, hash[:], FlagLocked)
		require.NoError(t, execErr)
	}}

	res, err := utxo.CheckAndClearStuckFlags(ctx, s, judge, hash, utxo.StuckFlagOptions{Caller: "test"})
	require.NoError(t, err)
	require.Len(t, res.Cleared, 1)
	require.Equal(t, 1, minedLocked(), "the row below the clear's floor keeps its lock")
}

// A clear holds one connection at a time, so it finishes on a pool of one.
func TestStuckLockClearOnAOneConnectionPool(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, _ := newSmallPoolStore(t, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	tx := mkTx(t, 1, 5_000)
	hash := *tx.TxIDChainHash()

	_, err := s.Create(ctx, tx, 99)
	require.NoError(t, err)

	_, err = s.SetMinedMulti(ctx, hashes(tx), utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 100, OnLongestChain: true})
	require.NoError(t, err)
	require.NoError(t, s.SetLocked(ctx, []chainhash.Hash{hash}, true))

	res, err := utxo.CheckAndClearStuckFlags(ctx, s, utxo.BlockIDJudge{Chain: &stuckChain{on: true}}, hash, utxo.StuckFlagOptions{Caller: "test"})
	require.NoError(t, err)
	require.Len(t, res.Cleared, 1)
}
