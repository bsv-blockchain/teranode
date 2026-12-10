package utxoset

import (
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/stretchr/testify/require"
)

// TestSetLockedConcurrentBatchesDoNotDeadlock pins the rule that lets the lock batcher run
// batches in parallel. Many callers set and clear the lock on overlapping sets of transactions
// at once, through the batcher (one hash) and the direct path (many hashes, in random order).
// Two batches naming the same transactions in different orders deadlock, and PostgreSQL stops
// one; without the retry in setLockedDirect that call fails. Every call must succeed, and at the
// end every transaction reads back unlocked.
func TestSetLockedConcurrentBatchesDoNotDeadlock(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStoreWith(t, func(ts *settings.Settings) {
		ts.UtxoStore.LockedBatcherSize = 16
		ts.UtxoStore.LockedBatcherDurationMillis = 1
		ts.UtxoStore.BatcherMaxConcurrent = 8
		ts.BatcherBackground = true
	})
	require.NotNil(t, s.lockBatcher)

	const n = 40

	txs := make([]chainhash.Hash, n)

	for i := range txs {
		tx := mkTx(t, 3, uint64(10_000+i))
		_, err := s.Create(ctx, tx, 100)
		require.NoError(t, err)

		txs[i] = *tx.TxIDChainHash()
	}

	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
	)

	for w := 0; w < 32; w++ {
		w := w

		wg.Add(1)

		go func() {
			defer wg.Done()

			rng := rand.New(rand.NewSource(int64(w))) //nolint:gosec // test ordering only

			for round := 0; round < 25; round++ {
				var err error

				if w%2 == 0 {
					err = s.SetLocked(ctx, []chainhash.Hash{txs[rng.Intn(n)]}, round%2 == 0)
				} else {
					picks := rng.Perm(n)[:8]
					hs := make([]chainhash.Hash, 0, len(picks))

					for _, p := range picks {
						hs = append(hs, txs[p])
					}

					err = s.SetLocked(ctx, hs, round%2 == 0)
				}

				if err != nil {
					mu.Lock()
					errs = append(errs, err)
					mu.Unlock()
				}
			}
		}()
	}

	wg.Wait()
	require.Empty(t, errs, "a concurrent SetLocked failed, which is how a deadlock shows")

	require.NoError(t, s.SetLocked(ctx, txs, false))

	for i := range txs {
		got, err := s.Get(ctx, &txs[i], fields.Locked)
		require.NoError(t, err)
		require.False(t, got.Locked)
	}
}

// TestSetLockedConcurrentWithMiningDoesNotDeadlock: a block that contains a transaction can arrive
// while that transaction's two-phase-commit release is in flight, and the mine releases the lock
// too (releaseLocksOnMine). The two touch the same identity and containment rows, and so do two
// mines of competing blocks. Many releases and many mines of overlapping sets run at once here.
// They can deadlock, and every call must still succeed through the retry. The retry itself is
// pinned by TestWithDeadlockRetry, because a run here is not certain to deadlock.
func TestSetLockedConcurrentWithMiningDoesNotDeadlock(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStoreWith(t, func(ts *settings.Settings) {
		withCheckpoints(ts, nil)
		ts.UtxoStore.LockedBatcherSize = 16
		ts.UtxoStore.LockedBatcherDurationMillis = 1
		ts.UtxoStore.BatcherMaxConcurrent = 8
		ts.BatcherBackground = true
	})

	const n = 60

	txs := make([]chainhash.Hash, n)

	for i := range txs {
		tx := mkTx(t, 2, uint64(20_000+i))
		_, err := s.Create(ctx, tx, 1_000, utxo.WithLocked(true))
		require.NoError(t, err)

		txs[i] = *tx.TxIDChainHash()
	}

	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
	)

	record := func(err error) {
		if err != nil {
			mu.Lock()
			errs = append(errs, err)
			mu.Unlock()
		}
	}

	for w := 0; w < 24; w++ {
		w := w

		wg.Add(1)

		go func() {
			defer wg.Done()

			rng := rand.New(rand.NewSource(int64(w))) //nolint:gosec // test ordering only

			for round := 0; round < 15; round++ {
				picks := rng.Perm(n)[:10]

				if w%3 == 0 {
					hs := make([]*chainhash.Hash, 0, len(picks))
					for _, p := range picks {
						hs = append(hs, &txs[p])
					}

					_, err := s.SetMinedMulti(ctx, hs, utxo.MinedBlockInfo{
						BlockID: uint32(100 + w*20 + round), BlockHeight: 1_001, OnLongestChain: true}) //nolint:gosec // small
					record(err)

					continue
				}

				if w%2 == 0 {
					record(s.SetLocked(ctx, []chainhash.Hash{txs[picks[0]]}, round%2 == 0))

					continue
				}

				hs := make([]chainhash.Hash, 0, len(picks))
				for _, p := range picks {
					hs = append(hs, txs[p])
				}

				record(s.SetLocked(ctx, hs, round%2 == 0))
			}
		}()
	}

	wg.Wait()
	require.Empty(t, errs, "a concurrent release or mine failed, which is how a deadlock shows")

}

// TestSetLockedConcurrentWithUnspendLeavesEveryCoinAgreeingWithItsTransaction: restores of coins
// and lock changes of their transactions run at once, over overlapping sets in random orders.
// The restore share-locks the rows it reads the lock from and the lock change updates them, so
// the two can deadlock, and every call must still succeed through the retry. Five runs on a
// laptop retried the restore four times. At the end every restored coin carries exactly its
// transaction's lock, whichever call came last. That check rarely catches the race itself,
// whose window is too narrow to hit this way: the Racing tests in unspend_test.go hold
// each side open and are the proof of it.
//
// The lock changes take turns with each other. Two of them with opposite values, running at
// once, can leave a coin no restore touched disagreeing with its transaction, which is a race of
// SetLocked's own and not the restore's, so this test keeps it out.
func TestSetLockedConcurrentWithUnspendLeavesEveryCoinAgreeingWithItsTransaction(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newTestStore(t)
	require.NoError(t, s.SetBlockHeight(100))

	const n = 40

	parents := make([]chainhash.Hash, n)
	spends := make([]*utxo.Spend, 0, n)
	byParent := make(map[chainhash.Hash]*bt.Tx, n)

	for i := range parents {
		parent := mkTx(t, 2, uint64(10_000+i))
		_, err := s.Create(ctx, parent, 100, utxo.WithLocked(true))
		require.NoError(t, err)

		got, err := spendOnly(ctx, s, spendParentTx(t, parent, nil, 1_000, 0), 101, utxo.WithIgnoreLocked(true))
		require.NoError(t, err)
		require.Len(t, got, 1)

		parents[i] = *parent.TxIDChainHash()
		byParent[parents[i]] = parent
		spends = append(spends, got...)
	}

	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		turn sync.Mutex
		errs []error
	)

	record := func(err error) {
		if err != nil {
			mu.Lock()
			errs = append(errs, err)
			mu.Unlock()
		}
	}

	for w := 0; w < 8; w++ {
		w := w

		wg.Add(1)

		go func() {
			defer wg.Done()

			rng := rand.New(rand.NewSource(int64(w))) //nolint:gosec // test ordering only

			for round := 0; round < 20; round++ {
				picks := rng.Perm(n)[:8]
				hs := make([]chainhash.Hash, 0, len(picks))

				for _, p := range picks {
					hs = append(hs, parents[p])
				}

				turn.Lock()
				err := s.SetLocked(ctx, hs, rng.Intn(2) == 0)
				turn.Unlock()

				record(err)
			}
		}()
	}

	rng := rand.New(rand.NewSource(99)) //nolint:gosec // test ordering only
	order := rng.Perm(n)

	for c := 0; c < n; c += 8 {
		chunk := make([]*utxo.Spend, 0, 8)
		for _, p := range order[c:min(c+8, n)] {
			chunk = append(chunk, spends[p])
		}

		wg.Add(1)

		go func() {
			defer wg.Done()

			record(s.Unspend(ctx, chunk))
		}()
	}

	wg.Wait()
	require.Empty(t, errs, "a concurrent Unspend or SetLocked failed, which is how a deadlock shows")

	for _, h := range parents {
		got, err := s.Get(ctx, &h, fields.Locked)
		require.NoError(t, err)

		coinLocked := utxoFlagsOf(t, s, ctx, byParent[h], 0)&FlagLocked != 0
		require.Equal(t, got.Locked, coinLocked, "the restored coin of %s disagrees with its transaction's lock", h)
	}
}

// TestALockAndASpendOfOneOutputWaitForEachOther: the spend reads the identity row's lock without
// a row lock, so a conflict re-lock must still meet the spend on the coin row. In either order the
// second waits for the first, and a spend that waited on a re-lock is refused as locked.
func TestALockAndASpendOfOneOutputWaitForEachOther(t *testing.T) {
	parallelOnOwnDatabase(t)

	for _, spendFirst := range []bool{true, false} {
		t.Run(map[bool]string{true: "spend holds, lock waits", false: "lock holds, spend waits and is refused"}[spendFirst], func(t *testing.T) {
			s, ctx := newTestStore(t)
			require.NoError(t, s.SetBlockHeight(100))

			parent := mkTx(t, 2, 30_000)
			_, err := s.Create(ctx, parent, 100)
			require.NoError(t, err)

			child := spendParentTx(t, parent, nil, 1_000, 0)
			parentHash := []chainhash.Hash{*parent.TxIDChainHash()}

			dbTx, err := s.pool.Begin(ctx)
			require.NoError(t, err)

			defer func() { _ = dbTx.Rollback(ctx) }()

			done := make(chan error, 1)

			if spendFirst {
				require.NoError(t, s.ensureSpendJournalPartition(ctx, 101))

				spends, err := s.spendIn(ctx, dbTx, child, 101)
				require.NoError(t, err)
				require.NoError(t, spends[0].Err)

				go func() { done <- s.setLockedDirect(ctx, parentHash, true) }()
			} else {
				require.NoError(t, s.setLockedIn(ctx, dbTx, parentHash, true))

				go func() {
					_, err := spendOnly(ctx, s, child, 101)
					done <- err
				}()
			}

			require.Eventually(t, func() bool {
				var waiting int

				require.NoError(t, s.pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
					 WHERE datname = current_database() AND cardinality(pg_blocking_pids(pid)) > 0`).Scan(&waiting))

				return waiting > 0
			}, 5*time.Second, 20*time.Millisecond, "the second operation did not wait for the first")

			require.NoError(t, dbTx.Commit(ctx))

			err = <-done
			if spendFirst {
				require.NoError(t, err)
				return
			}

			require.ErrorIs(t, err, errors.ErrTxLocked, "a spend refused by a lock must say locked, which callers retry")
		})
	}
}
