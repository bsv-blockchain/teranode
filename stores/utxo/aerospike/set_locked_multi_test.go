package aerospike_test

import (
	"fmt"
	"sync"
	"testing"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	teranode_aerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/stretchr/testify/require"
)

// makeLockableTx builds a distinct, storable tx whose txid is derived from the
// given parent-outpoint hex, so each seed yields a different hash.
func makeLockableTx(t *testing.T, parentHex string) *bt.Tx {
	t.Helper()

	txn := bt.NewTx()
	require.NoError(t, txn.From(parentHex, 0, "76a914000000000000000000000000000000000000000088ac", 100_000))
	require.NoError(t, txn.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1_000))

	return txn
}

// TestStore_SetLocked_MultipleHashes exercises the public Store.SetLocked with
// more than one hash — the N>1 path (completion.NewGroup(len(txHashes)) + a
// single PutBatchCtx + one group.Wait + the first-non-nil-error reduction) that
// existing tests, which only ever pass a single hash, never covered.
func TestStore_SetLocked_MultipleHashes(t *testing.T) {
	t.Parallel()

	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	_, store, ctx, deferFn := initAerospike(t, tSettings, logger)
	t.Cleanup(func() {
		deferFn()
	})

	txs := []*bt.Tx{
		makeLockableTx(t, "1111111111111111111111111111111111111111111111111111111111111111"),
		makeLockableTx(t, "2222222222222222222222222222222222222222222222222222222222222222"),
		makeLockableTx(t, "3333333333333333333333333333333333333333333333333333333333333333"),
	}

	hashes := make([]chainhash.Hash, 0, len(txs))
	for _, txn := range txs {
		_, err := store.Create(ctx, txn, 101)
		require.NoError(t, err)

		hashes = append(hashes, *txn.TxIDChainHash())
	}

	// Lock all hashes in one batched call.
	require.NoError(t, store.SetLocked(ctx, hashes, true))

	for _, txn := range txs {
		m, err := store.Get(ctx, txn.TxIDChainHash())
		require.NoError(t, err)
		require.True(t, m.Locked, "tx %s must be locked after batched SetLocked(true)", txn.TxID())
	}

	// Unlock all hashes in one batched call.
	require.NoError(t, store.SetLocked(ctx, hashes, false))

	for _, txn := range txs {
		m, err := store.Get(ctx, txn.TxIDChainHash())
		require.NoError(t, err)
		require.False(t, m.Locked, "tx %s must be unlocked after batched SetLocked(false)", txn.TxID())
	}
}

// TestStore_SetLocked_PartialFailureFailsFast verifies the fail-fast behavior:
// a batch containing a hash that isn't in the store surfaces that hash's error
// from SetLocked (rather than silently succeeding or hanging). The failing item
// captures its error and cancels the shared wait.
func TestStore_SetLocked_PartialFailureFailsFast(t *testing.T) {
	t.Parallel()

	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	_, store, ctx, deferFn := initAerospike(t, tSettings, logger)
	t.Cleanup(func() {
		deferFn()
	})

	real1 := makeLockableTx(t, "4444444444444444444444444444444444444444444444444444444444444444")
	real2 := makeLockableTx(t, "5555555555555555555555555555555555555555555555555555555555555555")
	for _, txn := range []*bt.Tx{real1, real2} {
		_, err := store.Create(ctx, txn, 101)
		require.NoError(t, err)
	}

	// A hash that was never created — its setLocked hits the not-found path.
	bogus := chainhash.HashH([]byte("set-locked-bogus-hash-not-in-store"))

	hashes := []chainhash.Hash{*real1.TxIDChainHash(), bogus, *real2.TxIDChainHash()}

	err := store.SetLocked(ctx, hashes, true)
	require.Error(t, err, "a hash absent from the store must surface an error from the batched SetLocked")
}

// LockUnmined locks the master record of a transaction only while it carries unminedSince, which a
// mine on the longest chain removes in the same write that unlocks it, so a mined master is never
// left locked. Its pagination records are never locked, so their outputs stay spendable.
func TestStore_LockUnmined(t *testing.T) {
	t.Parallel()

	if testing.Short() {
		t.Skip("Skipping Aerospike integration test in short mode")
	}

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.UtxoBatchSize = 4

	client, store, ctx, deferFn := initAerospike(t, tSettings, ulogger.NewErrorTestLogger(t))
	t.Cleanup(deferFn)

	// 10 outputs at batch 4: a master and two pagination records
	createTx := func(t *testing.T, opts ...utxo.CreateOption) *bt.Tx {
		t.Helper()

		tx := bt.NewTx()
		require.NoError(t, tx.From("4444444444444444444444444444444444444444444444444444444444444444", 0, "76a914000000000000000000000000000000000000000088ac", 100_000))

		for range 10 {
			require.NoError(t, tx.PayToAddress(deleteCompleteAddress, 1_000))
		}

		tx = uniqueTx(tx)
		_, err := store.Create(ctx, tx, 101, opts...)
		require.NoError(t, err)
		require.Equal(t, 2, totalExtraRecs(t, client, store, tx.TxIDChainHash()))

		return tx
	}

	create := func(t *testing.T) *chainhash.Hash {
		t.Helper()

		return createTx(t).TxIDChainHash()
	}

	mine := func(t *testing.T, hash *chainhash.Hash, longest bool) {
		t.Helper()

		_, err := store.SetMinedMulti(ctx, []*chainhash.Hash{hash}, utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 102, OnLongestChain: longest})
		require.NoError(t, err)
	}

	lockUnminedBoth := func(t *testing.T, hash *chainhash.Hash) ([]chainhash.Hash, []chainhash.Hash) {
		t.Helper()

		got, forkMined, err := store.LockUnmined(ctx, []chainhash.Hash{*hash})
		require.NoError(t, err)

		return got, forkMined
	}

	lockUnmined := func(t *testing.T, hash *chainhash.Hash) []chainhash.Hash {
		t.Helper()

		got, _ := lockUnminedBoth(t, hash)

		return got
	}

	pagesUnlocked := func(t *testing.T, hash *chainhash.Hash) {
		t.Helper()

		for page := uint32(1); page <= 2; page++ {
			require.False(t, recordLocked(t, client, store, hash, page), "pagination record %d is not locked", page)
		}
	}

	t.Run("unmined: the master is locked, then a mine releases it", func(t *testing.T) {
		tx := createTx(t)
		hash := tx.TxIDChainHash()

		got, forkMined := lockUnminedBoth(t, hash)
		require.Equal(t, []chainhash.Hash{*hash}, got)
		require.Empty(t, forkMined, "no block contains it")
		require.True(t, recordLocked(t, client, store, hash, 0))
		pagesUnlocked(t, hash)

		locked, _, _ := spendChildOutputStatus(t, ctx, store, tx, 0)
		require.True(t, locked, "an output on the master is refused")

		_, _, accepted := spendChildOutputStatus(t, ctx, store, tx, 9)
		require.True(t, accepted, "an output on a pagination record passes; block assembly keeps its spender out")

		mine(t, hash, true)
		require.False(t, recordLocked(t, client, store, hash, 0))
	})

	dahOf := func(t *testing.T, hash *chainhash.Hash) any {
		t.Helper()

		key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(hash, 0))
		require.NoError(t, err)

		rec, err := client.Get(nil, key)
		require.NoError(t, err)

		return rec.Bins[fields.DeleteAtHeight.String()]
	}

	t.Run("conflicting: not locked, and it keeps its delete-at-height", func(t *testing.T) {
		require.NoError(t, store.SetBlockHeight(200))

		hash := create(t)
		_, _, err := store.SetConflicting(ctx, []chainhash.Hash{*hash}, true)
		require.NoError(t, err)

		before := dahOf(t, hash)
		require.NotNil(t, before, "a conflicting record is stamped for deletion")

		require.Empty(t, lockUnmined(t, hash), "a conflicting record is skipped like a mined one")
		require.False(t, recordLocked(t, client, store, hash, 0))
		require.Equal(t, before, dahOf(t, hash))
	})

	// At lanes no mined write stamps a record after the cap unlocks it, so the lock must keep the
	// delete height its last spend gave it, or the fully spent record is never pruned.
	t.Run("at lanes the lock keeps a fully spent record's delete-at-height through the unlock", func(t *testing.T) {
		atLaneStep(t, tSettings, settings.LaneMigrationLanes)
		require.NoError(t, store.SetBlockHeight(200))

		tx := bt.NewTx()
		require.NoError(t, tx.From("6666666666666666666666666666666666666666666666666666666666666666", 0, "76a914000000000000000000000000000000000000000088ac", 100_000))
		require.NoError(t, tx.PayToAddress(deleteCompleteAddress, 1_000))

		tx = uniqueTx(tx)
		_, err := store.Create(ctx, tx, 101)
		require.NoError(t, err)

		spender := bt.NewTx()
		require.NoError(t, spender.FromUTXOs(&bt.UTXO{TxIDHash: tx.TxIDChainHash(), Vout: 0, LockingScript: tx.Outputs[0].LockingScript, Satoshis: tx.Outputs[0].Satoshis}))
		spender.Inputs[0].UnlockingScript = deleteCompleteUnlockingScript
		require.NoError(t, spender.PayToAddress(deleteCompleteAddress, tx.Outputs[0].Satoshis))

		_, err = store.Spend(ctx, spender, store.GetBlockHeight()+1)
		require.NoError(t, err)

		hash := tx.TxIDChainHash()
		stamp := dahOf(t, hash)
		require.NotNil(t, stamp, "the last spend at lanes stamps it")

		require.Equal(t, []chainhash.Hash{*hash}, lockUnmined(t, hash))
		require.True(t, recordLocked(t, client, store, hash, 0))
		require.Equal(t, stamp, dahOf(t, hash), "the lock keeps it")

		require.NoError(t, store.SetLocked(ctx, []chainhash.Hash{*hash}, false))
		require.Equal(t, stamp, dahOf(t, hash), "the unlock leaves it to be pruned")
	})

	// The validator's creation lock covers every record, unlike the cap's, so no child spends an
	// output of a new transaction before block assembly has taken its handoff.
	t.Run("a record created locked is locked on every page", func(t *testing.T) {
		tx := createTx(t, utxo.WithLocked(true))

		for page := uint32(0); page <= 2; page++ {
			require.True(t, recordLocked(t, client, store, tx.TxIDChainHash(), page), "record %d", page)
		}

		locked, _, _ := spendChildOutputStatus(t, ctx, store, tx, 9)
		require.True(t, locked, "an output on a pagination record is refused too")
	})

	t.Run("mined on the longest chain is skipped", func(t *testing.T) {
		hash := create(t)
		mine(t, hash, true)

		require.Empty(t, lockUnmined(t, hash))
		require.False(t, recordLocked(t, client, store, hash, 0))
		pagesUnlocked(t, hash)
	})

	t.Run("mined on a fork only is locked", func(t *testing.T) {
		hash := create(t)
		mine(t, hash, false)

		got, forkMined := lockUnminedBoth(t, hash)
		require.Len(t, got, 1)
		require.Equal(t, []chainhash.Hash{*hash}, forkMined, "a fork block contains it")
		require.True(t, recordLocked(t, client, store, hash, 0))
		pagesUnlocked(t, hash)
	})

	t.Run("not stored is skipped", func(t *testing.T) {
		require.Empty(t, lockUnmined(t, new(chainhash.Hash)))
	})

	// At lanes an unmined record carries no unminedSince, and the lock does not ask for one.
	t.Run("at lanes an ordinary record is locked, a conflicting one is not, and none is created", func(t *testing.T) {
		atLaneStep(t, tSettings, settings.LaneMigrationShadow)

		// mined at shadow, which removed its unminedSince; a reorg at lanes writes nothing to bring it back
		reorged := create(t)
		mine(t, reorged, true)

		atLaneStep(t, tSettings, settings.LaneMigrationLanes)
		require.False(t, masterHasBin(t, client, store, reorged, fields.UnminedSince))
		require.Equal(t, []chainhash.Hash{*reorged}, lockUnmined(t, reorged), "mined at shadow, then reorged out")
		require.True(t, recordLocked(t, client, store, reorged, 0))

		require.NoError(t, store.SetBlockHeight(200))

		plain := create(t)
		require.False(t, masterHasBin(t, client, store, plain, fields.UnminedSince))

		got, forkMined := lockUnminedBoth(t, plain)
		require.Equal(t, []chainhash.Hash{*plain}, got)
		require.Empty(t, forkMined)
		require.True(t, recordLocked(t, client, store, plain, 0))
		pagesUnlocked(t, plain)

		conflicting := createTx(t, utxo.WithConflicting(true)).TxIDChainHash()
		require.Empty(t, lockUnmined(t, conflicting))
		require.False(t, recordLocked(t, client, store, conflicting, 0))

		missing := chainhash.HashH([]byte("never stored"))
		require.Empty(t, lockUnmined(t, &missing))

		key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(&missing, 0))
		require.NoError(t, err)

		exists, err := client.Exists(nil, key)
		require.NoError(t, err)
		require.False(t, exists, "the lock must not create a record")
	})

	// lanesOn runs the running cap (lane positions kept) until the subtest ends.
	lanesOn := func(t *testing.T) {
		t.Helper()

		prev := tSettings.UtxoStore.LaneMigration
		tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
		t.Cleanup(func() { tSettings.UtxoStore.LaneMigration = prev })
	}

	markOn := func(t *testing.T, hashes ...chainhash.Hash) {
		t.Helper()

		require.NoError(t, store.MarkTransactionsOnLongestChain(ctx, hashes, true))
	}

	// A fork block's mine leaves the marker, so the cap can lock after it; when that block becomes
	// best, the mark unlocks while the cap runs, and is unchanged with lanes off.
	for _, capRuns := range []bool{true, false} {
		t.Run(fmt.Sprintf("a lock after a fork mine, then the longest-chain mark, cap runs %t", capRuns), func(t *testing.T) {
			hash := create(t)
			mine(t, hash, false)
			require.Len(t, lockUnmined(t, hash), 1)

			if capRuns {
				lanesOn(t)
			}

			markOn(t, *hash)

			require.False(t, masterHasBin(t, client, store, hash, fields.UnminedSince), "marked")
			require.Equal(t, !capRuns, recordLocked(t, client, store, hash, 0))
			require.Empty(t, lockUnmined(t, hash), "the marked record is skipped")
			pagesUnlocked(t, hash)
		})
	}

	for _, c := range []struct {
		name    string
		prepare func(t *testing.T, hash *chainhash.Hash)
		write   func(hash *chainhash.Hash) error
	}{
		{"racing mines never leave a mined master locked", func(*testing.T, *chainhash.Hash) {}, func(hash *chainhash.Hash) error {
			_, err := store.SetMinedMulti(ctx, []*chainhash.Hash{hash}, utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 102, OnLongestChain: true})
			return err
		}},
		{"racing longest-chain marks never leave a mined master locked", func(t *testing.T, hash *chainhash.Hash) { mine(t, hash, false) }, func(hash *chainhash.Hash) error {
			return store.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*hash}, true)
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			hashes := make([]chainhash.Hash, 64)
			for i := range hashes {
				hashes[i] = *create(t)
				c.prepare(t, &hashes[i])
			}

			lanesOn(t)

			var wg sync.WaitGroup

			for i := range hashes {
				wg.Add(2)

				go func() {
					defer wg.Done()

					_, _, err := store.LockUnmined(ctx, hashes[i:i+1])
					require.NoError(t, err)
				}()

				go func() {
					defer wg.Done()

					require.NoError(t, c.write(&hashes[i]))
				}()
			}

			wg.Wait()

			for i := range hashes {
				require.False(t, masterHasBin(t, client, store, &hashes[i], fields.UnminedSince), "mined")
				require.False(t, recordLocked(t, client, store, &hashes[i], 0), "a mined master is not left locked: %s", hashes[i])
				pagesUnlocked(t, &hashes[i])
			}
		})
	}
}

// masterHasBin reports whether the master record of the transaction carries the bin.
func masterHasBin(t *testing.T, client *uaerospike.Client, store *teranode_aerospike.Store, txHash *chainhash.Hash, bin fields.FieldName) bool {
	t.Helper()

	key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(txHash, 0))
	require.NoError(t, err)

	rec, err := client.Get(nil, key)
	require.NoError(t, err)

	_, ok := rec.Bins[bin.String()]

	return ok
}

// BenchmarkStore_LockUnmined compares the conditional lock with what it replaced: a lock, then a read
// of every record's mined state.
func BenchmarkStore_LockUnmined(b *testing.B) {
	tSettings := test.CreateBaseTestSettings(b)

	store, ctx, cleanup := initAerospikeBench(b, tSettings, ulogger.TestLogger{})
	b.Cleanup(cleanup)

	hashes := make([]chainhash.Hash, 100)

	for i := range hashes {
		tx := bt.NewTx()
		require.NoError(b, tx.From("5555555555555555555555555555555555555555555555555555555555555555", uint32(i), "76a914000000000000000000000000000000000000000088ac", 100_000)) //nolint:gosec // a small index
		require.NoError(b, tx.PayToAddress(deleteCompleteAddress, 1_000))

		_, err := store.Create(ctx, tx, 101)
		require.NoError(b, err)

		hashes[i] = *tx.TxIDChainHash()
	}

	b.Run("lock then read", func(b *testing.B) {
		for b.Loop() {
			require.NoError(b, store.SetLocked(ctx, hashes, true))

			items := make([]*utxo.UnresolvedMetaData, len(hashes))
			for i := range hashes {
				items[i] = &utxo.UnresolvedMetaData{Hash: hashes[i], Idx: i}
			}

			require.NoError(b, store.BatchDecorate(ctx, items, fields.BlockIDs, fields.UnminedSince))
		}
	})

	b.Run("lock unmined", func(b *testing.B) {
		for b.Loop() {
			_, _, err := store.LockUnmined(ctx, hashes)
			require.NoError(b, err)
		}
	})
}
