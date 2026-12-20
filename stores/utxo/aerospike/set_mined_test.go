package aerospike

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/stretchr/testify/require"
)

// txWithOutputs builds a transaction with numOutputs outputs that the store
// accepts; its only input spends output 0 of the zero hash.
func txWithOutputs(t *testing.T, numOutputs int) *bt.Tx {
	t.Helper()

	tx := bt.NewTx()
	tx.LockTime = NextUniqueLockTime() // a txid of its own: the server is shared
	require.NoError(t, tx.From("0000000000000000000000000000000000000000000000000000000000000000", 0,
		"76a914000000000000000000000000000000000000000088ac", 1000))

	for range numOutputs {
		require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1000))
	}

	return tx
}

// failRecordsAfterBatch runs every cleanup batch for real, then fails with a
// TIMEOUT each record whose key is in keys and that match selects. The flag it
// returns reports whether such a record was sent. The hook stays installed: the
// store is the test's own, and a batcher goroutine may still run it after the
// call under test returns.
func failRecordsAfterBatch(t *testing.T, store *Store, client *uaerospike.Client, keys []*aerospike.Key, match func(aerospike.BatchRecordIfc) bool) *atomic.Bool {
	t.Helper()

	var seen atomic.Bool

	store.batchOperateFn = func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
		if err := client.BatchOperate(policy, records); err != nil {
			return err
		}

		for _, r := range records {
			if !match(r) {
				continue
			}

			for _, key := range keys {
				if string(r.BatchRec().Key.Digest()) == string(key.Digest()) {
					seen.Store(true)
					r.BatchRec().Record = nil
					r.BatchRec().Err = &aerospike.AerospikeError{ResultCode: types.TIMEOUT}
				}
			}
		}

		return nil
	}

	return &seen
}

// recordKey is the key of record idx of txHash.
func recordKey(t *testing.T, store *Store, txHash *chainhash.Hash, idx uint32) *aerospike.Key {
	t.Helper()

	key, err := aerospike.NewKey(store.namespace, store.setName, uaerospike.CalculateKeySourceInternal(txHash, idx))
	require.NoError(t, err)

	return key
}

// hasCreating reports whether record idx of txHash has a `creating` bin.
func hasCreating(t *testing.T, client *uaerospike.Client, store *Store, txHash *chainhash.Hash, idx uint32) bool {
	t.Helper()

	rec, err := client.Get(nil, recordKey(t, store, txHash, idx))
	require.NoError(t, err)

	_, ok := rec.Bins[fields.Creating.String()]

	return ok
}

func isBatchWrite(r aerospike.BatchRecordIfc) bool {
	_, ok := r.(*aerospike.BatchWrite)
	return ok
}

// TestReadExtraRecordCounts checks that a transaction comes back only with extra
// records or a `creating` master, and that a missing master is skipped quietly.
func TestReadExtraRecordCounts(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping Aerospike integration test in short mode")
	}

	ctx := context.Background()
	store, client := setupStoreForLockTest(t)
	store.utxoBatchSize = 4

	single := txWithOutputs(t, 3)
	paginated := txWithOutputs(t, 10)

	_, err := store.Create(ctx, single, 100)
	require.NoError(t, err)

	_, err = store.Create(ctx, paginated, 100)
	require.NoError(t, err)

	missing := chainhash.Hash{0xde, 0xad}

	items, err := store.readExtraRecordCounts(context.Background(), []chainhash.Hash{missing, *single.TxIDChainHash(), *paginated.TxIDChainHash()})
	require.NoError(t, err)
	require.Len(t, items, 1)
	require.Equal(t, *paginated.TxIDChainHash(), *items[0].txID)
	require.Equal(t, 2, items[0].childCount, "10 outputs at batch size 4 must give two extra records")
	require.False(t, items[0].master, "a master without creating needs no clear")

	require.NoError(t, client.PutBins(nil, recordKey(t, store, single.TxIDChainHash(), 0), aerospike.NewBin(fields.Creating.String(), true)))

	items, err = store.readExtraRecordCounts(context.Background(), []chainhash.Hash{*single.TxIDChainHash()})
	require.NoError(t, err)
	require.Equal(t, []lockClearItem{{txID: single.TxIDChainHash(), master: true}}, items)

	// A creating master without a count gets no item: its extra records are unknown.
	require.NoError(t, client.PutBins(nil, recordKey(t, store, single.TxIDChainHash(), 0), aerospike.NewBin(fields.TotalExtraRecs.String(), nil)))

	items, err = store.readExtraRecordCounts(context.Background(), []chainhash.Hash{*single.TxIDChainHash()})
	require.ErrorIs(t, err, errors.ErrStorageError)
	require.ErrorContains(t, err, single.TxIDChainHash().String()+"] the master has creating but no extra record count")
	require.Empty(t, items)
}

// TestExtraRecordItemsReportsReadFailures checks the per-record handling of the
// extra record count read without a server: a KEY_NOT_FOUND master is skipped,
// while a read error, or a record returned with neither data nor an error, is
// reported by txid, and the healthy transaction still comes back.
func TestExtraRecordItemsReportsReadFailures(t *testing.T) {
	readPolicy := aerospike.NewBatchReadPolicy()

	newRead := func(t *testing.T, id *chainhash.Hash) *aerospike.BatchRead {
		t.Helper()

		key, err := aerospike.NewKey("test", "test", id[:])
		require.NoError(t, err)

		return aerospike.NewBatchRead(readPolicy, key, []string{fields.TotalExtraRecs.String()})
	}

	healthy := &chainhash.Hash{0x01}
	missing := &chainhash.Hash{0x02}
	timedOut := &chainhash.Hash{0x03}
	empty := &chainhash.Hash{0x04}
	ids := []*chainhash.Hash{healthy, missing, timedOut, empty}

	records := make([]aerospike.BatchRecordIfc, 0, len(ids))
	for _, id := range ids {
		records = append(records, newRead(t, id))
	}

	records[0].BatchRec().Record = &aerospike.Record{Bins: aerospike.BinMap{
		fields.TotalExtraRecs.String(): 3, fields.External.String(): true, fields.DeleteAtHeight.String(): 1154, fields.DAHVersion.String(): 2,
	}}
	records[1].BatchRec().Err = &aerospike.AerospikeError{ResultCode: types.KEY_NOT_FOUND_ERROR}
	records[2].BatchRec().Err = &aerospike.AerospikeError{ResultCode: types.TIMEOUT}

	items, err := extraRecordItems(records, ids, false)
	require.Error(t, err)
	require.ErrorContains(t, err, timedOut.String())
	require.ErrorContains(t, err, empty.String())
	require.NotContains(t, err.Error(), missing.String())

	require.Len(t, items, 1)
	require.Equal(t, healthy, items[0].txID)
	require.Equal(t, 3, items[0].childCount)
	require.Equal(t, pageDAH{}, items[0].dah, "with retention off the read carries no DAH")

	items, _ = extraRecordItems(records, ids, true)
	require.Len(t, items, 1)
	require.Equal(t, pageDAH{carry: true, height: 1154, version: 2}, items[0].dah, "with retention on the read carries the master's DAH")
}

// TestApplyLockClearWorkReportsFailures checks the FILTERED_OUT follow-up when a
// read or a clear fails: each failure names its transaction, the failing
// transaction's master keeps `creating`, and healthy transactions still lose it.
func TestApplyLockClearWorkReportsFailures(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping Aerospike integration test in short mode")
	}

	type rec struct {
		tx  int    // index into outputs and hashes
		idx uint32 // record index, 0 is the master
	}

	type named struct {
		tx   int
		text string // expected after the txid in the error
	}

	isBatchRead := func(r aerospike.BatchRecordIfc) bool {
		_, ok := r.(*aerospike.BatchRead)
		return ok
	}

	for _, tc := range []struct {
		name     string
		outputs  []int // one transaction per entry, at batch size 4; the first is healthy
		creating []rec
		fail     []rec
		match    func(aerospike.BatchRecordIfc) bool
		wantErr  []named
		wantText []string
		keep     []rec
		lose     []rec
	}{
		{
			name:     "count read fails",
			outputs:  []int{10, 9},
			creating: []rec{{0, 0}, {0, 1}, {0, 2}, {1, 0}},
			fail:     []rec{{1, 0}},
			match:    isBatchRead,
			wantErr:  []named{{1, "] failed to read the extra record count"}},
			keep:     []rec{{1, 0}},
			lose:     []rec{{0, 0}, {0, 1}, {0, 2}},
		},
		{
			name:     "extra record and master clears fail",
			outputs:  []int{2, 10, 2},
			creating: []rec{{0, 0}, {1, 0}, {1, 1}, {1, 2}, {2, 0}},
			fail:     []rec{{1, 1}, {2, 0}},
			match:    isBatchWrite,
			wantErr:  []named{{1, " records 1 (ResultCode: TIMEOUT);"}, {2, " records 0 (ResultCode: TIMEOUT)"}},
			keep:     []rec{{1, 0}},
			lose:     []rec{{0, 0}, {1, 2}},
		},
		{
			// Twelve failed clears between a failed read and a failed unlock: every record is still named.
			name:     "read, twelve clears and unlock fail",
			outputs:  []int{2, 25, 25, 9},
			creating: []rec{{0, 0}, {1, 0}, {2, 0}, {3, 0}},
			fail:     []rec{{3, 0}, {1, 1}, {1, 2}, {1, 3}, {1, 4}, {1, 5}, {1, 6}, {2, 1}, {2, 2}, {2, 3}, {2, 4}, {2, 5}, {2, 6}},
			match:    func(aerospike.BatchRecordIfc) bool { return true },
			wantErr:  []named{{3, "] failed to read the extra record count"}, {1, " records 1-6 (ResultCode: TIMEOUT)"}, {2, " records 1-6 (ResultCode: TIMEOUT)"}},
			wantText: []string{"[applyLockClearWork] failed to unlock 4 FILTERED_OUT txs"},
			keep:     []rec{{1, 0}, {2, 0}, {3, 0}},
			lose:     []rec{{0, 0}},
		},
		{
			// Eleven failed reads fill the printed chain; the failed clears still print.
			name:     "eleven reads and six clears fail",
			outputs:  []int{2, 25, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9},
			creating: []rec{{0, 0}, {1, 0}},
			fail:     []rec{{1, 1}, {1, 2}, {1, 3}, {1, 4}, {1, 5}, {1, 6}, {2, 0}, {3, 0}, {4, 0}, {5, 0}, {6, 0}, {7, 0}, {8, 0}, {9, 0}, {10, 0}, {11, 0}, {12, 0}},
			match:    func(r aerospike.BatchRecordIfc) bool { _, isUDF := r.(*aerospike.BatchUDF); return !isUDF },
			wantErr:  []named{{1, " records 1-6 (ResultCode: TIMEOUT)"}, {2, "] failed to read the extra record count"}},
			keep:     []rec{{1, 0}},
			lose:     []rec{{0, 0}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store, client := setupStoreForLockTest(t)
			store.utxoBatchSize = 4

			hashes := make([]*chainhash.Hash, len(tc.outputs))
			fullUnlock := make([]chainhash.Hash, len(tc.outputs))

			for i, outputs := range tc.outputs {
				tx := txWithOutputs(t, outputs)
				_, err := store.Create(ctx, tx, 100)
				require.NoError(t, err)

				hashes[i] = tx.TxIDChainHash()
				fullUnlock[i] = *hashes[i]
			}

			for _, r := range tc.creating {
				require.NoError(t, client.PutBins(nil, recordKey(t, store, hashes[r.tx], r.idx), aerospike.NewBin(fields.Creating.String(), true)))
			}

			failKeys := make([]*aerospike.Key, 0, len(tc.fail))
			for _, r := range tc.fail {
				failKeys = append(failKeys, recordKey(t, store, hashes[r.tx], r.idx))
			}

			attempted := failRecordsAfterBatch(t, store, client, failKeys, tc.match)

			// The healthy transaction comes first, so a failure named after the wrong item shows.
			err := store.applyLockClearWork(ctx, lockClearWork{fullUnlock: fullUnlock})
			require.True(t, attempted.Load())
			require.ErrorIs(t, err, errors.ErrStorageError)
			require.NotContains(t, err.Error(), hashes[0].String())

			for _, w := range tc.wantErr {
				require.ErrorContains(t, err, hashes[w.tx].String()+w.text)
			}

			for _, text := range tc.wantText {
				require.ErrorContains(t, err, text)
			}

			for _, r := range tc.keep {
				require.Truef(t, hasCreating(t, client, store, hashes[r.tx], r.idx), "record %d of tx %d must keep creating", r.idx, r.tx)
			}

			for _, r := range tc.lose {
				require.Falsef(t, hasCreating(t, client, store, hashes[r.tx], r.idx), "record %d of tx %d must lose creating", r.idx, r.tx)
			}
		})
	}

	// The mined write has landed by then, so a cancelled caller must not leave the extra records closed.
	t.Run("a cancelled context still clears the extra records and the master", func(t *testing.T) {
		store, client := setupStoreForLockTest(t)
		store.utxoBatchSize = 4

		tx := txWithOutputs(t, 10)
		hash := tx.TxIDChainHash()

		_, err := store.Create(context.Background(), tx, 100)
		require.NoError(t, err)

		for idx := uint32(0); idx <= 2; idx++ {
			require.NoError(t, client.PutBins(nil, recordKey(t, store, hash, idx), aerospike.NewBin(fields.Creating.String(), true)))
		}

		cancelled, cancel := context.WithCancel(context.Background())
		cancel()

		require.NoError(t, store.applyLockClearWork(cancelled, lockClearWork{items: []lockClearItem{{txID: hash, childCount: 2, master: true}}}))

		for idx := uint32(0); idx <= 2; idx++ {
			require.Falsef(t, hasCreating(t, client, store, hash, idx), "record %d must lose creating", idx)
			require.NoError(t, client.PutBins(nil, recordKey(t, store, hash, idx), aerospike.NewBin(fields.Creating.String(), true)))
		}

		// A FILTERED_OUT transaction has its extra record count read first, which the cancel must not stop either.
		err = store.applyLockClearWork(cancelled, lockClearWork{fullUnlock: []chainhash.Hash{*hash}})
		require.ErrorContains(t, err, "failed to unlock 1 FILTERED_OUT txs", "only the unlock follows the cancel")
		require.NotContains(t, err.Error(), "readExtraRecordCounts")

		for idx := uint32(0); idx <= 2; idx++ {
			require.Falsef(t, hasCreating(t, client, store, hash, idx), "record %d must lose creating after the count read", idx)
		}
	})
}

// TestClearCreatingWithoutAttempt pins the clear of the setMined pre-flight: it opens only a master
// that no create-first attempt owns, clears the extra records before the master, and leaves the
// locked flag of the extra records as it was.
func TestClearCreatingWithoutAttempt(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping Aerospike integration test in short mode")
	}

	ctx := context.Background()
	store, client := setupStoreForLockTest(t)
	store.utxoBatchSize = 4

	token := aerospike.NewBin(fields.Attempt.String(), []byte{7})
	rollingBack := aerospike.NewBin(fields.RollingBack.String(), true)

	lockedOf := func(t *testing.T, txHash *chainhash.Hash, idx uint32) bool {
		t.Helper()

		rec, err := client.Get(nil, recordKey(t, store, txHash, idx))
		require.NoError(t, err)

		locked, _ := rec.Bins[fields.Locked.String()].(bool)

		return locked
	}

	// Ten outputs at batch size 4 are the master and extra records 1 and 2; two outputs are the master alone.
	cases := []struct {
		name       string
		outputs    int
		masterBins []*aerospike.Bin
		noCreating bool     // the master has no creating bin, as when someone finished it after the read
		locked     []uint32 // records locked before the clear
		wantKept   []uint32 // records that keep creating
	}{
		{name: "a master with no token is cleared", outputs: 2},
		{name: "a master with a token keeps creating", outputs: 2, masterBins: []*aerospike.Bin{token}, wantKept: []uint32{0}},
		{name: "a master that is rolling back keeps creating", outputs: 2, masterBins: []*aerospike.Bin{rollingBack}, wantKept: []uint32{0}},
		{name: "the extra records and the master are cleared", outputs: 10},
		{name: "a master without creating does not spare its creating extra records", outputs: 10, noCreating: true},
		{name: "the locked flag of an extra record is left as it was", outputs: 10, locked: []uint32{1}},
		{name: "a master with a token keeps creating on the master and the extra records", outputs: 10, masterBins: []*aerospike.Bin{token}, locked: []uint32{1}, wantKept: []uint32{0, 1, 2}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tx := txWithOutputs(t, tc.outputs)
			txHash := tx.TxIDChainHash()

			_, err := store.Create(ctx, tx, 100)
			require.NoError(t, err)

			records := uint32(max(tc.outputs-1, 0)/4) + 1 // nolint:gosec
			for idx := range records {
				var bins []*aerospike.Bin
				if idx > 0 || !tc.noCreating {
					bins = append(bins, aerospike.NewBin(fields.Creating.String(), true))
				}

				if idx == 0 {
					bins = append(bins, tc.masterBins...)
				}

				if slices.Contains(tc.locked, idx) {
					bins = append(bins, aerospike.NewBin(fields.Locked.String(), true))
				}

				// The master's delete-at height is above the extra records': a mine would raise theirs.
				bins = append(bins, aerospike.NewBin(fields.DeleteAtHeight.String(), 500-100*int(min(idx, 1))))
				if idx == 0 {
					bins = append(bins, aerospike.NewBin(fields.DAHVersion.String(), 5))
				}

				require.NoError(t, client.PutBins(nil, recordKey(t, store, txHash, idx), bins...))
			}

			require.NoError(t, store.clearCreatingWithoutAttempt(ctx, []*chainhash.Hash{txHash}))

			for idx := range records {
				require.Equalf(t, slices.Contains(tc.wantKept, idx), hasCreating(t, client, store, txHash, idx), "creating on record %d", idx)
				require.Equalf(t, slices.Contains(tc.locked, idx), lockedOf(t, txHash, idx), "locked on record %d", idx)

				rec, err := client.Get(nil, recordKey(t, store, txHash, idx), fields.DeleteAtHeight.String())
				require.NoError(t, err)
				require.Equalf(t, 500-100*int(min(idx, 1)), rec.Bins[fields.DeleteAtHeight.String()], "delete-at height on record %d", idx)
			}
		})
	}

	t.Run("a transaction whose read fails does not stop the clear of another", func(t *testing.T) {
		txs := []*bt.Tx{txWithOutputs(t, 10), txWithOutputs(t, 10)}
		hashes := make([]*chainhash.Hash, len(txs))

		for i, tx := range txs {
			_, err := store.Create(ctx, tx, 100)
			require.NoError(t, err)

			hashes[i] = tx.TxIDChainHash()

			for idx := uint32(0); idx <= 2; idx++ {
				require.NoError(t, client.PutBins(nil, recordKey(t, store, hashes[i], idx), aerospike.NewBin(fields.Creating.String(), true)))
			}
		}

		isRead := func(r aerospike.BatchRecordIfc) bool {
			_, ok := r.(*aerospike.BatchRead)
			return ok
		}

		attempted := failRecordsAfterBatch(t, store, client, []*aerospike.Key{recordKey(t, store, hashes[0], 0)}, isRead)
		t.Cleanup(func() { store.batchOperateFn = nil })

		err := store.clearCreatingWithoutAttempt(ctx, hashes)
		store.batchOperateFn = nil

		require.True(t, attempted.Load())
		require.ErrorIs(t, err, errors.ErrStorageError)
		require.ErrorContains(t, err, hashes[0].String())

		for idx := uint32(0); idx <= 2; idx++ {
			require.Truef(t, hasCreating(t, client, store, hashes[0], idx), "record %d of the transaction whose read failed keeps creating", idx)
			require.Falsef(t, hasCreating(t, client, store, hashes[1], idx), "record %d of the other transaction is cleared", idx)
		}
	})

	// Aerospike refuses a batch over its batch-max-requests and fails every key in it. The limit is
	// two keys here, so the extra record reads and writes of three transactions must be split.
	t.Run("batches over the key limit are split", func(t *testing.T) {
		require.LessOrEqual(t, clearBatchKeys, 5_000, "the limit in production must be within Aerospike's default batch-max-requests")

		prevLimit := clearBatchKeys
		clearBatchKeys = 2

		t.Cleanup(func() { clearBatchKeys = prevLimit })

		hashes := make([]*chainhash.Hash, 3)

		for i := range hashes {
			tx := txWithOutputs(t, 10)

			_, err := store.Create(ctx, tx, 100)
			require.NoError(t, err)

			hashes[i] = tx.TxIDChainHash()

			for idx := uint32(0); idx <= 2; idx++ {
				require.NoError(t, client.PutBins(nil, recordKey(t, store, hashes[i], idx), aerospike.NewBin(fields.Creating.String(), true)))
			}
		}

		var refused atomic.Int32

		store.batchOperateFn = func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			if len(records) > clearBatchKeys {
				refused.Add(1)

				refusal := &aerospike.AerospikeError{ResultCode: types.BATCH_MAX_REQUESTS_EXCEEDED}
				for _, r := range records {
					r.BatchRec().Err = refusal
				}

				return refusal
			}

			return client.BatchOperate(policy, records)
		}
		t.Cleanup(func() { store.batchOperateFn = nil })

		err := store.clearCreatingWithoutAttempt(ctx, hashes)
		store.batchOperateFn = nil

		require.NoError(t, err)
		require.Zero(t, refused.Load(), "no batch may be over the limit")

		for _, hash := range hashes {
			for idx := uint32(0); idx <= 2; idx++ {
				require.Falsef(t, hasCreating(t, client, store, hash, idx), "record %d of %s must lose creating", idx, hash)
			}
		}
	})

	t.Run("a page write chunk that fails clears the other chunks and no master", func(t *testing.T) {
		prevLimit := clearBatchKeys
		clearBatchKeys = 2

		t.Cleanup(func() { clearBatchKeys = prevLimit })

		hashes := make([]*chainhash.Hash, 2)

		for i := range hashes {
			tx := txWithOutputs(t, 10)

			_, err := store.Create(ctx, tx, 100)
			require.NoError(t, err)

			hashes[i] = tx.TxIDChainHash()

			for idx := uint32(0); idx <= 2; idx++ {
				require.NoError(t, client.PutBins(nil, recordKey(t, store, hashes[i], idx), aerospike.NewBin(fields.Creating.String(), true)))
			}
		}

		// The page writes are sent two to a batch: the pages of the first transaction, then the second's.
		failedPage := recordKey(t, store, hashes[0], 1)

		var failed atomic.Int32

		store.batchOperateFn = func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			for _, r := range records {
				if _, isWrite := r.(*aerospike.BatchWrite); isWrite && string(r.BatchRec().Key.Digest()) == string(failedPage.Digest()) {
					failed.Add(1)

					return aerospike.ErrNetwork
				}
			}

			return client.BatchOperate(policy, records)
		}
		t.Cleanup(func() { store.batchOperateFn = nil })

		err := store.clearCreatingWithoutAttempt(ctx, hashes)
		store.batchOperateFn = nil

		require.Equal(t, int32(1), failed.Load(), "the fault must have fired")
		require.ErrorIs(t, err, errors.ErrStorageError)

		for _, hash := range hashes {
			require.Truef(t, hasCreating(t, client, store, hash, 0), "no master is cleared when a page chunk failed: %s", hash)
		}

		for idx := uint32(1); idx <= 2; idx++ {
			require.Truef(t, hasCreating(t, client, store, hashes[0], idx), "page %d of the failed chunk keeps creating", idx)
			require.Falsef(t, hasCreating(t, client, store, hashes[1], idx), "page %d of the other chunk is cleared", idx)
		}
	})

	// flagged stores count paginated transactions with creating on every record.
	flagged := func(t *testing.T, count int) []*chainhash.Hash {
		t.Helper()

		hashes := make([]*chainhash.Hash, count)

		for i := range hashes {
			tx := txWithOutputs(t, 10)

			_, err := store.Create(ctx, tx, 100)
			require.NoError(t, err)

			hashes[i] = tx.TxIDChainHash()

			for idx := uint32(0); idx <= 2; idx++ {
				require.NoError(t, client.PutBins(nil, recordKey(t, store, hashes[i], idx), aerospike.NewBin(fields.Creating.String(), true)))
			}
		}

		return hashes
	}

	t.Run("a context cancelled during the first page write sends no more batches and clears no master", func(t *testing.T) {
		prevLimit := clearBatchKeys
		clearBatchKeys = 2

		t.Cleanup(func() { clearBatchKeys = prevLimit })

		hashes := flagged(t, 3)

		// Half the store's own batch timeout, so a batch that ignores the deadline keeps the longer one.
		limit := util.GetAerospikeBatchPolicy(store.settings).TotalTimeout / 2
		require.Greater(t, limit, 10*time.Second, "precondition: the deadline leaves time for the test")

		cancelCtx, cancel := context.WithTimeout(ctx, limit)
		defer cancel()

		var cancelled, afterCancel, overDeadline atomic.Int32

		store.batchOperateFn = func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			if cancelled.Load() > 0 {
				afterCancel.Add(1)
			}

			if policy.TotalTimeout <= 0 || policy.TotalTimeout > limit {
				overDeadline.Add(1)
			}

			applied := client.BatchOperate(policy, records)

			if writesPages := isBatchWrite(records[0]); writesPages && cancelled.Add(1) == 1 {
				cancel()
			}

			return applied
		}
		t.Cleanup(func() { store.batchOperateFn = nil })

		err := store.clearCreatingWithoutAttempt(cancelCtx, hashes)
		store.batchOperateFn = nil

		require.Equal(t, int32(1), cancelled.Load(), "the first page write cancelled the context, and it was the only write sent")
		require.Zero(t, afterCancel.Load(), "no batch is sent after the cancel")
		require.Zero(t, overDeadline.Load(), "no batch gets more time than the caller has left")
		require.ErrorIs(t, err, errors.ErrStorageError)
		require.ErrorIs(t, err, context.Canceled)

		for _, hash := range hashes {
			require.Truef(t, hasCreating(t, client, store, hash, 0), "the master of %s keeps creating", hash)
		}

		require.NoError(t, store.clearCreatingWithoutAttempt(ctx, hashes), "a repeat with a live context finishes the clear")

		for _, hash := range hashes {
			for idx := uint32(0); idx <= 2; idx++ {
				require.Falsef(t, hasCreating(t, client, store, hash, idx), "record %d of %s must lose creating", idx, hash)
			}
		}
	})

	// With the limit at two keys, batches 1 and 2 read the masters and batches 3 to 5 read the pages.
	for _, failAt := range []int32{1, 3} {
		t.Run(fmt.Sprintf("a read batch that fails (batch %d) sends no more batches and clears nothing", failAt), func(t *testing.T) {
			prevLimit := clearBatchKeys
			clearBatchKeys = 2

			t.Cleanup(func() { clearBatchKeys = prevLimit })

			hashes := flagged(t, 3)

			var sent atomic.Int32

			store.batchOperateFn = func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
				if sent.Add(1) == failAt {
					return aerospike.ErrNetwork
				}

				return client.BatchOperate(policy, records)
			}
			t.Cleanup(func() { store.batchOperateFn = nil })

			err := store.clearCreatingWithoutAttempt(ctx, hashes)
			store.batchOperateFn = nil

			require.ErrorIs(t, err, errors.ErrStorageError)
			require.Equal(t, failAt, sent.Load(), "no batch is sent after the failed read")

			for _, hash := range hashes {
				for idx := uint32(0); idx <= 2; idx++ {
					require.Truef(t, hasCreating(t, client, store, hash, idx), "record %d of %s keeps creating", idx, hash)
				}
			}
		})
	}

	t.Run("no hashes make no round trip", func(t *testing.T) {
		var batches atomic.Int32

		store.batchOperateFn = func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			batches.Add(1)

			return client.BatchOperate(policy, records)
		}
		t.Cleanup(func() { store.batchOperateFn = nil })

		require.NoError(t, store.clearCreatingWithoutAttempt(ctx, nil))
		require.Zero(t, batches.Load())
	})

	t.Run("a missing master stays missing", func(t *testing.T) {
		txHash := txWithOutputs(t, 2).TxIDChainHash()

		require.NoError(t, store.clearCreatingWithoutAttempt(ctx, []*chainhash.Hash{txHash}))

		ok, err := client.Exists(nil, recordKey(t, store, txHash, 0))
		require.NoError(t, err)
		require.False(t, ok, "the clear must not create a master")
	})
}

// TestClearLockedOnRecordsMultiMasterItem pins the master write: it deletes only
// `creating`, never creates or needlessly rewrites a master, and waits for every
// extra record of its transaction.
func TestClearLockedOnRecordsMultiMasterItem(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping Aerospike integration test in short mode")
	}

	ctx := context.Background()
	store, client := setupStoreForLockTest(t)
	store.utxoBatchSize = 4

	exists := func(t *testing.T, key *aerospike.Key) bool {
		ok, err := client.Exists(nil, key)
		require.NoError(t, err)

		return ok
	}

	create := func(t *testing.T, outputs int, masterCreating bool) *chainhash.Hash {
		tx := txWithOutputs(t, outputs)
		_, err := store.Create(ctx, tx, 100)
		require.NoError(t, err)

		if masterCreating {
			require.NoError(t, client.PutBins(nil, recordKey(t, store, tx.TxIDChainHash(), 0),
				aerospike.NewBin(fields.Creating.String(), true), aerospike.NewBin(fields.Locked.String(), true)))
		}

		return tx.TxIDChainHash()
	}

	t.Run("missing master stays missing", func(t *testing.T) {
		txHash := txWithOutputs(t, 2).TxIDChainHash()

		require.NoError(t, store.clearLockedOnRecordsMulti(context.Background(), []lockClearItem{{txID: txHash, master: true}}))
		require.False(t, exists(t, recordKey(t, store, txHash, 0)), "the clear must not create a master")
	})

	t.Run("master without creating is not rewritten", func(t *testing.T) {
		txHash := create(t, 2, false)

		before, err := client.Get(nil, recordKey(t, store, txHash, 0))
		require.NoError(t, err)

		require.NoError(t, store.clearLockedOnRecordsMulti(context.Background(), []lockClearItem{{txID: txHash, master: true}}))

		after, err := client.Get(nil, recordKey(t, store, txHash, 0))
		require.NoError(t, err)
		require.Equal(t, before.Generation, after.Generation, "a master without creating must not be written")
	})

	t.Run("master with creating loses only creating", func(t *testing.T) {
		txHash := create(t, 2, true)

		require.NoError(t, store.clearLockedOnRecordsMulti(context.Background(), []lockClearItem{{txID: txHash, master: true}}))
		require.False(t, hasCreating(t, client, store, txHash, 0), "the master must lose creating")

		rec, err := client.Get(nil, recordKey(t, store, txHash, 0))
		require.NoError(t, err)
		require.Equal(t, true, rec.Bins[fields.Locked.String()], "the master's locked is left to SetLocked")
	})

	// A create-first attempt owns such a master: its inputs may not be spent yet, so
	// only a roll-forward may open it.
	t.Run("master of a create-first attempt keeps creating", func(t *testing.T) {
		owned := []struct {
			name string
			bin  *aerospike.Bin
		}{
			{name: "an attempt token", bin: aerospike.NewBin(fields.Attempt.String(), []byte{7})},
			{name: "a rollback that began", bin: aerospike.NewBin(fields.RollingBack.String(), true)},
		}

		for _, tc := range owned {
			t.Run(tc.name, func(t *testing.T) {
				txHash := create(t, 2, true)
				require.NoError(t, client.PutBins(nil, recordKey(t, store, txHash, 0), tc.bin))

				require.NoError(t, store.clearLockedOnRecordsMulti(context.Background(), []lockClearItem{{txID: txHash, master: true}}))
				require.True(t, hasCreating(t, client, store, txHash, 0), "the master clear must not open a record that a create-first attempt owns")
			})
		}
	})

	t.Run("item without master leaves the master alone", func(t *testing.T) {
		txHash := create(t, 10, true)

		for idx := uint32(1); idx <= 2; idx++ {
			require.NoError(t, client.PutBins(nil, recordKey(t, store, txHash, idx), aerospike.NewBin(fields.Creating.String(), true)))
		}

		require.NoError(t, store.clearLockedOnRecordsMulti(context.Background(), []lockClearItem{{txID: txHash, childCount: 2}}))
		require.True(t, hasCreating(t, client, store, txHash, 0), "only an item that sets master clears the master")
		require.False(t, hasCreating(t, client, store, txHash, 2), "its extra records are cleared")
	})

	// The pages of a master that a create-first attempt owns are not yet the transaction's: the
	// attempt may not have spent its inputs and its rollback deletes them, whatever token a page holds.
	t.Run("pages of a master a create-first attempt owns keep creating", func(t *testing.T) {
		txHash := create(t, 10, true)
		require.NoError(t, client.PutBins(nil, recordKey(t, store, txHash, 0), aerospike.NewBin(fields.Attempt.String(), []byte{7})))

		for idx := uint32(1); idx <= 2; idx++ {
			require.NoError(t, client.PutBins(nil, recordKey(t, store, txHash, idx),
				aerospike.NewBin(fields.Creating.String(), true), aerospike.NewBin(fields.Locked.String(), true)))
		}

		require.NoError(t, client.PutBins(nil, recordKey(t, store, txHash, 2), aerospike.NewBin(fields.Attempt.String(), []byte{7})))

		for _, item := range []lockClearItem{{txID: txHash, childCount: 2}, {txID: txHash, childCount: 2, master: true}} {
			require.NoError(t, store.clearLockedOnRecordsMulti(context.Background(), []lockClearItem{item}))
			require.True(t, hasCreating(t, client, store, txHash, 1), "a page with no token stays closed")
			require.True(t, hasCreating(t, client, store, txHash, 2), "a page with the attempt's token stays closed")
			require.True(t, hasCreating(t, client, store, txHash, 0), "the owned master keeps creating")
		}

		rec, err := client.Get(nil, recordKey(t, store, txHash, 1))
		require.NoError(t, err)
		require.Equal(t, false, rec.Bins[fields.Locked.String()], "the lock of every page is cleared")
	})

	t.Run("pages of a missing master keep creating", func(t *testing.T) {
		txHash := create(t, 10, false)
		require.NoError(t, client.PutBins(nil, recordKey(t, store, txHash, 1), aerospike.NewBin(fields.Creating.String(), true)))

		_, err := client.Delete(nil, recordKey(t, store, txHash, 0))
		require.NoError(t, err)

		require.NoError(t, store.clearLockedOnRecordsMulti(context.Background(), []lockClearItem{{txID: txHash, childCount: 2}}))
		require.True(t, hasCreating(t, client, store, txHash, 1), "no master vouches for the page")
	})

	t.Run("finalized page of a create-first attempt is unlocked and the master cleared", func(t *testing.T) {
		txHash := create(t, 10, true)

		require.NoError(t, client.PutBins(nil, recordKey(t, store, txHash, 1),
			aerospike.NewBin(fields.Attempt.String(), []byte{7}), aerospike.NewBin(fields.Locked.String(), true)))

		require.NoError(t, store.clearLockedOnRecordsMulti(context.Background(), []lockClearItem{{txID: txHash, childCount: 2, master: true}}))
		require.False(t, hasCreating(t, client, store, txHash, 0), "a final page does not withhold the master")

		rec, err := client.Get(nil, recordKey(t, store, txHash, 1))
		require.NoError(t, err)
		require.Equal(t, false, rec.Bins[fields.Locked.String()])
	})

	// The master decides who owns the transaction. A page left creating under an old token by a
	// failed create is the transaction's once its master is final, and the mine must open it.
	t.Run("mine opens a page with a stale token under a final master", func(t *testing.T) {
		txHash := create(t, 10, false)

		require.NoError(t, client.PutBins(nil, recordKey(t, store, txHash, 2),
			aerospike.NewBin(fields.Creating.String(), true), aerospike.NewBin(fields.Attempt.String(), []byte{7})))

		_, err := store.SetMinedMulti(ctx, []*chainhash.Hash{txHash}, utxo.MinedBlockInfo{BlockID: 9, BlockHeight: 101, OnLongestChain: true})
		require.NoError(t, err)
		require.False(t, hasCreating(t, client, store, txHash, 2), "a page of a final master must be opened by the mine")
	})

	// The write that opens a page is filtered on the token the read saw: a page that an attempt
	// writes in between, as a transaction deleted and created again would have, stays closed, and the
	// failure is reported so that the mine is retried.
	t.Run("a page an attempt writes after the read stays closed", func(t *testing.T) {
		txHash := create(t, 10, true)
		require.NoError(t, client.PutBins(nil, recordKey(t, store, txHash, 1), aerospike.NewBin(fields.Creating.String(), true)))

		store.batchOperateFn = func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			err := client.BatchOperate(policy, records)

			if _, isRead := records[0].(*aerospike.BatchRead); isRead {
				require.NoError(t, client.PutBins(nil, recordKey(t, store, txHash, 1), aerospike.NewBin(fields.Attempt.String(), []byte{8})))
			}

			return err
		}

		t.Cleanup(func() { store.batchOperateFn = nil })

		err := store.clearLockedOnRecordsMulti(context.Background(), []lockClearItem{{txID: txHash, childCount: 2, master: true}})
		require.ErrorIs(t, err, errors.ErrStorageError)
		require.ErrorContains(t, err, txHash.String()+" records 1 (ResultCode: FILTERED_OUT")
		require.True(t, hasCreating(t, client, store, txHash, 1), "the page the attempt wrote stays closed")
		require.False(t, hasCreating(t, client, store, txHash, 2), "a page that did not change is opened")
		require.True(t, hasCreating(t, client, store, txHash, 0), "a page that stays closed withholds the master")
	})

	// bins picks the read batch that fails by the number of bins it reads: one for the extra
	// records, three for the masters. whole fails the batch, else only its first record.
	for name, tc := range map[string]struct {
		bins  int
		whole bool
	}{
		"the read of the extra records fails": {bins: 1, whole: true},
		"the read of a page fails":            {bins: 1},
		"the read of the masters fails":       {bins: 3, whole: true},
		"the read of the master fails":        {bins: 3},
	} {
		t.Run(name+": no page is opened", func(t *testing.T) {
			txHash := create(t, 10, false)
			require.NoError(t, client.PutBins(nil, recordKey(t, store, txHash, 1), aerospike.NewBin(fields.Creating.String(), true)))

			store.batchOperateFn = func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
				if read, isRead := records[0].(*aerospike.BatchRead); !isRead || len(read.BinNames) != tc.bins {
					return client.BatchOperate(policy, records)
				}

				timeout := &aerospike.AerospikeError{ResultCode: types.TIMEOUT}
				if tc.whole {
					return timeout
				}

				if err := client.BatchOperate(policy, records); err != nil {
					return err
				}

				records[0].BatchRec().Err = timeout

				return nil
			}

			t.Cleanup(func() { store.batchOperateFn = nil })

			err := store.clearLockedOnRecordsMulti(context.Background(), []lockClearItem{{txID: txHash, childCount: 2}})
			require.ErrorIs(t, err, errors.ErrStorageError)
			require.True(t, hasCreating(t, client, store, txHash, 1), "a master that was not read vouches for no page")
		})
	}

	t.Run("missing extra record keeps creating on the master", func(t *testing.T) {
		txHash := create(t, 10, true)

		_, err := client.Delete(nil, recordKey(t, store, txHash, 2))
		require.NoError(t, err)

		require.NoError(t, store.clearLockedOnRecordsMulti(context.Background(), []lockClearItem{{txID: txHash, childCount: 2, master: true}}))
		require.True(t, hasCreating(t, client, store, txHash, 0), "an incomplete transaction must keep creating on its master")
		require.False(t, exists(t, recordKey(t, store, txHash, 2)), "the missing extra record stays missing")
	})

	t.Run("one warning line per transaction with missing extra records", func(t *testing.T) {
		warnings := &warnCapture{}
		warnStore, _ := newSharedTestStore(t, warnings, test.CreateBaseTestSettings(t), "&externalStore=file://./data/external&block_retention=100")
		warnStore.utxoBatchSize = 4

		txHash := create(t, 13, true)

		for idx := uint32(1); idx <= 3; idx++ {
			_, err := client.Delete(nil, recordKey(t, store, txHash, idx))
			require.NoError(t, err)
		}

		require.NoError(t, warnStore.clearLockedOnRecordsMulti(context.Background(), []lockClearItem{{txID: txHash, childCount: 3, master: true}}))

		// The store's own goroutines log too; keep this function's lines.
		var lines []string

		for _, line := range warnings.Lines() {
			if strings.HasPrefix(line, "[clearLockedOnRecordsMulti]") {
				lines = append(lines, line)
			}
		}

		require.Equal(t, []string{"[clearLockedOnRecordsMulti][" + txHash.String() + "] extra records 1-3 are missing, so the master keeps its creating bin"}, lines)
	})

	t.Run("a missing extra record of an item carrying a DAH is warned", func(t *testing.T) {
		lastMissingPageWarn.Store(0)

		warnings := &warnCapture{}
		warnStore, _ := newSharedTestStore(t, warnings, test.CreateBaseTestSettings(t), "&externalStore=file://./data/external&block_retention=100")
		warnStore.utxoBatchSize = 4

		txHash := create(t, 13, false)

		for idx := uint32(2); idx <= 3; idx++ {
			_, err := client.Delete(nil, recordKey(t, store, txHash, idx))
			require.NoError(t, err)
		}

		before := missingPagesSkipped.Load()

		dah := pageDAH{carry: true, height: 1154, version: 1}
		require.NoError(t, warnStore.clearLockedOnRecordsMulti(context.Background(), []lockClearItem{{txID: txHash, childCount: 3, dah: dah}}))
		require.Equal(t, int64(2), missingPagesSkipped.Load()-before, "each missing extra record is counted")

		var lines []string

		for _, line := range warnings.Lines() {
			if strings.HasPrefix(line, "[clearLockedOnRecordsMulti] skipped pagination records") {
				lines = append(lines, line)
			}
		}

		require.Len(t, lines, 1)
		require.Contains(t, lines[0], txHash.String())
		require.Contains(t, lines[0], ": 2 in this call,")
	})

	t.Run("a failed batch with no record errors clears no master", func(t *testing.T) {
		first := create(t, 6, true)
		second := create(t, 6, true)

		// The writes happen, but a node failure leaves no per-record error to read.
		store.batchOperateFn = func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			if err := client.BatchOperate(policy, records); err != nil {
				return err
			}

			return &aerospike.AerospikeError{ResultCode: types.TIMEOUT}
		}

		t.Cleanup(func() { store.batchOperateFn = nil })

		err := store.clearLockedOnRecordsMulti(context.Background(), []lockClearItem{{txID: first, childCount: 1, master: true}, {txID: second, childCount: 1, master: true}})
		require.ErrorIs(t, err, errors.ErrStorageError)
		require.ErrorContains(t, err, "failed to clear locked flag")
		require.True(t, hasCreating(t, client, store, first, 0), "the first master must keep creating")
		require.True(t, hasCreating(t, client, store, second, 0), "the second master must keep creating")
	})

	t.Run("a one-record batch that fails whole still names its record", func(t *testing.T) {
		txHash := create(t, 6, true)
		require.NoError(t, client.PutBins(nil, recordKey(t, store, txHash, 1), aerospike.NewBin(fields.Creating.String(), true)))

		// A node with one record of the batch runs it as a single command, which
		// returns the record's error as the batch's error too.
		store.batchOperateFn = func(_ *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			timeout := &aerospike.AerospikeError{ResultCode: types.TIMEOUT}
			records[0].BatchRec().Err = timeout

			return timeout
		}

		t.Cleanup(func() { store.batchOperateFn = nil })

		err := store.clearLockedOnRecordsMulti(context.Background(), []lockClearItem{{txID: txHash, childCount: 1, master: true}})
		require.ErrorIs(t, err, errors.ErrStorageError)
		require.ErrorContains(t, err, txHash.String()+" records 1 (ResultCode: TIMEOUT)")
		require.True(t, hasCreating(t, client, store, txHash, 0), "the master must keep creating after a failed batch")
	})
}

// TestFailedClearsError checks the clear error's record ranges and its byte
// budget, including one transaction whose failed records are all scattered.
func TestFailedClearsError(t *testing.T) {
	timeout := &aerospike.AerospikeError{ResultCode: types.TIMEOUT}
	busy := &aerospike.AerospikeError{ResultCode: types.KEY_BUSY}
	tx := &chainhash.Hash{0x01}

	t.Run("a record named twice is counted once", func(t *testing.T) {
		store := newTestStoreForGet(t)

		err := store.failedClearsError([]failedClear{{tx, 1, timeout}, {tx, 1, timeout}})
		require.ErrorContains(t, err, "failed to clear 1 records: "+tx.String()+" records 1 (ResultCode: TIMEOUT)")
	})

	t.Run("missing record warnings cap ranges and transactions", func(t *testing.T) {
		store := newTestStoreForGet(t)
		warnings := &warnCapture{}
		store.logger = warnings

		items := make([]lockClearItem, 12)
		missing := make(map[int][]uint32, 12)

		for n := range items {
			items[n] = lockClearItem{txID: &chainhash.Hash{byte(n + 1)}, childCount: 1, master: true}
			missing[n] = []uint32{1}
		}

		// 101 scattered records on the first transaction: 101 ranges, 50 named.
		missing[0] = nil
		for idx := uint32(1); idx <= 201; idx += 2 {
			missing[0] = append(missing[0], idx)
		}

		store.warnMissingExtraRecords(items, missing)

		lines := warnings.Lines()
		require.Len(t, lines, 11)
		require.Contains(t, lines[0], ",99 and 51 more ranges are missing")
		require.Equal(t, "[clearLockedOnRecordsMulti] 2 more transactions have missing extra records and keep creating on their master: "+
			items[10].txID.String()+"; "+items[11].txID.String()+" (and 0 not named)", lines[10])
	})

	t.Run("ranges per result code", func(t *testing.T) {
		store := newTestStoreForGet(t)

		err := store.failedClearsError([]failedClear{
			{tx, 3, timeout}, {tx, 1, timeout}, {tx, 2, timeout}, {tx, 5, timeout}, {tx, 4, busy},
		})
		require.ErrorIs(t, err, errors.ErrStorageError)
		require.ErrorContains(t, err, "failed to clear 5 records: "+tx.String()+" records 1-3,5 (ResultCode: TIMEOUT); "+tx.String()+" records 4 (ResultCode: KEY_BUSY)")
		require.NotContains(t, err.Error(), "logged as warnings")
	})

	t.Run("scattered failures stay within the budget", func(t *testing.T) {
		store := newTestStoreForGet(t)
		warnings := &warnCapture{}
		store.logger = warnings

		// Every other record of one transaction fails: 20000 separate ranges.
		failed := make([]failedClear, 0, 20000)
		for i := uint32(1); i <= 40000; i += 2 {
			failed = append(failed, failedClear{txID: tx, idx: i, cause: timeout})
		}

		err := store.failedClearsError(failed)
		require.ErrorContains(t, err, "failed to clear 20000 records: "+tx.String()+" records 1,3,5,")

		// A piece holds 50 ranges: the first ends at record 99, the next starts at 101.
		require.ErrorContains(t, err, ",99 (ResultCode: TIMEOUT); "+tx.String()+" records 101,")

		// The names in the error and in each warning line stay within the budget,
		// and the error counts how many of the 400 pieces it leaves out.
		_, names, _ := strings.Cut(err.Error(), "failed to clear 20000 records: ")
		names, _, _ = strings.Cut(names, "; and ")
		require.LessOrEqual(t, len(names), maxClearErrorBytes)

		inError := strings.Count(names, " records ")
		require.ErrorContains(t, err, fmt.Sprintf("; and %d more pieces, logged as warnings", 400-inError))

		// Every record the error leaves out is in a warning line within the budget.
		require.NotEmpty(t, warnings.Lines())

		all := err.Error()
		for _, line := range warnings.Lines() {
			_, lineNames, found := strings.Cut(line, "not named in the returned error: ")
			require.True(t, found)
			require.LessOrEqual(t, len(lineNames), maxClearErrorBytes)

			all += line
		}

		// Every failed index is named exactly once across the error and the warnings.
		seen := make(map[string]int)
		for _, m := range regexp.MustCompile(`records ([0-9,]+) \(`).FindAllStringSubmatch(all, -1) {
			for _, idx := range strings.Split(m[1], ",") {
				seen[idx]++
			}
		}

		require.Len(t, seen, len(failed))

		for _, f := range failed {
			require.Equalf(t, 1, seen[strconv.FormatUint(uint64(f.idx), 10)], "record %d", f.idx)
		}
	})

	t.Run("pieces pack up to exactly the budget", func(t *testing.T) {
		first := strings.Repeat("a", 1000)
		fits := strings.Repeat("b", maxClearErrorBytes-len(first)-len("; "))

		packed, rest := packClearPieces([]string{first, fits})
		require.Empty(t, rest, "a piece that brings the total to exactly the budget is packed")
		require.Len(t, packed, maxClearErrorBytes)

		packed, rest = packClearPieces([]string{first, fits + "b"})
		require.Equal(t, first, packed, "one byte over starts the next group")
		require.Len(t, rest, 1)
	})

	t.Run("a long non-Aerospike reason is cut", func(t *testing.T) {
		store := newTestStoreForGet(t)

		long := errors.NewProcessingError("start of the failure " + strings.Repeat("x", 64<<10) + " end")
		err := store.failedClearsError([]failedClear{{tx, 1, long}})
		require.ErrorContains(t, err, " records 1 ("+long.Error()[:256]+"...)", "the reason keeps the first 256 bytes")

		short := errors.NewProcessingError("short")
		require.Equal(t, short.Error(), clearFailureReason(short), "a reason under the limit is kept whole")

		exact := errors.NewProcessingError("")
		exact = errors.NewProcessingError(strings.Repeat("y", 256-len(exact.Error())))
		require.Len(t, exact.Error(), 256)
		require.Equal(t, exact.Error(), clearFailureReason(exact), "a reason of exactly 256 bytes is kept whole")
	})
}

// warnCapture is a test logger that keeps each warning line. A store's
// background goroutines may log while the test reads, so it locks.
type warnCapture struct {
	ulogger.TestLogger
	mu    sync.Mutex
	lines []string
}

func (w *warnCapture) Warnf(format string, args ...interface{}) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.lines = append(w.lines, fmt.Sprintf(format, args...))
}

// Lines returns the warning lines kept so far.
func (w *warnCapture) Lines() []string {
	w.mu.Lock()
	defer w.mu.Unlock()

	return slices.Clone(w.lines)
}

// TestApplyLockClearWorkReportsEveryFailure checks that a failed read of the
// extra record count, a failed clear and a failed unlock all reach the caller.
func TestApplyLockClearWorkReportsEveryFailure(t *testing.T) {
	t.Parallel()

	if testing.Short() {
		t.Skip("Skipping Aerospike integration test in short mode")
	}

	store, _ := setupStoreForLockTestOwnServer(t)

	txID := chainhash.Hash{0x01}
	other := chainhash.Hash{0x02}

	// Every Aerospike call fails once the client is closed.
	store.client.Close()

	t.Run("clear fails alone", func(t *testing.T) {
		err := store.applyLockClearWork(context.Background(), lockClearWork{
			items: []lockClearItem{{txID: &txID, childCount: 1}},
		})
		require.ErrorContains(t, err, "[clearLockedOnRecordsMulti] failed to clear locked flag")
	})

	t.Run("master clear fails alone", func(t *testing.T) {
		err := store.applyLockClearWork(context.Background(), lockClearWork{
			items: []lockClearItem{{txID: &txID, master: true}},
		})
		require.ErrorIs(t, err, errors.ErrStorageError)
		require.ErrorContains(t, err, "[clearLockedOnRecordsMulti] failed to clear creating on 1 master records")
	})

	t.Run("read, clear and unlock all fail", func(t *testing.T) {
		err := store.applyLockClearWork(context.Background(), lockClearWork{
			items:      []lockClearItem{{txID: &txID, childCount: 1}},
			fullUnlock: []chainhash.Hash{other},
		})
		require.ErrorContains(t, err, "readExtraRecordCounts")
		require.ErrorContains(t, err, "clearLockedOnRecordsMulti")
		require.ErrorContains(t, err, "setLocked")
	})
}

// TestSetMinedMultiRepeatReportsOlderBlocks checks that marking a record mined again in the same
// block still reports the blocks it was mined in before, which the double-spend check reads.
func TestSetMinedMultiRepeatReportsOlderBlocks(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping Aerospike integration test in short mode")
	}

	for _, tc := range []struct {
		name        string
		expressions bool
	}{
		{name: "lua"},
		{name: "expressions", expressions: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			tSettings := test.CreateBaseTestSettings(t)
			tSettings.Aerospike.EnableSetMinedFilterExpressions = tc.expressions

			store, client := newSharedTestStore(t, ulogger.NewErrorTestLogger(t), tSettings, "&externalStore=file://./data/external&block_retention=100")

			tx := txWithOutputs(t, 2)
			_, err := store.Create(ctx, tx, 100)
			require.NoError(t, err)

			hashes := []*chainhash.Hash{tx.TxIDChainHash()}
			older := utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 100, OnLongestChain: true}
			this := utxo.MinedBlockInfo{BlockID: 8, BlockHeight: 101, OnLongestChain: true}

			_, err = store.SetMinedMulti(ctx, hashes, older)
			require.NoError(t, err)

			ids, err := store.SetMinedMulti(ctx, hashes, this)
			require.NoError(t, err)
			require.ElementsMatch(t, []uint32{7, 8}, ids[*tx.TxIDChainHash()])

			ids, err = store.SetMinedMulti(ctx, hashes, this)
			require.NoError(t, err)
			require.ElementsMatch(t, []uint32{7, 8}, ids[*tx.TxIDChainHash()], "a repeat must still report block 7")

			// The same repeat beside a missing record, as setMined resends a failed batch.
			missing := &chainhash.Hash{0xDE, 0xAD, 0xBE, 0xEF}
			ids, err = store.SetMinedMulti(ctx, append(hashes, missing), this)
			require.ErrorIs(t, err, errors.ErrTxNotFound)
			require.ElementsMatch(t, []uint32{7, 8}, ids[*tx.TxIDChainHash()], "a repeat must still report block 7")

			if !tc.expressions {
				return
			}

			// A record that is gone when its block ids are read is reported not found, with no list.
			store.batchOperateFn = func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
				if err := client.BatchOperate(policy, records); err != nil {
					return err
				}

				for _, r := range records {
					if read, ok := r.(*aerospike.BatchRead); ok && slices.Equal(read.BinNames, []string{fields.BlockIDs.String()}) {
						r.BatchRec().Err = &aerospike.AerospikeError{ResultCode: types.KEY_NOT_FOUND_ERROR}
					}
				}

				return nil
			}

			t.Cleanup(func() { store.batchOperateFn = nil })

			ids, err = store.SetMinedMulti(ctx, hashes, this)
			require.ErrorIs(t, err, errors.ErrTxNotFound)
			require.NotContains(t, ids, *tx.TxIDChainHash())
		})
	}
}

// TestSetMinedMultiKeepsTheStorageCodeOfAFailedCleanup checks that a cleanup
// failure after a successful mined update leaves SetMinedMulti as a StorageError,
// so legacy sync keeps the block for a retry instead of rejecting it.
func TestSetMinedMultiKeepsTheStorageCodeOfAFailedCleanup(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping Aerospike integration test in short mode")
	}

	for _, tc := range []struct {
		name        string
		expressions bool
		sibling     bool // a never-created hash in the batch, so the mined update fails too
		cleanup     string
		// fail is the cleanup's batch seam; nil fails every cleanup batch whole.
		fail func(client *uaerospike.Client) func(*aerospike.BatchPolicy, []aerospike.BatchRecordIfc) aerospike.Error
		// records is how the error must name the records that failed one by one; "" skips the check.
		records string
	}{
		{name: "lua: the clear of the extra records fails", cleanup: "clearLockedOnRecordsMulti"},
		{name: "expressions: the extra record count read of a FILTERED_OUT tx fails", expressions: true, cleanup: "readExtraRecordCounts"},
		{name: "lua: the clear fails beside a failed sibling", sibling: true, cleanup: "clearLockedOnRecordsMulti"},
		{name: "expressions: the count read fails beside a failed sibling", expressions: true, sibling: true, cleanup: "readExtraRecordCounts"},
		{name: "lua: each record of the clear fails on its own", cleanup: "clearLockedOnRecordsMulti", fail: failClearRecords, records: " records 1-2 (ResultCode: TIMEOUT)"},
		{name: "expressions: only the unlock of a FILTERED_OUT tx fails", expressions: true, cleanup: "applyLockClearWork", fail: failAfterReadAndClear},
		{name: "expressions: only the page clear fails beside a failed sibling", expressions: true, sibling: true, cleanup: "clearLockedOnRecordsMulti", fail: failPageClear},
		{name: "expressions: only the stored block id read fails beside a failed sibling", expressions: true, sibling: true, cleanup: "readStoredBlockIDs", fail: failStoredBlockIDRead},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			logger := ulogger.NewErrorTestLogger(t)
			tSettings := test.CreateBaseTestSettings(t)
			tSettings.Aerospike.EnableSetMinedFilterExpressions = tc.expressions

			store, client := newSharedTestStore(t, logger, tSettings, "&externalStore=file://./data/external&block_retention=100")
			store.utxoBatchSize = 4

			tx := txWithOutputs(t, 10)
			_, err := store.Create(ctx, tx, 100, utxo.WithLocked(true))
			require.NoError(t, err)

			hashes := []*chainhash.Hash{tx.TxIDChainHash()}
			info := utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 100, OnLongestChain: true}

			if tc.expressions {
				// The first mine stores the blockID, so the next write is FILTERED_OUT.
				_, err = store.SetMinedMulti(ctx, hashes, info)
				require.NoError(t, err)
			}

			missing := &chainhash.Hash{0xDE, 0xAD, 0xBE, 0xEF}
			if tc.sibling {
				hashes = append(hashes, missing)
			}

			// The mined update calls the client directly. The cleanup batches go through this seam, and so
			// does the pre-flight read of the creating state, which is let through: only the cleanup fails.
			fail := errorOperate()
			if tc.fail != nil {
				fail = tc.fail(client)
			}

			store.batchOperateFn = func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
				if isCreatingStateRead(records) {
					return client.BatchOperate(policy, records)
				}

				return fail(policy, records)
			}

			t.Cleanup(func() { store.batchOperateFn = nil })

			_, err = store.SetMinedMulti(ctx, hashes, info)
			require.ErrorIs(t, err, errors.ErrStorageError)
			require.ErrorContains(t, err, tc.cleanup)

			require.False(t, utxo.SetMinedOnlyMissing(err), "an extra record may still be locked, so the error must not say only records are missing")

			if tc.sibling {
				require.ErrorContains(t, err, missing.String(), "the sibling's failure must survive the cleanup's")
			}

			if tc.records != "" {
				require.ErrorContains(t, err, tx.TxIDChainHash().String()+tc.records, "every failed record must reach the caller")
			}

			// Quick validation's wrap, which legacy sync's park reads as retry-later.
			err = errors.NewProcessingError("[createAndSpendUTXOsForBatch] failed to update mined info",
				utxo.SetMinedMultiChunked(ctx, logger, store, hashes, info, 10, 1))
			require.True(t, errors.IsTransientLocalError(err), "got %v", err)
		})
	}
}

// isCreatingStateRead reports whether a batch is the pre-flight's read of the creating state.
func isCreatingStateRead(records []aerospike.BatchRecordIfc) bool {
	for _, record := range records {
		read, ok := record.(*aerospike.BatchRead)
		if !ok || !slices.Equal(read.BinNames, creatingReadBins) {
			return false
		}
	}

	return len(records) > 0
}

// failClearRecords runs each batch for real, then marks every written record
// as timed out, so the batch succeeds and each record fails on its own.
func failClearRecords(client *uaerospike.Client) func(*aerospike.BatchPolicy, []aerospike.BatchRecordIfc) aerospike.Error {
	return func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
		if err := client.BatchOperate(policy, records); err != nil {
			return err
		}

		for _, r := range records {
			if _, isWrite := r.(*aerospike.BatchWrite); isWrite {
				r.BatchRec().Err = &aerospike.AerospikeError{ResultCode: types.TIMEOUT}
			}
		}

		return nil
	}
}

// failPageClear fails every batch made only of record writes, which is the clear of the extra
// records, and runs the reads and the unlock for real.
func failPageClear(client *uaerospike.Client) func(*aerospike.BatchPolicy, []aerospike.BatchRecordIfc) aerospike.Error {
	return func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
		for _, r := range records {
			if _, isWrite := r.(*aerospike.BatchWrite); !isWrite {
				return client.BatchOperate(policy, records)
			}
		}

		return &aerospike.AerospikeError{ResultCode: types.TIMEOUT}
	}
}

// failStoredBlockIDRead fails the read of the stored block ids and runs every other batch for real.
func failStoredBlockIDRead(client *uaerospike.Client) func(*aerospike.BatchPolicy, []aerospike.BatchRecordIfc) aerospike.Error {
	return func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
		for _, r := range records {
			read, isRead := r.(*aerospike.BatchRead)
			if !isRead || len(read.BinNames) != 1 || read.BinNames[0] != fields.BlockIDs.String() {
				return client.BatchOperate(policy, records)
			}
		}

		return &aerospike.AerospikeError{ResultCode: types.TIMEOUT}
	}
}

// failAfterReadAndClear lets the first four cleanup batches of a FILTERED_OUT tx
// run for real (the count read, the reads of the extra records and of the master,
// then the clear) and fails every later one, which is SetLocked's unlock.
func failAfterReadAndClear(client *uaerospike.Client) func(*aerospike.BatchPolicy, []aerospike.BatchRecordIfc) aerospike.Error {
	var calls atomic.Int32

	return func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
		if calls.Add(1) <= 4 {
			return client.BatchOperate(policy, records)
		}

		return &aerospike.AerospikeError{ResultCode: types.TIMEOUT}
	}
}

// TestSetMinedMultiKeepsTheStorageCodeOfAFailedCreatingRead checks that a failed
// pre-flight read of the creating state leaves SetMinedMulti as a StorageError,
// so legacy sync keeps the block for a retry instead of rejecting it. Nothing is
// marked mined before the read succeeds, and the retry completes the call.
func TestSetMinedMultiKeepsTheStorageCodeOfAFailedCreatingRead(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping Aerospike integration test in short mode")
	}

	for _, tc := range []struct {
		name        string
		expressions bool
		// fail is what the seam does to the read of the creating state.
		fail func() func(*aerospike.BatchPolicy, []aerospike.BatchRecordIfc) aerospike.Error
	}{
		{name: "lua: the batch of the read fails", fail: errorOperate},
		{name: "lua: every record of the read fails", fail: timeoutEveryRecord},
		{name: "expressions: the batch of the read fails", expressions: true, fail: errorOperate},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			logger := ulogger.NewErrorTestLogger(t)
			tSettings := test.CreateBaseTestSettings(t)
			tSettings.Aerospike.EnableSetMinedFilterExpressions = tc.expressions

			store, client := newSharedTestStore(t, logger, tSettings, "&externalStore=file://./data/external&block_retention=100")

			tx := txWithOutputs(t, 2)
			_, err := store.Create(ctx, tx, 100)
			require.NoError(t, err)

			hashes := []*chainhash.Hash{tx.TxIDChainHash()}
			info := utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 100, OnLongestChain: true}

			fail := tc.fail()

			store.batchOperateFn = func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
				if isCreatingStateRead(records) {
					return fail(policy, records)
				}

				return client.BatchOperate(policy, records)
			}

			t.Cleanup(func() { store.batchOperateFn = nil })

			_, err = store.SetMinedMulti(ctx, hashes, info)
			require.ErrorIs(t, err, errors.ErrStorageError)
			require.ErrorContains(t, err, "read of the creating state")

			// Quick validation's wrap, which legacy sync's park reads as retry-later.
			err = errors.NewProcessingError("[createAndSpendUTXOsForBatch] failed to update mined info",
				utxo.SetMinedMultiChunked(ctx, logger, store, hashes, info, 10, 1))
			require.True(t, errors.IsTransientLocalError(err), "got %v", err)

			got, err := store.Get(ctx, tx.TxIDChainHash(), fields.BlockIDs)
			require.NoError(t, err)
			require.Empty(t, got.BlockIDs, "the pre-flight fails closed: nothing is marked mined while the creating state is not read")

			store.batchOperateFn = nil

			_, err = store.SetMinedMulti(ctx, hashes, info)
			require.NoError(t, err, "the retry completes once the store answers")

			got, err = store.Get(ctx, tx.TxIDChainHash(), fields.BlockIDs)
			require.NoError(t, err)
			require.Equal(t, []uint32{7}, got.BlockIDs)
		})
	}
}

// TestSetMinedMultiKeepsTheStorageCodeOfAFailedCreatingGet checks that a failed
// pre-flight get of a creating record leaves SetMinedMulti as a StorageError, so
// legacy sync keeps the block for a retry instead of rejecting it. The record
// stays creating and is not marked mined, and the retry completes both.
func TestSetMinedMultiKeepsTheStorageCodeOfAFailedCreatingGet(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping Aerospike integration test in short mode")
	}

	for _, tc := range []struct {
		name string
		// fail is what the seam does to the get of the creating record.
		fail func() func(*aerospike.BatchPolicy, []aerospike.BatchRecordIfc) aerospike.Error
	}{
		{name: "the batch of the get fails", fail: errorOperate},
		{name: "the record of the get fails", fail: timeoutEveryRecord},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			logger := ulogger.NewErrorTestLogger(t)
			tSettings := test.CreateBaseTestSettings(t)

			store, client := newSharedTestStore(t, logger, tSettings, "&externalStore=file://./data/external&block_retention=100")

			parent := txWithOutputs(t, 1)
			_, err := store.Create(ctx, parent, 100)
			require.NoError(t, err)

			// A record that a create-first attempt wrote and did not complete.
			child := bt.NewTx()
			require.NoError(t, child.From(parent.TxIDChainHash().String(), 0,
				parent.Outputs[0].LockingScript.String(), parent.Outputs[0].Satoshis))
			require.NoError(t, child.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", parent.Outputs[0].Satoshis/3))

			_, err = store.Create(ctx, child, 101, utxo.WithCreating(true))
			require.NoError(t, err)

			hash := child.TxIDChainHash()
			hashes := []*chainhash.Hash{hash}
			info := utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 101, OnLongestChain: true}

			fail := tc.fail()

			// The get of the creating record is the only read of the call that is not the read of the
			// creating state.
			store.batchOperateFn = func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
				if _, isRead := records[0].(*aerospike.BatchRead); isRead && !isCreatingStateRead(records) {
					return fail(policy, records)
				}

				return client.BatchOperate(policy, records)
			}

			t.Cleanup(func() { store.batchOperateFn = nil })

			_, err = store.SetMinedMulti(ctx, hashes, info)
			require.ErrorIs(t, err, errors.ErrStorageError)
			require.ErrorContains(t, err, "get tx "+hash.String())

			// Quick validation's wrap, which legacy sync's park reads as retry-later.
			err = errors.NewProcessingError("[createAndSpendUTXOsForBatch] failed to update mined info",
				utxo.SetMinedMultiChunked(ctx, logger, store, hashes, info, 10, 1))
			require.True(t, errors.IsTransientLocalError(err), "got %v", err)

			store.batchOperateFn = nil

			got, err := store.Get(ctx, hash, fields.Creating, fields.BlockIDs)
			require.NoError(t, err)
			require.True(t, got.Creating, "the pre-flight fails closed: the record is not completed while its get fails")
			require.Empty(t, got.BlockIDs, "the pre-flight fails closed: nothing is marked mined while the get fails")

			_, err = store.SetMinedMulti(ctx, hashes, info)
			require.NoError(t, err, "the retry completes once the store answers")

			got, err = store.Get(ctx, hash, fields.Creating, fields.BlockIDs)
			require.NoError(t, err)
			require.False(t, got.Creating, "the retry rolls the record forward")
			require.Equal(t, []uint32{7}, got.BlockIDs)
		})
	}
}

// TestProcessBatchResultsForSetMinedKeepsTheStorageCodeOfAFailedIncrement checks
// that a failed spent-extra-records increment after a successful mine reaches
// the caller as a StorageError, so legacy sync keeps the block for a retry.
func TestProcessBatchResultsForSetMinedKeepsTheStorageCodeOfAFailedIncrement(t *testing.T) {
	for _, tc := range []struct {
		name string
		fail func() func(*aerospike.BatchPolicy, []aerospike.BatchRecordIfc) aerospike.Error
	}{
		{name: "the whole batch fails", fail: errorOperate},
		{name: "every record of a successful batch fails", fail: timeoutEveryRecord},
	} {
		t.Run(tc.name, func(t *testing.T) {
			processBatchResultsWithFailedFollowUps(t, tc.fail())
		})
	}
}

func processBatchResultsWithFailedFollowUps(t *testing.T, fail func(*aerospike.BatchPolicy, []aerospike.BatchRecordIfc) aerospike.Error) {
	t.Helper()

	s := newTestStoreForSetMinedExpressions(t)
	s.batchOperateFn = fail

	hash := &chainhash.Hash{0xCC}
	rec := newFakeBatchWrite(t, hash)
	rec.BatchRec().Record = &aerospike.Record{Bins: aerospike.BinMap{
		LuaSuccess.String(): map[interface{}]interface{}{
			"status": "OK",
			"signal": string(LuaSignalAllSpent),
		},
	}}

	// A second tx whose child DAH unset fails too: both follow-up errors must reach the caller.
	unsetHash := &chainhash.Hash{0xCD}
	unsetRec := newFakeBatchWrite(t, unsetHash)
	unsetRec.BatchRec().Record = &aerospike.Record{Bins: aerospike.BinMap{
		LuaSuccess.String(): map[interface{}]interface{}{
			"status":     "OK",
			"signal":     string(LuaSignalDAHUnset),
			"childCount": 1,
		},
	}}

	_, _, err := s.processBatchResultsForSetMined(context.Background(), []aerospike.BatchRecordIfc{rec, unsetRec},
		[]*chainhash.Hash{hash, unsetHash}, utxo.MinedBlockInfo{BlockID: 1, BlockHeight: 100})
	require.ErrorIs(t, err, errors.ErrStorageError)
	require.ErrorContains(t, err, "IncrementSpentRecordsMulti")
	require.ErrorContains(t, err, "SetDAHForChildRecordsMulti")
}

// The Lua route's error says only records are missing when every failure is a missing record and its
// follow-up writes all finished, and not beside any other failure.
func TestProcessBatchResultsForSetMinedMarksOnlyMissing(t *testing.T) {
	for _, tc := range []struct {
		name         string
		timedOut     bool // a second record times out
		failFollowUp bool // a second record's follow-up write fails
		onlyMissing  bool
	}{
		{name: "a missing record alone", onlyMissing: true},
		{name: "a missing record beside a timed-out one", timedOut: true},
		{name: "a missing record beside a failed follow-up write", failFollowUp: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newTestStoreForSetMinedExpressions(t)
			s.batchOperateFn = errorOperate()

			missing := &chainhash.Hash{0xA1}
			missingRec := newFakeBatchWrite(t, missing)
			missingRec.BatchRec().Err = &aerospike.AerospikeError{ResultCode: types.KEY_NOT_FOUND_ERROR}

			records, hashes := []aerospike.BatchRecordIfc{missingRec}, []*chainhash.Hash{missing}

			other := &chainhash.Hash{0xA2}
			otherRec := newFakeBatchWrite(t, other)

			switch {
			case tc.timedOut:
				otherRec.BatchRec().Err = &aerospike.AerospikeError{ResultCode: types.TIMEOUT}
			case tc.failFollowUp:
				otherRec.BatchRec().Record = &aerospike.Record{Bins: aerospike.BinMap{
					LuaSuccess.String(): map[interface{}]interface{}{"status": "OK", "signal": string(LuaSignalAllSpent)},
				}}
			}

			if tc.timedOut || tc.failFollowUp {
				records, hashes = append(records, otherRec), append(hashes, other)
			}

			_, _, err := s.processBatchResultsForSetMined(context.Background(), records, hashes, utxo.MinedBlockInfo{BlockID: 1, BlockHeight: 100})
			require.ErrorIs(t, err, errors.ErrTxNotFound)
			require.Equal(t, tc.onlyMissing, utxo.SetMinedOnlyMissing(err), "%v", err)
		})
	}
}

// timeoutEveryRecord reports the batch as sent and every record in it as timed out.
func timeoutEveryRecord() func(*aerospike.BatchPolicy, []aerospike.BatchRecordIfc) aerospike.Error {
	return func(_ *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
		for _, r := range records {
			r.BatchRec().Err = &aerospike.AerospikeError{ResultCode: types.TIMEOUT}
		}

		return nil
	}
}

// TestLuaPageDAH pins that a setMined reply with the master's version carries its DAH (or a clear) to
// the lock-clear write, and that a reply with no version, as from a native-op server, carries nothing.
func TestLuaPageDAH(t *testing.T) {
	for _, tc := range []struct {
		name string
		res  LuaMapResponse
		want pageDAH
	}{
		{name: "page state with a DAH", res: LuaMapResponse{DeleteAtHeight: 1154, HasDeleteAtHeight: true, DAHVersion: 3, HasDAHVersion: true},
			want: pageDAH{carry: true, height: 1154, version: 3}},
		{name: "page state without a DAH clears", res: LuaMapResponse{DAHVersion: 4, HasDAHVersion: true},
			want: pageDAH{carry: true, version: 4}},
		{name: "DAH set signal without a version", res: LuaMapResponse{Signal: LuaSignalDAHSet, DeleteAtHeight: 1154, HasDeleteAtHeight: true}},
		{name: "no page state and no signal", res: LuaMapResponse{ChildCount: 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, luaPageDAH(&tc.res))
		})
	}
}

// TestMasterPageDAH pins that a non-external master carries nothing and a master with no version bin
// counts as version 0.
func TestMasterPageDAH(t *testing.T) {
	height := uint32(1154)

	require.Equal(t, pageDAH{}, masterPageDAH(false, &height, dahVersion{value: 2, known: true}))
	require.Equal(t, pageDAH{carry: true, height: height}, masterPageDAH(true, &height, dahVersion{}))
	require.Equal(t, pageDAH{carry: true, version: 5}, masterPageDAH(true, nil, dahVersion{value: 5, known: true}))
}

// TestPageDAHOps pins how many operations a page write carries: none without carry, and the two
// conditional writes with it, for a set and for a clear.
func TestPageDAHOps(t *testing.T) {
	require.Empty(t, pageDAH{}.ops())
	require.Len(t, pageDAH{carry: true, height: 1154, version: 2}.ops(), 2)
	require.Len(t, pageDAH{carry: true, version: 2}.ops(), 2)
}

// TestSetMinedResultsCarryPageDAH pins that both result processors put the master's DAH on the
// lock-clear item of a mine for the repair, only when retention is on and the version is known.
func TestSetMinedResultsCarryPageDAH(t *testing.T) {
	hash := &chainhash.Hash{0xEE}
	info := utxo.MinedBlockInfo{BlockID: 1, BlockHeight: 1000}
	carried := pageDAH{carry: true, height: 1154, version: 3}

	luaReply := func(withVersion bool) func(t *testing.T) aerospike.BatchRecordIfc {
		return func(t *testing.T) aerospike.BatchRecordIfc {
			reply := map[interface{}]interface{}{
				"status": "OK", "signal": string(LuaSignalDAHSet), "blockIDs": []interface{}{1},
				"childCount": 1, "deleteAtHeight": 1154,
			}
			if withVersion {
				reply["dahVer"] = 3
			}

			rec := newFakeBatchWrite(t, hash)
			rec.BatchRec().Record = &aerospike.Record{Bins: aerospike.BinMap{LuaSuccess.String(): reply}}

			return rec
		}
	}
	luaRecord := luaReply(true)
	luaClear := func(t *testing.T) aerospike.BatchRecordIfc {
		rec := newFakeBatchWrite(t, hash)
		rec.BatchRec().Record = &aerospike.Record{Bins: aerospike.BinMap{LuaSuccess.String(): map[interface{}]interface{}{
			"status": "OK", "signal": string(LuaSignalDAHUnset), "blockIDs": []interface{}{1}, "childCount": 1, "dahVer": 4,
		}}}

		return rec
	}

	expressionsRecord := func(withVersion bool) func(t *testing.T) aerospike.BatchRecordIfc {
		return func(t *testing.T) aerospike.BatchRecordIfc {
			bins := aerospike.BinMap{
				fields.BlockIDs.String():       []interface{}{1},
				fields.External.String():       true,
				fields.TotalExtraRecs.String(): 1,
				fields.DeleteAtHeight.String(): []interface{}{nil, 1154},
			}
			if withVersion {
				bins[fields.DAHVersion.String()] = 3
			}

			rec := newFakeBatchWrite(t, hash)
			rec.BatchRec().Record = &aerospike.Record{Bins: bins}

			return rec
		}
	}

	for _, tc := range []struct {
		name        string
		expressions bool
		retention   uint32
		record      func(t *testing.T) aerospike.BatchRecordIfc
		want        pageDAH
		unset       bool // an unmine, which makes no lock-clear item
	}{
		{name: "lua, retention on", retention: 10, record: luaRecord, want: carried},
		{name: "lua, reply without a version (native ops)", retention: 10, record: luaReply(false), want: pageDAH{}},
		{name: "lua, clear signal with a version", retention: 10, record: luaClear, want: pageDAH{carry: true, version: 4}},
		{name: "lua unmine, clear signal with a version", retention: 10, record: luaClear, unset: true},
		{name: "lua, retention off", record: luaRecord, want: pageDAH{}},
		{name: "expressions, version read", expressions: true, retention: 10, record: expressionsRecord(true), want: carried},
		{name: "expressions, no version read (retention off)", expressions: true, record: expressionsRecord(false), want: pageDAH{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newTestStoreForSetMinedExpressions(t)
			s.settings.GlobalBlockHeightRetention = tc.retention
			s.batchOperateFn = func(*aerospike.BatchPolicy, []aerospike.BatchRecordIfc) aerospike.Error { return nil }

			var (
				work lockClearWork
				err  error
			)

			records := []aerospike.BatchRecordIfc{tc.record(t)}
			if tc.expressions {
				_, work, err = s.processBatchResultsForSetMinedExpressions(context.Background(), records, []*chainhash.Hash{hash}, 0, info)
			} else {
				mined := info
				mined.UnsetMined = tc.unset
				_, work, err = s.processBatchResultsForSetMined(context.Background(), records, []*chainhash.Hash{hash}, mined)
			}

			require.NoError(t, err)

			if tc.unset {
				require.Empty(t, work.items)
			} else {
				require.Len(t, work.items, 1)
				require.Equal(t, tc.want, work.items[0].dah)
			}
		})
	}
}

// TestReadExtraRecordCountsCarriesDAHWithRetention pins that the FILTERED_OUT repeat read carries the
// master's DAH for the repair only with retention on.
func TestReadExtraRecordCountsCarriesDAHWithRetention(t *testing.T) {
	hash := chainhash.Hash{0xEF}

	for _, tc := range []struct {
		name      string
		retention uint32
		want      pageDAH
	}{
		{name: "retention on", retention: 10, want: pageDAH{carry: true, height: 1154, version: 3}},
		{name: "retention off", want: pageDAH{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newTestStoreForGet(t)
			s.settings.GlobalBlockHeightRetention = tc.retention
			s.batchOperateFn = func(_ *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
				for _, r := range records {
					r.BatchRec().Record = &aerospike.Record{Bins: aerospike.BinMap{
						fields.TotalExtraRecs.String(): 2, fields.External.String(): true,
						fields.DeleteAtHeight.String(): 1154, fields.DAHVersion.String(): 3,
					}}
				}

				return nil
			}

			items, err := s.readExtraRecordCounts(context.Background(), []chainhash.Hash{hash})
			require.NoError(t, err)
			require.Len(t, items, 1)
			require.Equal(t, tc.want, items[0].dah)
		})
	}
}

// TestLockedPageRefusesAStaleRepair locks a paginated tx whose page holds an older DAH version than its
// master, as a failed page write leaves it, with the lock's versioned page clear held back, as a native
// lock does. A repair computed from the master before the lock must not give the page its DAH back.
func TestLockedPageRefusesAStaleRepair(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping Aerospike integration test in short mode")
	}

	ctx := context.Background()
	store, client := setupStoreForLockTest(t)
	store.utxoBatchSize = 4

	tx := txWithOutputs(t, 6)
	_, err := store.Create(ctx, tx, 100)
	require.NoError(t, err)

	hash := tx.TxIDChainHash()
	master, page := recordKey(t, store, hash, 0), recordKey(t, store, hash, 1)

	require.NoError(t, client.PutBins(nil, master,
		aerospike.NewBin(fields.External.String(), true),
		aerospike.NewBin(fields.DeleteAtHeight.String(), 5000),
		aerospike.NewBin(fields.DAHVersion.String(), 3),
	))
	require.NoError(t, client.PutBins(nil, page,
		aerospike.NewBin(fields.DeleteAtHeight.String(), 5000),
		aerospike.NewBin(fields.DAHVersion.String(), 2),
	))

	// Hold back the lock's versioned page clear, so only the per-record setLocked has run.
	store.batchOperateFn = func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
		for _, r := range records {
			if _, isWrite := r.(*aerospike.BatchWrite); !isWrite {
				return client.BatchOperate(policy, records)
			}
		}

		return nil
	}
	t.Cleanup(func() { store.batchOperateFn = nil })

	require.NoError(t, store.SetLocked(ctx, []chainhash.Hash{*hash}, true))

	store.batchOperateFn = nil

	stale := pageDAH{carry: true, height: 5000, version: 3}
	require.NoError(t, store.clearLockedOnRecordsMulti(context.Background(), []lockClearItem{{txID: hash, childCount: 1, dah: stale}}))

	rec, err := client.Get(nil, page)
	require.NoError(t, err)
	require.Nil(t, rec.Bins[fields.DeleteAtHeight.String()], "the stale repair must not give the page a DAH back")
	require.Equal(t, 2, rec.Bins[fields.DAHVersion.String()], "the refused repair leaves the page's version as it was")
}

// TestAnswerMinedLanePosition: what one setMined reply says about the record's own lane position, at
// shadow: a position, none (lanePos 0), or nothing from a server that predates laneReply, as the
// fork server's C module until it ships lanePos, or a value that is not a valid position.
func TestAnswerMinedLanePosition(t *testing.T) {
	position := lane.Pack(200, 12_345)

	cases := []struct {
		name  string
		reply map[interface{}]interface{}
		want  utxo.MinedLaneAnswers
	}{
		{"a position", map[interface{}]interface{}{"status": "OK", "lanePos": int(lane.ToSigned(position))}, utxo.MinedLaneAnswers{Positions: 1}},
		{"none", map[interface{}]interface{}{"status": "OK", "lanePos": 0}, utxo.MinedLaneAnswers{NoPosition: 1}},
		{"a server that cannot say", map[interface{}]interface{}{"status": "OK"}, utxo.MinedLaneAnswers{Unanswered: 1}},
		{"not a valid position", map[interface{}]interface{}{"status": "OK", "lanePos": int(lane.ToSigned(lane.Pack(1, 0)))}, utxo.MinedLaneAnswers{Unanswered: 1}},
	}

	s := &Store{}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			res := &LuaMapResponse{}
			require.NoError(t, s.parseLuaMapResponseInto(c.reply, res))

			collected := utxo.NewMinedLanePositions()
			b := collected.Batch(utxo.MinedLaneRouteNative)
			answerMinedLanePosition(b, res)
			b.Flush()

			got := collected.Routes()[utxo.MinedLaneRouteNative]
			require.Equal(t, c.want.Positions, got.Positions)
			require.Equal(t, c.want.NoPosition, got.NoPosition)
			require.Equal(t, c.want.Unanswered, got.Unanswered)
		})
	}

	t.Run("no reply", func(t *testing.T) {
		collected := utxo.NewMinedLanePositions()
		b := collected.Batch(utxo.MinedLaneRouteLua)
		answerMinedLanePosition(b, nil)
		b.Flush()
		require.Equal(t, uint64(1), collected.Routes()[utxo.MinedLaneRouteLua].Unanswered)
	})
}

// TestSetMinedAsksForLanePositionsOnlyAtShadow: setMined gets its laneReply argument only when the
// caller collects positions and is marking, so its arguments at off, and when unmarking, are the
// seven they always were.
func TestSetMinedAsksForLanePositionsOnlyAtShadow(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	s := &Store{settings: tSettings, namespace: "test", setName: "utxo", logger: ulogger.TestLogger{}}

	hash := chainhash.Hash{1}

	for _, c := range []struct {
		name string
		info utxo.MinedBlockInfo
		args int
	}{
		{"off", utxo.MinedBlockInfo{BlockID: 3}, 7},
		{"shadow", utxo.MinedBlockInfo{BlockID: 3, LanePositions: utxo.NewMinedLanePositions()}, 8},
		{"shadow, unmarking", utxo.MinedBlockInfo{BlockID: 3, UnsetMined: true, LanePositions: utxo.NewMinedLanePositions()}, 7},
	} {
		t.Run(c.name, func(t *testing.T) {
			records := make([]aerospike.BatchRecordIfc, 1)
			keys := make([]*aerospike.Key, 1)

			require.NoError(t, s.prepareBatchRecordsForSetMined(records, keys, []*chainhash.Hash{&hash}, c.info, 10))

			udf, ok := records[0].(*aerospike.BatchUDF)
			require.True(t, ok, "%T", records[0])
			require.Len(t, udf.FunctionArgs, c.args)

			if c.args == 8 {
				require.Equal(t, aerospike.NewValue(int64(setMinedLaneReplyOwn)), udf.FunctionArgs[7])
			}
		})
	}
}
