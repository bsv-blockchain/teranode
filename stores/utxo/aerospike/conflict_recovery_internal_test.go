package aerospike

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"testing"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/stretchr/testify/require"
)

// restoreTestTxs stores a parent with outputs outputs and a child that spends all of them.
func restoreTestTxs(t *testing.T, s *Store, outputs int) (parent, child *bt.Tx) {
	t.Helper()

	ctx := t.Context()

	parent = bt.NewTx()
	parent.LockTime = NextUniqueLockTime() // a txid of its own: the server is shared
	in := &bt.Input{PreviousTxOutIndex: 0, PreviousTxSatoshis: 1_000_000, PreviousTxScript: bscript.NewFromBytes([]byte{0x51}),
		SequenceNumber: 0xffffffff, UnlockingScript: bscript.NewFromBytes([]byte{0x00})}
	require.NoError(t, in.PreviousTxIDAdd(&chainhash.Hash{0xd5, 0xd5}))
	parent.Inputs = []*bt.Input{in}

	for i := 0; i < outputs; i++ {
		parent.Outputs = append(parent.Outputs, &bt.Output{Satoshis: 10_000, LockingScript: bscript.NewFromBytes([]byte{0x52})})
	}

	_, _, err := s.SpendAndCreate(ctx, parent, 1, utxo.WithCreateOnly())
	require.NoError(t, err)

	child = bt.NewTx()
	for i := 0; i < outputs; i++ {
		require.NoError(t, child.From(parent.TxIDChainHash().String(), uint32(i), parent.Outputs[i].LockingScript.String(), parent.Outputs[i].Satoshis)) //nolint:gosec // small test index
		child.Inputs[i].UnlockingScript = bscript.NewFromBytes([]byte{0x00})
	}

	child.Outputs = []*bt.Output{{Satoshis: 5_000, LockingScript: bscript.NewFromBytes([]byte{0x52})}}

	_, _, err = s.SpendAndCreate(ctx, child, 2)
	require.NoError(t, err)

	return parent, child
}

// RestoreConflictSpends writes the recorded spends with one Lua batch, not one round trip per
// outpoint: a wide cascade restores thousands of outpoints.
func TestRestoreConflictSpends_OneRoundTripPerBatch(t *testing.T) {
	t.Parallel()

	s, _ := setupStoreForLockTest(t)
	ctx := t.Context()

	_, child := restoreTestTxs(t, s, 3)

	spends, err := utxo.GetSpends(child)
	require.NoError(t, err)
	require.NoError(t, s.Unspend(ctx, spends))

	calls := 0
	s.batchOperateFn = func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
		calls++
		require.Positive(t, policy.TotalTimeout)
		require.LessOrEqual(t, policy.TotalTimeout, time.Second)
		require.LessOrEqual(t, policy.SocketTimeout, time.Second)
		return s.client.BatchOperate(policy, records)
	}

	bounded, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	require.NoError(t, s.RestoreConflictSpends(bounded, spends, 2))
	require.Equal(t, 1, calls, "the restore must send its spends as one batch")

	s.batchOperateFn = nil

	for _, sp := range spends {
		res, err := s.GetSpend(ctx, sp)
		require.NoError(t, err)
		require.NotNil(t, res.SpendingData)
		require.Equal(t, child.TxIDChainHash(), res.SpendingData.TxID)
	}
}

// Only the phase of a published checklist changes, so a phase save must not rewrite its chunks.
func TestSaveConflictRecovery_PhaseSaveKeepsChunks(t *testing.T) {
	t.Parallel()

	s, client := setupStoreForLockTest(t)
	ctx := t.Context()

	_, child := restoreTestTxs(t, s, 1)

	spends, err := utxo.GetSpends(child)
	require.NoError(t, err)

	intent := utxo.ConflictIntent{
		Recovery:  &utxo.ConflictRecovery{Version: 1, Phase: utxo.ConflictRecoveryPlanning},
		Kind:      utxo.ConflictIntentForward,
		BlockHash: chainhash.HashH([]byte("phase-save-block")),
		TxHashes:  []chainhash.Hash{*child.TxIDChainHash()},
	}
	id := intent.IntentID()
	require.NoError(t, s.BeginConflictIntent(ctx, intent))

	recovery := &utxo.ConflictRecovery{
		Version:        1,
		Phase:          utxo.ConflictRecoveryPrepared,
		Transactions:   []utxo.ConflictTransaction{{Hash: *child.TxIDChainHash(), Conflicting: true}},
		OriginalSpends: spends,
		Winners:        intent.TxHashes,
	}
	require.NoError(t, s.SaveConflictRecovery(ctx, id, recovery))

	rootKey, err := aerospike.NewKey(s.namespace, s.conflictWALSet(), id[:])
	require.NoError(t, err)

	root, err := client.Get(nil, rootKey, "recovery")
	require.NoError(t, err)

	digest, ok := root.Bins["recovery"].(string)
	require.True(t, ok)

	chunkKey, err := s.recoveryChunkKey(id, digest, 0)
	require.NoError(t, err)

	before, err := client.GetHeader(nil, chunkKey)
	require.NoError(t, err)

	for _, phase := range []string{utxo.ConflictRecoveryMutating, utxo.ConflictRecoveryApplied, utxo.ConflictRecoveryFinished} {
		recovery.Phase = phase
		require.NoError(t, s.SaveConflictRecovery(ctx, id, recovery))

		loaded, err := s.LoadConflictRecovery(ctx, id)
		require.NoError(t, err)
		require.Equal(t, phase, loaded.Phase)
		require.Equal(t, recovery.Transactions, loaded.Transactions)
	}

	after, err := client.GetHeader(nil, chunkKey)
	require.NoError(t, err)
	require.Equal(t, before.Generation, after.Generation, "a phase save must not rewrite the checklist chunks")

	require.NoError(t, s.CompleteConflictIntent(ctx, id))
}

func TestConflictBatchPolicyDeadline(t *testing.T) {
	policy := aerospike.NewBatchPolicy()
	policy.TotalTimeout = time.Minute
	policy.SocketTimeout = time.Minute
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	require.NoError(t, boundConflictBatchPolicy(ctx, policy))
	require.Positive(t, policy.TotalTimeout)
	require.LessOrEqual(t, policy.TotalTimeout, time.Second)
	require.LessOrEqual(t, policy.SocketTimeout, time.Second)
	cancel()
	require.ErrorIs(t, boundConflictBatchPolicy(ctx, policy), context.Canceled)
	expired, stop := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer stop()
	require.ErrorIs(t, boundConflictBatchPolicy(expired, policy), context.DeadlineExceeded)
}

// LoadConflictRecovery refuses a root record whose checklist reference or chunks are damaged, and
// SaveConflictRecovery refuses a checklist for an intent that does not exist.
func TestConflictRecovery_DamagedRecords(t *testing.T) {
	t.Parallel()

	s, _ := setupStoreForLockTest(t)
	ctx := t.Context()

	missing := chainhash.Hash{0xaa}
	require.Error(t, s.SaveConflictRecovery(ctx, missing, &utxo.ConflictRecovery{Version: 1, Phase: utxo.ConflictRecoveryPrepared}), "no root record")
	require.ErrorContains(t, s.SaveConflictRecovery(ctx, missing, &utxo.ConflictRecovery{Version: 2}), "unsupported")
	require.ErrorContains(t, s.RestoreConflictSpends(ctx, []*utxo.Spend{{}}, 1), "invalid conflict restoration spend")

	intent := utxo.ConflictIntent{Kind: utxo.ConflictIntentForward, BlockHeight: 1, BlockHash: chainhash.HashH([]byte("damaged")), StartedAt: 1}
	id := intent.IntentID()
	require.NoError(t, s.BeginConflictIntent(ctx, intent))

	key, err := aerospike.NewKey(s.namespace, s.conflictWALSet(), id[:])
	require.NoError(t, err)
	policy := util.GetAerospikeWritePolicy(s.settings, 0)

	put := func(bins ...*aerospike.Bin) {
		t.Helper()
		require.NoError(t, s.client.PutBins(policy, key, bins...))
	}
	load := func(want string) {
		t.Helper()
		_, err := s.LoadConflictRecovery(ctx, id)
		require.ErrorContains(t, err, want)
	}

	put(aerospike.NewBin("recovery", "abcd"))
	load("invalid conflict recovery reference")

	put(aerospike.NewBin("recovery", "abcd"), aerospike.NewBin("recoveryN", 1))
	_, lerr := s.LoadConflictRecovery(ctx, id)
	require.Error(t, lerr, "a chunk that does not exist")

	chunkKey, kerr := s.recoveryChunkKey(id, "abcd", 0)
	require.NoError(t, kerr)
	require.NoError(t, s.client.PutBins(policy, chunkKey, aerospike.NewBin("data", "not bytes")))
	load("invalid conflict recovery chunk")

	require.NoError(t, s.client.PutBins(policy, chunkKey, aerospike.NewBin("data", []byte("{}"))))
	load("conflict recovery checksum mismatch")

	data := []byte(`{"Version":1,"Phase":"bogus"}`)
	digest := fmt.Sprintf("%x", sha256.Sum256(data))
	chunkKey, kerr = s.recoveryChunkKey(id, digest, 0)
	require.NoError(t, kerr)
	require.NoError(t, s.client.PutBins(policy, chunkKey, aerospike.NewBin("data", data)))
	put(aerospike.NewBin("recovery", digest), aerospike.NewBin("recoveryN", 1))
	load("unknown conflict recovery phase")

	data = []byte(`{"Version":1,"Phase":"prepared"}`)
	digest = fmt.Sprintf("%x", sha256.Sum256(data))
	chunkKey, kerr = s.recoveryChunkKey(id, digest, 0)
	require.NoError(t, kerr)
	require.NoError(t, s.client.PutBins(policy, chunkKey, aerospike.NewBin("data", data)))
	put(aerospike.NewBin("recovery", digest), aerospike.NewBin("recoveryN", 1), aerospike.NewBin("recoveryPhase", nil))
	load("missing conflict recovery phase")

	// Damaged cleanup references stop the deletion and keep the root.
	put(aerospike.NewBin("recoveryRefs", []interface{}{7}))
	require.ErrorContains(t, s.CompleteConflictIntent(ctx, id), "invalid conflict recovery cleanup reference")
	put(aerospike.NewBin("recoveryRefs", []interface{}{"a:b:c"}))
	require.ErrorContains(t, s.CompleteConflictIntent(ctx, id), "invalid conflict recovery cleanup reference")
	put(aerospike.NewBin("recoveryRefs", []interface{}{"a:zero"}))
	require.ErrorContains(t, s.CompleteConflictIntent(ctx, id), "invalid conflict recovery cleanup count")

	// A root marked done is finished by the next load and by the next scan.
	put(aerospike.NewBin("recoveryRefs", []interface{}{digest + ":1"}), aerospike.NewBin("recoveryDone", true))
	r, lerr := s.LoadConflictRecovery(ctx, id)
	require.NoError(t, lerr)
	require.Nil(t, r)
	r, lerr = s.LoadConflictRecovery(ctx, id)
	require.NoError(t, lerr)
	require.Nil(t, r, "the record is gone")
}

// At shadow every spend RestoreConflictSpends writes counts once, here as not carrying a lane
// position, since the spender holds none; with lane positions off nothing is counted, and a batch
// that fails counts nothing.
func TestRestoreConflictSpendsCountsEachRestoredSpend(t *testing.T) {
	// Not parallel: it reads the process-wide lane spend counts, which other tests' spends add to.
	s, _ := setupStoreForLockTest(t)
	ctx := t.Context()

	_, child := restoreTestTxs(t, s, 3)

	spends, err := utxo.GetSpends(child)
	require.NoError(t, err)

	// Two batches for the three spends.
	s.settings.UtxoStore.SpendBatcherSize = 2

	for _, tc := range []struct {
		name      string
		migration settings.LaneMigration
		counted   float64
	}{
		{name: "off", migration: settings.LaneMigrationOff, counted: 0},
		{name: "shadow", migration: settings.LaneMigrationShadow, counted: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s.settings.UtxoStore.LaneMigration = tc.migration

			require.NoError(t, s.Unspend(ctx, spends))

			carried, missing := laneSpendCount(t, "yes"), laneSpendCount(t, "no")
			require.NoError(t, s.RestoreConflictSpends(ctx, spends, 2))
			require.InDelta(t, carried, laneSpendCount(t, "yes"), 0)
			require.InDelta(t, missing+tc.counted, laneSpendCount(t, "no"), 0, "one count per restored spend")
		})
	}

	t.Run("a spend naming no spender is refused", func(t *testing.T) {
		for _, migration := range []settings.LaneMigration{settings.LaneMigrationOff, settings.LaneMigrationShadow} {
			s.settings.UtxoStore.LaneMigration = migration

			data := *spends[0].SpendingData
			data.TxID = nil
			bare := *spends[0]
			bare.SpendingData = &data

			require.ErrorContains(t, s.RestoreConflictSpends(ctx, []*utxo.Spend{&bare}, 2), "invalid conflict restoration spend", string(migration))
		}
	})

	t.Run("a failed batch counts nothing", func(t *testing.T) {
		s.settings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

		require.NoError(t, s.Unspend(ctx, spends))

		s.batchOperateFn = func(*aerospike.BatchPolicy, []aerospike.BatchRecordIfc) aerospike.Error {
			return aerospike.ErrNetwork
		}
		t.Cleanup(func() { s.batchOperateFn = nil })

		missing := laneSpendCount(t, "no")
		require.Error(t, s.RestoreConflictSpends(ctx, spends, 2))
		require.InDelta(t, missing, laneSpendCount(t, "no"), 0)
	})

	t.Run("spenders read across chunks each get their own position", func(t *testing.T) {
		s.settings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
		s.settings.UtxoStore.SpendBatcherSize = 10

		was, slotWrites := maxBatchKeys, s.laneSlotWrites.Load()
		maxBatchKeys = 1
		s.laneSlotWrites.Store(true) // the server stores slot positions, as its probe proves at start
		t.Cleanup(func() { maxBatchKeys = was; s.laneSlotWrites.Store(slotWrites) })

		require.NoError(t, s.Unspend(ctx, spends))

		// Each output is restored as spent by a spender of its own, each holding its own position.
		chunked := make([]*utxo.Spend, len(spends))
		want := make([]uint64, len(spends))

		for i, sp := range spends {
			spender := bt.NewTx()
			spender.LockTime = NextUniqueLockTime()
			spender.Inputs = child.Inputs[:1]
			spender.Outputs = child.Outputs

			want[i] = lane.Pack(5, uint64(10+i)) //nolint:gosec // small test index
			_, err := s.Create(ctx, spender, 2, utxo.WithLanePosition(want[i]))
			require.NoError(t, err)

			data := *sp.SpendingData
			data.TxID = spender.TxIDChainHash()
			copied := *sp
			copied.SpendingData = &data
			chunked[i] = &copied
		}

		widest, oneReplica := 0, 0
		s.batchOperateFn = func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			widest = max(widest, len(records))

			for _, r := range records {
				if read, ok := r.(*aerospike.BatchRead); ok && read.Policy.ReadModeAP != aerospike.ReadModeAPAll {
					oneReplica++
				}
			}

			return s.client.BatchOperate(policy, records)
		}
		t.Cleanup(func() { s.batchOperateFn = nil })

		carried := laneSpendCount(t, "yes")
		require.NoError(t, s.RestoreConflictSpends(ctx, chunked, 2))
		require.Equal(t, 1, widest, "no batch may carry more keys than maxBatchKeys")
		require.Zero(t, oneReplica, "spenders are read from every replica")
		require.InDelta(t, carried+3, laneSpendCount(t, "yes"), 0, "every spend carried its spender's position")

		key, err := aerospike.NewKey(s.namespace, s.setName, spends[0].TxID.CloneBytes())
		require.NoError(t, err)

		rec, err := s.client.Get(nil, key, fields.SpendingLanePositions.String())
		require.NoError(t, err)

		slots, ok := rec.Bins[fields.SpendingLanePositions.String()].([]byte)
		require.True(t, ok)
		require.GreaterOrEqual(t, len(slots), 8*len(want))

		for i, sp := range chunked {
			require.Equal(t, want[sp.Vout], binary.LittleEndian.Uint64(slots[8*sp.Vout:]), "output %d", i)

			res, err := s.GetSpend(ctx, sp)
			require.NoError(t, err)
			require.Equal(t, sp.SpendingData.TxID, res.SpendingData.TxID)
		}

		require.NoError(t, s.Unspend(ctx, chunked))

		// A server that does not write slots: the same positions are sent, and none counts as carried.
		s.laneSlotWrites.Store(false)

		carried, missing := laneSpendCount(t, "yes"), laneSpendCount(t, "no")
		require.NoError(t, s.RestoreConflictSpends(ctx, chunked, 2))
		require.InDelta(t, carried, laneSpendCount(t, "yes"), 0)
		require.InDelta(t, missing+3, laneSpendCount(t, "no"), 0)
		require.NoError(t, s.Unspend(ctx, chunked))
	})

	// A batch whose spender read fails writes nothing, rather than leave its slots empty for good;
	// batches before it stay restored, and conflict processing retries or rolls back.
	// Not-found by result code restores without positions.
	notFoundByCode := func(records []aerospike.BatchRecordIfc) aerospike.Error {
		for _, r := range records {
			rec := r.BatchRec()
			rec.Record, rec.Err, rec.ResultCode = nil, nil, types.KEY_NOT_FOUND_ERROR
		}

		return nil
	}

	for _, tc := range []struct {
		name     string
		read     func(records []aerospike.BatchRecordIfc) aerospike.Error
		want     string // "" when the restore succeeds
		batch    int    // spends per batch; 0 for one batch
		readsOK  int    // spender reads that succeed before read fails them
		restored int    // leading spends restored by the batches before the failure
	}{
		{name: "a failed spender read restores nothing", read: func([]aerospike.BatchRecordIfc) aerospike.Error { return aerospike.ErrNetwork }, want: "lane positions"},
		{name: "a spender read with no record and no error restores nothing", read: func([]aerospike.BatchRecordIfc) aerospike.Error { return nil }, want: "no record and no error"},
		{name: "a spender read failing on its record restores nothing", read: func(records []aerospike.BatchRecordIfc) aerospike.Error {
			for _, r := range records {
				r.BatchRec().Err = aerospike.ErrTimeout
			}

			return nil
		}, want: "reading spender"},
		{name: "spenders not found by result code are restored without positions", read: notFoundByCode},
		{name: "a read failing in the second batch leaves the first restored", read: func([]aerospike.BatchRecordIfc) aerospike.Error { return aerospike.ErrNetwork },
			want: "lane positions", batch: 2, readsOK: 1, restored: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s.settings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
			s.settings.UtxoStore.SpendBatcherSize = len(spends)
			if tc.batch > 0 {
				s.settings.UtxoStore.SpendBatcherSize = tc.batch
			}

			reads := 0
			s.batchOperateFn = func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
				if _, isRead := records[0].(*aerospike.BatchRead); isRead {
					if reads++; reads > tc.readsOK {
						return tc.read(records)
					}
				}

				return s.client.BatchOperate(policy, records)
			}
			t.Cleanup(func() { s.batchOperateFn = nil })

			if tc.want == "" {
				require.NoError(t, s.RestoreConflictSpends(ctx, spends, 2))

				s.batchOperateFn = nil

				for _, sp := range spends {
					res, err := s.GetSpend(ctx, sp)
					require.NoError(t, err)
					require.NotNil(t, res.SpendingData, "the spend was restored")
				}

				require.NoError(t, s.Unspend(ctx, spends))

				return
			}

			require.ErrorContains(t, s.RestoreConflictSpends(ctx, spends, 2), tc.want)
			// Retried with the read still failing, as conflict processing's rollback retries it.
			require.ErrorContains(t, s.RestoreConflictSpends(ctx, spends, 2), tc.want)

			s.batchOperateFn = nil

			for i, sp := range spends {
				res, err := s.GetSpend(ctx, sp)
				require.NoError(t, err)

				if i < tc.restored {
					require.NotNil(t, res.SpendingData, "spend %d was restored by an earlier batch", i)
				} else {
					require.Nil(t, res.SpendingData, "spend %d was not restored", i)
				}
			}

			require.NoError(t, s.Unspend(ctx, spends[:tc.restored]))
		})
	}
}
