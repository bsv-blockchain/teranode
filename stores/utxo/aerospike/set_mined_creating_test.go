package aerospike_test

import (
	"bytes"
	"context"
	"sync/atomic"
	"testing"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	teranode_aerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/stretchr/testify/require"
)

// markCreating puts the `creating` bin back on one record of txHash, the state a
// failed clearCreatingFlag leaves behind.
func markCreating(t *testing.T, client *uaerospike.Client, store *teranode_aerospike.Store, txHash *chainhash.Hash, recordIdx uint32) {
	t.Helper()

	key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(txHash, recordIdx))
	require.NoError(t, err)
	require.NoError(t, client.PutBins(nil, key, aerospike.NewBin(fields.Creating.String(), true)))
}

// recordHasCreatingBin reports whether one record of txHash still has a `creating`
// bin at all. Mining deletes the bin, as clearCreatingFlag does, rather than
// setting it false.
func recordHasCreatingBin(t *testing.T, client *uaerospike.Client, store *teranode_aerospike.Store, txHash *chainhash.Hash, recordIdx uint32) bool {
	t.Helper()

	key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(txHash, recordIdx))
	require.NoError(t, err)

	rec, err := client.Get(nil, key)
	require.NoError(t, err)
	require.NotNil(t, rec, "record %d for %s should exist", recordIdx, txHash.String())

	_, ok := rec.Bins[fields.Creating.String()]

	return ok
}

// spendOutput builds a child that spends one output of parent.
func spendOutput(t *testing.T, parent *bt.Tx, vout uint32) *bt.Tx {
	t.Helper()

	out := parent.Outputs[vout]

	child := bt.NewTx()
	require.NoError(t, child.From(parent.TxIDChainHash().String(), vout, out.LockingScript.String(), out.Satoshis))
	child.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x00, 0x48, 0x30, 0x45})
	require.NoError(t, child.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", out.Satoshis-100))

	return child
}

// TestSetMinedMultiClearsCreatingOnExtraRecords: a mined transaction must lose
// `creating` on every record, on both paths, including a same-block re-mine that
// the expression path sees as FILTERED_OUT.
func TestSetMinedMultiClearsCreatingOnExtraRecords(t *testing.T) {
	t.Parallel()

	if testing.Short() {
		t.Skip("Skipping Aerospike integration test in short mode")
	}

	// Batch size 4. Ten outputs: master holds vouts 0-3, extra record 1 holds
	// 4-7, extra record 2 holds 8-9. Three outputs: the master holds them all.
	shapes := []struct {
		name    string
		outputs int
		extras  int
		vouts   []uint32 // one output on each record
	}{
		{name: "paginated", outputs: 10, extras: 2, vouts: []uint32{0, 5, 9}},
		{name: "single-record", outputs: 3, extras: 0, vouts: []uint32{0, 2}},
	}

	for _, useExpressions := range []bool{false, true} {
		for _, reMine := range []bool{false, true} {
			for _, shape := range shapes {
				name := "lua"
				if useExpressions {
					name = "expressions"
				}

				if reMine {
					name += "/re-mine"
				} else {
					name += "/first-mine"
				}

				name += "/" + shape.name

				t.Run(name, func(t *testing.T) {
					ctx := context.Background()
					logger := ulogger.NewErrorTestLogger(t)
					settings := test.CreateBaseTestSettings(t)

					settings.UtxoStore.UtxoBatchSize = 4
					settings.Aerospike.EnableSetMinedFilterExpressions = useExpressions

					client, store, _, cleanup := initAerospike(t, settings, logger)
					defer cleanup()

					const blockHeight = 604315

					const blockID = 11

					// createTransactionWithOutputs spends the zero hash, so the store
					// treats the parent as a coinbase; spend it well past maturity.
					const spendHeight = blockHeight + 1_000

					parent := createTransactionWithOutputs(shape.outputs)
					parentHash := parent.TxIDChainHash()

					_, err := store.Create(ctx, parent, blockHeight)
					require.NoError(t, err)

					require.Equal(t, shape.extras, totalExtraRecs(t, client, store, parentHash))

					mined := utxo.MinedBlockInfo{BlockID: blockID, BlockHeight: blockHeight, OnLongestChain: true}

					if reMine {
						_, err = store.SetMinedMulti(ctx, []*chainhash.Hash{parentHash}, mined)
						require.NoError(t, err)
					}

					for i := uint32(0); i <= uint32(shape.extras); i++ { // nolint:gosec
						markCreating(t, client, store, parentHash, i)
					}

					// Precondition: the forged state really blocks a spend of an
					// output on every record.
					for _, vout := range shape.vouts {
						_, err = store.Spend(ctx, spendOutput(t, parent, vout), spendHeight)
						require.ErrorIsf(t, err, errors.ErrTxCreating, "the forged creating bin must block the spend of vout %d", vout)
					}

					_, err = store.SetMinedMulti(ctx, []*chainhash.Hash{parentHash}, mined)
					require.NoError(t, err)

					for i := uint32(0); i <= uint32(shape.extras); i++ { // nolint:gosec
						require.Falsef(t, recordHasCreatingBin(t, client, store, parentHash, i),
							"record %d must not have a creating bin once the transaction is mined", i)
					}

					for _, vout := range shape.vouts {
						_, err = store.Spend(ctx, spendOutput(t, parent, vout), spendHeight)
						require.NoErrorf(t, err, "vout %d of a mined transaction must be spendable", vout)
					}
				})
			}
		}
	}

	// An UnsetMined of the block that lands between the pre-flight and the mined write takes the
	// block ID away, so the write runs after all and is not FILTERED_OUT. The call must still leave
	// no `creating` bin on the mined transaction.
	for _, shape := range shapes {
		t.Run("expressions/re-mine/unset before the write/"+shape.name, func(t *testing.T) {
			ctx := context.Background()
			logger := ulogger.NewErrorTestLogger(t)
			settings := test.CreateBaseTestSettings(t)

			settings.UtxoStore.UtxoBatchSize = 4
			settings.Aerospike.EnableSetMinedFilterExpressions = true

			client, store, _, cleanup := initAerospike(t, settings, logger)
			defer cleanup()

			const blockHeight = 604315

			const spendHeight = blockHeight + 1_000

			parent := createTransactionWithOutputs(shape.outputs)
			parentHash := parent.TxIDChainHash()
			hashes := []*chainhash.Hash{parentHash}

			_, err := store.Create(ctx, parent, blockHeight)
			require.NoError(t, err)

			mined := utxo.MinedBlockInfo{BlockID: 11, BlockHeight: blockHeight, OnLongestChain: true}

			_, err = store.SetMinedMulti(ctx, hashes, mined)
			require.NoError(t, err)

			for i := uint32(0); i <= uint32(shape.extras); i++ { // nolint:gosec
				markCreating(t, client, store, parentHash, i)
			}

			masterKey, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(parentHash, 0))
			require.NoError(t, err)

			var (
				unsetRan bool
				inUnset  bool
				unsetErr error
			)

			// The clear of the master is the last batch of the pre-flight, and it is the only batch that
			// writes to the master before the mined write, which does not go through this hook.
			store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
				applied := client.BatchOperate(policy, records)

				if inUnset || unsetRan || !writesTo(records, masterKey) {
					return applied
				}

				unset := mined
				unset.UnsetMined = true

				inUnset = true
				_, unsetErr = store.SetMinedMulti(ctx, hashes, unset)
				inUnset = false
				unsetRan = true

				return applied
			})
			t.Cleanup(func() { store.SetBatchOperateFn(nil) })

			blockIDs, err := store.SetMinedMulti(ctx, hashes, mined)

			store.SetBatchOperateFn(nil)

			require.NoError(t, err)
			require.NoError(t, unsetErr)
			require.True(t, unsetRan, "the UnsetMined must have run between the pre-flight and the write")
			require.Equal(t, []uint32{11}, blockIDs[*parentHash])

			// A FILTERED_OUT write reports the block too. The record itself tells the two apart: the
			// UnsetMined took the block ID away, so it is listed only when the write ran after it.
			listed := recordBins(t, client, store, parentHash, 0, fields.BlockIDs)[fields.BlockIDs.String()]
			require.Equal(t, []interface{}{11}, listed, "the write ran after the UnsetMined, so the block is listed again")

			for i := uint32(0); i <= uint32(shape.extras); i++ { // nolint:gosec
				require.Falsef(t, recordHasCreatingBin(t, client, store, parentHash, i),
					"record %d must not have a creating bin once the transaction is mined", i)
			}

			for _, vout := range shape.vouts {
				_, err = store.Spend(ctx, spendOutput(t, parent, vout), spendHeight)
				require.NoErrorf(t, err, "vout %d of a mined transaction must be spendable", vout)
			}
		})
	}

	// A missing extra record keeps `creating` on the master, and the re-mine
	// fails on every retry because SetLocked cannot unlock the missing record.
	t.Run("expressions/re-mine/missing extra record", func(t *testing.T) {
		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)
		settings := test.CreateBaseTestSettings(t)

		settings.UtxoStore.UtxoBatchSize = 4
		settings.Aerospike.EnableSetMinedFilterExpressions = true

		client, store, _, cleanup := initAerospike(t, settings, logger)
		defer cleanup()

		// Ten outputs at batch size 4: the master and extra records 1 and 2.
		parent := createTransactionWithOutputs(10)
		parentHash := parent.TxIDChainHash()

		_, err := store.Create(ctx, parent, 604315)
		require.NoError(t, err)

		mined := utxo.MinedBlockInfo{BlockID: 11, BlockHeight: 604315, OnLongestChain: true}

		_, err = store.SetMinedMulti(ctx, []*chainhash.Hash{parentHash}, mined)
		require.NoError(t, err)

		key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(parentHash, 2))
		require.NoError(t, err)

		_, err = client.Delete(nil, key)
		require.NoError(t, err)

		markCreating(t, client, store, parentHash, 0)

		for range 2 {
			_, err = store.SetMinedMulti(ctx, []*chainhash.Hash{parentHash}, mined)
			require.ErrorIs(t, err, errors.ErrStorageError)
			require.ErrorContains(t, err, "[applyLockClearWork] failed to unlock 1 FILTERED_OUT txs")
			require.True(t, recordHasCreatingBin(t, client, store, parentHash, 0), "the master of an incomplete transaction must keep creating")
		}
	})
}

// writesTo reports whether the batch holds a write to key.
func writesTo(records []aerospike.BatchRecordIfc, key *aerospike.Key) bool {
	for _, rec := range records {
		if _, isWrite := rec.(*aerospike.BatchWrite); isWrite && bytes.Equal(rec.BatchRec().Key.Digest(), key.Digest()) {
			return true
		}
	}

	return false
}

// refuseWritesTo fails every batch write to key with a TIMEOUT that never reached the record, and
// applies the other records of the batch. It returns the count of the writes it refused.
func refuseWritesTo(store *teranode_aerospike.Store, client *uaerospike.Client, key *aerospike.Key) *atomic.Int32 {
	var refused atomic.Int32

	store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
		rest := make([]aerospike.BatchRecordIfc, 0, len(records))

		for _, rec := range records {
			if writesTo([]aerospike.BatchRecordIfc{rec}, key) {
				refused.Add(1)

				rec.BatchRec().Err = &aerospike.AerospikeError{ResultCode: types.TIMEOUT}

				continue
			}

			rest = append(rest, rec)
		}

		if len(rest) == 0 {
			return nil
		}

		return client.BatchOperate(policy, rest)
	})

	return &refused
}

// TestSetMinedMultiClearsCreatingPagesBeforeTheMaster: a master without `creating` marks its
// transaction complete, so SetMinedMulti must clear the pages first and leave the master alone
// while a page failed or is missing. A page that fails stops the call before the mined write.
func TestSetMinedMultiClearsCreatingPagesBeforeTheMaster(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping Aerospike integration test in short mode")
	}

	// Ten outputs at batch size 4: the master and pages 1 and 2, with one vout on each.
	vouts := []uint32{0, 5, 9}

	for _, tc := range []struct {
		name        string
		expressions bool
		reMine      bool
		missingPage bool // page 2 is deleted; otherwise the clear of page 2 fails
		calls       int  // an expression re-mine of a missing page is an error, and has its own test
	}{
		{name: "lua/first-mine/the clear of a page fails", calls: 2},
		{name: "expressions/first-mine/the clear of a page fails", expressions: true, calls: 2},
		{name: "lua/re-mine/the clear of a page fails", reMine: true, calls: 2},
		{name: "expressions/re-mine/the clear of a page fails", expressions: true, reMine: true, calls: 2},
		{name: "lua/first-mine/a page is missing", missingPage: true, calls: 2},
		{name: "expressions/first-mine/a page is missing", expressions: true, missingPage: true, calls: 1},
		{name: "lua/re-mine/a page is missing", reMine: true, missingPage: true, calls: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			logger := ulogger.NewErrorTestLogger(t)
			settings := test.CreateBaseTestSettings(t)

			settings.UtxoStore.UtxoBatchSize = 4
			settings.Aerospike.EnableSetMinedFilterExpressions = tc.expressions

			client, store, _, cleanup := initAerospike(t, settings, logger)
			defer cleanup()

			const blockHeight = 604315

			const blockID = 11

			// createTransactionWithOutputs spends the zero hash, so the store treats the parent as a
			// coinbase; spend it well past maturity.
			const spendHeight = blockHeight + 1_000

			parent := createTransactionWithOutputs(10)
			parentHash := parent.TxIDChainHash()
			hashes := []*chainhash.Hash{parentHash}

			_, err := store.Create(ctx, parent, blockHeight)
			require.NoError(t, err)

			require.Equal(t, 2, totalExtraRecs(t, client, store, parentHash))

			mined := utxo.MinedBlockInfo{BlockID: blockID, BlockHeight: blockHeight, OnLongestChain: true}

			if tc.reMine {
				_, err = store.SetMinedMulti(ctx, hashes, mined)
				require.NoError(t, err)
			}

			for i := uint32(0); i <= 2; i++ {
				markCreating(t, client, store, parentHash, i)
			}

			page2Key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(parentHash, 2))
			require.NoError(t, err)

			var refused *atomic.Int32

			if tc.missingPage {
				_, err = client.Delete(nil, page2Key)
				require.NoError(t, err)
			} else {
				refused = refuseWritesTo(store, client, page2Key)
				t.Cleanup(func() { store.SetBatchOperateFn(nil) })
			}

			if !tc.reMine {
				require.NotNil(t, recordBins(t, client, store, parentHash, 0, fields.UnminedSince)[fields.UnminedSince.String()], "precondition: the transaction is unmined")
			}

			for call := range tc.calls {
				_, err = store.SetMinedMulti(ctx, hashes, mined)

				if tc.missingPage {
					// A retry of setMined never writes the missing page, so an error would stall the block.
					require.NoError(t, err)
				} else {
					require.ErrorIs(t, err, errors.ErrStorageError, "call %d", call)
					require.GreaterOrEqual(t, int(refused.Load()), call+1, "the fault must have fired")
				}

				require.True(t, recordHasCreatingBin(t, client, store, parentHash, 0), "call %d: the master of an incomplete transaction must keep creating", call)
				require.False(t, recordHasCreatingBin(t, client, store, parentHash, 1), "call %d: page 1 was cleared", call)

				if !tc.reMine {
					bins := recordBins(t, client, store, parentHash, 0, fields.BlockIDs, fields.UnminedSince)
					listed, _ := bins[fields.BlockIDs.String()].([]interface{})

					if tc.missingPage {
						require.Contains(t, listed, blockID, "call %d: the mined write goes on", call)
						require.Nil(t, bins[fields.UnminedSince.String()], "call %d: the mined write goes on", call)
					} else {
						require.NotContains(t, listed, blockID, "call %d: the block ID is not appended before the pages are clear", call)
						require.NotNil(t, bins[fields.UnminedSince.String()], "call %d: unminedSince stays", call)
					}
				}
			}

			if tc.missingPage {
				// A repeat of Create writes the missing page and then clears the bin.
				_, err = store.Create(ctx, parent, blockHeight)
				require.ErrorIs(t, err, errors.ErrTxExists, "the repeat of Create answers that the transaction exists, after it has written the page and cleared the bin")

				exists, existsErr := client.Exists(nil, page2Key)
				require.NoError(t, existsErr)
				require.True(t, exists, "the repeat of Create wrote page 2")
			} else {
				store.SetBatchOperateFn(nil)

				_, err = store.SetMinedMulti(ctx, hashes, mined)
				require.NoError(t, err)

				listed, _ := recordBins(t, client, store, parentHash, 0, fields.BlockIDs)[fields.BlockIDs.String()].([]interface{})
				require.Contains(t, listed, blockID)
			}

			for i := uint32(0); i <= 2; i++ {
				require.Falsef(t, recordHasCreatingBin(t, client, store, parentHash, i), "record %d must not have a creating bin once the transaction is complete", i)
			}

			for _, vout := range vouts {
				_, err = store.Spend(ctx, spendOutput(t, parent, vout), spendHeight)
				require.NoErrorf(t, err, "vout %d of a complete transaction must be spendable", vout)
			}
		})
	}
}
