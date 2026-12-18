package aerospike_test

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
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

	// The pre-flight leaves a master that lists the block to the ordered clear of
	// the FILTERED_OUT write. An UnsetMined of that block that lands between the
	// two takes the block ID away, so the write runs after all and is not
	// FILTERED_OUT. The call must still leave no `creating` bin on the mined
	// transaction: nothing else clears a master whose unminedSince is gone.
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

			var (
				batches  int
				inUnset  bool
				unsetErr error
			)

			// The pre-flight makes two batches before the mined write: the read of the
			// creating state and the clear of the masters with no attempt token. The
			// mined write itself does not go through this hook.
			store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
				applied := client.BatchOperate(policy, records)

				if inUnset {
					return applied
				}

				batches++

				if batches == 2 {
					unset := mined
					unset.UnsetMined = true

					inUnset = true
					_, unsetErr = store.SetMinedMulti(ctx, hashes, unset)
					inUnset = false
				}

				return applied
			})
			t.Cleanup(func() { store.SetBatchOperateFn(nil) })

			blockIDs, err := store.SetMinedMulti(ctx, hashes, mined)

			store.SetBatchOperateFn(nil)

			require.NoError(t, err)
			require.NoError(t, unsetErr)
			require.GreaterOrEqual(t, batches, 2, "the UnsetMined must have run between the pre-flight and the write")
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
