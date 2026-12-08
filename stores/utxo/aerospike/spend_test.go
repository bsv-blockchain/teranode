package aerospike_test

import (
	"context"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	teranode_aerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	spendpkg "github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// go test -v -tags test_aerospike ./test/...

func TestStore_SpendBatchRejectsDuplicateDifferentSpenders(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name              string
		enableExpressions bool
	}{
		{name: "lua", enableExpressions: false},
		{name: "expressions", enableExpressions: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fx := newTxFixtures(t)

			logger := ulogger.NewErrorTestLogger(t)
			tSettings := test.CreateBaseTestSettings(t)
			tSettings.UtxoStore.UtxoBatchSize = 1
			tSettings.UtxoStore.SpendBatcherSize = 2
			tSettings.UtxoStore.SpendBatcherDurationMillis = 5_000
			tSettings.UtxoStore.SpendWaitTimeout = 10 * time.Second
			tSettings.Aerospike.EnableSpendFilterExpressions = tt.enableExpressions

			client, store, ctx, deferFn := initAerospike(t, tSettings, logger)
			t.Cleanup(func() {
				deferFn()
			})

			_, err := store.Create(ctx, fx.tx, 101)
			require.NoError(t, err)

			winnerCandidate := fx.spendTx.Clone()
			loserCandidate := fx.spendTx2.Clone()
			loserCandidate.Version = winnerCandidate.Version + 1

			outcomes := spendConcurrently(t, store, winnerCandidate, loserCandidate)

			var (
				successCount int
				failureCount int
				winner       *bt.Tx
				loserSpend   *utxo.Spend
			)
			candidates := []*bt.Tx{winnerCandidate, loserCandidate}
			for idx, outcome := range outcomes {
				require.Len(t, outcome.spends, 1)
				if outcome.err == nil {
					successCount++
					winner = candidates[idx]
					continue
				}

				failureCount++
				require.ErrorIs(t, outcome.err, errors.ErrUtxoError)
				require.ErrorIs(t, outcome.spends[0].Err, errors.ErrSpent)
				loserSpend = outcome.spends[0]
			}

			require.Equal(t, 1, successCount)
			require.Equal(t, 1, failureCount)
			require.NotNil(t, winner)
			require.NotNil(t, loserSpend)
			require.NotNil(t, loserSpend.ConflictingTxID)
			require.Equal(t, winner.TxIDChainHash().String(), loserSpend.ConflictingTxID.String())

			keySource := uaerospike.CalculateKeySource(fx.tx.TxIDChainHash(), 0, store.GetUtxoBatchSize())
			key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), keySource)
			require.NoError(t, err)

			rec, err := client.Get(util.GetAerospikeReadPolicy(tSettings), key, fields.SpentUtxos.String())
			require.NoError(t, err)
			require.NotNil(t, rec)
			require.Equal(t, 1, rec.Bins[fields.SpentUtxos.String()])
		})
	}
}

type spendOutcome struct {
	spends []*utxo.Spend
	err    error
}

func spendConcurrently(t *testing.T, store *teranode_aerospike.Store, txs ...*bt.Tx) []spendOutcome {
	t.Helper()

	start := make(chan struct{})
	outcomes := make([]spendOutcome, len(txs))

	var wg sync.WaitGroup
	wg.Add(len(txs))
	for idx, spendTx := range txs {
		idx, spendTx := idx, spendTx
		go func() {
			defer wg.Done()
			<-start
			outcomes[idx].spends, outcomes[idx].err = store.Spend(context.Background(), spendTx, store.GetBlockHeight()+1)
		}()
	}

	close(start)
	wg.Wait()

	return outcomes
}

func TestStore_SpendMultiRecord(t *testing.T) {
	t.Parallel()

	fx := newTxFixtures(t)

	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	client, store, ctx, deferFn := initAerospike(t, tSettings, logger)

	t.Cleanup(func() {
		deferFn()
	})

	t.Run("Spent tx id", func(t *testing.T) {
		// clean up the externalStore, if needed
		_ = store.GetExternalStore().Del(ctx, fx.tx.TxIDChainHash().CloneBytes(), fileformat.FileTypeTx)

		// create a tx
		_, err := store.Create(ctx, fx.tx, 101)
		require.NoError(t, err)

		// spend the tx
		_, err = store.Spend(ctx, fx.spendTx, store.GetBlockHeight()+1)
		require.NoError(t, err)

		// spend again, should not return an error
		_, err = store.Spend(ctx, fx.spendTx, store.GetBlockHeight()+1)
		require.NoError(t, err)

		// try to spend the tx with a different tx, check the spending tx ID
		spends, err := store.Spend(ctx, fx.spendTx2, store.GetBlockHeight()+1)
		require.Error(t, err)

		var tErr *errors.Error
		require.ErrorAs(t, err, &tErr)
		require.Equal(t, errors.ERR_UTXO_ERROR, tErr.Code())
		require.ErrorIs(t, spends[0].Err, errors.ErrSpent)
		require.Equal(t, fx.spendTx.TxIDChainHash().String(), spends[0].ConflictingTxID.String())
	})

	t.Run("SpendMultiRecord LUA", func(t *testing.T) {
		*fx = *newTxFixtures(t)

		store.SetUtxoBatchSize(1)

		// clean up the externalStore, if needed
		_ = store.GetExternalStore().Del(ctx, fx.tx.TxIDChainHash().CloneBytes(), fileformat.FileTypeTx)

		// create a tx
		_, err := store.Create(ctx, fx.tx, 101)
		require.NoError(t, err)

		keyTx, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), fx.tx.TxIDChainHash().CloneBytes())
		require.NoError(t, err)

		resp, err := client.Get(nil, keyTx)
		require.NoError(t, err)

		// Check the totalExtraRecs and spentExtraRecs
		totalExtraRecs, ok := resp.Bins[fields.TotalExtraRecs.String()].(int)
		require.True(t, ok)
		assert.Equal(t, 4, totalExtraRecs) // parent is one, and there are 4 extra records

		_, ok = resp.Bins[fields.SpentExtraRecs.String()].(int)
		assert.False(t, ok)

		// mine the tx
		blockIDsMap, err := store.SetMinedMulti(ctx, []*chainhash.Hash{fx.tx.TxIDChainHash()}, utxo.MinedBlockInfo{BlockID: 101, BlockHeight: 101, SubtreeIdx: 101, OnLongestChain: true})
		require.NoError(t, err)
		assert.Len(t, blockIDsMap, 1)
		assert.Equal(t, uint32(101), blockIDsMap[*fx.tx.TxIDChainHash()][0])

		utxoHashes := make([]*chainhash.Hash, len(fx.tx.Outputs))
		for vOut, txOut := range fx.tx.Outputs {
			//nolint:gosec
			utxoHashes[vOut], err = util.UTXOHashFromOutput(fx.tx.TxIDChainHash(), txOut, uint32(vOut))
			require.NoError(t, err)

			//nolint:gosec
			keySource := uaerospike.CalculateKeySource(fx.tx.TxIDChainHash(), uint32(vOut), store.GetUtxoBatchSize())
			key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), keySource)
			require.NoError(t, err)

			// check we created 5 records in aerospike properly
			resp, err := client.Get(nil, key)
			require.NoError(t, err)

			// We have a batch limit of 1 utxo per record.  Vout 0 is record 0 (the parent) and will have a totalUtxos of 5.
			// All other records do not have a totalUtxos field.
			if vOut == 0 {
				assert.Equal(t, 5, resp.Bins[fields.TotalUtxos.String()])
			} else {
				_, ok := resp.Bins[fields.TotalUtxos.String()]
				require.False(t, ok)
			}

			assert.Equal(t, 1, resp.Bins[fields.RecordUtxos.String()])

			if vOut == 0 {
				assert.Equal(t, true, resp.Bins[fields.External.String()])
				assert.Equal(t, 4, resp.Bins[fields.TotalExtraRecs.String()])
			} else {
				_, ok := resp.Bins[fields.External.String()]
				require.False(t, ok)
			}
		}

		// check we created the tx in the external store
		exists, err := store.GetExternalStore().Exists(ctx, fx.tx.TxIDChainHash().CloneBytes(), fileformat.FileTypeTx)
		require.NoError(t, err)
		require.True(t, exists)

		// DAH is now managed centrally by pruner service, not by blob stores
		// External store DAH checks removed

		keySource := uaerospike.CalculateKeySource(fx.tx.TxIDChainHash(), uint32(0), 1)
		mainRecordKey, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), keySource)
		require.NoError(t, err)

		// spend 1,2,3,4
		_, err = store.Spend(ctx, fx.spendTxRemaining, store.GetBlockHeight()+1)
		require.NoError(t, err)

		// give the db time to update the main record
		// time.Sleep(100 * time.Millisecond)

		// get totalExtraRecs from main record
		resp, err = client.Get(nil, mainRecordKey)
		require.NoError(t, err)

		// assert that the record is not yet marked for DAH
		assert.Nil(t, resp.Bins[fields.DeleteAtHeight.String()])
		assert.Equal(t, 4, resp.Bins[fields.TotalExtraRecs.String()])
		assert.Equal(t, 4, resp.Bins[fields.SpentExtraRecs.String()])

		// spend 0
		_, err = store.Spend(ctx, fx.spendTx, store.GetBlockHeight()+1)
		require.NoError(t, err)

		resp, err = client.Get(nil, mainRecordKey)
		require.NoError(t, err)

		// main record check
		assert.Greater(t, resp.Bins[fields.DeleteAtHeight.String()], 0)
		assert.Equal(t, 4, resp.Bins[fields.TotalExtraRecs.String()])
		assert.Equal(t, 4, resp.Bins[fields.SpentExtraRecs.String()])

		// DAH is now managed centrally by pruner service, not by blob stores
		// External file lifecycle is managed by the pruner service
	})
}

func TestStore_IncrementSpentRecords(t *testing.T) {
	t.Parallel()

	fx := newTxFixtures(t)

	logger := ulogger.NewErrorTestLogger(t)

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.UtxoBatchSize = 2

	client, store, ctx, deferFn := initAerospike(t, tSettings, logger)

	txKey, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), fx.tx.TxIDChainHash().CloneBytes())
	require.NoError(t, err)

	// Each subtest starts from fixtures of its own, as it used to start from an emptied set,
	// and the keys follow them.
	resetFixtures := func(t *testing.T) {
		*fx = *newTxFixtures(t)

		txKey, err = aerospike.NewKey(store.GetNamespace(), store.GetName(), fx.tx.TxIDChainHash().CloneBytes())
		require.NoError(t, err)
	}

	t.Cleanup(func() {
		deferFn()
	})

	t.Run("Increment spentExtraRecs", func(t *testing.T) {
		resetFixtures(t)

		txID := fx.tx.TxIDChainHash()

		_, err := store.Create(ctx, fx.tx, 101)
		require.NoError(t, err)

		// Increment spentExtraRecs by 1
		res, err := store.IncrementSpentRecords(txID, 1, 0)
		require.NoError(t, err)
		require.NotNil(t, res)

		ret, err := store.ParseLuaMapResponse(res)
		require.NoError(t, err)
		assert.Equal(t, teranode_aerospike.LuaStatusOK, ret.Status)
		assert.Equal(t, teranode_aerospike.LuaSignal(""), ret.Signal)

		// Verify the increment
		resp, err := client.Get(nil, txKey)
		require.NoError(t, err)
		require.NotNil(t, resp)
		assert.Equal(t, 2, resp.Bins[fields.TotalExtraRecs.String()])
		assert.Equal(t, 1, resp.Bins[fields.SpentExtraRecs.String()])

		// Decrement spentExtraRecs by 1
		res, err = store.IncrementSpentRecords(txID, -1, 0)
		require.NoError(t, err)
		require.NotNil(t, res)

		ret, err = store.ParseLuaMapResponse(res)
		require.NoError(t, err)
		assert.Equal(t, teranode_aerospike.LuaStatusOK, ret.Status)
		assert.Equal(t, teranode_aerospike.LuaSignal(""), ret.Signal)

		// Verify the decrement
		resp, err = client.Get(nil, txKey)
		require.NoError(t, err)
		require.NotNil(t, resp)
		assert.Equal(t, 2, resp.Bins[fields.TotalExtraRecs.String()])
		assert.Equal(t, 0, resp.Bins[fields.SpentExtraRecs.String()])
	})

	t.Run("Increment spentExtraRecs - set DAH", func(t *testing.T) {
		// Clean up the database
		resetFixtures(t)

		txID := fx.tx.TxIDChainHash()

		key, aErr := aerospike.NewKey(store.GetNamespace(), store.GetName(), txID.CloneBytes())
		require.NoError(t, aErr)

		require.Equal(t, fx.tx.TxIDChainHash().CloneBytes(), key.Value().GetObject())

		_, err := store.Create(ctx, fx.tx, 101)
		require.NoError(t, err)

		// force the values we expect to be set
		err = client.Put(nil, key, aerospike.BinMap{
			fields.SpentUtxos.String():     2,
			fields.BlockIDs.String():       []int{101},
			fields.TotalExtraRecs.String(): 2,
			fields.UnminedSince.String():   nil, // Clear unminedSince to simulate transaction on longest chain
		})
		require.NoError(t, err)

		rec, aErr := client.Get(nil, key)
		require.NoError(t, aErr)
		require.NotNil(t, rec)
		assert.Equal(t, 5, rec.Bins[fields.TotalUtxos.String()])
		assert.Equal(t, 2, rec.Bins[fields.SpentUtxos.String()])
		assert.Equal(t, 2, rec.Bins[fields.TotalExtraRecs.String()])
		assert.Equal(t, []interface{}{101}, rec.Bins[fields.BlockIDs.String()])

		// Increment spentExtraRecs by 1
		res, err := store.IncrementSpentRecords(txID, 1, 0)
		require.NoError(t, err)
		require.NotNil(t, res)

		ret, err := store.ParseLuaMapResponse(res)
		require.NoError(t, err)
		assert.Equal(t, teranode_aerospike.LuaStatusOK, ret.Status)
		assert.Equal(t, teranode_aerospike.LuaSignal(""), ret.Signal)

		rec, aErr = client.Get(nil, key)
		require.NoError(t, aErr)
		require.NotNil(t, rec)
		assert.Equal(t, 5, rec.Bins[fields.TotalUtxos.String()])
		assert.Equal(t, 2, rec.Bins[fields.SpentUtxos.String()])
		assert.Equal(t, 2, rec.Bins[fields.TotalExtraRecs.String()])
		assert.Equal(t, 1, rec.Bins[fields.SpentExtraRecs.String()])
		assert.Equal(t, []interface{}{101}, rec.Bins[fields.BlockIDs.String()])

		res, err = store.IncrementSpentRecords(txID, 1, 0)
		require.NoError(t, err)
		require.NotNil(t, res)

		rec, aErr = client.Get(nil, key)
		require.NoError(t, aErr)
		require.NotNil(t, rec)
		assert.Equal(t, 5, rec.Bins[fields.TotalUtxos.String()])
		assert.Equal(t, 2, rec.Bins[fields.SpentUtxos.String()])
		assert.Equal(t, 2, rec.Bins[fields.TotalExtraRecs.String()])
		assert.Equal(t, 2, rec.Bins[fields.SpentExtraRecs.String()])
		assert.Equal(t, []interface{}{101}, rec.Bins[fields.BlockIDs.String()])

		ret, err = store.ParseLuaMapResponse(res)
		require.NoError(t, err)
		assert.Equal(t, teranode_aerospike.LuaStatusOK, ret.Status)
		assert.Equal(t, teranode_aerospike.LuaSignalDAHSet, ret.Signal)
		assert.Equal(t, 2, ret.ChildCount)
	})

	t.Run("Increment totalExtraRecs - multi", func(t *testing.T) {
		// Clean up the database
		resetFixtures(t)

		txID := fx.tx.TxIDChainHash()

		key, aErr := aerospike.NewKey(store.GetNamespace(), store.GetName(), txID.CloneBytes())
		require.NoError(t, aErr)

		require.Equal(t, fx.tx.TxIDChainHash().CloneBytes(), key.Value().GetObject())

		_, err := store.Create(ctx, fx.tx, 101)
		require.NoError(t, err)

		// We have a master record and 2 extra records
		for i := 0; i < 2; i++ {
			// Increment spentExtraRecs by 1
			res, err := store.IncrementSpentRecords(txID, 1, 0)
			require.NoError(t, err)
			require.NotNil(t, res)
		}

		rec, aErr := client.Get(nil, key)
		require.NoError(t, aErr)
		require.NotNil(t, rec)
		assert.Equal(t, 2, rec.Bins[fields.TotalExtraRecs.String()])
		assert.Equal(t, 2, rec.Bins[fields.SpentExtraRecs.String()])
	})
}

func TestStore_IncrementSpentRecords_Timeout(t *testing.T) {
	t.Parallel()

	fx := newTxFixtures(t)

	logger := ulogger.NewErrorTestLogger(t)

	tSettings := test.CreateBaseTestSettings(t)

	_, store, ctx, deferFn := initAerospike(t, tSettings, logger)

	t.Cleanup(func() {
		deferFn()
	})

	*fx = *newTxFixtures(t)

	_, err := store.Create(ctx, fx.tx, 101)
	require.NoError(t, err)

	// Set an extremely short timeout so the batcher can't respond in time
	tSettings.UtxoStore.SpendWaitTimeout = time.Nanosecond

	_, err = store.IncrementSpentRecords(fx.tx.TxIDChainHash(), 1, 0)
	require.Error(t, err)
	assert.True(t, errors.Is(err, errors.ErrServiceUnavailable), "expected service unavailable error, got: %v", err)
}

// TestDriftedCounterDoesNotSetDAH verifies that when spentExtraRecs drifts
// (e.g. due to interrupted rollbacks during DEVICE_OVERLOAD), the Go-side
// sanity check in handleExtraRecords detects that not all children are
// actually spent and clears the DAH that Lua prematurely set.
//
// Flow: create multi-record tx → mine it → inflate spentExtraRecs on master
// to simulate drift → spend only the master's UTXOs (not children) → the
// child ALLSPENT signal triggers handleExtraRecords(+1) → Lua sees
// spentExtraRecs == totalExtraRecs, sets DAH → Go verifies children →
// finds they're NOT all-spent → clears the master DAH.
func TestDriftedCounterDoesNotSetDAH(t *testing.T) {
	t.Parallel()

	batchSize := 2
	numOutputs := 10

	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.UtxoBatchSize = batchSize

	client, store, ctx, deferFn := initAerospike(t, tSettings, logger)
	t.Cleanup(func() {
		deferFn()
	})

	// Build a transaction with many outputs spanning multiple child records
	largeTx := uniqueTx(bt.NewTx())
	err := largeTx.From(
		"1111111111111111111111111111111111111111111111111111111111111111",
		0,
		"76a914000000000000000000000000000000000000000088ac",
		uint64(numOutputs*1000+1000),
	)
	require.NoError(t, err)

	for i := 0; i < numOutputs; i++ {
		err = largeTx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1000)
		require.NoError(t, err)
	}

	txID := largeTx.TxIDChainHash()

	_, err = store.Create(ctx, largeTx, 1)
	require.NoError(t, err)

	masterKey, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), txID.CloneBytes())
	require.NoError(t, err)

	// Verify initial state: totalExtraRecs=4, no spentExtraRecs
	rec, err := client.Get(nil, masterKey)
	require.NoError(t, err)
	totalExtraRecs := rec.Bins[fields.TotalExtraRecs.String()].(int)
	expectedExtraRecs := (numOutputs / batchSize) - 1 // 4
	require.Equal(t, expectedExtraRecs, totalExtraRecs)

	// Mine the tx so DAH conditions can be met
	_, err = store.SetMinedMulti(ctx, []*chainhash.Hash{txID}, utxo.MinedBlockInfo{
		BlockID: 1, BlockHeight: 1, SubtreeIdx: 1, OnLongestChain: true,
	})
	require.NoError(t, err)

	// Simulate counter drift: inflate spentExtraRecs to totalExtraRecs-1
	// without actually spending any child UTXOs. This is what happens when
	// spend/unspend rollbacks are interrupted by context cancellation.
	err = client.Put(nil, masterKey, aerospike.BinMap{
		fields.SpentExtraRecs.String(): totalExtraRecs - 1,
	})
	require.NoError(t, err)

	// Spend only outputs 0-1 (the master record's UTXOs, batchSize=2).
	// This makes the master's own spentUtxos == recordUtxos.
	// The child at vout 0-1 signals ALLSPENT → handleExtraRecords(+1) fires.
	// Lua increments spentExtraRecs from (totalExtraRecs-1) to totalExtraRecs,
	// allSpent becomes true, Lua sets DAH on master inline.
	// Go then verifies children → most are NOT actually spent → clears DAH.
	spendingTx := bt.NewTx()
	for i := 0; i < batchSize; i++ {
		err = spendingTx.From(
			txID.String(),
			uint32(i),
			largeTx.Outputs[i].LockingScript.String(),
			largeTx.Outputs[i].Satoshis,
		)
		require.NoError(t, err)
	}
	err = spendingTx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", uint64(batchSize*1000-500))
	require.NoError(t, err)

	_, err = store.Spend(ctx, spendingTx, store.GetBlockHeight()+1)
	require.NoError(t, err)

	// The key assertion: despite Lua setting DAH (because the drifted counter
	// said allSpent=true), the Go verification should have cleared it after
	// detecting that children 2-4 still have unspent UTXOs.
	rec, err = client.Get(nil, masterKey)
	require.NoError(t, err)
	assert.Nil(t, rec.Bins[fields.DeleteAtHeight.String()],
		"DAH should NOT be set — Go sanity check should have cleared it after detecting unspent children (counter drift)")
}

func TestStore_Unspend(t *testing.T) {
	t.Parallel()

	fx := newTxFixtures(t)

	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	_, store, ctx, deferFn := initAerospike(t, tSettings, logger)

	t.Cleanup(func() {
		deferFn()
	})

	t.Run("Successfully unspend a spent tx", func(t *testing.T) {
		// Clean up any existing data
		_ = store.GetExternalStore().Del(ctx, fx.tx.TxIDChainHash().CloneBytes(), fileformat.FileTypeTx)

		// Create a tx
		_, err := store.Create(ctx, fx.tx, 101)
		require.NoError(t, err)

		// Spend the tx
		spends, err := store.Spend(ctx, fx.spendTx, store.GetBlockHeight()+1)
		require.NoError(t, err)
		require.Len(t, spends, 1)

		// Unspend the tx
		err = store.Unspend(ctx, spends)
		require.NoError(t, err)

		// Verify we can now spend it again with a different tx
		spends, err = store.Spend(ctx, fx.spendTx2, store.GetBlockHeight()+1)
		require.NoError(t, err)
		require.Len(t, spends, 1)
	})

	t.Run("Unspend a non-spent tx", func(t *testing.T) {
		// Clean up the database
		*fx = *newTxFixtures(t)

		// Clean up any existing data
		_ = store.GetExternalStore().Del(ctx, fx.tx.TxIDChainHash().CloneBytes(), fileformat.FileTypeTx)

		// Create a tx
		_, err := store.Create(ctx, fx.tx, 101)
		require.NoError(t, err)

		utxoHash, err := util.UTXOHashFromOutput(
			fx.tx.TxIDChainHash(),
			fx.tx.Outputs[0],
			0,
		)
		require.NoError(t, err)

		// Unspend a never-spent UTXO is an idempotent no-op: the row's spending_data
		// is already nil, so the ownership check naturally short-circuits and the
		// call succeeds without modifying anything.
		someTxHash := chainhash.HashH([]byte("some-other-tx"))
		err = store.Unspend(ctx, []*utxo.Spend{
			{
				TxID:         fx.tx.TxIDChainHash(),
				Vout:         0,
				UTXOHash:     utxoHash,
				SpendingData: spendpkg.NewSpendingData(&someTxHash, 0),
			},
		})
		require.NoError(t, err)

		// Verify we can still spend the UTXO normally.
		spends, err := store.Spend(ctx, fx.spendTx, store.GetBlockHeight()+1)
		require.NoError(t, err)
		require.Len(t, spends, 1)
	})
}

// TestStore_OutpointOnlySpend pins the below-checkpoint outpoint-only spend on both spend routes: it
// needs no parent output, keeps the output's own utxo hash, and refuses what a hashed spend refuses.
func TestStore_OutpointOnlySpend(t *testing.T) {
	t.Parallel()

	for _, route := range []struct {
		name              string
		enableExpressions bool
		nativeOps         bool
	}{
		{name: "lua", enableExpressions: false},
		{name: "expressions", enableExpressions: true},
		// Native only on the fork image (AEROSPIKE_CONTAINER_IMAGE); the stock image falls back to Lua.
		{name: "native ops", nativeOps: true},
	} {
		t.Run(route.name, func(t *testing.T) {
			tSettings := test.CreateBaseTestSettings(t)
			if route.enableExpressions {
				tSettings.UtxoStore.UtxoBatchSize = 1
				tSettings.Aerospike.EnableSpendFilterExpressions = true
			}

			tSettings.Aerospike.UseNativeTeranodeOps = route.nativeOps

			client, store, ctx, deferFn := initAerospike(t, tSettings, ulogger.NewErrorTestLogger(t))
			t.Cleanup(deferFn)

			outpointOnly := utxo.IgnoreFlags{SkipUTXOHashCheck: true}

			// On the BSV fork every teranode UDF runs the C module, so the mode is on only where it
			// proves the skip; anywhere else the store reports it off and such a spend is refused.
			require.Equal(t, serverSkipsUtxoHash(), store.OutpointOnlySpendReady())
			require.True(t, store.SupportsOutpointOnlySpend(), "the store type may hold outpoint-only records on any server")

			if !store.OutpointOnlySpendReady() {
				fx := newTxFixtures(t)
				_, err := store.Create(ctx, fx.tx, 101)
				require.NoError(t, err)

				spends, err := store.Spend(ctx, withoutParentOutputs(fx.spendTx), store.GetBlockHeight()+1, outpointOnly)
				require.Error(t, err)
				require.Len(t, spends, 1)
				require.ErrorIs(t, spends[0].Err, errors.ErrUtxoHashMismatch, "a server without the skip refuses the spend and writes nothing")

				return
			}

			utxosOf := func(t *testing.T, fx *txFixtures, vout uint32) []byte {
				t.Helper()

				key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySource(fx.tx.TxIDChainHash(), vout, store.GetUtxoBatchSize()))
				require.NoError(t, err)

				rec, err := client.Get(util.GetAerospikeReadPolicy(tSettings), key, fields.Utxos.String())
				require.NoError(t, err)

				utxos, ok := rec.Bins[fields.Utxos.String()].([]interface{})
				require.True(t, ok)

				entry, ok := utxos[int(vout)%store.GetUtxoBatchSize()].([]byte)
				require.True(t, ok)

				return entry
			}

			newFixture := func(t *testing.T) *txFixtures {
				t.Helper()

				fx := newTxFixtures(t)
				_, err := store.Create(ctx, fx.tx, 101)
				require.NoError(t, err)

				return fx
			}

			t.Run("spends without the parent output and keeps the utxo hash", func(t *testing.T) {
				fx := newFixture(t)

				spends, err := store.Spend(ctx, withoutParentOutputs(fx.spendTx), store.GetBlockHeight()+1, outpointOnly)
				require.NoError(t, err)
				require.Len(t, spends, 1)
				require.True(t, spends[0].OutpointOnly)

				entry := utxosOf(t, fx, 0)
				require.Len(t, entry, 68, "a spent entry is the utxo hash and the spending data")
				require.Equal(t, fx.utxoHash0[:], entry[:32], "the spend keeps the output's own hash, not the zero hash it carried")

				resp, err := store.GetSpend(ctx, &utxo.Spend{TxID: fx.tx.TxIDChainHash(), Vout: 0, UTXOHash: fx.utxoHash0})
				require.NoError(t, err)
				require.Equal(t, int(utxo.Status_SPENT), resp.Status)
				require.Equal(t, fx.spendTx.TxIDChainHash().String(), resp.SpendingData.TxID.String())
			})

			t.Run("a second spender is refused", func(t *testing.T) {
				fx := newFixture(t)

				_, err := store.Spend(ctx, withoutParentOutputs(fx.spendTx), store.GetBlockHeight()+1, outpointOnly)
				require.NoError(t, err)

				other := fx.spendTx2.Clone()
				other.Version = fx.spendTx.Version + 1

				spends, err := store.Spend(ctx, withoutParentOutputs(other), store.GetBlockHeight()+1, outpointOnly)
				require.ErrorIs(t, err, errors.ErrUtxoError)
				require.Len(t, spends, 1)
				require.ErrorIs(t, spends[0].Err, errors.ErrSpent)
				require.Equal(t, fx.spendTx.TxIDChainHash().String(), spends[0].ConflictingTxID.String())
			})

			t.Run("an index past the outputs fails", func(t *testing.T) {
				fx := newFixture(t)

				pastEnd := withoutParentOutputs(fx.spendTx)
				pastEnd.Inputs[0].PreviousTxOutIndex = uint32(len(fx.tx.Outputs)) //nolint:gosec // a fixture's output count

				_, err := store.Spend(ctx, pastEnd, store.GetBlockHeight()+1, outpointOnly)
				require.Error(t, err)
			})

			t.Run("a spend without the flag still checks the hash", func(t *testing.T) {
				fx := newFixture(t)

				wrongHash := fx.spendTx.Clone()
				wrongHash.Inputs[0].PreviousTxSatoshis++

				spends, err := store.Spend(ctx, wrongHash, store.GetBlockHeight()+1)
				require.Error(t, err)
				require.Len(t, spends, 1)
				require.ErrorIs(t, spends[0].Err, errors.ErrUtxoHashMismatch)
				require.Len(t, utxosOf(t, fx, 0), 32, "nothing was spent")
			})

			t.Run("an unspend reverses it and keeps the utxo hash", func(t *testing.T) {
				fx := newFixture(t)

				spends, err := store.Spend(ctx, withoutParentOutputs(fx.spendTx), store.GetBlockHeight()+1, outpointOnly)
				require.NoError(t, err)

				require.NoError(t, store.Unspend(ctx, spends))
				require.Equal(t, fx.utxoHash0[:], utxosOf(t, fx, 0), "the unspent entry is the output's own hash")

				// A hashed spend of the same output passes the hash check, so the hash survived both writes.
				_, err = store.Spend(ctx, fx.spendTx2, store.GetBlockHeight()+1)
				require.NoError(t, err)
			})
		})
	}
}

// serverSkipsUtxoHash says whether the server under test skips the utxo hash for an outpoint-only
// spend: stock Aerospike runs teranode.lua, which does; a fork image (TERANODE_TEST_AEROSPIKE_IMAGE)
// does only when AEROSPIKE_EXPECT_OUTPOINT_ONLY=true says its mod-teranode reads the skip.
func serverSkipsUtxoHash() bool {
	return os.Getenv("TERANODE_TEST_AEROSPIKE_IMAGE") == "" || os.Getenv("AEROSPIKE_EXPECT_OUTPOINT_ONLY") == "true"
}

// withoutParentOutputs is a copy of tx whose inputs carry no parent output, as quick validation
// hands them to the store below the checkpoint.
func withoutParentOutputs(tx *bt.Tx) *bt.Tx {
	clone := tx.Clone()
	for _, input := range clone.Inputs {
		input.PreviousTxScript = nil
		input.PreviousTxSatoshis = 0
	}

	clone.SetExtended(false)

	return clone
}

// TestStore_SpendNilTxPanicRecovery exercises the real Spend function with a nil
// *bt.Tx, which triggers a nil pointer dereference inside utxo.GetSpends. This
// covers the defer/named-return/&err plumbing in Spend itself rather than just
// the helper unit-tested in spend_panic_test.go.
func TestStore_SpendNilTxPanicRecovery(t *testing.T) {
	t.Parallel()

	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	_, store, ctx, deferFn := initAerospike(t, tSettings, logger)
	t.Cleanup(deferFn)

	spends, err := store.Spend(ctx, nil, store.GetBlockHeight()+1)
	require.Error(t, err, "Spend must surface panic as error, not return (nil, nil)")
	require.Nil(t, spends)
	require.Contains(t, err.Error(), "panic")
}
