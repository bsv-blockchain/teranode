package aerospike_test

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestStoreExternallySuccessScenarios tests that storeExternallyWithLock returns
// success in the correct scenarios according to the "finish off previous attempt" pattern
func TestStoreExternallySuccessScenarios(t *testing.T) {
	t.Parallel()

	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	settings := test.CreateBaseTestSettings(t)

	_, store, _, cleanup := initAerospike(t, settings, logger)
	defer cleanup()

	t.Run("Scenario A: 100% success - all records created fresh", func(t *testing.T) {

		// Create a transaction that requires multiple records
		tx := createTransactionWithOutputs(settings.UtxoStore.UtxoBatchSize + 1) // 2 records needed

		// First attempt - should succeed completely
		_, err := store.Create(ctx, tx, 100)
		require.NoError(t, err, "First complete creation should succeed")

		// Verify transaction exists and is not creating
		txMeta, err := store.Get(ctx, tx.TxIDChainHash())
		require.NoError(t, err)
		require.NotNil(t, txMeta)
		assert.False(t, txMeta.Locked, "Transaction should not be locked")
		// Note: creating flag is cleared, so we can't check it via Get
	})

	t.Run("Scenario B: Partial success - some records already exist (KEY_EXISTS_ERROR)", func(t *testing.T) {

		// Simulate a partial creation by manually creating some records with creating=true
		tx := createTransactionWithOutputs(settings.UtxoStore.UtxoBatchSize + 1) // 2 records needed

		// Manually create first record with creating=true to simulate partial failure
		txMeta1, err := store.Create(ctx, tx, 100)
		require.NoError(t, err)

		// Now create again - should "finish off" the previous attempt
		// This simulates:
		// - Process A created some records (with creating=true)
		// - Process A failed partway
		// - Process B tries to create (should complete it)
		_, err = store.Create(ctx, tx, 100)

		// Should get TxExistsError, not a processing error
		require.Error(t, err, "Second attempt should detect transaction exists")
		var txExistsErr *errors.Error
		assert.True(t, errors.As(err, &txExistsErr) && txExistsErr.Is(errors.ErrTxExists),
			"Should be TxExistsError: %v", err)

		// But the first attempt should have succeeded
		require.NotNil(t, txMeta1)
	})

	t.Run("Scenario C: Recovery - complete partial transaction from previous failed attempt", func(t *testing.T) {

		// This test simulates the core "finish off" behavior
		// We'll use the raw StoreTransactionExternally to have more control

		tx := createTransactionWithOutputs(settings.UtxoStore.UtxoBatchSize + 1) // 2 records

		// First attempt - create the transaction
		// This will create both records with creating=true and then clear the flag
		bItem1, binsToStore1 := prepareBatchStoreItem(t, store, tx, 100, []uint32{}, []uint32{}, []int{})
		go store.StoreTransactionExternally(ctx, bItem1, binsToStore1)

		err := bItem1.RecvDone()
		require.NoError(t, err, "First attempt should succeed")

		// Second attempt - should get "already exists" because transaction is complete
		bItem2, binsToStore2 := prepareBatchStoreItem(t, store, tx, 100, []uint32{}, []uint32{}, []int{})
		go store.StoreTransactionExternally(ctx, bItem2, binsToStore2)

		err = bItem2.RecvDone()
		require.Error(t, err, "Second attempt should fail with already exists")
		var txExistsErr *errors.Error
		assert.True(t, errors.As(err, &txExistsErr) && txExistsErr.Is(errors.ErrTxExists),
			"Should be TxExistsError indicating transaction exists: %v", err)
	})

	t.Run("Scenario D: Multiple concurrent attempts - only first complete wins", func(t *testing.T) {

		// Multiple processes try to create the same transaction
		// Only the first one to COMPLETE all records should succeed
		// Others should get "already exists" or "in progress"

		tx := createTransactionWithOutputs(settings.UtxoStore.UtxoBatchSize + 1) // Small for faster test

		// Try to create the same transaction 3 times concurrently
		results := make([]error, 3)
		done := make(chan int, 3)

		for i := 0; i < 3; i++ {
			go func(idx int) {
				_, err := store.Create(ctx, tx, 100)
				results[idx] = err
				done <- idx
			}(i)
		}

		// Wait for all to complete
		for i := 0; i < 3; i++ {
			<-done
		}

		// Exactly one should succeed, others should get "already exists" or "in progress"
		successCount := 0
		for i, err := range results {
			if err == nil {
				successCount++
				t.Logf("Attempt %d: SUCCESS", i)
			} else {
				t.Logf("Attempt %d: %v", i, err)
				// Should be either TxExistsError (for both "in progress" and "already exists" cases)
				var txExistsErr *errors.Error
				assert.True(t, errors.As(err, &txExistsErr) && txExistsErr.Is(errors.ErrTxExists),
					"Error should be TxExistsError indicating concurrent access: %v", err)
			}
		}

		assert.Equal(t, 1, successCount, "Exactly one attempt should succeed completely")
	})
}

// TestStoreExternallyMasterRecordDecidesCreation drives the issue 1442 regression through
// the production path against a real server, rather than through the classifier alone.
//
// The scenario needs no concurrency and no injected errors. A multi-record transaction is
// created, then its child record is removed, leaving the master behind - the same end state
// a partial batch failure leaves, since a failed attempt deliberately leaves its records in
// place for the next one to complete. A second attempt then finds the master already present
// and writes only the missing child.
//
// That attempt must NOT report that it created the transaction. The master carries the
// mined-state bins, so the earlier writer's metadata is what stands; reporting success is
// what suppressed block validation's mined-info repair and left mined transactions recorded
// as unmined. Before the fix the second attempt returned success here, because it had
// written *a* record.
func TestStoreExternallyMasterRecordDecidesCreation(t *testing.T) {
	t.Parallel()

	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	settings := test.CreateBaseTestSettings(t)

	client, store, _, cleanup := initAerospike(t, settings, logger)
	defer cleanup()

	tx := createTransactionWithOutputs(settings.UtxoStore.UtxoBatchSize + 1) // master + one child
	txHash := tx.TxIDChainHash()

	_, err := store.Create(ctx, tx, 100)
	require.NoError(t, err, "the first attempt owns the master and should succeed")

	// Drop the child, keeping the master. This is the state a partial failure leaves.
	childKeySource := uaerospike.CalculateKeySourceInternal(txHash, 1)
	childKey, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), childKeySource)
	require.NoError(t, err)

	existed, aErr := client.Delete(util.GetAerospikeWritePolicy(settings, 0), childKey)
	require.NoError(t, aErr)
	require.True(t, existed, "the child record should have been there to delete")

	// The second attempt writes the missing child, but the master is not its own.
	bItem, binsToStore := prepareBatchStoreItem(t, store, tx, 100, []uint32{}, []uint32{}, []int{})
	go store.StoreTransactionExternally(ctx, bItem, binsToStore)

	err = bItem.RecvDone()
	require.Error(t, err,
		"filling in a missing child over someone else's master is not creating the transaction")

	var txExistsErr *errors.Error
	require.True(t, errors.As(err, &txExistsErr) && txExistsErr.Is(errors.ErrTxExists),
		"the caller must be told the transaction already exists, so it runs its mined-info repair: %v", err)

	// The child really was written back, so the transaction is whole again.
	record, aErr := client.Get(util.GetAerospikeReadPolicy(settings), childKey)
	require.NoError(t, aErr, "the second attempt should still have completed the missing child")
	require.NotNil(t, record)
}

// TestCreatingBinRemoval verifies that the creating bin is properly removed after transaction creation
func TestCreatingBinRemoval(t *testing.T) {
	t.Parallel()

	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	settings := test.CreateBaseTestSettings(t)

	client, store, _, cleanup := initAerospike(t, settings, logger)
	defer cleanup()

	t.Run("Unlocked transaction - creating bin removed", func(t *testing.T) {

		// Create a transaction that requires multiple records (external storage)
		tx := createTransactionWithOutputs(settings.UtxoStore.UtxoBatchSize + 1)

		// Create the transaction without locked flag
		_, err := store.Create(ctx, tx, 100)
		require.NoError(t, err, "Transaction creation should succeed")

		// Verify the creating bin is NOT present in the records
		txHash := tx.TxIDChainHash()
		numRecords := 2 // Should have 2 records for UtxoBatchSize + 1 outputs

		for i := 0; i < numRecords; i++ {
			keySource := uaerospike.CalculateKeySourceInternal(txHash, uint32(i))
			key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), keySource)
			require.NoError(t, err)

			record, err := client.Get(util.GetAerospikeReadPolicy(settings), key)
			require.NoError(t, err, "Should be able to read record %d", i)
			require.NotNil(t, record)

			// Verify creating bin is NOT present (or is nil/false)
			creatingValue, exists := record.Bins[fields.Creating.String()]
			if exists {
				// If it exists, it should be false or nil
				assert.Nil(t, creatingValue, "Record %d should not have creating bin set after creation", i)
			}
			t.Logf("Record %d: creating bin properly cleared", i)
		}
	})

	t.Run("Locked transaction - creating bin still removed", func(t *testing.T) {

		// Create a transaction that requires multiple records (external storage)
		tx := createTransactionWithOutputs(settings.UtxoStore.UtxoBatchSize + 1)

		// Create the transaction WITH locked flag
		_, err := store.Create(ctx, tx, 100, utxo.WithLocked(true))
		require.NoError(t, err, "Locked transaction creation should succeed")

		// Verify the creating bin is NOT present in the records (even for locked transactions)
		txHash := tx.TxIDChainHash()
		numRecords := 2 // Should have 2 records for UtxoBatchSize + 1 outputs

		for i := 0; i < numRecords; i++ {
			keySource := uaerospike.CalculateKeySourceInternal(txHash, uint32(i))
			key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), keySource)
			require.NoError(t, err)

			record, err := client.Get(util.GetAerospikeReadPolicy(settings), key)
			require.NoError(t, err, "Should be able to read record %d", i)
			require.NotNil(t, record)

			// Verify creating bin is NOT present (or is nil/false)
			creatingValue, exists := record.Bins[fields.Creating.String()]
			if exists {
				// If it exists, it should be false or nil
				assert.Nil(t, creatingValue, "Record %d should not have creating bin set after creation (even for locked)", i)
			}

			// Verify locked flag IS present and true
			lockedValue, exists := record.Bins[fields.Locked.String()]
			if i == 0 { // Only first record has locked field
				require.True(t, exists, "Record 0 should have locked bin")
				assert.True(t, lockedValue.(bool), "Record 0 locked bin should be true")
			}

			t.Logf("Record %d: creating bin properly cleared, locked=%v", i, lockedValue)
		}
	})

	t.Run("Small transaction - no creating bin needed", func(t *testing.T) {

		// Create a small transaction that fits in a single record (not external)
		tx := createTransactionWithOutputs(10) // Small transaction

		// Create the transaction
		_, err := store.Create(ctx, tx, 100)
		require.NoError(t, err, "Small transaction creation should succeed")

		// Verify the creating bin was never set (not needed for single-record transactions)
		txHash := tx.TxIDChainHash()
		key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), txHash.CloneBytes())
		require.NoError(t, err)

		record, err := client.Get(util.GetAerospikeReadPolicy(settings), key)
		require.NoError(t, err, "Should be able to read record")
		require.NotNil(t, record)

		// Verify creating bin is NOT present
		_, exists := record.Bins[fields.Creating.String()]
		assert.False(t, exists, "Small transaction should never have creating bin")
		t.Logf("Small transaction: creating bin was never set (as expected)")
	})
}

// TestStoreExternallyWithLock_BatchOperateFails verifies that a top-level error
// from BatchOperate (e.g. connection lost, all-nodes timeout) is surfaced through
// bItem.done rather than silently treated as success.
func TestStoreExternallyWithLock_BatchOperateFails(t *testing.T) {
	t.Parallel()

	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	settings := test.CreateBaseTestSettings(t)

	_, store, _, cleanup := initAerospike(t, settings, logger)
	defer cleanup()

	tx := createTransactionWithOutputs(settings.UtxoStore.UtxoBatchSize + 1)

	store.SetBatchOperateFn(func(_ *aerospike.BatchPolicy, _ []aerospike.BatchRecordIfc) aerospike.Error {
		return aerospike.ErrNetwork
	})
	defer store.SetBatchOperateFn(nil)

	bItem, binsToStore := prepareBatchStoreItem(t, store, tx, 100, []uint32{}, []uint32{}, []int{})
	go store.StoreTransactionExternally(ctx, bItem, binsToStore)

	err := bItem.RecvDone()
	require.Error(t, err, "BatchOperate failure must be surfaced to bItem.done")

	var teranodeErr *errors.Error
	require.True(t, errors.As(err, &teranodeErr), "error should be a teranode errors.Error: %v", err)
	require.True(t, teranodeErr.Is(errors.ErrStorageError), "a failed records write is a store fault: %v", err)
	require.True(t, errors.IsTransientLocalError(err), "legacy sync must keep the block for a retry: %v", err)
	require.Contains(t, err.Error(), tx.TxIDChainHash().String(), "error should mention the tx hash")
}

// TestStoreExternallyWithLock_MasterMayExistLeavesOutcomeUnknown checks that a
// multi-record create whose master record may exist reaches the caller marked
// outcome-unknown. utxo.SequentialSpendAndCreate unspends the inputs of a
// create that failed for certain, and doing that while the master record
// stands leaves a stored transaction with live inputs. A batch the server
// rejected before writing anything stays a plain failure.
func TestStoreExternallyWithLock_MasterMayExistLeavesOutcomeUnknown(t *testing.T) {
	t.Parallel()

	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}

	cases := []struct {
		name        string
		batchFn     func(client *uaerospike.Client) func(*aerospike.BatchPolicy, []aerospike.BatchRecordIfc) aerospike.Error
		wantUnknown bool
	}{
		{
			// The records are written, and the client reports the call in doubt,
			// as a timeout after sending does.
			name: "write lands, call in doubt",
			batchFn: func(client *uaerospike.Client) func(*aerospike.BatchPolicy, []aerospike.BatchRecordIfc) aerospike.Error {
				return func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
					_ = client.BatchOperate(policy, records)

					return &aerospike.AerospikeError{ResultCode: types.TIMEOUT, InDoubt: true}
				}
			},
			wantUnknown: true,
		},
		{
			// The master record is written and a child record fails.
			name: "master written, child failed",
			batchFn: func(client *uaerospike.Client) func(*aerospike.BatchPolicy, []aerospike.BatchRecordIfc) aerospike.Error {
				return func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
					if err := client.BatchOperate(policy, records); err != nil {
						return err
					}

					records[1].BatchRec().Err = &aerospike.AerospikeError{ResultCode: types.PARAMETER_ERROR}
					records[1].BatchRec().ResultCode = types.PARAMETER_ERROR

					return nil
				}
			},
			wantUnknown: true,
		},
		{
			name: "server rejected the batch, nothing written",
			batchFn: func(_ *uaerospike.Client) func(*aerospike.BatchPolicy, []aerospike.BatchRecordIfc) aerospike.Error {
				return func(_ *aerospike.BatchPolicy, _ []aerospike.BatchRecordIfc) aerospike.Error {
					return &aerospike.AerospikeError{ResultCode: types.PARAMETER_ERROR}
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			logger := ulogger.NewErrorTestLogger(t)
			settings := test.CreateBaseTestSettings(t)

			client, store, _, cleanup := initAerospike(t, settings, logger)
			defer cleanup()

			tx := createTransactionWithOutputs(settings.UtxoStore.UtxoBatchSize + 1)

			store.SetBatchOperateFn(tc.batchFn(client))
			defer store.SetBatchOperateFn(nil)

			bItem, binsToStore := prepareBatchStoreItem(t, store, tx, 100, []uint32{}, []uint32{}, []int{})
			go store.StoreTransactionExternally(ctx, bItem, binsToStore)

			err := bItem.RecvDone()
			require.Error(t, err)
			require.Equal(t, tc.wantUnknown, utxo.IsCreateOutcomeUnknown(err), "result: %v", err)
			require.True(t, errors.IsTransientLocalError(err), "a failed records write is a store fault: %v", err)
		})
	}
}
