package pruner

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/lanereader/lanetest"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	aeroTest "github.com/bsv-blockchain/testcontainers-aerospike-go"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// createTestSettings creates default settings for testing
func createTestSettings() *settings.Settings {
	return &settings.Settings{
		UtxoStore: settings.UtxoStoreSettings{
			UtxoBatchSize: 128,
		},
		Pruner: settings.PrunerSettings{
			UTXODefensiveEnabled:       false,
			UTXODefensiveBatchReadSize: 10000,
			UTXOChunkGroupLimit:        10,
			UTXOProgressLogInterval:    30 * time.Second,
		},
	}
}

func TestCleanupServiceLogicWithoutProcessor(t *testing.T) {
	logger := ulogger.NewErrorTestLogger(t, func() {})
	ctx := context.Background()

	container, err := aeroTest.RunContainer(ctx, aeroTest.WithImage(test.AerospikeImage))
	test.SkipIfContainerUnavailable(t, err)

	t.Cleanup(func() {
		err = container.Terminate(ctx)
		require.NoError(t, err)
	})

	host, err := container.Host(ctx)
	require.NoError(t, err)

	port, err := container.ServicePort(ctx)
	require.NoError(t, err)

	client, err := uaerospike.NewClient(host, port)
	require.NoError(t, err)

	// Create a mock index waiter that actually creates the index
	mockIndexWaiter := &MockIndexWaiter{
		Client:    client,
		Namespace: "test",
		Set:       "test",
	}

	opts := Options{
		Logger:        logger,
		Client:        client,
		ExternalStore: memory.New(),
		Namespace:     "test",
		Set:           "test",
		IndexWaiter:   mockIndexWaiter,
	}

	t.Run("Valid block height", func(t *testing.T) {
		service, err := NewService(createTestSettings(), opts)
		require.NoError(t, err)

		service.Start(ctx)

		// Wait for index to be ready
		time.Sleep(2 * time.Second)

		pruneCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		recordsProcessed, err := service.Prune(pruneCtx, 1, "<test-hash>")
		require.NoError(t, err)
		require.GreaterOrEqual(t, recordsProcessed, int64(0))
	})

	t.Run("Multiple block heights", func(t *testing.T) {
		service, err := NewService(createTestSettings(), opts)
		require.NoError(t, err)

		service.Start(ctx)

		// Wait for index to be ready
		time.Sleep(2 * time.Second)

		pruneCtx1, cancel1 := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel1()
		recordsProcessed, err := service.Prune(pruneCtx1, 1, "<test-hash>")
		require.NoError(t, err)
		require.GreaterOrEqual(t, recordsProcessed, int64(0))

		pruneCtx2, cancel2 := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel2()
		recordsProcessed, err = service.Prune(pruneCtx2, 2, "<test-hash>")
		require.NoError(t, err)
		require.GreaterOrEqual(t, recordsProcessed, int64(0))
	})

	t.Run("Sequential pruning operations", func(t *testing.T) {
		service, err := NewService(createTestSettings(), opts)
		require.NoError(t, err)

		service.Start(ctx)

		// Wait for index to be ready
		time.Sleep(2 * time.Second)

		// Prune at multiple heights sequentially
		for height := uint32(1); height <= 4; height++ {
			pruneCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			recordsProcessed, err := service.Prune(pruneCtx, height, "<test-hash>")
			cancel()
			require.NoError(t, err)
			require.GreaterOrEqual(t, recordsProcessed, int64(0))
		}
	})
}

func TestNewServiceValidation(t *testing.T) {
	logger := ulogger.NewErrorTestLogger(t, func() {})
	client := &uaerospike.Client{}

	mockIndexWaiter := &MockIndexWaiter{
		Client:    client,
		Namespace: "test",
		Set:       "test",
	}

	// The lane rule's push-back moves a delete height by the lane depth, the depth its judge settles at.
	t.Run("Lane depth", func(t *testing.T) {
		opts := Options{Logger: logger, Client: client, ExternalStore: memory.New(), Namespace: "test", Set: "test", IndexWaiter: mockIndexWaiter}

		for _, c := range lanetest.DepthCases {
			service, err := NewService(c.Apply(createTestSettings()), opts)
			require.NoError(t, err)
			require.Equal(t, c.Want, service.laneDepth, c.Name)
		}
	})

	t.Run("Missing logger", func(t *testing.T) {
		opts := Options{
			Client:        client,
			ExternalStore: memory.New(),
			Namespace:     "test",
			Set:           "test",
			IndexWaiter:   mockIndexWaiter,
		}

		service, err := NewService(createTestSettings(), opts)
		assert.Error(t, err)
		assert.Nil(t, service)
	})

	t.Run("Missing client", func(t *testing.T) {
		opts := Options{
			Logger:        logger,
			ExternalStore: memory.New(),
			Namespace:     "test",
			Set:           "test",
			IndexWaiter:   mockIndexWaiter,
		}

		service, err := NewService(createTestSettings(), opts)
		assert.Error(t, err)
		assert.Nil(t, service)
	})

	t.Run("Missing external store", func(t *testing.T) {
		opts := Options{
			Logger:      logger,
			Client:      client,
			Namespace:   "test",
			Set:         "test",
			IndexWaiter: mockIndexWaiter,
		}

		service, err := NewService(createTestSettings(), opts)
		assert.Error(t, err)
		assert.Nil(t, service)
	})

	t.Run("Missing namespace", func(t *testing.T) {
		opts := Options{
			Logger:        logger,
			Client:        client,
			ExternalStore: memory.New(),
			Set:           "test",
			IndexWaiter:   mockIndexWaiter,
		}

		service, err := NewService(createTestSettings(), opts)
		assert.Error(t, err)
		assert.Nil(t, service)
	})

	t.Run("Missing set", func(t *testing.T) {
		opts := Options{
			Logger:        logger,
			Client:        client,
			ExternalStore: memory.New(),
			Namespace:     "test",
			IndexWaiter:   mockIndexWaiter,
		}

		service, err := NewService(createTestSettings(), opts)
		assert.Error(t, err)
		assert.Nil(t, service)
	})

	t.Run("Missing IndexWaiter", func(t *testing.T) {
		opts := Options{
			Logger:        logger,
			Client:        client,
			ExternalStore: memory.New(),
			Namespace:     "test",
			Set:           "test",
		}

		service, err := NewService(createTestSettings(), opts)
		assert.Error(t, err)
		assert.Nil(t, service)
	})
}

func TestServiceStartStop(t *testing.T) {
	logger := ulogger.NewErrorTestLogger(t, func() {})
	ctx := context.Background()

	container, err := aeroTest.RunContainer(ctx, aeroTest.WithImage(test.AerospikeImage))
	test.SkipIfContainerUnavailable(t, err)

	host, err := container.Host(ctx)
	require.NoError(t, err)

	port, err := container.ServicePort(ctx)
	require.NoError(t, err)

	client, err := uaerospike.NewClient(host, port)
	require.NoError(t, err)

	mockIndexWaiter := &MockIndexWaiter{
		Client:    client,
		Namespace: "test",
		Set:       "test",
	}

	service, err := NewService(createTestSettings(), Options{
		Logger:        logger,
		Client:        client,
		ExternalStore: memory.New(),
		Namespace:     "test",
		Set:           "test",
		IndexWaiter:   mockIndexWaiter,
	})
	require.NoError(t, err)

	// Create a context with cancel
	ctx, cancel := context.WithCancel(context.Background())

	// Start the service (this will create the index in a goroutine)
	service.Start(ctx)

	// Wait a bit for the index to be ready
	time.Sleep(100 * time.Millisecond)

	// Cancel the context
	cancel()

	// The service doesn't have a Stop method anymore - cancelling the context is sufficient
}

func TestDeleteAtHeight(t *testing.T) {
	logger := ulogger.New("test")
	ctx := context.Background()

	container, err := aeroTest.RunContainer(ctx, aeroTest.WithImage(test.AerospikeImage))
	test.SkipIfContainerUnavailable(t, err)

	t.Cleanup(func() {
		err = container.Terminate(ctx)
		require.NoError(t, err)
	})

	host, err := container.Host(ctx)
	require.NoError(t, err)

	port, err := container.ServicePort(ctx)
	require.NoError(t, err)

	client, err := uaerospike.NewClient(host, port)
	require.NoError(t, err)

	// Create a test namespace and set
	namespace := "test"
	set := "test"

	// Create a mock index waiter that actually creates the index
	mockIndexWaiter := &MockIndexWaiter{
		Client:    client,
		Namespace: namespace,
		Set:       set,
	}

	// Create a cleanup service
	service, err := NewService(createTestSettings(), Options{
		Logger:        logger,
		Client:        client,
		ExternalStore: memory.New(),
		Namespace:     namespace,
		Set:           set,
		IndexWaiter:   mockIndexWaiter,
	})
	require.NoError(t, err)

	// Start the service (this will create the index and start the job manager)
	service.Start(ctx)

	// Wait for index to be ready
	time.Sleep(2 * time.Second)

	// Create some test records
	writePolicy := aerospike.NewWritePolicy(0, 0)

	txIDParent := chainhash.HashH([]byte("parent"))
	keySourceParent := uaerospike.CalculateKeySource(&txIDParent, 0, 128)
	keyParent, _ := aerospike.NewKey(namespace, set, keySourceParent)

	txID1 := chainhash.HashH([]byte("test1"))
	key1, _ := aerospike.NewKey(namespace, set, txID1[:])

	txID2Parent := chainhash.HashH([]byte("parent2"))
	keySourceParent2 := uaerospike.CalculateKeySource(&txID2Parent, 0, 128)
	keyParent2, _ := aerospike.NewKey(namespace, set, keySourceParent2)

	txID2 := chainhash.HashH([]byte("test2"))
	key2, _ := aerospike.NewKey(namespace, set, txID2[:])

	input1 := &bt.Input{
		PreviousTxOutIndex: 0,
		PreviousTxSatoshis: 100,
	}
	_ = input1.PreviousTxIDAdd(&txIDParent)

	input2 := &bt.Input{
		PreviousTxOutIndex: 0,
		PreviousTxSatoshis: 200,
	}
	_ = input2.PreviousTxIDAdd(&txID2Parent)

	// create parent record that should be marked before deletion of child
	err = client.Put(writePolicy, keyParent, aerospike.BinMap{
		fields.TxID.String():           txIDParent.CloneBytes(),
		fields.DeleteAtHeight.String(): 0,
	})
	require.NoError(t, err)

	// Create record 1 with deleteAtHeight = 0 (not to be deleted)
	err = client.Put(writePolicy, key1, aerospike.BinMap{
		fields.TxID.String():           txID1.CloneBytes(),
		fields.Inputs.String():         []interface{}{input1.Bytes(true)},
		fields.DeleteAtHeight.String(): 0,
	})
	require.NoError(t, err)

	// Create record 2 with deleteAtHeight = 0 (not to be deleted)
	err = client.Put(writePolicy, key2, aerospike.BinMap{
		fields.TxID.String():           txID2.CloneBytes(),
		fields.Inputs.String():         []interface{}{input2.Bytes(true)},
		fields.DeleteAtHeight.String(): 0,
	})
	require.NoError(t, err)

	// Verify the records were created
	record, err := client.Get(nil, key1)
	require.NoError(t, err)
	assert.NotNil(t, record)

	record, err = client.Get(nil, key2)
	require.NoError(t, err)
	assert.NotNil(t, record)

	// Run prune synchronously
	ctx1, cancel1 := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel1()

	recordsProcessed, err := service.Prune(ctx1, 1, "<test-hash>")
	require.NoError(t, err)
	require.GreaterOrEqual(t, recordsProcessed, int64(0))

	// Verify the record was not deleted
	record, err = client.Get(nil, key1)
	assert.NoError(t, err)
	assert.NotNil(t, record)

	// Update record 1 with deleteAtHeight = 3
	err = client.Put(writePolicy, key1, aerospike.BinMap{
		fields.DeleteAtHeight.String(): 3,
	})
	require.NoError(t, err)

	// Update record 2 with deleteAtHeight = 4
	err = client.Put(writePolicy, key2, aerospike.BinMap{
		fields.DeleteAtHeight.String(): 4,
	})
	require.NoError(t, err)

	record, err = client.Get(nil, key1)
	require.NoError(t, err)
	assert.NotNil(t, record)
	assert.Equal(t, 3, record.Bins[fields.DeleteAtHeight.String()])

	record, err = client.Get(nil, key2)
	require.NoError(t, err)
	assert.NotNil(t, record)
	assert.Equal(t, 4, record.Bins[fields.DeleteAtHeight.String()])

	// Run prune synchronously for height 2
	ctx2, cancel2 := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel2()

	recordsProcessed, err = service.Prune(ctx2, 2, "<test-hash>")
	require.NoError(t, err)
	require.GreaterOrEqual(t, recordsProcessed, int64(0))

	// Verify the record was not deleted
	record, err = client.Get(nil, key1)
	assert.NoError(t, err)
	assert.NotNil(t, record)

	// Run prune synchronously for height 3
	ctx3, cancel3 := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel3()

	recordsProcessed, err = service.Prune(ctx3, 3, "<test-hash>")
	require.NoError(t, err)
	require.GreaterOrEqual(t, recordsProcessed, int64(0))

	// Verify the record1 was deleted
	record, err = client.Get(nil, key1)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not found")
	assert.Nil(t, record)

	// Verify the record2 was not deleted
	record, err = client.Get(nil, key2)
	require.NoError(t, err)
	assert.NotNil(t, record)

	// the pruner deletes only: the surviving parent is not written to
	record, err = client.Get(nil, keyParent)
	require.NoError(t, err)
	assert.NotNil(t, record)
	assert.NotContains(t, record.Bins, fields.DeletedChildren.String(), "the pruner must not write a replay marker on the parent")

	// Run prune synchronously for height 4
	ctx4, cancel4 := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel4()

	recordsProcessed, err = service.Prune(ctx4, 4, "<test-hash>")
	require.NoError(t, err)
	require.GreaterOrEqual(t, recordsProcessed, int64(0))

	// Verify the record2 was deleted
	record, err = client.Get(nil, key2)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not found")
	assert.Nil(t, record)

	// verify that the parent2 record was not created
	record, err = client.Get(nil, keyParent2)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not found")
	assert.Nil(t, record)
}

func TestOptionsSimple(t *testing.T) {
	logger := ulogger.NewVerboseTestLogger(t)
	client := &uaerospike.Client{} // dummy client
	mockIndexWaiter := &MockIndexWaiter{
		Client:    client,
		Namespace: "test",
		Set:       "test",
	}

	t.Run("Default options struct fields", func(t *testing.T) {
		opts := Options{}
		assert.Nil(t, opts.Logger)
		assert.Nil(t, opts.Client)
		assert.Nil(t, opts.IndexWaiter)
		assert.Equal(t, "", opts.Namespace)
		assert.Equal(t, "", opts.Set)
	})

	t.Run("Populated options struct fields", func(t *testing.T) {
		opts := Options{
			Logger:        logger,
			Client:        client,
			ExternalStore: memory.New(),
			IndexWaiter:   mockIndexWaiter,
			Namespace:     "ns",
			Set:           "set",
		}
		assert.Equal(t, logger, opts.Logger)
		assert.Equal(t, client, opts.Client)
		assert.Equal(t, mockIndexWaiter, opts.IndexWaiter)
		assert.Equal(t, "ns", opts.Namespace)
		assert.Equal(t, "set", opts.Set)
	})
}

func TestServiceSimple(t *testing.T) {
	logger := ulogger.NewVerboseTestLogger(t)
	client := &uaerospike.Client{} // dummy client
	mockIndexWaiter := &MockIndexWaiter{
		Client:    client,
		Namespace: "test",
		Set:       "test",
	}

	t.Run("Service creation with valid options", func(t *testing.T) {
		opts := Options{
			Logger:        logger,
			Client:        client,
			ExternalStore: memory.New(),
			IndexWaiter:   mockIndexWaiter,
			Namespace:     "ns",
			Set:           "set",
		}

		service, err := NewService(createTestSettings(), opts)
		assert.NoError(t, err)
		assert.NotNil(t, service)
		assert.Equal(t, logger, service.logger)
		assert.Equal(t, client, service.client)
		assert.Equal(t, "ns", service.namespace)
		assert.Equal(t, "set", service.set)
	})

	t.Run("Service creation fails with missing required options", func(t *testing.T) {
		opts := Options{}
		service, err := NewService(createTestSettings(), opts)
		assert.Error(t, err)
		assert.Nil(t, service)
	})
}

// startPrunerService runs an Aerospike container and a started Service on it whose delete-at-height
// index is ready.
func startPrunerService(tb testing.TB, tSettings *settings.Settings) (*Service, *uaerospike.Client, *aeroTest.Container) {
	tb.Helper()

	ctx := context.Background()

	container, err := aeroTest.RunContainer(ctx, aeroTest.WithImage(test.AerospikeImage))
	test.SkipIfContainerUnavailable(tb, err)

	tb.Cleanup(func() {
		require.NoError(tb, container.Terminate(ctx))
	})

	host, err := container.Host(ctx)
	require.NoError(tb, err)

	port, err := container.ServicePort(ctx)
	require.NoError(tb, err)

	client, err := uaerospike.NewClient(host, port)
	require.NoError(tb, err)

	service, err := NewService(tSettings, Options{
		Logger:        ulogger.TestLogger{},
		Client:        client,
		ExternalStore: memory.New(),
		Namespace:     "test",
		Set:           "test",
		IndexWaiter:   &MockIndexWaiter{Client: client, Namespace: "test", Set: "test"},
	})
	require.NoError(tb, err)

	service.Start(ctx)
	require.Eventually(tb, service.indexReady.Load, 30*time.Second, 50*time.Millisecond)

	return service, client, container
}

// putPrunableRecords writes count master records due for deletion at deleteAtHeight, keyed from
// seed, each with the bins extra writes, and returns their keys.
func putPrunableRecords(tb testing.TB, client *uaerospike.Client, seed string, count, deleteAtHeight int, extra ...*aerospike.Operation) []*aerospike.Key {
	tb.Helper()

	keys := make([]*aerospike.Key, 0, count)
	writes := make([]aerospike.BatchRecordIfc, 0, count)
	policy := aerospike.NewBatchWritePolicy()

	for i := 0; i < count; i++ {
		txID := chainhash.HashH([]byte(fmt.Sprintf("%s-%d", seed, i)))

		key, err := aerospike.NewKey("test", "test", uaerospike.CalculateKeySourceInternal(&txID, 0))
		require.NoError(tb, err)

		keys = append(keys, key)
		writes = append(writes, aerospike.NewBatchWrite(policy, key, append([]*aerospike.Operation{
			aerospike.PutOp(aerospike.NewBin(fields.TxID.String(), txID.CloneBytes())),
			aerospike.PutOp(aerospike.NewBin(fields.TotalExtraRecs.String(), 0)),
			aerospike.PutOp(aerospike.NewBin(fields.DeleteAtHeight.String(), deleteAtHeight)),
		}, extra...)...))
	}

	for start := 0; start < len(writes); start += 5000 {
		batch := writes[start:min(start+5000, len(writes))]
		require.NoError(tb, client.BatchOperate(nil, batch))

		for _, w := range batch {
			require.NoError(tb, w.BatchRec().Err)
		}
	}

	return keys
}

func countExisting(t *testing.T, client *uaerospike.Client, keys []*aerospike.Key) int {
	t.Helper()

	exists, err := client.BatchExists(nil, keys)
	require.NoError(t, err)

	n := 0

	for _, e := range exists {
		if e {
			n++
		}
	}

	return n
}

// The partition worker reads the delete-at-height query inline (QueryPartitionsRawContext): it prunes
// every due record across several chunks and leaves records due later, and stops on cancellation.
func TestPartitionWorkerRawQuery(t *testing.T) {
	tSettings := createTestSettings()
	tSettings.Pruner.UTXOChunkSize = 100
	tSettings.Pruner.UTXOChunkGroupLimit = 1

	service, client, container := startPrunerService(t, tSettings)

	due := putPrunableRecords(t, client, "due", 1050, 5)
	later := putPrunableRecords(t, client, "later", 30, 9)

	t.Run("a cancelled context prunes nothing", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		_, _, err := service.partitionWorker(ctx, 5, 0, 4096)
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, len(due), countExisting(t, client, due))
	})

	t.Run("prunes every due record and only those", func(t *testing.T) {
		processed := int64(0)

		// Split the keyspace as PruneWithPartitions does, so every range is read on its own.
		for start := 0; start < 4096; start += 1024 {
			n, skipped, err := service.partitionWorker(context.Background(), 5, start, 1024)
			require.NoError(t, err)
			require.Zero(t, skipped)

			processed += n
		}

		require.Equal(t, int64(len(due)), processed)
		require.Zero(t, countExisting(t, client, due))
		require.Equal(t, len(later), countExisting(t, client, later))
	})

	t.Run("a failed delete batch fails the worker", func(t *testing.T) {
		service.batchOperateFn = func(_ *aerospike.BatchPolicy, _ []aerospike.BatchRecordIfc) error {
			return errors.NewProcessingError("delete batch failed")
		}

		defer func() { service.batchOperateFn = nil }()

		_, _, err := service.partitionWorker(context.Background(), 9, 0, 4096)
		require.Error(t, err)
		require.Equal(t, len(later), countExisting(t, client, later))
	})

	t.Run("cancelling returns at once while a delete batch is held", func(t *testing.T) {
		held := putPrunableRecords(t, client, "held", 1050, 9)

		entered := make(chan struct{})
		release := make(chan struct{})

		var once sync.Once

		service.batchOperateFn = func(_ *aerospike.BatchPolicy, _ []aerospike.BatchRecordIfc) error {
			once.Do(func() { close(entered) })
			<-release

			return errors.NewProcessingError("held batch released")
		}

		// The stub stays for the rest of the test: a chunk already waiting for a slot can still start
		// after cancellation, and it must not delete anything either. No later subtest deletes.
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)

		go func() {
			_, _, err := service.partitionWorker(ctx, 9, 0, 4096)
			done <- err
		}()

		<-entered
		cancel()

		select {
		case err := <-done:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(10 * time.Second):
			t.Fatal("the worker waited for the held delete batch after cancellation")
		}

		close(release)
		require.Equal(t, len(held), countExisting(t, client, held), "the held batch deleted nothing")
	})

	t.Run("a cluster emptied after the precheck fails the worker", func(t *testing.T) {
		require.NotEmpty(t, client.GetNodes())
		service.beforeRawQueryFn = func() {
			require.NoError(t, container.Stop(context.Background(), nil))
			require.Eventually(t, func() bool { return len(client.GetNodes()) == 0 }, time.Minute, 100*time.Millisecond)
		}
		defer func() { service.beforeRawQueryFn = nil }()

		_, _, err := service.partitionWorker(context.Background(), 9, 0, 4096)
		require.ErrorIs(t, err, aerospike.ErrClusterIsEmpty)

		// The worker's own precheck must still reject an already empty cluster.
		service.beforeRawQueryFn = nil
		_, _, err = service.partitionWorker(context.Background(), 9, 0, 4096)
		require.ErrorIs(t, err, aerospike.ErrClusterIsEmpty)
	})
}

// The raw query's error decides a partition range's outcome as the record stream's did: the timeout
// family retries the range, and any other error is counted as a record error and the range is not
// retried.
func TestQueryErrorOutcome(t *testing.T) {
	svc := newTestService(t)

	tests := []struct {
		name        string
		err         error
		wantTimeout bool
		wantCounted bool
	}{
		{name: "no error"},
		{name: "client timeout", err: aerospike.ErrTimeout, wantTimeout: true},
		{name: "network timeout", err: aerospike.ErrNetTimeout, wantTimeout: true},
		{name: "network error", err: aerospike.ErrNetwork, wantTimeout: true},
		{name: "no response", err: &aerospike.AerospikeError{ResultCode: types.NO_RESPONSE}, wantTimeout: true},
		{name: "server not available", err: aerospike.ErrServerNotAvailable, wantTimeout: true},
		{name: "a partition with no node", err: &aerospike.AerospikeError{ResultCode: types.INVALID_NODE_ERROR}, wantCounted: true},
		{name: "retries exhausted", err: aerospike.ErrMaxRetriesExceeded, wantCounted: true},
		{name: "not an aerospike error", err: errors.NewProcessingError("bad bin"), wantCounted: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			before := testutil.ToFloat64(prometheusUtxoRecordErrors)

			err := svc.queryErrorOutcome(tc.err, 0, 4096)

			var timeoutErr *TimeoutError

			require.Equal(t, tc.wantTimeout, errors.As(err, &timeoutErr), "timeout: %v", err)
			require.Equal(t, tc.wantTimeout, err != nil, "error: %v", err)

			counted := testutil.ToFloat64(prometheusUtxoRecordErrors) - before
			if tc.wantCounted {
				require.Equal(t, float64(1), counted)
			} else {
				require.Zero(t, counted)
			}
		})
	}
}

// BenchmarkPruneWithPartitions times a whole delete-at-height pass over PRUNER_BENCH_RECORDS records
// (default 200,000) with 10 partition workers and the settings.conf chunk settings, and reports the
// pruner's own CPU (rusage, user plus system) per million records, and records/s. The step
// sub-benchmarks run the deleting pass at each utxostore_laneMigration step over records whose parent
// and one spender are settled, so every step deletes them all: at shadow the lane rule judges after
// each delete batch, at rows before it.
func BenchmarkPruneWithPartitions(b *testing.B) {
	records := 200_000
	if v := os.Getenv("PRUNER_BENCH_RECORDS"); v != "" {
		n, err := strconv.Atoi(v)
		require.NoError(b, err)

		records = n
	}

	type run struct {
		name    string
		deletes bool
		step    settings.LaneMigration
	}

	runs := []run{
		{name: "deletes=false", step: settings.LaneMigrationOff},
		{name: "deletes=true", deletes: true, step: settings.LaneMigrationOff},
		{name: "deletes=true/step=off", deletes: true, step: settings.LaneMigrationOff},
		{name: "deletes=true/step=shadow", deletes: true, step: settings.LaneMigrationShadow},
		{name: "deletes=true/step=rows", deletes: true, step: settings.LaneMigrationRows},
	}

	// The lane bins of a record whose parent and one spender are settled (laneIndexForTests).
	laneBins := []*aerospike.Operation{
		aerospike.PutOp(aerospike.NewBin(fields.LanePosition.String(), lane.ToSigned(laneSettledParent))),
		aerospike.PutOp(aerospike.NewBin(fields.SpentUtxos.String(), 1)),
		aerospike.PutOp(aerospike.NewBin(fields.SpendingLanePositions.String(), slotPositions(laneSettled))),
	}

	for _, r := range runs {
		deletes := r.deletes

		b.Run(r.name, func(b *testing.B) {
			lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(b), nil)

			var extra []*aerospike.Operation

			if r.step.Stamps() {
				installLaneIndex(b, laneIndexForTests(b))

				extra = laneBins
			}

			tSettings := createTestSettings()
			tSettings.Pruner.UTXOChunkSize = 1024
			tSettings.Pruner.UTXOChunkGroupLimit = 1
			tSettings.Pruner.SkipDeletions = !deletes
			tSettings.UtxoStore.LaneMigration = r.step
			tSettings.GlobalBlockHeightRetention = 288

			service, client, _ := startPrunerService(b, tSettings)
			putPrunableRecords(b, client, "bench", records, 5, extra...)

			var (
				cpu     time.Duration
				elapsed time.Duration
				pruned  int64
			)

			for b.Loop() {
				if deletes && pruned > 0 {
					b.StopTimer()
					putPrunableRecords(b, client, "bench", records, 5, extra...)
					b.StartTimer()
				}

				cpuBefore := processCPU(b)
				start := time.Now()

				n, err := service.PruneWithPartitions(context.Background(), 5, "bench", 10)
				require.NoError(b, err)
				require.Equal(b, int64(records), n)

				elapsed += time.Since(start)
				cpu += processCPU(b) - cpuBefore
				pruned += n
			}

			b.ReportMetric(float64(cpu.Milliseconds())/(float64(pruned)/1e6), "cpu-ms/Mrec")
			b.ReportMetric(float64(pruned)/elapsed.Seconds(), "rec/s")
		})
	}
}

// processCPU is the user plus system CPU time this process has used.
func processCPU(tb testing.TB) time.Duration {
	tb.Helper()

	var usage syscall.Rusage
	require.NoError(tb, syscall.Getrusage(syscall.RUSAGE_SELF, &usage))

	return time.Duration(usage.Utime.Nano() + usage.Stime.Nano())
}
