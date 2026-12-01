package pruner

import (
	"context"
	"crypto/rand"
	"fmt"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/blockchain/blockchain_api"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/memory"
	bloboptions "github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/blob/storetypes"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// mockBlockchainClient implements a simple mock for blockchain client blob deletion methods
type mockBlockchainClient struct {
	*blockchain.Mock
	scheduledDeletions map[int64]*blockchain_api.ScheduledDeletion
	nextID             int64
	acquiredBatches    map[string][]int64
}

func newMockBlockchainClient() *mockBlockchainClient {
	return &mockBlockchainClient{
		Mock:               &blockchain.Mock{},
		scheduledDeletions: make(map[int64]*blockchain_api.ScheduledDeletion),
		nextID:             1,
		acquiredBatches:    make(map[string][]int64),
	}
}

func (m *mockBlockchainClient) ScheduleBlobDeletion(ctx context.Context, blobKey []byte, fileType string, storeType storetypes.BlobStoreType, deleteAtHeight uint32) (int64, bool, error) {
	id := m.nextID
	m.nextID++
	m.scheduledDeletions[id] = &blockchain_api.ScheduledDeletion{
		Id:             id,
		BlobKey:        blobKey,
		FileType:       fileType,
		StoreType:      int32(storeType),
		DeleteAtHeight: deleteAtHeight,
		RetryCount:     0,
	}
	return id, true, nil
}

func (m *mockBlockchainClient) GetPendingBlobDeletions(ctx context.Context, height uint32, limit int) ([]*blockchain_api.ScheduledDeletion, error) {
	var result []*blockchain_api.ScheduledDeletion
	for _, d := range m.scheduledDeletions {
		if d.DeleteAtHeight <= height {
			result = append(result, d)
			if len(result) >= limit {
				break
			}
		}
	}
	return result, nil
}

func (m *mockBlockchainClient) AcquireBlobDeletionBatch(ctx context.Context, height uint32, limit int, lockTimeoutSeconds int, excludeStoreTypes []storetypes.BlobStoreType) (string, []*blockchain_api.ScheduledDeletion, error) {
	var result []*blockchain_api.ScheduledDeletion
	var ids []int64
	for _, d := range m.scheduledDeletions {
		if slices.Contains(excludeStoreTypes, storetypes.BlobStoreType(d.StoreType)) {
			continue
		}

		if d.DeleteAtHeight <= height {
			result = append(result, d)
			ids = append(ids, d.Id)
			if len(result) >= limit {
				break
			}
		}
	}

	if len(result) == 0 {
		return "", nil, nil
	}

	token := "test_token"
	m.acquiredBatches[token] = ids
	return token, result, nil
}

func (m *mockBlockchainClient) CompleteBlobDeletionBatch(ctx context.Context, batchToken string, completedIDs []int64, failedIDs []int64, maxRetries int) error {
	for _, id := range completedIDs {
		delete(m.scheduledDeletions, id)
	}
	for _, id := range failedIDs {
		if d, ok := m.scheduledDeletions[id]; ok {
			d.RetryCount++
			if int(d.RetryCount) >= maxRetries {
				delete(m.scheduledDeletions, id)
			}
		}
	}
	delete(m.acquiredBatches, batchToken)
	return nil
}

func (m *mockBlockchainClient) RemoveBlobDeletion(ctx context.Context, deletionID int64) error {
	delete(m.scheduledDeletions, deletionID)
	return nil
}

func (m *mockBlockchainClient) IncrementBlobDeletionRetry(ctx context.Context, deletionID int64, maxRetries int) (bool, int, error) {
	if d, ok := m.scheduledDeletions[deletionID]; ok {
		d.RetryCount++
		if int(d.RetryCount) >= maxRetries {
			delete(m.scheduledDeletions, deletionID)
			return true, int(d.RetryCount), nil
		}
		return false, int(d.RetryCount), nil
	}
	return false, 0, nil
}

func (m *mockBlockchainClient) CompleteBlobDeletions(ctx context.Context, completedIDs []int64, failedIDs []int64, maxRetries int) (int, int, error) {
	removedCount := 0
	retryIncrementedCount := 0

	for _, id := range completedIDs {
		delete(m.scheduledDeletions, id)
		removedCount++
	}

	for _, id := range failedIDs {
		if d, ok := m.scheduledDeletions[id]; ok {
			d.RetryCount++
			if int(d.RetryCount) >= maxRetries {
				delete(m.scheduledDeletions, id)
				removedCount++
			} else {
				retryIncrementedCount++
			}
		}
	}

	return removedCount, retryIncrementedCount, nil
}

// testBlobDeletionObserver implements BlobDeletionObserver for unit tests
type testBlobDeletionObserver struct {
	t        testing.TB
	complete chan blobDeletionEvent
}

type blobDeletionEvent struct {
	height       uint32
	successCount int64
	failCount    int64
}

func (o *testBlobDeletionObserver) OnBlobDeletionComplete(height uint32, successCount, failCount int64) {
	o.t.Logf("✓ Blob deletion complete for height %d: %d succeeded, %d failed", height, successCount, failCount)
	select {
	case o.complete <- blobDeletionEvent{height: height, successCount: successCount, failCount: failCount}:
	default:
		o.t.Logf("Warning: observer channel full")
	}
}

func (o *testBlobDeletionObserver) waitFor(timeout time.Duration) (blobDeletionEvent, error) {
	select {
	case event := <-o.complete:
		return event, nil
	case <-time.After(timeout):
		return blobDeletionEvent{}, errors.NewProcessingError("timeout waiting for blob deletion")
	}
}

// TestBlobDeletionSchedulingAndExecution verifies that the pruner correctly schedules
// and executes blob deletions at specified heights using the blockchain service.
func TestBlobDeletionSchedulingAndExecution(t *testing.T) {
	// Initialize prometheus metrics (required for worker)
	initPrometheusMetrics()

	ctx := context.Background()
	logger := ulogger.New("test")

	// Create mock blockchain client
	mockBlockchain := newMockBlockchainClient()

	// Create temporary file store
	testDir := t.TempDir()
	storeURL := &url.URL{
		Scheme: "file",
		Path:   filepath.Join(testDir, "blobs"),
	}

	testStore, err := blob.NewStore(logger, storeURL)
	require.NoError(t, err)

	// Create blob stores map with enum keys
	blobStores := map[storetypes.BlobStoreType]blob.Store{
		storetypes.TXSTORE: testStore,
	}

	// Create test observer
	observer := &testBlobDeletionObserver{
		t:        t,
		complete: make(chan blobDeletionEvent, 10),
	}

	// Create test server (minimal setup)
	server := &Server{
		ctx:                  ctx,
		logger:               logger,
		blobStores:           blobStores,
		blockchainClient:     mockBlockchain,
		blobDeletionObserver: observer,
	}

	// Set up mock settings
	server.settings = &settings.Settings{
		Pruner: settings.PrunerSettings{
			SkipBlobDeletion:         false,
			BlobDeletionSafetyWindow: 0,
			BlobDeletionBatchSize:    100,
			BlobDeletionMaxRetries:   3,
		},
	}

	// Create test blobs
	testBlobs := []struct {
		key            []byte
		data           []byte
		deleteAtHeight uint32
	}{
		{
			key:            make([]byte, 32),
			data:           []byte("test blob 1"),
			deleteAtHeight: 10,
		},
		{
			key:            make([]byte, 32),
			data:           []byte("test blob 2"),
			deleteAtHeight: 10,
		},
		{
			key:            make([]byte, 32),
			data:           []byte("test blob 3"),
			deleteAtHeight: 20,
		},
	}

	// Generate random keys
	for i := range testBlobs {
		_, err := rand.Read(testBlobs[i].key)
		require.NoError(t, err)
	}

	// Write blobs to store
	for i, blob := range testBlobs {
		err = testStore.Set(ctx, blob.key, fileformat.FileTypeTesting, blob.data)
		require.NoError(t, err)
		t.Logf("Created test blob %d with key=%x", i, blob.key[:8])
	}

	// Verify blobs exist
	for i, blob := range testBlobs {
		exists, err := testStore.Exists(ctx, blob.key, fileformat.FileTypeTesting)
		require.NoError(t, err)
		require.True(t, exists, "Blob %d should exist after creation", i)
	}

	// Schedule deletions via mock blockchain client
	for i, blob := range testBlobs {
		id, scheduled, err := mockBlockchain.ScheduleBlobDeletion(ctx, blob.key, string(fileformat.FileTypeTesting), storetypes.TXSTORE, blob.deleteAtHeight)
		require.NoError(t, err)
		require.True(t, scheduled)
		t.Logf("Scheduled deletion %d with id=%d, DAH=%d", i, id, blob.deleteAtHeight)
	}

	// Verify deletions are in queue
	deletions, err := mockBlockchain.GetPendingBlobDeletions(ctx, 100, 100)
	require.NoError(t, err)
	require.Equal(t, 3, len(deletions), "Should have 3 pending deletions")

	// Process deletions at height 10
	t.Log("Processing deletions at height 10")
	server.processBlobDeletionsAtHeight(10, chainhash.Hash{})

	// Wait for completion via observer
	event, err := observer.waitFor(5 * time.Second)
	require.NoError(t, err)
	require.Equal(t, uint32(10), event.height)
	require.Equal(t, int64(2), event.successCount, "Should have deleted 2 blobs")
	require.Equal(t, int64(0), event.failCount, "Should have 0 failures")

	// Verify first 2 blobs are deleted
	for i := 0; i < 2; i++ {
		exists, err := testStore.Exists(ctx, testBlobs[i].key, fileformat.FileTypeTesting)
		require.NoError(t, err)
		require.False(t, exists, "Blob %d should be deleted at height 10", i)
		t.Logf("✓ Blob %d deleted", i)
	}

	// Verify third blob still exists
	exists, err := testStore.Exists(ctx, testBlobs[2].key, fileformat.FileTypeTesting)
	require.NoError(t, err)
	require.True(t, exists, "Blob 2 should still exist (DAH=20)")
	t.Log("✓ Blob 2 preserved")

	// Verify queue self-cleaned (first 2 deletions removed at height 10)
	deletions, err = mockBlockchain.GetPendingBlobDeletions(ctx, 10, 100)
	require.NoError(t, err)
	require.Equal(t, 0, len(deletions), "Should have 0 deletions ready at height 10 (already processed)")
	t.Log("✓ Queue self-cleaned for height 10")

	// Verify third deletion still scheduled
	deletions, err = mockBlockchain.GetPendingBlobDeletions(ctx, 20, 100)
	require.NoError(t, err)
	require.Equal(t, 1, len(deletions), "Should still have 1 deletion for height 20")

	// Process deletions at height 20
	t.Log("Processing deletions at height 20")
	server.processBlobDeletionsAtHeight(20, chainhash.Hash{})

	// Wait for completion
	event, err = observer.waitFor(5 * time.Second)
	require.NoError(t, err)
	require.Equal(t, uint32(20), event.height)
	require.Equal(t, int64(1), event.successCount, "Should have deleted 1 blob")

	// Verify third blob is deleted
	exists, err = testStore.Exists(ctx, testBlobs[2].key, fileformat.FileTypeTesting)
	require.NoError(t, err)
	require.False(t, exists, "Blob 2 should be deleted at height 20")
	t.Log("✓ Blob 2 deleted")

	// Verify queue is completely empty
	deletions, err = mockBlockchain.GetPendingBlobDeletions(ctx, 100, 100)
	require.NoError(t, err)
	require.Equal(t, 0, len(deletions), "Queue should be completely empty")
	t.Log("✓ All deletions processed, queue empty")
}

// TestBlobDeletionSafetyWindowBoundary verifies that blob deletions are skipped when
// blockHeight <= safetyWindow, and only processed once blockHeight exceeds the window.
func TestBlobDeletionSafetyWindowBoundary(t *testing.T) {
	initPrometheusMetrics()

	ctx := context.Background()
	logger := ulogger.New("test")

	mockBlockchain := newMockBlockchainClient()

	testDir := t.TempDir()
	storeURL := &url.URL{
		Scheme: "file",
		Path:   filepath.Join(testDir, "blobs"),
	}

	testStore, err := blob.NewStore(logger, storeURL)
	require.NoError(t, err)

	blobStores := map[storetypes.BlobStoreType]blob.Store{
		storetypes.TXSTORE: testStore,
	}

	observer := &testBlobDeletionObserver{
		t:        t,
		complete: make(chan blobDeletionEvent, 10),
	}

	server := &Server{
		ctx:                  ctx,
		logger:               logger,
		blobStores:           blobStores,
		blockchainClient:     mockBlockchain,
		blobDeletionObserver: observer,
	}

	server.settings = &settings.Settings{
		Pruner: settings.PrunerSettings{
			SkipBlobDeletion:         false,
			BlobDeletionSafetyWindow: 5,
			BlobDeletionBatchSize:    100,
			BlobDeletionMaxRetries:   3,
		},
	}

	// Create and store a test blob
	testKey := make([]byte, 32)
	_, err = rand.Read(testKey)
	require.NoError(t, err)

	err = testStore.Set(ctx, testKey, fileformat.FileTypeTesting, []byte("safety window test blob"))
	require.NoError(t, err)

	// Schedule deletion at height 3
	_, scheduled, err := mockBlockchain.ScheduleBlobDeletion(ctx, testKey, string(fileformat.FileTypeTesting), storetypes.TXSTORE, 3)
	require.NoError(t, err)
	require.True(t, scheduled)

	// Process at height 3 (blockHeight <= safetyWindow=5): should skip all deletions
	t.Log("Processing at height 3 (blockHeight <= safetyWindow=5): should skip")
	server.processBlobDeletionsAtHeight(3, chainhash.Hash{})

	// Observer should NOT fire — processBlobDeletionsAtHeight is synchronous, so
	// if it were going to enqueue an event it would have done so before returning.
	select {
	case <-observer.complete:
		t.Fatal("Expected no deletion event when blockHeight <= safetyWindow")
	default:
		t.Log("Correctly skipped deletions when blockHeight <= safetyWindow")
	}

	// Verify blob still exists
	exists, err := testStore.Exists(ctx, testKey, fileformat.FileTypeTesting)
	require.NoError(t, err)
	require.True(t, exists, "Blob should still exist when blockHeight <= safetyWindow")

	// Process at height 5 (blockHeight == safetyWindow): should still skip
	t.Log("Processing at height 5 (blockHeight == safetyWindow): should skip")
	server.processBlobDeletionsAtHeight(5, chainhash.Hash{})

	select {
	case <-observer.complete:
		t.Fatal("Expected no deletion event when blockHeight == safetyWindow")
	default:
		t.Log("Correctly skipped deletions when blockHeight == safetyWindow")
	}

	exists, err = testStore.Exists(ctx, testKey, fileformat.FileTypeTesting)
	require.NoError(t, err)
	require.True(t, exists, "Blob should still exist when blockHeight == safetyWindow")

	// Process at height 8 (blockHeight=8 > safetyWindow=5, safeHeight=3, DAH=3 <= 3): should delete
	t.Log("Processing at height 8 (safeHeight=3, DAH=3): should delete")
	server.processBlobDeletionsAtHeight(8, chainhash.Hash{})

	event, err := observer.waitFor(5 * time.Second)
	require.NoError(t, err)
	require.Equal(t, uint32(8), event.height)
	require.Equal(t, int64(1), event.successCount, "Should delete 1 blob")

	exists, err = testStore.Exists(ctx, testKey, fileformat.FileTypeTesting)
	require.NoError(t, err)
	require.False(t, exists, "Blob should be deleted once blockHeight > safetyWindow and safeHeight >= DAH")
	t.Log("Correctly deleted blob after safety window satisfied")
}

// TestBlobDeletionIdempotency verifies that deleting an already-deleted blob doesn't error.
func TestBlobDeletionIdempotency(t *testing.T) {
	initPrometheusMetrics()

	ctx := context.Background()
	logger := ulogger.New("test")

	mockBlockchain := newMockBlockchainClient()

	// Create test store
	testDir := t.TempDir()
	storeURL := &url.URL{
		Scheme: "file",
		Path:   filepath.Join(testDir, "blobs"),
	}

	testStore, err := blob.NewStore(logger, storeURL)
	require.NoError(t, err)

	blobStores := map[storetypes.BlobStoreType]blob.Store{
		storetypes.TXSTORE: testStore,
	}

	observer := &testBlobDeletionObserver{
		t:        t,
		complete: make(chan blobDeletionEvent, 10),
	}

	server := &Server{
		ctx:                  ctx,
		logger:               logger,
		blobStores:           blobStores,
		blockchainClient:     mockBlockchain,
		blobDeletionObserver: observer,
	}

	server.settings = &settings.Settings{
		Pruner: settings.PrunerSettings{
			SkipBlobDeletion:         false,
			BlobDeletionSafetyWindow: 0,
			BlobDeletionBatchSize:    100,
			BlobDeletionMaxRetries:   3,
		},
	}

	// Create and then manually delete blob
	testKey := make([]byte, 32)
	_, err = rand.Read(testKey)
	require.NoError(t, err)

	testData := []byte("test blob for idempotency")
	err = testStore.Set(ctx, testKey, fileformat.FileTypeTesting, testData)
	require.NoError(t, err)

	// Manually delete the blob
	err = testStore.Del(ctx, testKey, fileformat.FileTypeTesting)
	require.NoError(t, err)

	// Verify blob is gone
	exists, err := testStore.Exists(ctx, testKey, fileformat.FileTypeTesting)
	require.NoError(t, err)
	require.False(t, exists, "Blob should be deleted")

	// Schedule deletion (blob already gone)
	id, scheduled, err := mockBlockchain.ScheduleBlobDeletion(ctx, testKey, string(fileformat.FileTypeTesting), storetypes.TXSTORE, 10)
	require.NoError(t, err)
	require.True(t, scheduled)
	t.Logf("Scheduled deletion of already-deleted blob, id=%d", id)

	// Process deletions (should handle gracefully)
	server.processBlobDeletionsAtHeight(10, chainhash.Hash{})

	// Wait for completion (blob already deleted, so it should succeed idempotently)
	event, err := observer.waitFor(5 * time.Second)
	require.NoError(t, err)
	require.Equal(t, int64(1), event.successCount, "Should count 1 idempotent deletion as success")

	// Verify queue is cleaned up (no errors)
	deletions, err := mockBlockchain.GetPendingBlobDeletions(ctx, 100, 100)
	require.NoError(t, err)
	require.Equal(t, 0, len(deletions), "Queue should be empty after processing")
	t.Log("✓ Pruner handled already-deleted blob gracefully")
}

// blobDeletionServiceClient hands the pruner's two batch calls to a real blockchain service
// over a sqlitememory store, so retry counting and dropping are the store's own. The
// embedded client only satisfies the rest of ClientI; the pruner calls nothing else here.
type blobDeletionServiceClient struct {
	*blockchain.Mock
	service       *blockchain.Blockchain
	store         *blockchainsql.SQL
	beforeAcquire func()

	// beforeReschedule, when set, runs before each RescheduleBlobDeletion, to land a concurrent write.
	beforeReschedule func(deletionID int64)
	// rescheduleErr, when set, fails every RescheduleBlobDeletion; reschedules counts the calls.
	rescheduleErr error
	reschedules   int

	// minedNotSetErr, when set, fails the next GetBlocksMinedNotSet only.
	minedNotSetErr error
}

// RescheduleBlobDeletion goes through the blockchain service's own handler.
func (c *blobDeletionServiceClient) RescheduleBlobDeletion(ctx context.Context, deletionID int64, deleteAtHeight uint32) (bool, error) {
	c.reschedules++

	if err := requireKeepDeadline(ctx); err != nil {
		return false, err
	}

	if c.rescheduleErr != nil {
		return false, c.rescheduleErr
	}

	if c.beforeReschedule != nil {
		c.beforeReschedule(deletionID)
	}

	resp, err := c.service.RescheduleBlobDeletion(ctx, &blockchain_api.RescheduleBlobDeletionRequest{DeletionId: deletionID, DeleteAtHeight: deleteAtHeight})
	if err != nil {
		return false, err
	}

	return resp.Rescheduled, nil
}

// requireKeepDeadline refuses a call the pruner makes to keep a held deletion without its own bound.
func requireKeepDeadline(ctx context.Context) error {
	deadline, ok := ctx.Deadline()
	if !ok || time.Until(deadline) > keepHeldDeletionTimeout {
		return errors.NewProcessingError("keeping a held deletion must be bounded by keepHeldDeletionTimeout")
	}

	return nil
}

// GetBlocksMinedNotSet goes to the store behind the service, which is what the service itself
// does for it.
func (c *blobDeletionServiceClient) GetBlocksMinedNotSet(ctx context.Context) ([]*model.Block, error) {
	if err := c.minedNotSetErr; err != nil {
		c.minedNotSetErr = nil

		return nil, err
	}

	return c.store.GetBlocksMinedNotSet(ctx)
}

func (c *blobDeletionServiceClient) AcquireBlobDeletionBatch(ctx context.Context, height uint32, limit int, lockTimeoutSeconds int, excludeStoreTypes []storetypes.BlobStoreType) (string, []*blockchain_api.ScheduledDeletion, error) {
	if c.beforeAcquire != nil {
		c.beforeAcquire()
		c.beforeAcquire = nil
	}

	excluded := make([]int32, len(excludeStoreTypes))
	for i, storeType := range excludeStoreTypes {
		excluded[i] = int32(storeType)
	}

	resp, err := c.service.AcquireBlobDeletionBatch(ctx, &blockchain_api.AcquireBlobDeletionBatchRequest{
		Height:             height,
		Limit:              int32(limit),
		LockTimeoutSeconds: int32(lockTimeoutSeconds),
		ExcludeStoreTypes:  excluded,
	})
	if err != nil {
		return "", nil, err
	}

	return resp.BatchToken, resp.Deletions, nil
}

func (c *blobDeletionServiceClient) CompleteBlobDeletionBatch(ctx context.Context, batchToken string, completedIDs []int64, failedIDs []int64, maxRetries int) error {
	_, err := c.service.CompleteBlobDeletionBatch(ctx, &blockchain_api.CompleteBlobDeletionBatchRequest{
		BatchToken:   batchToken,
		CompletedIds: completedIDs,
		FailedIds:    failedIDs,
		MaxRetries:   int32(maxRetries),
	})

	return err
}

// newBlobDeletionServiceHarness builds a pruner Server whose batch calls go to a real
// blockchain service over sqlitememory, and returns it with the SQL store the deletions are
// scheduled in and read back from.
func newBlobDeletionServiceHarness(t testing.TB, blobStores map[storetypes.BlobStoreType]blob.Store) (*Server, *blockchainsql.SQL, *testBlobDeletionObserver) {
	t.Helper()

	initPrometheusMetrics()

	ctx := context.Background()
	logger := ulogger.TestLogger{}

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.Pruner.SkipBlobDeletion = false
	tSettings.Pruner.BlobDeletionSafetyWindow = 0
	tSettings.Pruner.BlobDeletionBatchSize = 100
	tSettings.Pruner.BlobDeletionMaxRetries = 3

	sqlURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	sqlStore, err := blockchainsql.New(logger, sqlURL, tSettings)
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlStore.Close(context.Background()) })

	bcServer, err := blockchain.New(ctx, logger, tSettings, sqlStore, nil)
	require.NoError(t, err)

	observer := &testBlobDeletionObserver{
		t:        t,
		complete: make(chan blobDeletionEvent, 10),
	}

	server := &Server{
		ctx:                  ctx,
		logger:               logger,
		settings:             tSettings,
		blobStores:           blobStores,
		blockchainClient:     &blobDeletionServiceClient{Mock: &blockchain.Mock{}, service: bcServer, store: sqlStore},
		blobDeletionObserver: observer,
	}

	return server, sqlStore, observer
}

// TestBlobDeletion_UnauthorizedHTTPStoreKeepsDeletionQueued pins what the pruner does when an
// HTTP blob store answers 401 - no token configured here, or a different one from the
// server's. Retrying cannot fix that, so the deletion must stay queued with its retry count
// untouched, rather than be counted as a failure and dropped after maxRetries while the blob
// stays on the server forever. Once the tokens match, the next pass deletes it.
func TestBlobDeletion_UnauthorizedHTTPStoreKeepsDeletionQueued(t *testing.T) {
	const token = "pruner-token"

	ctx := context.Background()
	logger := ulogger.TestLogger{}

	memoryURL, err := url.Parse("memory://")
	require.NoError(t, err)

	blobServer, err := blob.NewHTTPBlobServer(logger, memoryURL, token)
	require.NoError(t, err)

	httpServer := httptest.NewServer(blobServer)
	t.Cleanup(httpServer.Close)

	serverURL, err := url.Parse(httpServer.URL)
	require.NoError(t, err)

	authed, err := blob.NewStore(logger, serverURL, bloboptions.WithHTTPAuthToken(token))
	require.NoError(t, err)

	// The shipped default: no token configured.
	unauthed, err := blob.NewStore(logger, serverURL, bloboptions.WithHTTPAuthToken(""))
	require.NoError(t, err)

	key := []byte("pruner-unauthorized-key")
	require.NoError(t, authed.Set(ctx, key, fileformat.FileTypeTesting, []byte("blob held on the server")))

	server, sqlStore, observer := newBlobDeletionServiceHarness(t, map[storetypes.BlobStoreType]blob.Store{
		storetypes.TXSTORE: unauthed,
	})

	_, err = sqlStore.ScheduleBlobDeletion(ctx, &blockchainsql.ScheduleRequest{
		BlobKey:        key,
		FileType:       string(fileformat.FileTypeTesting),
		StoreType:      int32(storetypes.TXSTORE),
		DeleteAtHeight: 10,
	})
	require.NoError(t, err)

	maxRetries := server.settings.Pruner.BlobDeletionMaxRetries

	for pass := 1; pass <= maxRetries+1; pass++ {
		server.processBlobDeletionsAtHeight(10, chainhash.Hash{})

		event, err := observer.waitFor(5 * time.Second)
		require.NoError(t, err)
		require.Zero(t, event.successCount, "pass %d: a refused deletion is not a success", pass)
		require.Zero(t, event.failCount, "pass %d: a refused deletion is not counted as a failure", pass)
	}

	pending, err := sqlStore.GetPendingBlobDeletions(ctx, 10, 10)
	require.NoError(t, err)
	require.Len(t, pending, 1, "the deletion must still be queued after more passes than maxRetries")
	require.Zero(t, pending[0].RetryCount, "a configuration error must not use up the retry budget")

	exists, err := authed.Exists(ctx, key, fileformat.FileTypeTesting)
	require.NoError(t, err)
	require.True(t, exists, "the blob must still be on the server")

	// Fix the configuration: the next pass deletes the blob and empties the queue.
	server.blobStores[storetypes.TXSTORE] = authed

	server.processBlobDeletionsAtHeight(10, chainhash.Hash{})

	event, err := observer.waitFor(5 * time.Second)
	require.NoError(t, err)
	require.Equal(t, int64(1), event.successCount)

	exists, err = authed.Exists(ctx, key, fileformat.FileTypeTesting)
	require.NoError(t, err)
	require.False(t, exists, "the blob must be deleted once the tokens match")

	pending, err = sqlStore.GetPendingBlobDeletions(ctx, 10, 10)
	require.NoError(t, err)
	require.Empty(t, pending)
}

// TestBlobDeletion_StoreConstructionConfigErrorKeepsDeletionQueued pins that a blob store the
// pruner cannot even build - here a store type with no URL configured - is held the same way
// as a 401: the configuration error survives the wrap in processOneDeletion, and the deletion
// stays queued with its retry count untouched.
func TestBlobDeletion_StoreConstructionConfigErrorKeepsDeletionQueued(t *testing.T) {
	ctx := context.Background()

	server, sqlStore, observer := newBlobDeletionServiceHarness(t, map[storetypes.BlobStoreType]blob.Store{})

	// GetBlobStoreURL then returns (nil, nil), which getBlobStore reports as a configuration error.
	server.settings.Block.TxStore = nil

	_, err := sqlStore.ScheduleBlobDeletion(ctx, &blockchainsql.ScheduleRequest{
		BlobKey:        []byte("pruner-no-store-key"),
		FileType:       string(fileformat.FileTypeTesting),
		StoreType:      int32(storetypes.TXSTORE),
		DeleteAtHeight: 10,
	})
	require.NoError(t, err)

	maxRetries := server.settings.Pruner.BlobDeletionMaxRetries

	for pass := 1; pass <= maxRetries+1; pass++ {
		server.processBlobDeletionsAtHeight(10, chainhash.Hash{})

		event, err := observer.waitFor(5 * time.Second)
		require.NoError(t, err)
		require.Zero(t, event.successCount, "pass %d", pass)
		require.Zero(t, event.failCount, "pass %d", pass)
	}

	pending, err := sqlStore.GetPendingBlobDeletions(ctx, 10, 10)
	require.NoError(t, err)
	require.Len(t, pending, 1, "the deletion must still be queued after more passes than maxRetries")
	require.Zero(t, pending[0].RetryCount, "a configuration error must not use up the retry budget")

	row := pending[0]

	_, err = server.processOneDeletion(ctx, &blockchain_api.ScheduledDeletion{
		Id:             row.ID,
		BlobKey:        row.BlobKey,
		FileType:       row.FileType,
		StoreType:      row.StoreType,
		DeleteAtHeight: row.DeleteAtHeight,
	}, "", 10)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.ErrConfiguration), "the store-construction configuration error must stay classifiable")
	require.NotContains(t, err.Error(), "MISSING", "the wrapped error must not leave a formatting artefact")
}

// newHeldAndHealthyStores returns an HTTP blob store that refuses deletions with 401 (unauthed),
// a client of the same server that carries the token (authed), and an unrelated in-memory store
// that deletes normally (healthy).
func newHeldAndHealthyStores(t *testing.T) (authed, unauthed, healthy blob.Store) {
	t.Helper()

	const token = "pruner-token"

	logger := ulogger.TestLogger{}

	memoryURL, err := url.Parse("memory://")
	require.NoError(t, err)

	blobServer, err := blob.NewHTTPBlobServer(logger, memoryURL, token)
	require.NoError(t, err)

	httpServer := httptest.NewServer(blobServer)
	t.Cleanup(httpServer.Close)

	serverURL, err := url.Parse(httpServer.URL)
	require.NoError(t, err)

	authed, err = blob.NewStore(logger, serverURL, bloboptions.WithHTTPAuthToken(token))
	require.NoError(t, err)

	unauthed, err = blob.NewStore(logger, serverURL, bloboptions.WithHTTPAuthToken(""))
	require.NoError(t, err)

	healthy, err = blob.NewStore(logger, memoryURL)
	require.NoError(t, err)

	return authed, unauthed, healthy
}

// seedBlobDeletions writes count blobs to store and schedules their deletion for storeType at
// deleteAtHeight, returning the keys in scheduling order.
func seedBlobDeletions(t testing.TB, sqlStore *blockchainsql.SQL, store blob.Store, storeType storetypes.BlobStoreType, deleteAtHeight uint32, count int) [][]byte {
	t.Helper()

	ctx := context.Background()
	keys := make([][]byte, 0, count)

	for i := 0; i < count; i++ {
		key := []byte(fmt.Sprintf("pruner-%s-%d-%d", storeType.String(), deleteAtHeight, i))
		require.NoError(t, store.Set(ctx, key, fileformat.FileTypeTesting, []byte("blob to delete")))

		_, err := sqlStore.ScheduleBlobDeletion(ctx, &blockchainsql.ScheduleRequest{
			BlobKey:        key,
			FileType:       string(fileformat.FileTypeTesting),
			StoreType:      int32(storeType),
			DeleteAtHeight: deleteAtHeight,
		})
		require.NoError(t, err)

		keys = append(keys, key)
	}

	return keys
}

// requireHeldTxDeletions checks that exactly the TXSTORE deletions are still queued, none of
// them with a retry used up, and that their blobs are still on the server.
func requireHeldTxDeletions(t *testing.T, sqlStore *blockchainsql.SQL, authed blob.Store, txKeys [][]byte) {
	t.Helper()

	ctx := context.Background()

	pending, err := sqlStore.GetPendingBlobDeletions(ctx, 10, 100)
	require.NoError(t, err)
	require.Len(t, pending, len(txKeys), "only the held TXSTORE deletions may remain queued")

	for _, row := range pending {
		require.Equal(t, int32(storetypes.TXSTORE), row.StoreType)
		require.Zero(t, row.RetryCount, "a configuration error must not use up the retry budget")
	}

	for _, key := range txKeys {
		exists, err := authed.Exists(ctx, key, fileformat.FileTypeTesting)
		require.NoError(t, err)
		require.True(t, exists, "a held blob must still be on the server")
	}
}

// TestBlobDeletion_HeldStoreDoesNotStarveOtherStores pins that a held store type does not block
// deletions for other store types, even when its held rows fill whole batches: the held rows sort
// first, so the pass must leave that type out of its later acquisitions rather than stop.
func TestBlobDeletion_HeldStoreDoesNotStarveOtherStores(t *testing.T) {
	ctx := context.Background()

	authed, unauthed, healthy := newHeldAndHealthyStores(t)

	server, sqlStore, observer := newBlobDeletionServiceHarness(t, map[storetypes.BlobStoreType]blob.Store{
		storetypes.TXSTORE:      unauthed,
		storetypes.SUBTREESTORE: healthy,
	})
	server.settings.Pruner.BlobDeletionBatchSize = 4

	// More held rows than fit in one batch, all ahead of the healthy store's rows.
	txKeys := seedBlobDeletions(t, sqlStore, authed, storetypes.TXSTORE, 5, 6)
	subtreeKeys := seedBlobDeletions(t, sqlStore, healthy, storetypes.SUBTREESTORE, 6, 2)

	server.processBlobDeletionsAtHeight(10, chainhash.Hash{})

	event, err := observer.waitFor(5 * time.Second)
	require.NoError(t, err)
	require.Equal(t, int64(2), event.successCount, "the healthy store's deletions must go through in the same pass")
	require.Zero(t, event.failCount)

	for _, key := range subtreeKeys {
		exists, err := healthy.Exists(ctx, key, fileformat.FileTypeTesting)
		require.NoError(t, err)
		require.False(t, exists, "the healthy store's blob must be deleted")
	}

	requireHeldTxDeletions(t, sqlStore, authed, txKeys)

	maxRetries := server.settings.Pruner.BlobDeletionMaxRetries

	for pass := 1; pass <= maxRetries+1; pass++ {
		server.processBlobDeletionsAtHeight(10, chainhash.Hash{})

		event, err := observer.waitFor(5 * time.Second)
		require.NoError(t, err)
		require.Zero(t, event.successCount, "pass %d", pass)
		require.Zero(t, event.failCount, "pass %d", pass)
	}

	requireHeldTxDeletions(t, sqlStore, authed, txKeys)

	// Fix the configuration: the next pass deletes every held blob and empties the queue.
	server.blobStores[storetypes.TXSTORE] = authed

	server.processBlobDeletionsAtHeight(10, chainhash.Hash{})

	event, err = observer.waitFor(5 * time.Second)
	require.NoError(t, err)
	require.Equal(t, int64(len(txKeys)), event.successCount)

	for _, key := range txKeys {
		exists, err := authed.Exists(ctx, key, fileformat.FileTypeTesting)
		require.NoError(t, err)
		require.False(t, exists, "the blob must be deleted once the tokens match")
	}

	pending, err := sqlStore.GetPendingBlobDeletions(ctx, 10, 100)
	require.NoError(t, err)
	require.Empty(t, pending)
}

// exclusionIgnoringClient behaves like a blockchain service that predates excludeStoreTypes: it
// drops the exclusion and hands back rows of every store type.
type exclusionIgnoringClient struct {
	*blobDeletionServiceClient
}

func (c *exclusionIgnoringClient) AcquireBlobDeletionBatch(ctx context.Context, height uint32, limit int, lockTimeoutSeconds int, _ []storetypes.BlobStoreType) (string, []*blockchain_api.ScheduledDeletion, error) {
	return c.blobDeletionServiceClient.AcquireBlobDeletionBatch(ctx, height, limit, lockTimeoutSeconds, nil)
}

// TestBlobDeletion_ServiceIgnoringExclusionStillTerminates pins the mixed-version guard: against
// a blockchain service that ignores the exclusion, the pass still reaches the other stores'
// deletions, then stops once a batch holds nothing but held rows instead of looping forever.
func TestBlobDeletion_ServiceIgnoringExclusionStillTerminates(t *testing.T) {
	ctx := context.Background()

	authed, unauthed, healthy := newHeldAndHealthyStores(t)

	server, sqlStore, observer := newBlobDeletionServiceHarness(t, map[storetypes.BlobStoreType]blob.Store{
		storetypes.TXSTORE:      unauthed,
		storetypes.SUBTREESTORE: healthy,
	})
	server.settings.Pruner.BlobDeletionBatchSize = 4

	serviceClient, ok := server.blockchainClient.(*blobDeletionServiceClient)
	require.True(t, ok)
	server.blockchainClient = &exclusionIgnoringClient{blobDeletionServiceClient: serviceClient}

	txKeys := seedBlobDeletions(t, sqlStore, authed, storetypes.TXSTORE, 5, 2)
	subtreeKeys := seedBlobDeletions(t, sqlStore, healthy, storetypes.SUBTREESTORE, 6, 1)

	done := make(chan struct{})

	go func() {
		defer close(done)
		server.processBlobDeletionsAtHeight(10, chainhash.Hash{})
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("pass did not terminate")
	}

	event, err := observer.waitFor(5 * time.Second)
	require.NoError(t, err)
	require.Equal(t, int64(1), event.successCount)
	require.Zero(t, event.failCount)

	exists, err := healthy.Exists(ctx, subtreeKeys[0], fileformat.FileTypeTesting)
	require.NoError(t, err)
	require.False(t, exists, "the healthy store's blob must be deleted")

	requireHeldTxDeletions(t, sqlStore, authed, txKeys)
}

// BenchmarkProcessBlobDeletionsAtHeight runs one blob deletion pass over 100 due subtree blobs
// against a real blockchain service: the normal path, with no block left unmarked.
func BenchmarkProcessBlobDeletionsAtHeight(b *testing.B) {
	store := memory.New()
	server, sqlStore, _ := newBlobDeletionServiceHarness(b, map[storetypes.BlobStoreType]blob.Store{storetypes.SUBTREESTORE: store})
	server.blobDeletionObserver = nil

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		b.StopTimer()
		seedBlobDeletions(b, sqlStore, store, storetypes.SUBTREESTORE, 5, 100)
		b.StartTimer()

		server.processBlobDeletionsAtHeight(10, chainhash.Hash{})
	}
}

// TestBlobDeletion_KeepsSubtreeFilesOfUnmarkedBlocks: after a mined_set wait timeout, blob deletion
// moves the deletion of every unmarked block's subtree files forward and deletes the rest as before.
// Once marked, a block's files go at the moved height and the hold is lowered.
func TestBlobDeletion_KeepsSubtreeFilesOfUnmarkedBlocks(t *testing.T) {
	tests := []struct {
		name                         string
		raised                       bool
		moveFails                    bool
		becomesUnmarkedAfterSnapshot bool
		listFails                    bool
	}{
		{name: "after a timeout the unmarked blocks' files are kept", raised: true},
		{name: "with no timeout files go by height as before", raised: false},
		{name: "a failed move keeps the files and stops moving the rest", raised: true, moveFails: true},
		{name: "a block that becomes unmarked after the snapshot keeps its files", raised: true, becomesUnmarkedAfterSnapshot: true},
		{name: "a failed listing skips the pass and deletes nothing", raised: true, listFails: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			store := memory.New()
			txStore := memory.New()
			server, sqlStore, observer := newBlobDeletionServiceHarness(t, map[storetypes.BlobStoreType]blob.Store{
				storetypes.SUBTREESTORE: store,
				storetypes.TXSTORE:      txStore,
			})

			genesis, _, err := sqlStore.GetBestBlockHeader(ctx)
			require.NoError(t, err)
			require.NoError(t, sqlStore.SetBlockMinedSet(ctx, genesis.Hash(), nil))

			// The block waited for, a later block nobody waited for, both unmarked, and a marked one.
			waited, waitedSubtree := storeBlockWithSubtree(t, sqlStore, store, genesis.Hash(), 1, false, !tt.becomesUnmarkedAfterSnapshot)
			notWaited, notWaitedSubtree := storeBlockWithSubtree(t, sqlStore, store, waited.Hash(), 2, false, !tt.becomesUnmarkedAfterSnapshot)
			_, markedSubtree := storeBlockWithSubtree(t, sqlStore, store, notWaited.Hash(), 3, true)

			// The lane bitmaps file is keyed by the subtree's hash in the subtree store too, so the hold
			// keeps it. The type is fileformat.FileTypeSubtreeLaneBitmaps in PR 2369.
			require.NoError(t, store.Set(ctx, waitedSubtree[:], laneBitmapsFileType, []byte("lane bitmaps")))
			_, err = sqlStore.ScheduleBlobDeletion(ctx, &blockchainsql.ScheduleRequest{
				BlobKey:        waitedSubtree[:],
				FileType:       string(laneBitmapsFileType),
				StoreType:      int32(storetypes.SUBTREESTORE),
				DeleteAtHeight: 3,
			})
			require.NoError(t, err)

			// A blob in another store under the same key as a held subtree is not held.
			require.NoError(t, txStore.Set(ctx, waitedSubtree[:], fileformat.FileTypeTesting, []byte("not a subtree file")))
			_, err = sqlStore.ScheduleBlobDeletion(ctx, &blockchainsql.ScheduleRequest{
				BlobKey:        waitedSubtree[:],
				FileType:       string(fileformat.FileTypeTesting),
				StoreType:      int32(storetypes.TXSTORE),
				DeleteAtHeight: 3,
			})
			require.NoError(t, err)

			if tt.raised {
				server.unminedHold.raise()
			}

			client := server.blockchainClient.(*blobDeletionServiceClient)
			if tt.becomesUnmarkedAfterSnapshot {
				client.beforeAcquire = func() {
					require.NoError(t, sqlStore.SetBlockSubtreesSet(ctx, waited.Hash()))
					require.NoError(t, sqlStore.SetBlockSubtreesSet(ctx, notWaited.Hash()))
				}
			}
			if tt.moveFails {
				client.rescheduleErr = errors.NewServiceUnavailableError("blockchain service unavailable")
			}

			const passHeight = uint32(20)

			if tt.listFails {
				client.minedNotSetErr = errors.NewServiceUnavailableError("blockchain service unavailable")
				server.processBlobDeletionsAtHeight(passHeight, chainhash.Hash{})

				requireSubtreeFiles(t, store, markedSubtree, true, "a pass that cannot list the unmarked blocks deletes nothing")
				requireSubtreeFiles(t, store, waitedSubtree, true, "a pass that cannot list the unmarked blocks deletes nothing")
				requireSubtreeFiles(t, store, notWaitedSubtree, true, "a pass that cannot list the unmarked blocks deletes nothing")

				due, dueErr := sqlStore.GetPendingBlobDeletions(ctx, passHeight, 100)
				require.NoError(t, dueErr)
				require.NotEmpty(t, due, "the skipped pass leaves its deletions due")

				return
			}

			server.processBlobDeletionsAtHeight(passHeight, chainhash.Hash{})
			_, err = observer.waitFor(5 * time.Second)
			require.NoError(t, err)

			requireSubtreeFiles(t, store, markedSubtree, false, "a marked block's files go by height")
			requireSubtreeFiles(t, store, waitedSubtree, tt.raised, "the files of the block waited for")
			requireSubtreeFiles(t, store, notWaitedSubtree, tt.raised, "the files of an unmarked block nobody waited for")

			laneBitmaps, err := store.Exists(ctx, waitedSubtree[:], laneBitmapsFileType)
			require.NoError(t, err)
			require.Equal(t, tt.raised, laneBitmaps, "the lane bitmaps file of the block waited for")

			otherStore, err := txStore.Exists(ctx, waitedSubtree[:], fileformat.FileTypeTesting)
			require.NoError(t, err)
			require.False(t, otherStore, "only subtree store files are held")

			if tt.moveFails {
				require.Equal(t, 1, client.reschedules, "after one failed move the other held rows are left due without a call")
			}

			if !tt.raised || tt.moveFails {
				return
			}

			retention := max(server.settings.GetSubtreeValidationBlockHeightRetention(), 1)

			due, err := sqlStore.GetPendingBlobDeletions(ctx, passHeight+retention, 100)
			require.NoError(t, err)
			require.Len(t, due, 2*len(subtreeFileTypes)+1, "each kept file, lane bitmaps included, is due again one retention later")

			for _, d := range due {
				require.Equal(t, passHeight+retention, d.DeleteAtHeight)
			}

			// A later pass with the blocks still unmarked keeps them again.
			server.processBlobDeletionsAtHeight(passHeight+retention, chainhash.Hash{})
			_, err = observer.waitFor(5 * time.Second)
			require.NoError(t, err)

			requireSubtreeFiles(t, store, waitedSubtree, true, "still unmarked at the next pass")
			requireSubtreeFiles(t, store, notWaitedSubtree, true, "still unmarked at the next pass")

			require.NoError(t, sqlStore.SetBlockMinedSet(ctx, waited.Hash(), nil))
			require.NoError(t, sqlStore.SetBlockMinedSet(ctx, notWaited.Hash(), nil))

			server.processBlobDeletionsAtHeight(passHeight+2*retention, chainhash.Hash{})
			_, err = observer.waitFor(5 * time.Second)
			require.NoError(t, err)

			requireSubtreeFiles(t, store, waitedSubtree, false, "a block marked since goes at its moved height")
			requireSubtreeFiles(t, store, notWaitedSubtree, false, "a block marked since goes at its moved height")

			_, holding := server.unminedHold.pending()
			require.False(t, holding, "no unmarked block is left, so the hold is lowered")
		})
	}
}

// TestBlobDeletion_HeldFileMadePermanentStaysPermanent lands the block persister's cancel between
// the pass acquiring a held row and moving it. The move finds no row and puts none back, so the file
// stays permanent.
func TestBlobDeletion_HeldFileMadePermanentStaysPermanent(t *testing.T) {
	ctx := context.Background()
	store := memory.New()
	server, sqlStore, observer := newBlobDeletionServiceHarness(t, map[storetypes.BlobStoreType]blob.Store{storetypes.SUBTREESTORE: store})

	genesis, _, err := sqlStore.GetBestBlockHeader(ctx)
	require.NoError(t, err)
	require.NoError(t, sqlStore.SetBlockMinedSet(ctx, genesis.Hash(), nil))

	_, subtreeHash := storeBlockWithSubtree(t, sqlStore, store, genesis.Hash(), 1, false)

	client := server.blockchainClient.(*blobDeletionServiceClient)
	client.beforeReschedule = func(int64) {
		for _, fileType := range subtreeFileTypes {
			_ = sqlStore.CancelBlobDeletion(ctx, subtreeHash[:], string(fileType), int32(storetypes.SUBTREESTORE))
		}
	}

	server.unminedHold.raise()
	server.processBlobDeletionsAtHeight(20, chainhash.Hash{})
	_, err = observer.waitFor(5 * time.Second)
	require.NoError(t, err)

	requireSubtreeFiles(t, store, subtreeHash, true, "a held file made permanent meanwhile")

	_, total, err := sqlStore.ListScheduledBlobDeletions(ctx, &blockchainsql.ListFilters{Limit: 10})
	require.NoError(t, err)
	require.Zero(t, total, "no deletion is left for a file the persister made permanent")
}

// TestUnminedSubtreeHolds_BlockAtPassHeight pins the boundary of the hold: an unmarked block at the
// pass height keeps it raised, and one above the pass height lowers it while still being held.
func TestUnminedSubtreeHolds_BlockAtPassHeight(t *testing.T) {
	const passHeight = uint32(20)

	for _, tt := range []struct {
		height  uint32
		holding bool
	}{{height: passHeight, holding: true}, {height: passHeight + 1, holding: false}} {
		subtreeHash := chainhash.HashH([]byte("subtree"))

		blockchainClient := &blockchain.Mock{}
		blockchainClient.On("GetBlocksMinedNotSet", mock.Anything).Return([]*model.Block{{Height: tt.height, Subtrees: []*chainhash.Hash{&subtreeHash}}}, nil)
		t.Cleanup(func() { blockchainClient.AssertExpectations(t) })

		server := &Server{logger: ulogger.TestLogger{}, settings: test.CreateBaseTestSettings(t), blockchainClient: blockchainClient}
		server.unminedHold.raise()

		holds, err := server.unminedSubtreeHolds(context.Background(), passHeight)
		require.NoError(t, err)
		require.Contains(t, holds, subtreeHash)

		_, holding := server.unminedHold.pending()
		require.Equal(t, tt.holding, holding, "unmarked block at height %d", tt.height)
	}
}

// laneBitmapsFileType is the lane bitmaps file a subtree has beside its subtree files.
const laneBitmapsFileType = fileformat.FileType("subtreeLaneBitmaps")

// subtreeFileTypes are the files storeBlockWithSubtree writes for a block's subtree.
var subtreeFileTypes = []fileformat.FileType{fileformat.FileTypeSubtree, fileformat.FileTypeSubtreeData}

// storeBlockWithSubtree stores a block at height on prev with one subtree, subtrees_set true unless
// overridden and mined_set as given, and writes the subtree's files due for deletion at height 3.
func storeBlockWithSubtree(t *testing.T, sqlStore *blockchainsql.SQL, store blob.Store, prev *chainhash.Hash, height uint32, mined bool, subtreesSet ...bool) (*model.Block, chainhash.Hash) {
	t.Helper()

	ctx := context.Background()
	subtreeHash := chainhash.HashH([]byte(fmt.Sprintf("subtree of block %d", height)))
	merkle := chainhash.HashH([]byte(fmt.Sprintf("block %d", height)))

	genesis, _, err := sqlStore.GetBestBlockHeader(ctx)
	require.NoError(t, err)

	block := &model.Block{
		Header: &model.BlockHeader{
			Version:        1,
			Timestamp:      1296688602 + height*600,
			HashPrevBlock:  prev,
			HashMerkleRoot: &merkle,
			Bits:           genesis.Bits,
		},
		Height:           height,
		TransactionCount: 1,
		Subtrees:         []*chainhash.Hash{&subtreeHash},
	}

	_, _, err = sqlStore.StoreBlock(ctx, block, "test_peer")
	require.NoError(t, err)
	if len(subtreesSet) == 0 || subtreesSet[0] {
		require.NoError(t, sqlStore.SetBlockSubtreesSet(ctx, block.Hash()))
	}

	if mined {
		require.NoError(t, sqlStore.SetBlockMinedSet(ctx, block.Hash(), nil))
	}

	for _, fileType := range subtreeFileTypes {
		require.NoError(t, store.Set(ctx, subtreeHash[:], fileType, []byte("subtree file")))

		_, err = sqlStore.ScheduleBlobDeletion(ctx, &blockchainsql.ScheduleRequest{
			BlobKey:        subtreeHash[:],
			FileType:       string(fileType),
			StoreType:      int32(storetypes.SUBTREESTORE),
			DeleteAtHeight: 3,
		})
		require.NoError(t, err)
	}

	return block, subtreeHash
}

func requireSubtreeFiles(t *testing.T, store blob.Store, subtreeHash chainhash.Hash, want bool, msg string) {
	t.Helper()

	for _, fileType := range subtreeFileTypes {
		exists, err := store.Exists(context.Background(), subtreeHash[:], fileType)
		require.NoError(t, err)
		require.Equal(t, want, exists, "%s: %s", msg, fileType)
	}
}
