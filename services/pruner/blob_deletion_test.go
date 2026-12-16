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
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/blockchain/blockchain_api"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	bloboptions "github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/blob/storetypes"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/testutil/deletesafety"
	"github.com/prometheus/client_golang/prometheus/testutil"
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
	t        *testing.T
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

// A deletion whose file is not on disk stays queued, so a file published after it was due is still
// deleted. Each pass that finds the file missing uses one of maxRetries attempts, wherever the
// chain is; the last attempt drops the deletion and counts it, and scheduling it again starts over.
func TestBlobDeletion_MissingFileIsRetriedNextPass(t *testing.T) {
	const deleteAt, maxRetries, safetyWindow = 10, 3, 2

	tests := []struct {
		name              string
		appearsBefore     int  // the pass before which the file is written; 0 means never
		rescheduledBefore int  // the pass before which a writer schedules the deletion again; 0 means never
		completeFails     bool // the pass that would drop the deletion fails to complete its batch
		postCommitErr     bool // the completion commits but its response is lost
	}{
		{"file published after the first pass is deleted by the next", 2, 0, false, false},
		{"file that never appears is dropped on the maxRetries-th pass", 0, 0, false, false},
		{"a deletion scheduled again starts its attempts over", 0, 2, false, false},
		{"a failed completion keeps the deletion and does not count it", 0, 0, true, false},
		{"a lost completion response leaves the count best effort", 0, 0, true, true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()

			fileStore, err := blob.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "file", Path: filepath.Join(t.TempDir(), "blobs")})
			require.NoError(t, err)

			server, sqlStore, observer := newBlobDeletionServiceHarness(t, map[storetypes.BlobStoreType]blob.Store{
				storetypes.SUBTREESTORE: fileStore,
			})
			server.settings.Pruner.BlobDeletionMaxRetries = maxRetries
			server.settings.Pruner.BlobDeletionSafetyWindow = safetyWindow

			key := make([]byte, 32)
			_, err = rand.Read(key)
			require.NoError(t, err)

			schedule := func() {
				_, err := sqlStore.ScheduleBlobDeletion(ctx, &blockchainsql.ScheduleRequest{
					BlobKey:        key,
					FileType:       string(fileformat.FileTypeTesting),
					StoreType:      int32(storetypes.SUBTREESTORE),
					DeleteAtHeight: deleteAt,
				})
				require.NoError(t, err)
			}

			schedule()

			notFoundTotal := blobDeletionNotFoundTotal.WithLabelValues(storetypes.SUBTREESTORE.String())
			notFoundBefore := testutil.ToFloat64(notFoundTotal)

			lastPass := maxRetries
			if tc.rescheduledBefore > 0 {
				lastPass += tc.rescheduledBefore - 1
			}

			// Every pass runs at the same height: the attempts count passes, not blocks.
			for pass := 1; pass <= lastPass; pass++ {
				if pass == tc.appearsBefore {
					require.NoError(t, fileStore.Set(ctx, key, fileformat.FileTypeTesting, []byte("published late"), bloboptions.WithDeleteAt(0)))
				}

				if pass == tc.rescheduledBefore {
					schedule()
				}

				if tc.completeFails && pass == lastPass {
					client := server.blockchainClient.(*blobDeletionServiceClient)
					client.completeErr = errors.NewServiceError("blockchain service unavailable")
					client.postCommitErr = tc.postCommitErr
				}

				server.processBlobDeletionsAtHeight(deleteAt+safetyWindow, chainhash.Hash{})

				event, err := observer.waitFor(5 * time.Second)
				require.NoError(t, err)
				require.Zero(t, event.failCount, "pass %d: a missing file is not a failed deletion", pass)

				pending, err := sqlStore.GetPendingBlobDeletions(ctx, 1000, 10)
				require.NoError(t, err)

				if pass == tc.appearsBefore {
					require.Equal(t, int64(1), event.successCount, "pass %d deletes the file that appeared", pass)
					require.Empty(t, pending)

					exists, err := fileStore.Exists(ctx, key, fileformat.FileTypeTesting)
					require.NoError(t, err)
					require.False(t, exists)
					require.Zero(t, testutil.ToFloat64(notFoundTotal)-notFoundBefore, "a file that appeared is not counted as missing")

					return
				}

				require.Zero(t, event.successCount, "pass %d: a missing file is not a success", pass)

				if pass < lastPass {
					attempts := pass
					if tc.rescheduledBefore > 0 && pass >= tc.rescheduledBefore {
						attempts = pass - tc.rescheduledBefore + 1
					}

					require.Len(t, pending, 1, "pass %d keeps the deletion", pass)
					require.EqualValues(t, attempts, pending[0].RetryCount, "pass %d uses one attempt", pass)
					require.Zero(t, testutil.ToFloat64(notFoundTotal)-notFoundBefore, "a deletion still queued is not counted")
				} else if tc.postCommitErr {
					require.Empty(t, pending, "the service committed the deletion before its response was lost")
					require.Zero(t, testutil.ToFloat64(notFoundTotal)-notFoundBefore, "the pruner cannot count an unacknowledged completion")
					require.Contains(t, notFoundTotal.Desc().String(), "teranode_pruner_blob_deletion_not_found_best_effort_total")
					require.Contains(t, notFoundTotal.Desc().String(), "A committed deletion may be missed if its response is lost")
				} else if tc.completeFails {
					require.Len(t, pending, 1, "a failed completion leaves the deletion queued")
					require.Zero(t, testutil.ToFloat64(notFoundTotal)-notFoundBefore, "a deletion still queued is not counted")
				} else {
					require.Empty(t, pending, "the maxRetries-th attempt drops the deletion")
					require.Equal(t, float64(1), testutil.ToFloat64(notFoundTotal)-notFoundBefore, "the dropped deletion is counted once")
				}
			}

			require.Zero(t, tc.appearsBefore, "the file appeared but was never deleted")
		})
	}
}

// Deletions whose files are missing must not stop the pass before the deletions queued behind
// them, but once more than a batch of them are held the rest wait for the next pass, so no
// acquisition asks for more than two batches.
func TestBlobDeletion_MissingFilesDoNotBlockLaterDeletions(t *testing.T) {
	tests := []struct {
		name         string
		missing      byte
		laterDeleted bool
		limits       []int // one batch, then one batch plus the rows already tried
		tried        int   // deletions the pass tried, each once
	}{
		{"a batch of missing files is passed over", 2, true, []int{2, 4, 4}, 3},
		{"more than a batch of missing files ends the pass", 5, false, []int{2, 4}, 4},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()

			fileStore, err := blob.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "file", Path: filepath.Join(t.TempDir(), "blobs")})
			require.NoError(t, err)

			counted := &existsCounter{Store: fileStore}

			server, sqlStore, observer := newBlobDeletionServiceHarness(t, map[storetypes.BlobStoreType]blob.Store{
				storetypes.SUBTREESTORE: counted,
			})
			server.settings.Pruner.BlobDeletionBatchSize = 2
			server.settings.Pruner.BlobDeletionMaxRetries = 3

			for i := byte(0); i < tc.missing; i++ {
				_, err = sqlStore.ScheduleBlobDeletion(ctx, &blockchainsql.ScheduleRequest{
					BlobKey: []byte{'m', i}, FileType: string(fileformat.FileTypeTesting), StoreType: int32(storetypes.SUBTREESTORE), DeleteAtHeight: 9,
				})
				require.NoError(t, err)
			}

			present := []byte("present")
			require.NoError(t, fileStore.Set(ctx, present, fileformat.FileTypeTesting, []byte("body")))

			_, err = sqlStore.ScheduleBlobDeletion(ctx, &blockchainsql.ScheduleRequest{
				BlobKey: present, FileType: string(fileformat.FileTypeTesting), StoreType: int32(storetypes.SUBTREESTORE), DeleteAtHeight: 10,
			})
			require.NoError(t, err)

			deletedBefore := testutil.ToFloat64(blobDeletionProcessedTotal)

			server.processBlobDeletionsAtHeight(10, chainhash.Hash{})

			event, err := observer.waitFor(5 * time.Second)
			require.NoError(t, err)

			wantDeleted := map[bool]int{true: 1, false: 0}[tc.laterDeleted]
			require.Equal(t, int64(wantDeleted), event.successCount)
			require.Equal(t, float64(wantDeleted), testutil.ToFloat64(blobDeletionProcessedTotal)-deletedBefore)
			require.Equal(t, tc.tried, counted.calls, "each deletion is looked for once in the pass")

			exists, err := fileStore.Exists(ctx, present, fileformat.FileTypeTesting)
			require.NoError(t, err)
			require.Equal(t, !tc.laterDeleted, exists)

			pending, err := sqlStore.GetPendingBlobDeletions(ctx, 10, 10)
			require.NoError(t, err)
			require.Len(t, pending, int(tc.missing)+map[bool]int{true: 0, false: 1}[tc.laterDeleted], "the missing files' deletions stay queued")

			require.Equal(t, tc.limits, server.blockchainClient.(*blobDeletionServiceClient).limits, "no acquisition asks for more than two batches")
		})
	}
}

// existsCounter counts the existence checks made on a blob store: the pruner makes one per
// deletion it tries.
type existsCounter struct {
	blob.Store
	calls int
}

func (c *existsCounter) Exists(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...bloboptions.FileOption) (bool, error) {
	c.calls++
	return c.Store.Exists(ctx, key, fileType, opts...)
}

// failingDelStore is a blob store whose deletions fail with a storage error.
type failingDelStore struct {
	blob.Store
}

func (failingDelStore) Del(context.Context, []byte, fileformat.FileType, ...bloboptions.FileOption) error {
	return errors.NewStorageError("disk failed")
}

// A failed deletion uses one of its maxRetries attempts per pass, however many batches the pass
// acquires, and does not stop the pass reaching the deletions behind it. Its last attempt drops it.
func TestBlobDeletion_FailedDeletionIsTriedOncePerPass(t *testing.T) {
	ctx := context.Background()

	memoryURL, err := url.Parse("memory://")
	require.NoError(t, err)

	failing, err := blob.NewStore(ulogger.TestLogger{}, memoryURL)
	require.NoError(t, err)

	healthy, err := blob.NewStore(ulogger.TestLogger{}, memoryURL)
	require.NoError(t, err)

	server, sqlStore, observer := newBlobDeletionServiceHarness(t, map[storetypes.BlobStoreType]blob.Store{
		storetypes.SUBTREESTORE: failingDelStore{Store: failing},
		storetypes.TXSTORE:      healthy,
	})
	server.settings.Pruner.BlobDeletionBatchSize = 1

	seedBlobDeletions(t, sqlStore, failing, storetypes.SUBTREESTORE, 9, 1)
	healthyKeys := seedBlobDeletions(t, sqlStore, healthy, storetypes.TXSTORE, 10, 1)

	maxRetries := server.settings.Pruner.BlobDeletionMaxRetries

	for pass := 1; pass <= maxRetries; pass++ {
		server.processBlobDeletionsAtHeight(10, chainhash.Hash{})

		event, err := observer.waitFor(5 * time.Second)
		require.NoError(t, err)

		pending, err := sqlStore.GetPendingBlobDeletions(ctx, 10, 10)
		require.NoError(t, err)

		if pass == 1 {
			require.Equal(t, int64(1), event.successCount, "the deletion behind the failed one goes through")

			exists, err := healthy.Exists(ctx, healthyKeys[0], fileformat.FileTypeTesting)
			require.NoError(t, err)
			require.False(t, exists)
		}

		if pass < maxRetries {
			require.Zero(t, event.failCount, "pass %d", pass)
			require.Len(t, pending, 1, "pass %d keeps the failed deletion", pass)
			require.EqualValues(t, pass, pending[0].RetryCount, "pass %d uses one attempt", pass)
		} else {
			require.Equal(t, int64(1), event.failCount, "the last attempt counts the failure")
			require.Empty(t, pending, "the last attempt drops the deletion")
		}
	}

	t.Run("terminal failures do not hold later deletions", func(t *testing.T) {
		failing, err := blob.NewStore(ulogger.TestLogger{}, memoryURL)
		require.NoError(t, err)
		healthy, err := blob.NewStore(ulogger.TestLogger{}, memoryURL)
		require.NoError(t, err)

		server, sqlStore, observer := newBlobDeletionServiceHarness(t, map[storetypes.BlobStoreType]blob.Store{
			storetypes.SUBTREESTORE: failingDelStore{Store: failing},
			storetypes.TXSTORE:      healthy,
		})
		server.settings.Pruner.BlobDeletionBatchSize = 2
		server.settings.Pruner.BlobDeletionMaxRetries = 1

		seedBlobDeletions(t, sqlStore, failing, storetypes.SUBTREESTORE, 9, 7)
		healthyKeys := seedBlobDeletions(t, sqlStore, healthy, storetypes.TXSTORE, 10, 1)

		server.processBlobDeletionsAtHeight(10, chainhash.Hash{})
		event, err := observer.waitFor(5 * time.Second)
		require.NoError(t, err)
		require.Equal(t, int64(7), event.failCount)
		require.Equal(t, int64(1), event.successCount, "terminal failures must not stop the pass before the healthy deletion")

		pending, err := sqlStore.GetPendingBlobDeletions(ctx, 10, 10)
		require.NoError(t, err)
		require.Empty(t, pending)

		exists, err := healthy.Exists(ctx, healthyKeys[0], fileformat.FileTypeTesting)
		require.NoError(t, err)
		require.False(t, exists)
	})
}

// blobDeletionServiceClient hands the pruner's two batch calls to a real blockchain service
// over a sqlitememory store, so retry counting and dropping are the store's own. The
// embedded client only satisfies the rest of ClientI; the pruner calls nothing else here.
type blobDeletionServiceClient struct {
	*blockchain.Mock
	service *blockchain.Blockchain
	// limits are the batch sizes the pruner asked for, in order.
	limits []int
	// completeErr, when set, fails every batch completion.
	completeErr error
	// postCommitErr returns completeErr after the service commits.
	postCommitErr bool
}

func (c *blobDeletionServiceClient) AcquireBlobDeletionBatch(ctx context.Context, height uint32, limit int, lockTimeoutSeconds int, excludeStoreTypes []storetypes.BlobStoreType) (string, []*blockchain_api.ScheduledDeletion, error) {
	c.limits = append(c.limits, limit)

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
	if c.completeErr != nil && !c.postCommitErr {
		return c.completeErr
	}

	_, err := c.service.CompleteBlobDeletionBatch(ctx, &blockchain_api.CompleteBlobDeletionBatchRequest{
		BatchToken:   batchToken,
		CompletedIds: completedIDs,
		FailedIds:    failedIDs,
		MaxRetries:   int32(maxRetries),
	})

	if err != nil {
		return err
	}
	return c.completeErr
}

// newBlobDeletionServiceHarness builds a pruner Server whose batch calls go to a real
// blockchain service over sqlitememory, and returns it with the SQL store the deletions are
// scheduled in and read back from.
func newBlobDeletionServiceHarness(t *testing.T, blobStores map[storetypes.BlobStoreType]blob.Store) (*Server, *blockchainsql.SQL, *testBlobDeletionObserver) {
	t.Helper()

	sqlURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	sqlStore, err := blockchainsql.New(ulogger.TestLogger{}, sqlURL, test.CreateBaseTestSettings(t))
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlStore.Close(context.Background()) })

	server, observer := newBlobDeletionServiceOn(t, sqlStore, blobStores)

	return server, sqlStore, observer
}

// newBlobDeletionServiceOn builds a pruner Server whose batch calls go to a real blockchain service
// over sqlStore.
func newBlobDeletionServiceOn(t *testing.T, sqlStore *blockchainsql.SQL, blobStores map[storetypes.BlobStoreType]blob.Store) (*Server, *testBlobDeletionObserver) {
	t.Helper()

	initPrometheusMetrics()

	ctx := context.Background()
	logger := ulogger.TestLogger{}

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.Pruner.SkipBlobDeletion = false
	tSettings.Pruner.BlobDeletionSafetyWindow = 0
	tSettings.Pruner.BlobDeletionBatchSize = 100
	tSettings.Pruner.BlobDeletionMaxRetries = 3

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
		blockchainClient:     &blobDeletionServiceClient{Mock: &blockchain.Mock{}, service: bcServer},
		blobDeletionObserver: observer,
	}

	return server, observer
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
func seedBlobDeletions(t *testing.T, sqlStore *blockchainsql.SQL, store blob.Store, storeType storetypes.BlobStoreType, deleteAtHeight uint32, count int) [][]byte {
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
// deletions, then stops once a batch holds only held rows and rows it already tried.
func TestBlobDeletion_ServiceIgnoringExclusionStillTerminates(t *testing.T) {
	tests := []struct {
		name    string
		missing bool // the other store's file is not on disk, so its deletion stays queued
	}{
		{"the other store's deletion goes through", false},
		{"a missing file tried this pass does not keep the pass going", true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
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

			if tc.missing {
				require.NoError(t, healthy.Del(ctx, subtreeKeys[0], fileformat.FileTypeTesting))
			}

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
			require.Zero(t, event.failCount)

			if !tc.missing {
				require.Equal(t, int64(1), event.successCount)

				exists, err := healthy.Exists(ctx, subtreeKeys[0], fileformat.FileTypeTesting)
				require.NoError(t, err)
				require.False(t, exists, "the healthy store's blob must be deleted")

				requireHeldTxDeletions(t, sqlStore, authed, txKeys)

				return
			}

			require.Zero(t, event.successCount)

			pending, err := sqlStore.GetPendingBlobDeletions(ctx, 10, 100)
			require.NoError(t, err)
			require.Len(t, pending, len(txKeys)+1, "the held deletions and the missing file's stay queued")

			for _, row := range pending {
				if row.StoreType == int32(storetypes.SUBTREESTORE) {
					require.Equal(t, 1, row.RetryCount, "the missing file's deletion used one attempt")
				} else {
					require.Zero(t, row.RetryCount, "a configuration error must not use up the retry budget")
				}
			}
		})
	}
}

// TestNoDeleteBeforeLastReader pins, with the pruner's own worker, that a file published after a
// pass found it missing still has its deletion row, so no file is left that the pruner never removes.
func TestNoDeleteBeforeLastReader(t *testing.T) {
	const deleteAt = uint32(10)

	for _, tt := range []struct {
		name string
		// passes is how many passes run while the body is being written.
		passes int
	}{
		{"body written after its delete height passed", 1},
		{"body written while passes use all but one attempt", deletesafety.DefaultMaxRetries - 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			h := deletesafety.New(t, ulogger.TestLogger{}, test.CreateBaseTestSettings(t))

			server, observer := newBlobDeletionServiceOn(t, h.Deletions, map[storetypes.BlobStoreType]blob.Store{deletesafety.StoreType: h.Inner})
			require.Equal(t, deletesafety.DefaultMaxRetries, server.settings.Pruner.BlobDeletionMaxRetries)

			h.SetPass(func(height uint32) {
				server.processBlobDeletionsAtHeight(height, chainhash.Hash{})

				_, err := observer.waitFor(5 * time.Second)
				require.NoError(t, err)
			})

			key := chainhash.HashH([]byte(tt.name))

			h.PruneDuringNextWrite(fileformat.FileTypeSubtreeData, tt.passes, deleteAt)
			require.NoError(t, h.Store.Set(ctx, key[:], fileformat.FileTypeSubtreeData, []byte("subtree data body"), bloboptions.WithDeleteAt(deleteAt)))

			h.RequireSafe(t)

			// The row still works: the next pass deletes the file it was kept for.
			h.Prune(deleteAt)

			exists, err := h.Inner.Exists(ctx, key[:], fileformat.FileTypeSubtreeData)
			require.NoError(t, err)
			require.False(t, exists, "the next pass deletes the file")
			h.RequireSafe(t)
		})
	}
}
