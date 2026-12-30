package memory

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"testing"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestCleanExpiredFiles(t *testing.T) {
	// Create test data
	testCases := []struct {
		name     string
		key      []byte
		dah      uint32
		expected bool // whether the blob should still exist after cleaning
	}{
		{
			name:     "expired blob",
			key:      []byte("expired"),
			dah:      1,
			expected: false,
		},
		{
			name:     "non-expired blob",
			key:      []byte("fresh"),
			dah:      2,
			expected: true,
		},
		{
			name:     "blob without DAH",
			key:      []byte("no-dah"),
			dah:      0,
			expected: true,
		},
	}

	// Create a new memory store
	store := New()

	currentHeight := uint32(1)
	store.SetBlockHeight(currentHeight)

	// Set up test data
	for _, tc := range testCases {
		storeKey := hashKey(tc.key, fileformat.FileTypeTesting, options.NewStoreOptions())
		store.blobs[storeKey] = &blobData{
			data: []byte("test data"),
			dah:  tc.dah,
		}
	}

	// Run the cleaner to clean at block height 1
	cleanExpiredFiles(store, currentHeight)

	// Verify results
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			storeKey := hashKey(tc.key, fileformat.FileTypeTesting, options.NewStoreOptions())

			_, exists := store.blobs[storeKey]
			if exists != tc.expected {
				t.Errorf("case %s: expected blob existence to be %v, got %v",
					tc.name, tc.expected, exists)
			}

			// Verify that associated metadata is also cleaned up
			dahExists := false
			if bd, ok := store.blobs[storeKey]; ok && bd.dah > 0 {
				dahExists = true
			}

			headerExists := false // headers map removed
			footerExists := false // footers map removed

			if exists {
				// If blob should exist, its metadata should also exist (if it had DAH)
				// For DAH == 0, we do not expect a DAH/timestamp to exist
				if tc.dah > 0 && !dahExists {
					t.Errorf("case %s: DAH was cleaned up but blob exists", tc.name)
				}
			} else {
				// If blob shouldn't exist, its metadata should be cleaned up
				if dahExists {
					t.Errorf("case %s: timestamp exists but blob was cleaned", tc.name)
				}

				if dahExists {
					t.Errorf("case %s: DAH exists but blob was cleaned", tc.name)
				}

				if headerExists {
					t.Errorf("case %s: header exists but blob was cleaned", tc.name)
				}

				if footerExists {
					t.Errorf("case %s: footer exists but blob was cleaned", tc.name)
				}
			}
		})
	}
}

func TestMemory_Health(t *testing.T) {
	store := New()

	status, msg, err := store.Health(context.Background(), true)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}

	if status != http.StatusOK {
		t.Errorf("expected status %d, got %d", http.StatusOK, status)
	}

	if msg != "Memory Store" {
		t.Errorf("expected message 'Memory Store', got '%s'", msg)
	}

	if store.Counters["health"] != 1 {
		t.Errorf("expected health counter to be 1, got %d", store.Counters["health"])
	}
}

func TestMemory_SetAndGet(t *testing.T) {
	store := New()
	key := []byte("test-key")
	value := []byte("test-value")

	// Test Set
	err := store.Set(context.Background(), key, fileformat.FileTypeTesting, value)
	if err != nil {
		t.Errorf("unexpected error on Set: %v", err)
	}

	// Test Get
	retrieved, err := store.Get(context.Background(), key, fileformat.FileTypeTesting)
	if err != nil {
		t.Errorf("unexpected error on Get: %v", err)
	}

	if !bytes.Equal(retrieved, value) {
		t.Errorf("expected value %s, got %s", value, retrieved)
	}

	// Test Get with non-existent key
	_, err = store.Get(context.Background(), []byte("non-existent"), fileformat.FileTypeTesting)
	if err == nil || !errors.Is(err, errors.ErrNotFound) {
		t.Errorf("expected ErrNotFound, got %v", err)
	}

	// Format version 2 gives the stored file the 2.0 magic.
	v2Key := []byte("2.0")
	require.NoError(t, store.Set(context.Background(), v2Key, fileformat.FileTypeTx, value, options.WithFormatVersion(fileformat.FormatVersion2)))
	v2Hash := hashKey(v2Key, fileformat.FileTypeTx, options.MergeOptions(store.options, nil))
	require.Contains(t, store.blobs, v2Hash)
	require.True(t, bytes.HasPrefix(store.blobs[v2Hash].data, []byte("T-2.0   ")))

	// A Set refused for its format version records neither the key nor a set.
	sets := store.Counters["set"]
	require.Error(t, store.Set(context.Background(), []byte("no-2.0"), fileformat.FileTypeTesting, value, options.WithFormatVersion(fileformat.FormatVersion2)))
	require.Equal(t, sets, store.Counters["set"])
	require.NotContains(t, store.keys, hashKey([]byte("no-2.0"), fileformat.FileTypeTesting, options.MergeOptions(store.options, nil)))
}

func TestMemory_SetFromReader(t *testing.T) {
	store := New()
	key := []byte("test-key")
	value := []byte("test-value")
	reader := io.NopCloser(bytes.NewReader(value))

	err := store.SetFromReader(context.Background(), key, fileformat.FileTypeTesting, reader)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}

	// Verify the value was stored correctly
	retrieved, err := store.Get(context.Background(), key, fileformat.FileTypeTesting)
	if err != nil {
		t.Errorf("unexpected error on Get: %v", err)
	}

	if !bytes.Equal(retrieved, value) {
		t.Errorf("expected value %s, got %s", value, retrieved)
	}
}

func TestMemory_TTLOperations(t *testing.T) {
	store := New()
	key := []byte("test-key")
	value := []byte("test-value")
	dah := uint32(5)

	// Set with DAH
	err := store.Set(context.Background(), key, fileformat.FileTypeTesting, value, options.WithDeleteAt(dah))
	if err != nil {
		t.Errorf("unexpected error on Set: %v", err)
	}

	// DAH is now managed centrally by pruner service, not by blob stores
	// GetDAH removed from interface - use pruner service API to query DAH values

	// Update DAH
	newDAH := uint32(10)

	err = store.SetDAH(context.Background(), key, fileformat.FileTypeTesting, newDAH)
	if err != nil {
		t.Errorf("unexpected error on SetDAH: %v", err)
	}

	// DAH verification now done via pruner service in e2e tests

	// An extend-only SetDAH moves the height only later, and leaves a permanent blob permanent.
	storedDAH := func() uint32 {
		return store.blobs[hashKey(key, fileformat.FileTypeTesting, options.MergeOptions(store.options, nil))].dah
	}

	require.NoError(t, store.SetDAH(context.Background(), key, fileformat.FileTypeTesting, 8, options.WithExtendOnly()))
	require.Equal(t, uint32(10), storedDAH(), "an earlier height is not taken")

	require.NoError(t, store.SetDAH(context.Background(), key, fileformat.FileTypeTesting, 20, options.WithExtendOnly()))
	require.Equal(t, uint32(20), storedDAH(), "a later height is taken")

	require.NoError(t, store.SetDAH(context.Background(), key, fileformat.FileTypeTesting, 0))
	require.NoError(t, store.SetDAH(context.Background(), key, fileformat.FileTypeTesting, 30, options.WithExtendOnly()))
	require.Zero(t, storedDAH(), "a permanent blob stays permanent")
}

func TestMemory_Exists(t *testing.T) {
	store := New()
	key := []byte("test-key")
	value := []byte("test-value")

	// Test non-existent key
	exists, err := store.Exists(context.Background(), key, fileformat.FileTypeTesting)
	if err != nil {
		t.Errorf("unexpected error on Exists: %v", err)
	}

	if exists {
		t.Error("key should not exist")
	}

	// Add key and test again
	err = store.Set(context.Background(), key, fileformat.FileTypeTesting, value)
	if err != nil {
		t.Errorf("unexpected error on Set: %v", err)
	}

	exists, err = store.Exists(context.Background(), key, fileformat.FileTypeTesting)
	if err != nil {
		t.Errorf("unexpected error on Exists: %v", err)
	}

	if !exists {
		t.Error("key should exist")
	}
}

func TestMemory_Del(t *testing.T) {
	store := New()
	key := []byte("test-key")
	value := []byte("test-value")

	// Set up initial data
	err := store.Set(context.Background(), key, fileformat.FileTypeTesting, value)
	if err != nil {
		t.Errorf("unexpected error on Set: %v", err)
	}

	// Delete the key
	err = store.Del(context.Background(), key, fileformat.FileTypeTesting)
	if err != nil {
		t.Errorf("unexpected error on Del: %v", err)
	}

	// Verify key no longer exists
	exists, err := store.Exists(context.Background(), key, fileformat.FileTypeTesting)
	if err != nil {
		t.Errorf("unexpected error on Exists: %v", err)
	}

	if exists {
		t.Error("key should not exist after deletion")
	}
}

func TestMemory_GetIoReader(t *testing.T) {
	store := New()
	key := []byte("test-key")
	value := []byte("test-value")

	err := store.Set(context.Background(), key, fileformat.FileTypeTesting, value)
	if err != nil {
		t.Errorf("unexpected error on Set: %v", err)
	}

	reader, err := store.GetIoReader(context.Background(), key, fileformat.FileTypeTesting)
	if err != nil {
		t.Errorf("unexpected error on GetIoReader: %v", err)
	}
	defer reader.Close()

	data, err := io.ReadAll(reader)
	if err != nil {
		t.Errorf("unexpected error reading from reader: %v", err)
	}

	if !bytes.Equal(data, value) {
		t.Errorf("expected value %s, got %s", value, data)
	}
}

func TestMemory_Close(t *testing.T) {
	store := New()

	err := store.Close(context.Background())
	if err != nil {
		t.Errorf("unexpected error on Close: %v", err)
	}

	if store.Counters["close"] != 1 {
		t.Errorf("expected close counter to be 1, got %d", store.Counters["close"])
	}
}

func TestMemory_CloseStopsTTLCleaner(t *testing.T) {
	// IgnoreCurrent snapshots the goroutines the rest of this package has already
	// left running, so this asserts only what this test itself creates. Without it
	// the sibling tests, which build stores and never close them, would decide the
	// result.
	ignoreExisting := goleak.IgnoreCurrent()

	store := New()
	require.NoError(t, store.Close(context.Background()))

	// The end state, not the call: the cleaner goroutine is gone. A store whose
	// cleaner outlives Close leaks one goroutine per store for the life of the
	// process.
	goleak.VerifyNone(t, ignoreExisting)

	// Closing twice must not panic on the already-cancelled context.
	require.NoError(t, store.Close(context.Background()))
}

// TestMemoryBlockHeightAcrossGoroutines: the current block height is set while other goroutines
// store blobs whose delete height derives from it; run with -race.
func TestMemoryBlockHeightAcrossGoroutines(t *testing.T) {
	store := New(options.WithDefaultBlockHeightRetention(10))

	done := make(chan struct{})

	go func() {
		defer close(done)

		for height := uint32(0); height < 200; height++ {
			store.SetCurrentBlockHeight(height)
		}
	}()

	for i := byte(0); i < 200; i++ {
		require.NoError(t, store.Set(context.Background(), []byte{i}, fileformat.FileTypeTesting, []byte{i}))
	}

	<-done
}
