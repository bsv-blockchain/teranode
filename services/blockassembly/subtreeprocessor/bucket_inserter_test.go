package subtreeprocessor

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/stretchr/testify/require"
)

// bucketizeForTest groups hashes per bucket the way
// DeserializeHashesFromReaderIntoBuckets hands them to the insert stage.
func bucketizeForTest(hashes []chainhash.Hash, m *SortedHashSet) map[uint16][]chainhash.Hash {
	out := make(map[uint16][]chainhash.Hash)
	for _, h := range hashes {
		bucket := uint16(m.Partition(h))
		out[bucket] = append(out[bucket], h)
	}

	return out
}

// TestBucketInserter_AllHashesInserted submits many subtree-shaped batches
// from concurrent goroutines (the CreateTransactionMap shape) and verifies
// full map content after closeAndWait.
func TestBucketInserter_AllHashesInserted(t *testing.T) {
	t.Parallel()

	const (
		numSubtrees = 32
		perSubtree  = 4096
	)

	m := NewSortedHashSet(numSubtrees * perSubtree)
	ins := newBucketInserter(context.Background(), m, 8)

	all := genBenchHashes(numSubtrees*perSubtree, 60)

	var wg sync.WaitGroup
	for s := 0; s < numSubtrees; s++ {
		wg.Add(1)

		go func(s int) {
			defer wg.Done()

			buckets := bucketizeForTest(all[s*perSubtree:(s+1)*perSubtree], m)
			// t.Errorf, not require: this runs in a worker goroutine and
			// require's FailNow is only safe on the test goroutine.
			if err := ins.submit(buckets); err != nil {
				t.Errorf("submit failed: %v", err)
			}
		}(s)
	}

	wg.Wait()
	require.NoError(t, ins.closeAndWait())
	require.NoError(t, m.Freeze(4))

	require.Equal(t, numSubtrees*perSubtree, m.Length())

	for _, h := range all {
		require.True(t, m.Exists(h), "expected %s to exist", h)
	}
}

// TestBucketInserter_DuplicateHashesIdempotent verifies that the same hashes
// submitted twice (e.g. a tx appearing in two announced subtrees) result in a
// single map entry each.
func TestBucketInserter_DuplicateHashesIdempotent(t *testing.T) {
	const total = 2048

	m := NewSortedHashSet(total)
	ins := newBucketInserter(context.Background(), m, 4)

	hashes := genBenchHashes(total, 61)
	buckets := bucketizeForTest(hashes, m)

	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()
			if err := ins.submit(buckets); err != nil {
				t.Errorf("submit failed: %v", err)
			}
		}()
	}

	wg.Wait()
	require.NoError(t, ins.closeAndWait())
	require.NoError(t, m.Freeze(4))
	require.Equal(t, total, m.Length())
}

// TestBucketInserter_EmptySubmitAndClampedWorkers covers the degenerate
// configs: zero/negative worker counts clamp to a working pool, empty submits
// are no-ops, and immediate closeAndWait succeeds.
func TestBucketInserter_EmptySubmitAndClampedWorkers(t *testing.T) {
	m := NewSortedHashSet(16)

	ins := newBucketInserter(context.Background(), m, 0)
	require.NoError(t, ins.submit(map[uint16][]chainhash.Hash{}))
	require.NoError(t, ins.submit(nil))
	require.NoError(t, ins.closeAndWait())
	require.NoError(t, m.Freeze(1))
	require.Equal(t, 0, m.Length())

	// More workers than buckets must clamp rather than spawn idle workers
	// indexing out of range.
	m2 := NewSortedHashSet(1024)
	ins2 := newBucketInserter(context.Background(), m2, 1000)

	hashes := genBenchHashes(512, 62)
	require.NoError(t, ins2.submit(bucketizeForTest(hashes, m2)))
	require.NoError(t, ins2.closeAndWait())
	require.NoError(t, m2.Freeze(1))
	require.Equal(t, 512, m2.Length())
}

// TestBucketInserter_SubmitAfterCloseErrors verifies misuse fails loudly
// instead of panicking on a closed channel.
func TestBucketInserter_SubmitAfterCloseErrors(t *testing.T) {
	m := NewSortedHashSet(16)
	ins := newBucketInserter(context.Background(), m, 2)

	require.NoError(t, ins.closeAndWait())

	hashes := genBenchHashes(16, 63)
	err := ins.submit(bucketizeForTest(hashes, m))
	require.Error(t, err)
}

// TestBucketInserter_FrozenMapSurfacesError verifies the error-drain path: a
// frozen map makes every PutMultiBucket fail; closeAndWait must surface the
// error and submitters must not deadlock on full channels.
func TestBucketInserter_FrozenMapSurfacesError(t *testing.T) {
	const total = 64 * 1024

	m := NewSortedHashSet(total)
	require.NoError(t, m.Freeze(1))

	ins := newBucketInserter(context.Background(), m, 2)

	hashes := genBenchHashes(total, 64)
	buckets := bucketizeForTest(hashes, m)

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()
			// submit may or may not error depending on timing; the contract
			// is only that it never deadlocks and closeAndWait reports it.
			_ = ins.submit(buckets)
		}()
	}

	wg.Wait()
	require.Error(t, ins.closeAndWait())
}

// Cancellation releases a submitter blocked on a full channel and skips queued inserts.
func TestBucketInserter_CancellationStopsQueuedWork(t *testing.T) {
	m := NewSortedHashSet(16)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ins := newBucketInserter(ctx, m, 1)

	m.parts[0].mu.Lock()
	var unlock sync.Once
	defer unlock.Do(func() { m.parts[0].mu.Unlock() })

	hashes := genBenchHashes(10, 65)
	require.NoError(t, ins.submit(map[uint16][]chainhash.Hash{0: {hashes[0]}}))
	require.Eventually(t, func() bool { return len(ins.channels[0]) == 0 }, time.Second, time.Millisecond)

	for _, hash := range hashes[1:9] {
		require.NoError(t, ins.submit(map[uint16][]chainhash.Hash{0: {hash}}))
	}

	submitted := make(chan error, 1)
	started := make(chan struct{})
	go func() {
		close(started)
		submitted <- ins.submit(map[uint16][]chainhash.Hash{0: {hashes[9]}})
	}()
	<-started
	select {
	case err := <-submitted:
		t.Fatalf("submit returned while worker and channel were blocked: %v", err)
	case <-time.After(10 * time.Millisecond):
	}

	cancel()
	select {
	case err := <-submitted:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("submit did not stop after cancellation")
	}

	unlock.Do(func() { m.parts[0].mu.Unlock() })
	require.NoError(t, ins.closeAndWait())
	require.NoError(t, m.Freeze(1))
	require.LessOrEqual(t, m.Length(), 1)
}
