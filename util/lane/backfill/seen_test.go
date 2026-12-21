package backfill

import (
	"context"
	"crypto/rand"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/cockroachdb/pebble/v2/vfs/errorfs"
	"github.com/stretchr/testify/require"
)

func TestDiskSeen(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "seen")

	for _, bad := range []int{0, maxSeenCacheMiB + 1} {
		_, err := OpenDiskSeen(dir, bad)
		require.ErrorContains(t, err, "must be 1 to", "cache of %d MiB", bad)
	}

	s, err := OpenDiskSeen(dir, ScratchCacheMiB)
	require.NoError(t, err)

	_, err = OpenDiskSeen(dir, ScratchCacheMiB)
	require.Error(t, err, "a directory that exists is refused")

	// Past one batch, so the earlier additions are read back from the database, not the batch.
	n := diskSeenBatch + 10
	for i := range n {
		dup, err := s.Add(chainhash.HashH([]byte(strconv.Itoa(i))))
		require.NoError(t, err)
		require.False(t, dup)
	}

	for _, i := range []int{0, 1, n - 1} {
		dup, err := s.Add(chainhash.HashH([]byte(strconv.Itoa(i))))
		require.NoError(t, err)
		require.True(t, dup, "addition %d is recorded", i)
	}

	require.NoError(t, s.Close())

	_, err = os.Stat(dir)
	require.True(t, os.IsNotExist(err), "Close removes the directory")
}

// A scratch volume that fills makes every flush fail, and pebble retries it and then stalls writes
// with no way to cancel them. Each writer returns the flush's error instead of hanging.
func TestScratchWritersStopOnAFailedFlush(t *testing.T) {
	// The index's memtable is lowered so the writes that fill it stay few; a batch of its writes is
	// well under half of it.
	const indexVolumeMemTable = 16 << 20

	cases := []struct {
		name     string
		memTable int64
		open     func(t *testing.T, dir string) (write func(chainhash.Hash) error, closeDB func() error)
	}{
		{name: "placed transactions", memTable: scratchMemTable, open: func(t *testing.T, dir string) (func(chainhash.Hash) error, func() error) {
			s, err := OpenDiskSeen(dir, ScratchCacheMiB)
			require.NoError(t, err)

			return func(txid chainhash.Hash) error { _, err := s.Add(txid); return err }, s.Close
		}},
		{name: "numbering index", memTable: indexVolumeMemTable, open: func(t *testing.T, dir string) (func(chainhash.Hash) error, func() error) {
			restore := indexMemTable
			indexMemTable = indexVolumeMemTable
			t.Cleanup(func() { indexMemTable = restore })

			x, err := OpenSourceIndex(dir)
			require.NoError(t, err)

			w := x.Writer()

			return func(txid chainhash.Hash) error { return w.AddCopy(txid, mined(1, 1, 0)) },
				func() error { _ = w.Close(); return x.Close() }
		}},
	}

	// A late failure comes after the writer already waits in the write stall.
	for _, late := range []bool{false, true} {
		for _, tc := range cases {
			t.Run(tc.name+", late "+strconv.FormatBool(late), func(t *testing.T) {
				scratchWriterStopsOnAFailedFlush(t, tc.open, tc.memTable, late)
			})
		}
	}
}

func scratchWriterStopsOnAFailedFlush(t *testing.T, open func(t *testing.T, dir string) (func(chainhash.Hash) error, func() error), memTable int64, late bool) {
	full := &errorfs.Toggle{Injector: errorfs.InjectorFunc(func(op errorfs.Op) error {
		if op.Kind == errorfs.OpCreate && strings.HasSuffix(op.Path, ".sst") {
			if late {
				time.Sleep(5 * time.Second)
			}

			return syscall.ENOSPC
		}

		return nil
	})}

	scratchFS = errorfs.Wrap(vfs.Default, full)
	t.Cleanup(func() { scratchFS = vfs.Default })

	dir := filepath.Join(t.TempDir(), "scratch")
	write, closeDB := open(t, dir)

	full.On()

	done := make(chan error, 1)

	go func() {
		var txid chainhash.Hash

		// Far past the memtables pebble holds before it stalls writes.
		for range 8 * scratchMemTables * memTable / 32 {
			_, _ = rand.Read(txid[:])

			if err := write(txid); err != nil {
				done <- err
				return
			}
		}

		done <- nil
	}()

	select {
	case err := <-done:
		require.ErrorContains(t, err, "no space left on device")
	case <-time.After(2 * time.Minute):
		require.FailNow(t, "the writer hangs on a volume that is full")
	}

	require.Error(t, closeDB(), "closing reports the failed flush")

	_, err := os.Stat(dir)
	require.True(t, os.IsNotExist(err), "the scratch directory is removed")
}

// Scratch data is rebuilt on every run and its directory is removed on close, so no sync reaches
// the file system: not of a table, the manifest or the directory.
func TestScratchDatabasesNeverSync(t *testing.T) {
	var syncs, creates atomic.Int64

	scratchFS = errorfs.Wrap(vfs.Default, errorfs.InjectorFunc(func(op errorfs.Op) error {
		switch op.Kind {
		case errorfs.OpFileSync, errorfs.OpFileSyncData, errorfs.OpFileSyncTo:
			syncs.Add(1)
		case errorfs.OpCreate:
			creates.Add(1)
		}

		return nil
	}))
	t.Cleanup(func() { scratchFS = vfs.Default })

	for _, tc := range []struct {
		name string
		run  func(t *testing.T)
	}{
		{"numbering index", func(t *testing.T) {
			restore := indexMemTable
			indexMemTable = 256 << 10
			t.Cleanup(func() { indexMemTable = restore })

			x, err := OpenSourceIndex(filepath.Join(t.TempDir(), "index"))
			require.NoError(t, err)

			w := x.Writer()

			for i := range 5000 {
				require.NoError(t, w.AddCopy(h(strconv.Itoa(i)), identity(mined(7, 700_000, uint32(i%3)))))
			}

			require.NoError(t, w.AddCopy(h("held"), Copy{Mined: true, BlockID: 7, Own: lane.Pack(2, 4)}))
			require.NoError(t, w.AddCopy(h("held"), mined(7, 700_000, 0)))
			require.NoError(t, w.Close())
			require.NoError(t, x.db.Flush())
			require.Greater(t, x.db.Metrics().Flush.Count, int64(1))
			require.NoError(t, x.Resolve(context.Background(), judgeChain, func(Outcome, int64) {}))

			_, err = numberIndex(t, x, judgeChain, filepath.Join(t.TempDir(), "m"))
			require.NoError(t, err)
			require.NoError(t, x.Close())
		}},
		{"placed transactions", func(t *testing.T) {
			s, err := OpenDiskSeen(filepath.Join(t.TempDir(), "seen"), ScratchCacheMiB)
			require.NoError(t, err)

			for i := range diskSeenBatch + 10 {
				_, err = s.Add(chainhash.HashH([]byte(strconv.Itoa(i))))
				require.NoError(t, err)
			}

			require.NoError(t, s.db.Flush())
			require.NoError(t, s.Close())
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := creates.Load()

			tc.run(t)

			require.Greater(t, creates.Load(), before, "the database wrote files through the file system under test")
			require.Zero(t, syncs.Load(), "no Sync, SyncData or SyncTo reached the file system")
		})
	}
}

// A DiskSeen looks up every addition, so its level 0 tables are still compacted.
func TestDiskSeenStillCompacts(t *testing.T) {
	s, err := OpenDiskSeen(filepath.Join(t.TempDir(), "seen"), ScratchCacheMiB)
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, s.Close()) })

	for round := range 8 {
		for i := range diskSeenBatch + 1 {
			_, err = s.Add(chainhash.HashH([]byte(strconv.Itoa(round) + "-" + strconv.Itoa(i))))
			require.NoError(t, err)
		}

		require.NoError(t, s.db.Flush())
	}

	require.Eventually(t, func() bool { return s.db.Metrics().Compact.Count > 0 }, 30*time.Second, 50*time.Millisecond, "the level 0 tables are compacted")
}

// An addition after a background error returns it at once, not after the batch it would fill.
func TestDiskSeenStopsAfterABackgroundError(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "seen")
	s, err := OpenDiskSeen(dir, ScratchCacheMiB)
	require.NoError(t, err)

	var full error = syscall.ENOSPC
	s.db.fault.Store(&full)

	_, err = s.Add(chainhash.Hash{1})
	require.ErrorContains(t, err, "no space left on device")
	require.Error(t, s.Close(), "closing reports the error")

	_, err = os.Stat(dir)
	require.True(t, os.IsNotExist(err), "the scratch directory is removed")
}

// The default cache holds blocks beside the memtables pebble reserves from it: reading back flushed
// additions leaves them in the cache, not read from disk again.
func TestDiskSeenCachesBlocks(t *testing.T) {
	s, err := OpenDiskSeen(filepath.Join(t.TempDir(), "seen"), ScratchCacheMiB)
	require.NoError(t, err)

	n := 2 * diskSeenBatch
	for i := range n {
		_, err = s.Add(chainhash.HashH([]byte(strconv.Itoa(i))))
		require.NoError(t, err)
	}

	require.NoError(t, s.db.Flush())

	for i := range n {
		dup, err := s.Add(chainhash.HashH([]byte(strconv.Itoa(i))))
		require.NoError(t, err)
		require.True(t, dup)
	}

	cache := s.db.Metrics().BlockCache
	require.Greater(t, cache.Size, int64(1<<20), "the cache holds the blocks read")
	require.Greater(t, cache.Hits, cache.Misses, "most lookups find their block in the cache")
	require.NoError(t, s.Close())
}

// TestDiskSeenCost measures DiskSeen at TERANODE_LANE_SEEN_COST random txids, to size a mainnet numbering:
// TERANODE_LANE_SEEN_COST=200000000 go test -run TestDiskSeenCost -timeout 2h ./util/lane/backfill
func TestDiskSeenCost(t *testing.T) {
	n, _ := strconv.Atoi(os.Getenv("TERANODE_LANE_SEEN_COST"))
	if n <= 0 {
		t.Skip("set TERANODE_LANE_SEEN_COST to a number of txids to measure")
	}

	cacheMiB := ScratchCacheMiB
	if mib, _ := strconv.Atoi(os.Getenv("TERANODE_LANE_SEEN_CACHE_MIB")); mib > 0 {
		cacheMiB = mib
	}

	dir := filepath.Join(t.TempDir(), "seen")

	s, err := OpenDiskSeen(dir, cacheMiB)
	require.NoError(t, err)

	defer func() { require.NoError(t, s.Close()) }()

	var (
		txid    chainhash.Hash
		started = time.Now()
		lap     = started
		step    = max(n/10, 1)
	)

	for i := range n {
		_, _ = rand.Read(txid[:])

		dup, err := s.Add(txid)
		require.NoError(t, err)
		require.False(t, dup)

		if (i+1)%step == 0 {
			t.Logf("%d txids: %.0f a second over the last %d, %s so far, %d MiB on disk", i+1,
				float64(step)/time.Since(lap).Seconds(), step, time.Since(started).Round(time.Second), dirBytes(t, dir)>>20)
			lap = time.Now()
		}
	}

	elapsed := time.Since(started)
	bytes := dirBytes(t, dir)
	metrics := s.db.Metrics()

	t.Logf("cache %d MiB: hit rate %.1f%%; filter utility %.1f%%; %d L0 tables", cacheMiB,
		100*float64(metrics.BlockCache.Hits)/float64(max(metrics.BlockCache.Hits+metrics.BlockCache.Misses, 1)),
		100*float64(metrics.Filter.Hits)/float64(max(metrics.Filter.Hits+metrics.Filter.Misses, 1)), metrics.Levels[0].TablesCount)

	t.Logf("%d txids in %s, %.0f a second; %d MiB on disk, %.1f bytes a txid; per billion: %.1f h, %.0f GiB",
		n, elapsed.Round(time.Second), float64(n)/elapsed.Seconds(), bytes>>20, float64(bytes)/float64(n),
		elapsed.Hours()*1e9/float64(n), float64(bytes)/float64(n)*1e9/(1<<30))
}

func dirBytes(t *testing.T, dir string) int64 {
	var total int64

	require.NoError(t, filepath.Walk(dir, func(_ string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			total += info.Size()
		}

		return err
	}))

	return total
}
