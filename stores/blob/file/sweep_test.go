package file

import (
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/testutil/deletesafety/disk"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// The sweep at open removes temp files of the shape writes use once they are an hour old, which
// makes it unlikely, not impossible, that a live write in another process owns them.
func TestSweepStaleTempFiles(t *testing.T) {
	old := time.Now().Add(-2 * staleTempAge)
	fresh := time.Now().Add(-time.Minute)

	tests := []struct {
		name    string
		file    string
		mtime   time.Time
		removed bool
	}{
		{"old temp of an interrupted write", "00/.abcd.subtreeData.4693185154562657841.tmp", old, true},
		{"old temp in the store root", ".abcd.tx.12.tmp", old, true},
		{"fresh temp may be another process's live write", "00/.abcd.subtreeData.7022363170362111621.tmp", fresh, false},
		{"published blob", "00/abcd.subtreeData", old, false},
		{"checksum sidecar", "00/abcd.subtreeData.sha256", old, false},
		{"health check temp has no leading dot", "health-check-123.tmp", old, false},
		{"dot file without the random suffix", "00/.abcd.tmp", old, false},
		{"temp shape without the leading dot", "00/abcd.subtreeData.12.tmp", old, false},
	}

	dir := t.TempDir()
	for _, tc := range tests {
		path := filepath.Join(dir, tc.file)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, []byte("12345"), 0o600))
		require.NoError(t, os.Chtimes(path, tc.mtime, tc.mtime))
	}

	// A directory with a temp file's name is not a write's temp.
	tempNamedDir := filepath.Join(dir, "00", ".abcd.subtreeData.8.tmp")
	require.NoError(t, os.Mkdir(tempNamedDir, 0o755))
	require.NoError(t, os.Chtimes(tempNamedDir, old, old))

	filesBefore := testutil.ToFloat64(prometheusBlobStoreStaleTempFilesRemoved)
	bytesBefore := testutil.ToFloat64(prometheusBlobStoreStaleTempBytesRemoved)

	store := &File{path: dir, logger: ulogger.TestLogger{}}
	files, bytes := store.sweepStaleTempFiles(time.Now().Add(-staleTempAge))

	require.Equal(t, 2, files)
	require.Equal(t, int64(10), bytes)
	require.Equal(t, float64(2), testutil.ToFloat64(prometheusBlobStoreStaleTempFilesRemoved)-filesBefore)
	require.Equal(t, float64(10), testutil.ToFloat64(prometheusBlobStoreStaleTempBytesRemoved)-bytesBefore)
	require.DirExists(t, tempNamedDir)

	for _, tc := range tests {
		_, err := os.Stat(filepath.Join(dir, tc.file))
		require.Equal(t, tc.removed, os.IsNotExist(err), tc.name)
	}
}

// A crash between link and unlink in an exclusive publish leaves the temp as a second name of the
// published blob. Sweeping it must free only that name.
func TestSweepStaleTempFiles_SecondLinkKeepsPublishedBlob(t *testing.T) {
	dir := t.TempDir()
	published := filepath.Join(dir, "abcd.subtreeData")
	temp := filepath.Join(dir, ".abcd.subtreeData.99.tmp")

	require.NoError(t, os.WriteFile(published, []byte("body"), 0o600))
	require.NoError(t, os.Link(published, temp))

	old := time.Now().Add(-2 * staleTempAge)
	require.NoError(t, os.Chtimes(temp, old, old))

	store := &File{path: dir, logger: ulogger.TestLogger{}}
	files, _ := store.sweepStaleTempFiles(time.Now().Add(-staleTempAge))
	require.Equal(t, 1, files)

	body, err := os.ReadFile(published)
	require.NoError(t, err)
	require.Equal(t, []byte("body"), body)

	_, err = os.Stat(temp)
	require.True(t, os.IsNotExist(err))
}

// Opening a store sweeps its directory in the background, once per process: a store opened there
// again does not sweep it again.
func TestNewSweepsStaleTempFiles(t *testing.T) {
	dir := t.TempDir()
	temp := filepath.Join(dir, ".abcd.tx.5.tmp")
	require.NoError(t, os.WriteFile(temp, []byte("partial"), 0o600))

	old := time.Now().Add(-2 * staleTempAge)
	require.NoError(t, os.Chtimes(temp, old, old))

	u, err := url.Parse("file://" + dir)
	require.NoError(t, err)

	_, err = New(ulogger.TestLogger{}, u)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		_, err := os.Stat(temp)
		return os.IsNotExist(err)
	}, 5*time.Second, 10*time.Millisecond)

	later := filepath.Join(dir, ".abcd.tx.6.tmp")
	require.NoError(t, os.WriteFile(later, []byte("partial"), 0o600))
	require.NoError(t, os.Chtimes(later, old, old))

	_, err = New(ulogger.TestLogger{}, u)
	require.NoError(t, err)

	require.Never(t, func() bool {
		_, err := os.Stat(later)
		return os.IsNotExist(err)
	}, 200*time.Millisecond, 10*time.Millisecond)
}

// A sweep that cannot read part of the store sweeps the rest and leaves the store unmarked, so the
// next store opened on it sweeps again. A temp it cannot remove is kept and not counted.
func TestSweepStaleTempFiles_UnreadableEntries(t *testing.T) {
	old := time.Now().Add(-2 * staleTempAge)

	writeOldTemp := func(t *testing.T, path string) {
		t.Helper()
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, []byte("partial"), 0o600))
		require.NoError(t, os.Chtimes(path, old, old))
	}

	// lock sets a directory's mode and restores it for t.TempDir's cleanup.
	lock := func(t *testing.T, dir string, mode os.FileMode) {
		t.Helper()
		require.NoError(t, os.Chmod(dir, mode))
		t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })
	}

	tests := []struct {
		name        string
		permissions bool // relies on directory permissions, which root ignores
		setup       func(t *testing.T, dir string) (kept, removed string)
		files       int
		marked      bool
	}{
		{
			name: "store directory missing",
			setup: func(t *testing.T, dir string) (string, string) {
				require.NoError(t, os.Remove(dir))
				return "", ""
			},
		},
		{
			name:        "unreadable directory, the rest is still swept",
			permissions: true,
			setup: func(t *testing.T, dir string) (string, string) {
				require.NoError(t, os.Mkdir(filepath.Join(dir, "00"), 0o755))
				lock(t, filepath.Join(dir, "00"), 0)

				removed := filepath.Join(dir, "01", ".abcd.tx.1.tmp")
				writeOldTemp(t, removed)

				return "", removed
			},
			files: 1,
		},
		{
			name:        "temp that cannot be removed",
			permissions: true,
			setup: func(t *testing.T, dir string) (string, string) {
				kept := filepath.Join(dir, "00", ".abcd.tx.2.tmp")
				writeOldTemp(t, kept)
				lock(t, filepath.Dir(kept), 0o555)

				return kept, ""
			},
			marked: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.permissions && os.Geteuid() == 0 {
				t.Skip("root ignores directory permissions")
			}

			dir := filepath.Join(t.TempDir(), "store")
			require.NoError(t, os.Mkdir(dir, 0o755))
			kept, removed := tc.setup(t, dir)
			sweptStorePaths.Store(dir, struct{}{})

			store := &File{path: dir, logger: ulogger.TestLogger{}}
			files, _ := store.sweepStaleTempFiles(time.Now().Add(-staleTempAge))
			require.Equal(t, tc.files, files)

			_, marked := sweptStorePaths.Load(dir)
			require.Equal(t, tc.marked, marked)

			if kept != "" {
				require.FileExists(t, kept)
			}

			if removed != "" {
				require.NoFileExists(t, removed)
			}
		})
	}
}

// TestNoDeleteBeforeLastReader pins that opening a store removes an hour-old temp file left by a
// killed write: it has no deletion row, so nothing else would ever remove it.
func TestNoDeleteBeforeLastReader(t *testing.T) {
	dir := t.TempDir()
	leftover := filepath.Join(dir, "00", ".abcd.subtreeData.4693185154562657841.tmp")

	require.NoError(t, os.MkdirAll(filepath.Dir(leftover), 0o755))
	require.NoError(t, os.WriteFile(leftover, []byte("partial body"), 0o600))

	old := time.Now().Add(-2 * staleTempAge)
	require.NoError(t, os.Chtimes(leftover, old, old))

	storeURL, err := url.Parse("file://" + dir)
	require.NoError(t, err)

	store, err := New(ulogger.TestLogger{}, storeURL)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close(t.Context()) })

	require.Eventually(t, func() bool {
		orphans, err := disk.WithoutRow(dir, nil)

		return err == nil && len(orphans) == 0
	}, 5*time.Second, 10*time.Millisecond, "a killed write's temp file is on disk with no deletion row")
}
