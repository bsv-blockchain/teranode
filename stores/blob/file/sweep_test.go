package file

import (
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/stretchr/testify/require"
)

// The sweep at open removes only the temp files of interrupted writes, and only once they are an
// hour old, which makes it unlikely that a live write in another process sharing the directory owns them.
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
	}

	dir := t.TempDir()
	for _, tc := range tests {
		path := filepath.Join(dir, tc.file)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, []byte("12345"), 0o600))
		require.NoError(t, os.Chtimes(path, tc.mtime, tc.mtime))
	}

	store := &File{path: dir, logger: ulogger.TestLogger{}}
	files, bytes := store.sweepStaleTempFiles(time.Now().Add(-staleTempAge))

	require.Equal(t, 2, files)
	require.Equal(t, int64(10), bytes)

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

// Opening a store sweeps its directory in the background.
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
}

// A sweep that cannot read the store leaves it unmarked, so the next store opened on it sweeps again.
func TestSweepStaleTempFiles_UnreadableStoreIsSweptAgain(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "missing")
	sweptStorePaths.Store(dir, struct{}{})

	store := &File{path: dir, logger: ulogger.TestLogger{}}
	files, _ := store.sweepStaleTempFiles(time.Now())
	require.Zero(t, files)

	_, marked := sweptStorePaths.Load(dir)
	require.False(t, marked)
}
