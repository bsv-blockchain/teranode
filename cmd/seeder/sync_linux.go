package seeder

import (
	"os"

	"github.com/bsv-blockchain/teranode/errors"
	"golang.org/x/sys/unix"
)

// SyncAllFilesystems flushes every filesystem with sync(2), which waits for writeback on Linux but
// reports no errors, after flushing the one containing path with SyncFilesystem, which does.
func SyncAllFilesystems(path string) error {
	if err := SyncFilesystem(path); err != nil {
		return err
	}

	unix.Sync()

	return nil
}

// SyncFilesystem flushes the filesystem containing path to stable storage with
// syncfs(2), which (unlike sync(2)) reports writeback errors (Linux 5.8+).
func SyncFilesystem(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return errors.NewStorageError("failed to open %s for syncfs", path, err)
	}

	defer func() {
		_ = f.Close()
	}()

	if err = unix.Syncfs(int(f.Fd())); err != nil { //nolint:gosec // fd fits in int
		return errors.NewStorageError("syncfs failed for %s", path, err)
	}

	return nil
}
