package seeder

import (
	"os"
	"syscall"

	"github.com/bsv-blockchain/teranode/errors"
)

// SyncAllFilesystems is SyncFilesystem: on macOS that already syncs every filesystem.
func SyncAllFilesystems(path string) error {
	return SyncFilesystem(path)
}

// SyncFilesystem flushes filesystem buffers. macOS has no syncfs, so this is
// sync(2), which may return before writeback completes; macOS is a dev
// platform for the seeder, not a production one.
func SyncFilesystem(path string) error {
	if _, err := os.Stat(path); err != nil {
		return errors.NewStorageError("cannot sync %s", path, err)
	}

	return syscall.Sync()
}
