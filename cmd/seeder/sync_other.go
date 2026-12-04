//go:build !linux && !darwin

package seeder

import "github.com/bsv-blockchain/teranode/errors"

// SyncAllFilesystems is not implemented on this platform either.
func SyncAllFilesystems(path string) error {
	return SyncFilesystem(path)
}

// SyncFilesystem is not implemented on this platform. The seeder only relaxes
// external-store fsync where it can sync afterwards, so set
// seeder_externalStoreFsyncMode=full here.
func SyncFilesystem(_ string) error {
	return errors.NewConfigurationError("filesystem sync is not supported on this platform; set seeder_externalStoreFsyncMode=full")
}
