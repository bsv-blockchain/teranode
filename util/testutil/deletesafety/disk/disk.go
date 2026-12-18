// Package disk names the files a file blob store directory holds, so a test can find one on disk
// that no deletion row will ever remove. It imports no store, so a store's own tests can use it.
//
// Only tests import this package.
package disk

import (
	"bytes"
	"encoding/hex"
	"io/fs"
	"path/filepath"
	"strings"

	"github.com/bsv-blockchain/teranode/pkg/fileformat"
)

// checksumExtension is the file store's checksum sidecar, which has no row of its own.
const checksumExtension = ".sha256"

// Name is a stored file's name as the file store gives it: its key's bytes reversed in hex, then
// its file type.
func Name(key []byte, fileType fileformat.FileType) string {
	reversed := bytes.Clone(key)
	for i, j := 0, len(reversed)-1; i < j; i, j = i+1, j-1 {
		reversed[i], reversed[j] = reversed[j], reversed[i]
	}

	return hex.EncodeToString(reversed) + "." + fileType.String()
}

// WithoutRow returns the files under dir whose Name is not in rows, leaving out checksum sidecars.
// An unfinished write's temp file keeps its own name, which no row can match.
func WithoutRow(dir string, rows map[string]bool) ([]string, error) {
	var orphans []string

	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		if entry.IsDir() || strings.HasSuffix(entry.Name(), checksumExtension) || rows[entry.Name()] {
			return nil
		}

		orphans = append(orphans, entry.Name())

		return nil
	})

	return orphans, err
}
