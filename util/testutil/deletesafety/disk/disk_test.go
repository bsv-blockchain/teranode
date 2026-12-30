package disk

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/stretchr/testify/require"
)

// A file with no row is reported, a checksum sidecar and a file with a row are not, and an
// unfinished write's temp file is, since no row can name it.
func TestWithoutRow(t *testing.T) {
	dir := t.TempDir()
	kept := Name([]byte{0x01, 0x02}, fileformat.FileTypeSubtree)
	require.Equal(t, "0201.subtree", kept, "the key's bytes reversed, in hex")

	for _, name := range []string{kept, kept + ".sha256", "0403.subtreeMeta", ".0201.subtree.12.tmp"} {
		require.NoError(t, os.MkdirAll(filepath.Join(dir, "02"), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(dir, "02", name), []byte("x"), 0o600))
	}

	orphans, err := WithoutRow(dir, map[string]bool{kept: true})
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"0403.subtreeMeta", ".0201.subtree.12.tmp"}, orphans)

	_, err = WithoutRow(filepath.Join(dir, "missing"), nil)
	require.Error(t, err)
}
