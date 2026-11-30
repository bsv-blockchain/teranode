package seeder

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
)

const compressedTestHash = "abc123"

// compressedSnapshot writes the bytes of the plain snapshot as
// <hash>.utxo-set.zst in a new directory: one zstd file when pieceSize is 0,
// otherwise a directory of byte-range pieces compressed one by one, the way
// seed-fetch.sh writes them. A sidecar over the uncompressed bytes sits beside
// it. It returns the compressed path and the uncompressed set's SHA-256.
func compressedSnapshot(t *testing.T, plain string, pieceSize int) (string, string) {
	t.Helper()

	data, err := os.ReadFile(plain)
	require.NoError(t, err)

	enc, err := zstd.NewWriter(nil)
	require.NoError(t, err)

	defer func() { _ = enc.Close() }()

	dir := t.TempDir()
	path := filepath.Join(dir, compressedTestHash+".utxo-set"+compressedUTXOSetExtension)

	if pieceSize == 0 {
		require.NoError(t, os.WriteFile(path, enc.EncodeAll(data, nil), 0o600))
	} else {
		require.NoError(t, os.Mkdir(path, 0o700))

		for i, off := 0, 0; off < len(data); i, off = i+1, off+pieceSize {
			piece := enc.EncodeAll(data[off:min(off+pieceSize, len(data))], nil)
			require.NoError(t, os.WriteFile(filepath.Join(path, fmt.Sprintf("piece_%04d.zst", i)), piece, 0o600))
		}
	}

	writeSidecar(t, filepath.Join(dir, compressedTestHash+".utxo-set"), data)

	sum := sha256.Sum256(data)

	return path, hex.EncodeToString(sum[:])
}

func piecePath(dir string, i int) string {
	return filepath.Join(dir, fmt.Sprintf("piece_%04d.zst", i))
}

// Reading the tip must decompress only the start of the set: pieces after
// the first are garbage here and must never be reached.
func TestReadUTXOSetTip_CompressedReadsOnlyTheStart(t *testing.T) {
	plain := writeCompleteSnapshotFile(t, benchWrappers("tip", 3000, 0))

	for _, pieceSize := range []int{0, 64 << 10} {
		path, _ := compressedSnapshot(t, plain, pieceSize)

		if pieceSize > 0 {
			pieces, err := utxoSetPieces(path)
			require.NoError(t, err)
			require.Greater(t, len(pieces), 1)

			for _, p := range pieces[1:] {
				require.NoError(t, os.WriteFile(p, []byte("not zstd"), 0o600))
			}
		}

		tip, err := readUTXOSetTip(path)
		require.NoError(t, err)
		require.Equal(t, uint32(200), tip.height)
		require.Equal(t, byte(0xcc), tip.hash[0])
	}
}

// Close must stop the stream: a decoder left open would go on opening and
// decompressing the remaining pieces for whoever still holds the reader.
func TestUTXOSetStream_CloseStopsReading(t *testing.T) {
	plain := writeCompleteSnapshotFile(t, benchWrappers("close", 3000, 0))
	zstFile, _ := compressedSnapshot(t, plain, 0)
	pieceDir, _ := compressedSnapshot(t, plain, 16<<10)

	for _, path := range []string{plain, zstFile, pieceDir} {
		s, err := openUTXOSetStream(path, false)
		require.NoError(t, err)

		_, err = s.reader.Peek(1)
		require.NoError(t, err)
		require.NoError(t, s.Close())

		_, err = io.Copy(io.Discard, s.reader)
		require.Error(t, err, path)
	}
}

func TestFindUTXOSet(t *testing.T) {
	plainName := compressedTestHash + ".utxo-set"
	zstName := plainName + compressedUTXOSetExtension

	cases := []struct {
		name    string
		files   []string
		dirs    []string
		want    string
		wantErr string
	}{
		{"plain only", []string{plainName}, nil, plainName, ""},
		{"zst file only", []string{zstName}, nil, zstName, ""},
		{"piece directory only", nil, []string{zstName}, zstName, ""},
		{"neither names the plain file as missing", nil, nil, plainName, ""},
		{"both are refused", []string{plainName, zstName}, nil, "", "remove one"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()

			for _, f := range tc.files {
				require.NoError(t, os.WriteFile(filepath.Join(dir, f), nil, 0o600))
			}

			for _, d := range tc.dirs {
				require.NoError(t, os.Mkdir(filepath.Join(dir, d), 0o700))
			}

			got, err := findUTXOSet(dir, compressedTestHash)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}

			require.NoError(t, err)
			require.Equal(t, filepath.Join(dir, tc.want), got)
		})
	}
}

// A set whose existence cannot be checked is an error, not an absence: otherwise an
// unreadable plain set would silently give way to the compressed one.
func TestFindUTXOSet_UncheckablePathIsAnError(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores the directory permissions this test relies on")
	}

	dir := t.TempDir()
	locked := filepath.Join(dir, "locked")
	require.NoError(t, os.Mkdir(locked, 0o700))
	require.NoError(t, os.Symlink(filepath.Join(locked, "set"), filepath.Join(dir, compressedTestHash+".utxo-set")))
	require.NoError(t, os.WriteFile(filepath.Join(dir, compressedTestHash+".utxo-set.zst"), nil, 0o600))
	require.NoError(t, os.Chmod(locked, 0))
	t.Cleanup(func() { _ = os.Chmod(locked, 0o700) })

	_, err := findUTXOSet(dir, compressedTestHash)
	require.ErrorContains(t, err, "cannot check")
}

// The decoder takes a frame whose window is at most 512 MiB and refuses a larger one,
// so a set compressed with a bigger window fails rather than using that memory.
func TestReadUTXOSetTip_ZstdWindowLimit(t *testing.T) {
	data, err := os.ReadFile(writeCompleteSnapshotFile(t, benchWrappers("window", 10, 0)))
	require.NoError(t, err)

	// One zstd frame, no checksum, declaring the window, then data as one raw last block.
	frameWithWindow := func(descriptor byte) []byte {
		frame := []byte{0x28, 0xb5, 0x2f, 0xfd, 0x00, descriptor}
		block := uint32(len(data))<<3 | 1 //nolint:gosec // a few KiB
		frame = append(frame, byte(block), byte(block>>8), byte(block>>16))

		return append(frame, data...)
	}

	dir := t.TempDir()

	for _, tc := range []struct {
		name       string
		descriptor byte // window log 10 + descriptor>>3
		accepted   bool
	}{
		{"512 MiB window", 0x98, true},
		{"1 GiB window", 0xa0, false},
	} {
		path := filepath.Join(dir, fmt.Sprintf("%x.utxo-set.zst", tc.descriptor))
		require.NoError(t, os.WriteFile(path, frameWithWindow(tc.descriptor), 0o600))

		tip, err := readUTXOSetTip(path)
		if !tc.accepted {
			require.ErrorContains(t, err, "window", tc.name)
			continue
		}

		require.NoError(t, err, tc.name)
		require.Equal(t, uint32(200), tip.height, tc.name)
	}
}

// Only *.zst files are pieces, taken in name order; a fetch's unfinished
// .part files and anything else in the directory are not.
func TestUTXOSetPieces(t *testing.T) {
	dir := filepath.Join(t.TempDir(), compressedTestHash+".utxo-set.zst")
	require.NoError(t, os.Mkdir(dir, 0o700))

	_, err := utxoSetPieces(dir)
	require.ErrorContains(t, err, "holds no")

	for _, f := range []string{"piece_0002.zst", "piece_0000.zst", "piece_0003.zst.part", "fetch.log", "piece_0001.zst"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, f), nil, 0o600))
	}

	require.NoError(t, os.Mkdir(filepath.Join(dir, "sub.zst"), 0o700))

	pieces, err := utxoSetPieces(dir)
	require.NoError(t, err)
	require.Equal(t, []string{piecePath(dir, 0), piecePath(dir, 1), piecePath(dir, 2)}, pieces)

	_, err = utxoSetPieces(filepath.Join(dir, "missing.zst"))
	require.Error(t, err)

	// piece_10000.zst sorts before piece_1001.zst by name, so names must be one length.
	require.NoError(t, os.WriteFile(filepath.Join(dir, "piece_10000.zst"), nil, 0o600))

	_, err = utxoSetPieces(dir)
	require.ErrorIs(t, err, errors.ErrConfiguration)
	require.ErrorContains(t, err, "different lengths")
}

// cancelAfterCtx reports cancellation from its n-th Err call on, so a test can
// cancel a loop part-way through without timing.
type cancelAfterCtx struct {
	context.Context
	calls, n int
}

func (c *cancelAfterCtx) Err() error {
	c.calls++
	if c.calls >= c.n {
		return context.Canceled
	}

	return nil
}

// Verifying a set without importing it stops when the seed is cancelled part-way
// through the read, not only before it starts.
func TestVerifyUTXOSetFile_StopsOnCancel(t *testing.T) {
	path, sum := compressedSnapshot(t, writeCompleteSnapshotFile(t, benchWrappers("verify-cancel", 40_000, 0)), 1<<20)

	tip, err := verifyUTXOSetFile(context.Background(), path, sum)
	require.NoError(t, err)
	require.Equal(t, uint32(200), tip.height)

	ctx := &cancelAfterCtx{Context: context.Background(), n: 3}
	_, err = verifyUTXOSetFile(ctx, path, sum)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 3, ctx.calls, "the read must stop at the first check that sees the cancel")
}
