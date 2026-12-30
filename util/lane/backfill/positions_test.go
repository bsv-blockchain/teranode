package backfill

import (
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

// hashAt is a txid with the given first byte and a distinct tail.
func hashAt(first byte, tail ...byte) chainhash.Hash {
	h := chainhash.Hash{first}
	copy(h[1:], tail)

	return h
}

// putIndexEntry writes a coinbase (value a block ID) or a fill (value a position) straight into the
// numbering index, as Resolve leaves them.
func putIndexEntry(t *testing.T, x *SourceIndex, prefix byte, txid chainhash.Hash, value uint64) {
	t.Helper()

	var v []byte
	if prefix == coinbaseKeyPrefix {
		v = binary.BigEndian.AppendUint32(nil, uint32(value)) //nolint:gosec // a test block ID
	} else {
		v = binary.BigEndian.AppendUint64(nil, value)
	}

	require.NoError(t, x.db.Set(append([]byte{prefix}, txid[:]...), v, pebble.NoSync))
}

// finishedManifest holds blocks of the given txids and a suffix, from position 1,000,001 on.
func finishedManifest(t *testing.T, blocks [][]chainhash.Hash, suffix []chainhash.Hash) *Manifest {
	t.Helper()

	m, err := CreateManifest(filepath.Join(t.TempDir(), "m"), testHeader())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, m.Close()) })

	for i, txs := range blocks {
		_, err = m.AppendBlock(uint32(700_000+i), uint32(700_000+i), txs) //nolint:gosec // small test values
		require.NoError(t, err)
	}

	if suffix != nil {
		_, err = m.AppendSuffix(suffix)
		require.NoError(t, err)
	}

	_, err = m.Finish()
	require.NoError(t, err)

	return m
}

func loadAll(t *testing.T, files *PositionFiles) *Positions {
	t.Helper()

	p, err := files.Load(context.Background(), nil)
	require.NoError(t, err)

	return p
}

// The files hold every source's positions, one per txid, with buckets at both ends of the first byte.
func TestPositionFilesHoldEverySource(t *testing.T) {
	x := openTestIndex(t)

	block0 := []chainhash.Hash{hashAt(0x00, 1), hashAt(0xff, 1), hashAt(0x80, 9)}
	block1 := []chainhash.Hash{hashAt(0x00, 2), hashAt(0x41, 2)}
	suffix := []chainhash.Hash{hashAt(0xff, 3)}
	m := finishedManifest(t, [][]chainhash.Hash{block0, block1}, suffix)

	coinbase := hashAt(0x07, 7)
	filled := hashAt(0xfe, 5)

	putIndexEntry(t, x, coinbaseKeyPrefix, coinbase, 42)
	putIndexEntry(t, x, fillKeyPrefix, filled, lane.Pack(3, 5))
	// A fill that repeats the manifest's own position for a txid it lists is kept once.
	putIndexEntry(t, x, fillKeyPrefix, block0[1], lane.Pack(lane.BackfillLane, 1_000_002))

	dir := filepath.Join(t.TempDir(), "positions")
	files, err := WritePositionFiles(context.Background(), dir, m, x)
	require.NoError(t, err)

	p := loadAll(t, files)
	require.Equal(t, 8, p.Len())

	want := map[chainhash.Hash]uint64{
		block0[0]: lane.Pack(lane.BackfillLane, 1_000_001),
		block0[1]: lane.Pack(lane.BackfillLane, 1_000_002),
		block0[2]: lane.Pack(lane.BackfillLane, 1_000_003),
		block1[0]: lane.Pack(lane.BackfillLane, 1_000_004),
		block1[1]: lane.Pack(lane.BackfillLane, 1_000_005),
		suffix[0]: lane.Pack(lane.BackfillLane, 1_000_006),
		coinbase:  lane.CoinbasePosition(42),
		filled:    lane.Pack(3, 5),
	}

	for txid, position := range want {
		got, ok := p.Position(txid)
		require.True(t, ok, txid.String())
		require.Equal(t, position, got, txid.String())
	}

	_, ok := p.Position(hashAt(0x00, 3))
	require.False(t, ok, "a txid the files do not hold, in a bucket they do")

	_, ok = p.Position(hashAt(0x33))
	require.False(t, ok, "a txid in an empty bucket")

	// Only the buckets keep accepts are loaded.
	only, err := files.Load(context.Background(), func(b byte) bool { return b == 0x00 || b == 0xff })
	require.NoError(t, err)
	require.Equal(t, 4, only.Len())

	_, ok = only.Position(coinbase)
	require.False(t, ok)

	got, ok := only.Position(block0[1])
	require.True(t, ok)
	require.Equal(t, want[block0[1]], got)

	// The raw files are gone: only the sorted ones remain.
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)

	for _, e := range entries {
		require.Equal(t, "s-", e.Name()[:2])
	}

	// The first pass finishes the main files before the first fill file is created: with the fill
	// directory missing it stops there, and every main file is already flushed and closed.
	rawDir := t.TempDir()
	mainFiles := &bucketWriters{dir: rawDir, kind: "p"}
	fillFiles := &bucketWriters{dir: filepath.Join(rawDir, "missing"), kind: "f"}
	require.ErrorContains(t, buildRawFiles(context.Background(), m, x, mainFiles, fillFiles), "could not create a position file")

	for b, f := range mainFiles.files {
		require.Nil(t, f, "main file %d is closed", b)
	}

	info, err := os.Stat(rawPath(rawDir, "p", 0x00))
	require.NoError(t, err)
	require.Equal(t, int64(mainFiles.counts[0x00])*positionRecordSize, info.Size(), "and flushed")
	require.Positive(t, mainFiles.counts[0x00])
}

// With no manifest the files hold the coinbases and fills alone, a fill giving a lane 255 position
// included: nothing says it belongs to a manifest.
func TestPositionFilesWithoutAManifest(t *testing.T) {
	x := openTestIndex(t)

	fill := hashAt(0x10, 1)
	putIndexEntry(t, x, fillKeyPrefix, fill, lane.Pack(lane.BackfillLane, 1_000_001))
	putIndexEntry(t, x, coinbaseKeyPrefix, hashAt(0x20, 1), 9)

	files, err := WritePositionFiles(context.Background(), filepath.Join(t.TempDir(), "positions"), nil, x)
	require.NoError(t, err)

	p := loadAll(t, files)
	require.Equal(t, 2, p.Len())

	got, ok := p.Position(fill)
	require.True(t, ok)
	require.Equal(t, lane.Pack(lane.BackfillLane, 1_000_001), got)
}

// Two positions for one txid stop the run, whichever two sources give them, and a repeat with the
// same position is not an error.
func TestPositionFilesRefuseAConflict(t *testing.T) {
	txid := hashAt(0x55, 1)

	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, x *SourceIndex) *Manifest
		want  []string
	}{
		{
			name: "a coinbase and a fill",
			setup: func(t *testing.T, x *SourceIndex) *Manifest {
				putIndexEntry(t, x, coinbaseKeyPrefix, txid, 42)
				putIndexEntry(t, x, fillKeyPrefix, txid, lane.Pack(3, 5))

				return nil
			},
			want: []string{txid.String(), fmt.Sprintf("%#x", lane.CoinbasePosition(42)), fmt.Sprintf("%#x", lane.Pack(3, 5))},
		},
		{
			name: "a txid twice in the manifest",
			setup: func(t *testing.T, x *SourceIndex) *Manifest {
				return finishedManifest(t, [][]chainhash.Hash{{txid}}, []chainhash.Hash{txid})
			},
			want: []string{txid.String(), fmt.Sprintf("%#x", lane.Pack(lane.BackfillLane, 1_000_001)), fmt.Sprintf("%#x", lane.Pack(lane.BackfillLane, 1_000_002))},
		},
		{
			name: "a fill in the manifest's segment that differs from the manifest",
			setup: func(t *testing.T, x *SourceIndex) *Manifest {
				putIndexEntry(t, x, fillKeyPrefix, txid, lane.Pack(lane.BackfillLane, 1_000_002))

				return finishedManifest(t, [][]chainhash.Hash{{txid, hashAt(0x56)}}, nil)
			},
			want: []string{txid.String(), fmt.Sprintf("%#x", lane.Pack(lane.BackfillLane, 1_000_001)), fmt.Sprintf("%#x", lane.Pack(lane.BackfillLane, 1_000_002))},
		},
		{
			name: "a fill outside the segment that differs from a coinbase",
			setup: func(t *testing.T, x *SourceIndex) *Manifest {
				putIndexEntry(t, x, coinbaseKeyPrefix, txid, 42)
				putIndexEntry(t, x, fillKeyPrefix, txid, lane.Pack(lane.BackfillLane, 5))

				return finishedManifest(t, [][]chainhash.Hash{{hashAt(0x56)}}, nil)
			},
			want: []string{txid.String()},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x := openTestIndex(t)
			m := tc.setup(t, x)

			_, err := WritePositionFiles(context.Background(), filepath.Join(t.TempDir(), "positions"), m, x)
			require.Error(t, err)

			for _, w := range tc.want {
				require.ErrorContains(t, err, w)
			}
		})
	}
}

// A fill in the manifest's segment must be one the manifest lists with that position; a fill with
// the same position as the manifest's is kept once, and one the manifest does not list is refused.
func TestPositionFilesCheckFillsInTheSegment(t *testing.T) {
	listed, unlisted := hashAt(0x61, 1), hashAt(0x62, 1)

	t.Run("matches", func(t *testing.T) {
		x := openTestIndex(t)
		m := finishedManifest(t, [][]chainhash.Hash{{listed}}, nil)
		putIndexEntry(t, x, fillKeyPrefix, listed, lane.Pack(lane.BackfillLane, 1_000_001))

		files, err := WritePositionFiles(context.Background(), filepath.Join(t.TempDir(), "positions"), m, x)
		require.NoError(t, err)
		require.Equal(t, 1, loadAll(t, files).Len())
	})

	t.Run("the manifest does not list it", func(t *testing.T) {
		x := openTestIndex(t)
		m := finishedManifest(t, [][]chainhash.Hash{{listed}}, nil)
		putIndexEntry(t, x, fillKeyPrefix, unlisted, lane.Pack(lane.BackfillLane, 1_000_001))

		_, err := WritePositionFiles(context.Background(), filepath.Join(t.TempDir(), "positions"), m, x)
		require.ErrorContains(t, err, unlisted.String())
		require.ErrorContains(t, err, "does not list it")
	})

	t.Run("outside the segment is an ordinary fill", func(t *testing.T) {
		x := openTestIndex(t)
		m := finishedManifest(t, [][]chainhash.Hash{{listed}}, nil)
		putIndexEntry(t, x, fillKeyPrefix, unlisted, lane.Pack(lane.BackfillLane, 5))

		files, err := WritePositionFiles(context.Background(), filepath.Join(t.TempDir(), "positions"), m, x)
		require.NoError(t, err)

		got, ok := loadAll(t, files).Position(unlisted)
		require.True(t, ok)
		require.Equal(t, lane.Pack(lane.BackfillLane, 5), got)
	})
}

// A position that is not valid is refused when the files are built, naming the txid.
func TestPositionFilesRefuseAnInvalidPosition(t *testing.T) {
	x := openTestIndex(t)
	txid := hashAt(0x71, 1)
	putIndexEntry(t, x, fillKeyPrefix, txid, lane.Pack(3, 0))

	_, err := WritePositionFiles(context.Background(), filepath.Join(t.TempDir(), "positions"), nil, x)
	require.ErrorContains(t, err, "position of "+txid.String())
}

// A short or damaged file is an error in Load, and a build with a cancelled context or into a
// directory that exists is refused.
func TestPositionFilesRefuseADamagedFile(t *testing.T) {
	x := openTestIndex(t)
	m := finishedManifest(t, [][]chainhash.Hash{{hashAt(0x81, 1), hashAt(0x81, 2)}}, nil)

	dir := filepath.Join(t.TempDir(), "positions")
	files, err := WritePositionFiles(context.Background(), dir, m, x)
	require.NoError(t, err)

	_, err = WritePositionFiles(context.Background(), dir, m, x)
	require.Error(t, err, "the directory is new")

	path := files.sortedPath(0x81)
	whole, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Len(t, whole, 2*positionRecordSize)

	require.NoError(t, os.WriteFile(path, whole[:len(whole)-3], 0o600))
	_, err = files.Load(context.Background(), nil)
	require.ErrorContains(t, err, "holds")

	require.NoError(t, os.WriteFile(path, whole[:positionRecordSize], 0o600))
	_, err = files.Load(context.Background(), nil)
	require.ErrorContains(t, err, "records of 40 bytes were written")

	swapped := append(append([]byte(nil), whole[positionRecordSize:]...), whole[:positionRecordSize]...)
	require.NoError(t, os.WriteFile(path, swapped, 0o600))
	_, err = files.Load(context.Background(), nil)
	require.ErrorContains(t, err, "not sorted")

	bad := append([]byte(nil), whole...)
	binary.BigEndian.PutUint64(bad[chainhash.HashSize:], 0)
	require.NoError(t, os.WriteFile(path, bad, 0o600))
	_, err = files.Load(context.Background(), nil)
	require.ErrorContains(t, err, "bad position")

	// A record of another bucket, in order and in the count, is refused.
	other := hashAt(0x82, 1)
	foreign := append(append([]byte(nil), whole[:positionRecordSize]...), other[:]...)
	foreign = append(foreign, whole[positionRecordSize+chainhash.HashSize:]...)
	require.NoError(t, os.WriteFile(path, foreign, 0o600))
	_, err = files.Load(context.Background(), nil)
	require.ErrorContains(t, err, "belongs to another bucket")

	require.NoError(t, os.Remove(path))
	_, err = files.Load(context.Background(), nil)
	require.ErrorContains(t, err, "could not open")

	require.NoError(t, os.WriteFile(path, whole, 0o600))
	_, err = files.Load(context.Background(), func(b byte) bool { return b != 0x81 })
	require.NoError(t, err, "a bucket keep leaves out is not read")

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	_, err = files.Load(cancelled, nil)
	require.ErrorIs(t, err, context.Canceled)

	_, err = WritePositionFiles(cancelled, filepath.Join(t.TempDir(), "again"), m, x)
	require.ErrorIs(t, err, context.Canceled)

	// A manifest that is not finished has no segment, so nothing is built, not even the directory.
	unfinished, err := CreateManifest(filepath.Join(t.TempDir(), "unfinished"), testHeader())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, unfinished.Close()) })

	again := filepath.Join(t.TempDir(), "positions")
	_, err = WritePositionFiles(context.Background(), again, unfinished, x)
	require.ErrorContains(t, err, "is not finished")

	_, err = os.Stat(again)
	require.True(t, os.IsNotExist(err), "the directory was not created")
}

// A directory that cannot be created or written stops the build.
func TestPositionFilesRefuseAnUnwritableDirectory(t *testing.T) {
	x := openTestIndex(t)

	_, err := WritePositionFiles(context.Background(), filepath.Join(t.TempDir(), "missing", "positions"), nil, x)
	require.Error(t, err)

	readOnly := t.TempDir()
	require.NoError(t, os.Chmod(readOnly, 0o500))
	t.Cleanup(func() { _ = os.Chmod(readOnly, 0o700) })

	putIndexEntry(t, x, fillKeyPrefix, hashAt(0x91, 1), lane.Pack(3, 5))

	if os.Geteuid() != 0 {
		_, err = WritePositionFiles(context.Background(), filepath.Join(readOnly, "positions"), nil, x)
		require.Error(t, err)
	}
}
