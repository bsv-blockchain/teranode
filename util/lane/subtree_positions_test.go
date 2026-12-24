package lane

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/stretchr/testify/require"
)

// Offsets in a positions file: magic, version, root hash, node count, then the positions.
const (
	positionsCountAt = 4 + 1 + chainhash.HashSize
	positionsStartAt = positionsCountAt + 4
)

// placeholderSubtree is a block's first subtree: the coinbase placeholder, then two transactions.
func placeholderSubtree(t *testing.T) *subtreepkg.Subtree {
	t.Helper()

	st, err := subtreepkg.NewTreeByLeafCount(4)
	require.NoError(t, err)
	require.NoError(t, st.AddCoinbaseNode())
	require.NoError(t, st.AddNode(chainhash.Hash{0x11}, 1, 1))
	require.NoError(t, st.AddNode(chainhash.Hash{0x12}, 1, 1))

	return st
}

// plainSubtree holds two transactions and no coinbase placeholder.
func plainSubtree(t *testing.T) *subtreepkg.Subtree {
	t.Helper()

	st, err := subtreepkg.NewTreeByLeafCount(2)
	require.NoError(t, err)
	require.NoError(t, st.AddNode(chainhash.Hash{0x21}, 1, 1))
	require.NoError(t, st.AddNode(chainhash.Hash{0x22}, 1, 1))

	return st
}

func samplePositions() []uint64 {
	return []uint64{None, Pack(7, 100), Pack(255, 2)}
}

func encodePositions(t *testing.T, root chainhash.Hash, positions []uint64) []byte {
	t.Helper()

	b, err := EncodeSubtreePositions(root, positions)
	require.NoError(t, err)

	return b
}

// resum rewrites the trailing checksum, so a changed file reaches the checks after it.
func resum(b []byte) []byte {
	out := bytes.Clone(b)
	body := out[:len(out)-4]
	binary.LittleEndian.PutUint32(out[len(body):], crc32.Checksum(body, crc32.MakeTable(crc32.Castagnoli)))

	return out
}

func withUint32(b []byte, at int, value uint32) []byte {
	out := bytes.Clone(b)
	binary.LittleEndian.PutUint32(out[at:], value)

	return out
}

func withPosition(b []byte, node int, position uint64) []byte {
	out := bytes.Clone(b)
	binary.LittleEndian.PutUint64(out[positionsStartAt+node*PositionSize:], position)

	return out
}

func TestSubtreePositionsRoundTrip(t *testing.T) {
	st := placeholderSubtree(t)
	root := *st.RootHash()
	positions := samplePositions()

	b := encodePositions(t, root, positions)
	require.Equal(t, len(b), cap(b), "sized exactly")

	want := append([]byte("LNSP"), 2)
	want = append(want, root[:]...)
	want = binary.LittleEndian.AppendUint32(want, 3)
	want = AppendPositions(want, positions)
	want = binary.LittleEndian.AppendUint32(want, crc32.Checksum(want, crc32.MakeTable(crc32.Castagnoli)))
	require.Equal(t, want, b)

	gotRoot, got, err := DecodeSubtreePositions(b)
	require.NoError(t, err)
	require.Equal(t, root, gotRoot)
	require.Equal(t, positions, got)

	got, err = SubtreePositionsFor(b, st)
	require.NoError(t, err)
	require.Equal(t, positions, got)

	encoded, err := EncodeSubtreePositionsFor(st, positions)
	require.NoError(t, err)
	require.Equal(t, b, encoded)

	// A subtree with no placeholder has a position at node 0.
	plain := plainSubtree(t)
	plainPositions := []uint64{Pack(0, 1), Pack(254, 9)}

	got, err = SubtreePositionsFor(encodePositions(t, *plain.RootHash(), plainPositions), plain)
	require.NoError(t, err)
	require.Equal(t, plainPositions, got)

	require.Equal(t, 1.0, testing.AllocsPerRun(10, func() {
		if _, err := EncodeSubtreePositions(root, positions); err != nil {
			panic(err)
		}
	}), "one allocation, the file")
}

func TestEncodeSubtreePositionsRefusesInvalid(t *testing.T) {
	for _, tt := range []struct {
		name      string
		positions []uint64
		wantErr   string
	}{
		{"no position after node 0", []uint64{None, Pack(7, 100), None}, "node 2"},
		{"a lane with position 0", []uint64{None, Pack(3, 0)}, "node 1"},
		{"a lane with position 0 at node 0", []uint64{Pack(3, 0), Pack(3, 1)}, "node 0"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b, err := EncodeSubtreePositions(chainhash.Hash{1}, tt.positions)
			require.ErrorContains(t, err, tt.wantErr)
			require.Nil(t, b)
		})
	}
}

func TestDecodeSubtreePositionsRefuses(t *testing.T) {
	good := encodePositions(t, chainhash.Hash{1}, samplePositions())
	end := len(good)

	for _, tt := range []struct {
		name    string
		file    []byte
		wantErr string
	}{
		{"empty", nil, "too short"},
		{"wrong magic", append([]byte("LNSB"), good[4:]...), "does not start with"},
		{"version 1", resum(append(append([]byte("LNSP"), 1), good[5:]...)), "unsupported version 1"},
		{"cut in the magic", good[:2], "too short"},
		{"cut before the version", good[:4], "too short"},
		{"cut in the root hash", good[:20], "too short"},
		{"cut in the node count", good[:positionsCountAt+2], "too short"},
		{"cut in the positions", good[:positionsStartAt+10], "claims 3 nodes"},
		{"cut before the checksum", good[:end-4], "claims 3 nodes"},
		{"cut in the checksum", good[:end-1], "claims 3 nodes"},
		{"one trailing byte", append(bytes.Clone(good), 0), "claims 3 nodes"},
		{"a count one too large", resum(withUint32(good, positionsCountAt, 4)), "claims 4 nodes"},
		{"a count one too small", resum(withUint32(good, positionsCountAt, 2)), "claims 2 nodes"},
		{"a count near 2^32", resum(withUint32(good, positionsCountAt, 0xFFFFFFFF)), "claims 4294967295 nodes"},
		{"a changed position with the old checksum", withPosition(good, 1, Pack(7, 101)), "checksum"},
		{"no position after node 0", resum(withPosition(good, 1, None)), "node 1"},
		{"an invalid position", resum(withPosition(good, 2, Pack(3, 0))), "node 2"},
		{"an invalid position at node 0", resum(withPosition(good, 0, Pack(3, 0))), "node 0"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, positions, err := DecodeSubtreePositions(tt.file)
			require.ErrorContains(t, err, tt.wantErr)
			require.Nil(t, positions)
		})
	}
}

// Without the checksum a flipped bit in a position reads as another valid position.
func TestDecodeSubtreePositionsRefusesEveryFlippedBit(t *testing.T) {
	good := encodePositions(t, chainhash.Hash{1}, samplePositions())

	for bit := 0; bit < len(good)*8; bit++ {
		flipped := bytes.Clone(good)
		flipped[bit/8] ^= 1 << (bit % 8)

		_, _, err := DecodeSubtreePositions(flipped)
		require.Error(t, err, "bit %d", bit)
	}
}

func TestSubtreePositionsForRefusesAnotherSubtree(t *testing.T) {
	first := placeholderSubtree(t)
	plain := plainSubtree(t)

	shorter, err := subtreepkg.NewTreeByLeafCount(2)
	require.NoError(t, err)
	require.NoError(t, shorter.AddCoinbaseNode())
	require.NoError(t, shorter.AddNode(chainhash.Hash{0x11}, 1, 1))

	empty, err := subtreepkg.NewTreeByLeafCount(2)
	require.NoError(t, err)

	file := encodePositions(t, *first.RootHash(), samplePositions())

	for _, tt := range []struct {
		name    string
		file    []byte
		subtree *subtreepkg.Subtree
		wantErr string
	}{
		{"another subtree's file", file, plain, "are for subtree"},
		{"a shorter subtree", file, shorter, "are for subtree"},
		{"an empty subtree", file, empty, "are for subtree"},
		{"one position too few", encodePositions(t, *first.RootHash(), samplePositions()[:2]), first, "hold 2 nodes"},
		{"no position at a transaction's node 0", encodePositions(t, *plain.RootHash(), []uint64{None, Pack(1, 2)}), plain, "node 0"},
		{"a position at the placeholder", encodePositions(t, *first.RootHash(), []uint64{Pack(254, 9), Pack(7, 100), Pack(255, 2)}), first, "node 0"},
		{"a file that does not decode", file[:len(file)-1], first, "claims 3 nodes"},
		{"no subtree", file, nil, "subtree is required"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			positions, err := SubtreePositionsFor(tt.file, tt.subtree)
			require.ErrorContains(t, err, tt.wantErr)
			require.Nil(t, positions)
		})
	}

	// The writer for a subtree refuses what the reader for it would.
	for _, tt := range []struct {
		name      string
		subtree   *subtreepkg.Subtree
		positions []uint64
		wantErr   string
	}{
		{"no subtree", nil, samplePositions(), "root hash is required"},
		{"one position too few", first, samplePositions()[:2], "hold 2 nodes"},
		{"no position at a transaction's node 0", plain, []uint64{None, Pack(1, 2)}, "node 0"},
		{"a position at the placeholder", first, []uint64{Pack(254, 9), Pack(7, 100), Pack(255, 2)}, "node 0"},
	} {
		t.Run("encode "+tt.name, func(t *testing.T) {
			b, err := EncodeSubtreePositionsFor(tt.subtree, tt.positions)
			require.ErrorContains(t, err, tt.wantErr)
			require.Nil(t, b)
		})
	}
}

// Decoding costs one allocation, the positions, however many nodes.
func TestDecodeSubtreePositionsAllocatesPerSubtreeNotPerNode(t *testing.T) {
	positions := make([]uint64, 10_000)
	for i := range positions {
		positions[i] = Pack(3, uint64(i)+1)
	}

	b := encodePositions(t, chainhash.Hash{1}, positions)

	allocs := testing.AllocsPerRun(10, func() {
		if _, _, err := DecodeSubtreePositions(b); err != nil {
			panic(err)
		}
	})
	require.LessOrEqual(t, allocs, 1.0, "the positions array")
}

// A positions file claiming 2^31 nodes in a few bytes is refused before anything is sized from
// the claim.
func TestDecodeSubtreePositionsBoundsItsAllocationByTheBuffer(t *testing.T) {
	b := append([]byte(subtreePositionsMagic), SubtreePositionsVersion)
	b = append(b, make([]byte, 32)...)
	b = append(b, 0xff, 0xff, 0xff, 0x7f)
	b = append(b, make([]byte, 64)...)

	var err error

	n := allocatedBy(func() { _, _, err = DecodeSubtreePositions(b) })
	require.ErrorContains(t, err, "claims 2147483647 nodes")
	require.Less(t, n, uint64(1<<20), "allocated %d bytes for a %d-byte file", n, len(b))
}

// BenchmarkDecodeSubtreePositions decodes a million-node subtree.
func BenchmarkDecodeSubtreePositions(b *testing.B) {
	positions := make([]uint64, 1<<20)
	for i := range positions {
		positions[i] = Pack(3, uint64(i)+1)
	}

	data, err := EncodeSubtreePositions(chainhash.Hash{1}, positions)
	if err != nil {
		b.Fatal(err)
	}

	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		if _, _, err := DecodeSubtreePositions(data); err != nil {
			b.Fatal(err)
		}
	}
}

func FuzzDecodeSubtreePositions(f *testing.F) {
	b, err := EncodeSubtreePositions(chainhash.Hash{1}, []uint64{None, Pack(1, 1)})
	if err != nil {
		f.Fatal(err)
	}

	f.Add(b)

	f.Fuzz(func(t *testing.T, data []byte) {
		inputs := [][]byte{data}

		// Also with a matching checksum, or most mutations stop there.
		if len(data) >= 4 {
			inputs = append(inputs, resum(data))
		}

		for _, in := range inputs {
			root, positions, err := DecodeSubtreePositions(in)
			if err != nil {
				continue
			}

			again, err := EncodeSubtreePositions(root, positions)
			require.NoError(t, err)
			require.Equal(t, in, again)
		}
	})
}
