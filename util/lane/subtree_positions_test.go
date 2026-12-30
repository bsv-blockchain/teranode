package lane

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"io"
	"math"
	"testing"
	"testing/iotest"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/stretchr/testify/require"
)

// Offsets in a positions file: magic, version, root hash, node count, then the positions.
const (
	positionsCountAt = 4 + 1 + chainhash.HashSize
	positionsStartAt = positionsCountAt + 4
)

// plainSubtree holds two transactions and no coinbase placeholder.
func plainSubtree(t *testing.T) *subtreepkg.Subtree {
	t.Helper()

	st, err := subtreepkg.NewTreeByLeafCount(2)
	require.NoError(t, err)
	require.NoError(t, st.AddNode(chainhash.Hash{0x21}, 1, 1))
	require.NoError(t, st.AddNode(chainhash.Hash{0x22}, 1, 1))

	return st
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

// The sample file is for lanesSubtree with the placeholder: four nodes and four parents.
const (
	lanesOwnEnd     = positionsStartAt + 4*PositionSize + 4
	lanesTotalEnd   = lanesOwnEnd + 8
	lanesParentsEnd = lanesTotalEnd + 4*PositionSize
)

// lanesSubtree has four nodes, the first of them the coinbase placeholder if asked for.
func lanesSubtree(tb testing.TB, placeholder bool) *subtreepkg.Subtree {
	tb.Helper()

	st, err := subtreepkg.NewTreeByLeafCount(4)
	require.NoError(tb, err)

	if placeholder {
		require.NoError(tb, st.AddCoinbaseNode())
	} else {
		require.NoError(tb, st.AddNode(chainhash.Hash{0x30}, 1, 1))
	}

	for i := byte(1); i < 4; i++ {
		require.NoError(tb, st.AddNode(chainhash.Hash{0x30 + i}, 1, 1))
	}

	return st
}

func countsOf(counts ...int) func(int) int {
	return func(node int) int { return counts[node] }
}

// sampleLanes is the positions and parent counts of a placeholder subtree.
func sampleLanes() (own, parents []uint64, counts func(int) int) {
	return []uint64{None, Pack(7, 100), Pack(255, 2), Pack(1, 5)},
		[]uint64{Pack(2, 1), Pack(3, 9), Pack(0, 4), Pack(2, 1)},
		countsOf(0, 1, 0, 3)
}

func encodeLanes(tb testing.TB, st *subtreepkg.Subtree, own, parents []uint64, counts func(int) int) []byte {
	tb.Helper()

	b, err := EncodeSubtreeLanes(st, own, parents, counts)
	require.NoError(tb, err)

	return b
}

// resumLanes rewrites both checksums of a four-node file, so a changed file reaches the checks
// after them.
func resumLanes(b []byte) []byte {
	out := bytes.Clone(b)
	table := crc32.MakeTable(crc32.Castagnoli)

	binary.LittleEndian.PutUint32(out[lanesOwnEnd-4:], crc32.Checksum(out[:lanesOwnEnd-4], table))

	sum := crc32.Update(crc32.Checksum(out[5:positionsStartAt], table), table, out[lanesOwnEnd:len(out)-4])
	binary.LittleEndian.PutUint32(out[len(out)-4:], sum)

	return out
}

func withUint64(b []byte, at int, value uint64) []byte {
	out := bytes.Clone(b)
	binary.LittleEndian.PutUint64(out[at:], value)

	return out
}

func flipBit(b []byte, bit int) []byte {
	out := bytes.Clone(b)
	out[bit/8] ^= 1 << (bit % 8)

	return out
}

func requireParents(t *testing.T, got *SubtreeParentPositions, parents []uint64, counts func(int) int, nodes int) {
	t.Helper()

	next := 0

	for node := 0; node < nodes; node++ {
		of := got.Of(node)

		if counts(node) == 0 {
			require.Nil(t, of, "node %d", node)
			continue
		}

		require.Equal(t, parents[next:next+counts(node)], of, "node %d", node)
		require.Equal(t, len(of), cap(of), "node %d is capped at its own parents", node)

		next += counts(node)
	}

	require.Equal(t, len(parents), next)
}

func TestSubtreeLanesRoundTrip(t *testing.T) {
	_, sample, sampleCounts := sampleLanes()

	for _, tt := range []struct {
		name        string
		placeholder bool
		own         []uint64
		parents     []uint64
		counts      func(int) int
	}{
		{"with the coinbase placeholder", true, []uint64{None, Pack(7, 100), Pack(255, 2), Pack(1, 5)}, sample, sampleCounts},
		{"without it", false, []uint64{Pack(9, 9), Pack(7, 100), Pack(255, 2), Pack(1, 5)}, sample, countsOf(3, 0, 1, 0)},
		{"no parents at all", false, []uint64{Pack(9, 9), Pack(7, 100), Pack(255, 2), Pack(1, 5)}, nil, countsOf(0, 0, 0, 0)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			st := lanesSubtree(t, tt.placeholder)
			root := *st.RootHash()

			b := encodeLanes(t, st, tt.own, tt.parents, tt.counts)
			require.Equal(t, len(b), cap(b), "sized exactly")

			table := crc32.MakeTable(crc32.Castagnoli)

			want := append([]byte("LNSP"), 3)
			want = append(want, root[:]...)
			want = binary.LittleEndian.AppendUint32(want, 4)
			want = AppendPositions(want, tt.own)
			want = binary.LittleEndian.AppendUint32(want, crc32.Checksum(want, table))

			section := binary.LittleEndian.AppendUint64(nil, uint64(len(tt.parents)))
			section = AppendPositions(section, tt.parents)
			bound := append(bytes.Clone(want[5:positionsStartAt]), section...)
			want = append(want, section...)
			want = binary.LittleEndian.AppendUint32(want, crc32.Checksum(bound, table))
			require.Equal(t, want, b)

			own, err := SubtreeOwnPositionsFor(b, st)
			require.NoError(t, err)
			require.Equal(t, tt.own, own)

			gotRoot, own, total, err := DecodeSubtreeLanesSummary(b)
			require.NoError(t, err)
			require.Equal(t, root, gotRoot)
			require.Equal(t, tt.own, own)
			require.EqualValues(t, len(tt.parents), total)

			for name, r := range map[string]io.Reader{
				"whole":      bytes.NewReader(b),
				"one byte":   iotest.OneByteReader(bytes.NewReader(b)),
				"data error": iotest.DataErrReader(bytes.NewReader(b)),
			} {
				got, err := ReadSubtreeParentPositions(r, st, tt.counts)
				require.NoError(t, err, name)
				requireParents(t, got, tt.parents, tt.counts, st.Length())
			}
		})
	}
}

// More parents than one read holds, so positions cross the reader's chunks.
func TestReadSubtreeParentPositionsManyParents(t *testing.T) {
	st := lanesSubtree(t, false)
	own := []uint64{Pack(9, 9), Pack(7, 100), Pack(255, 2), Pack(1, 5)}
	counts := countsOf(1, 10_000, 0, 7_001)

	parents := make([]uint64, 17_002)
	for i := range parents {
		parents[i] = Pack(3, uint64(i)+1)
	}

	got, err := ReadSubtreeParentPositions(bytes.NewReader(encodeLanes(t, st, own, parents, counts)), st, counts)
	require.NoError(t, err)
	requireParents(t, got, parents, counts, st.Length())
}

func TestEncodeSubtreeLanesAllocatesOnce(t *testing.T) {
	st := lanesSubtree(t, true)
	own, parents, counts := sampleLanes()

	require.Equal(t, 1.0, testing.AllocsPerRun(10, func() {
		if _, err := EncodeSubtreeLanes(st, own, parents, counts); err != nil {
			panic(err)
		}
	}), "one allocation, the file")
}

func TestEncodeSubtreeLanesRefuses(t *testing.T) {
	st := lanesSubtree(t, true)
	plain := lanesSubtree(t, false)
	own, parents, counts := sampleLanes()

	empty, err := subtreepkg.NewTreeByLeafCount(2)
	require.NoError(t, err)

	for _, tt := range []struct {
		name    string
		subtree *subtreepkg.Subtree
		own     []uint64
		parents []uint64
		counts  func(int) int
		wantErr string
	}{
		{"no subtree", nil, own, parents, counts, "root hash is required"},
		{"a subtree with no root hash", empty, nil, nil, counts, "root hash is required"},
		{"one own position too few", st, own[:3], parents, counts, "hold 3 nodes"},
		{"no own position after node 0", st, []uint64{None, Pack(7, 100), None, Pack(1, 5)}, parents, counts, "node 2"},
		{"no position at a transaction's node 0", plain, own, parents, counts, "node 0"},
		{"a position at the placeholder", st, []uint64{Pack(1, 1), Pack(7, 100), Pack(255, 2), Pack(1, 5)}, parents, counts, "node 0"},
		{"counts below the parents", st, own, parents, countsOf(0, 1, 0, 2), "for 4 parent positions"},
		{"counts above the parents", st, own, parents, countsOf(0, 1, 0, 4), "for 4 parent positions"},
		{"a negative count", st, own, parents, countsOf(0, 5, -1, 0), "node 2 has -1 parents"},
		{"counts that overflow", st, own, parents, countsOf(0, math.MaxInt, math.MaxInt, 0), "too many parents"},
		{"parents at the placeholder", st, own, parents, countsOf(1, 0, 0, 3), "coinbase placeholder"},
		{"a zero parent position", st, own, []uint64{Pack(2, 1), None, Pack(0, 4), Pack(2, 1)}, counts, "parent position 1"},
		{"an invalid parent position", st, own, []uint64{Pack(2, 1), Pack(3, 9), Pack(3, 0), Pack(2, 1)}, counts, "parent position 2"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b, err := EncodeSubtreeLanes(tt.subtree, tt.own, tt.parents, tt.counts)
			require.ErrorContains(t, err, tt.wantErr)
			require.Nil(t, b)
		})
	}
}

// Each reader checks the header and its own section, so damage to one section leaves the other
// readable. An empty wantErr means the reader succeeds.
func TestSubtreeLanesReadersRefuseDamage(t *testing.T) {
	st := lanesSubtree(t, true)
	own, parents, counts := sampleLanes()
	good := encodeLanes(t, st, own, parents, counts)
	end := len(good)
	require.Equal(t, lanesParentsEnd+4, end)

	for _, tt := range []struct {
		name       string
		file       []byte
		ownErr     string
		parentsErr string
	}{
		{"empty", nil, "too short", "truncated in the header"},
		{"wrong magic", append([]byte("LNSB"), good[4:]...), "does not start with", "does not start with"},
		{"version 2", resumLanes(append(append([]byte("LNSP"), 2), good[5:]...)), "unsupported version 2", "unsupported version 2"},
		{"another root", resumLanes(flipBit(good, 5*8)), "are for subtree", "are for subtree"},
		{"a count one too large", resumLanes(withUint32(good, positionsCountAt, 5)), "hold 5 nodes", "hold 5 nodes"},
		{"a count one too small", resumLanes(withUint32(good, positionsCountAt, 3)), "hold 3 nodes", "hold 3 nodes"},
		{"cut in the header", good[:20], "too short", "truncated in the header"},
		{"cut in the own positions", good[:positionsStartAt+10], "bytes, too short", "truncated in the own positions"},
		{"cut in the own checksum", good[:lanesOwnEnd-1], "bytes, too short", "truncated in the own positions"},
		{"cut before the total", good[:lanesOwnEnd], "", "truncated in the parent total"},
		{"cut in the total", good[:lanesTotalEnd-3], "", "truncated in the parent total"},
		{"cut in the parent positions", good[:lanesTotalEnd+10], "", "truncated in the parent positions"},
		{"cut in the parents checksum", good[:end-1], "", "truncated in the parent checksum"},
		{"one trailing byte", append(bytes.Clone(good), 0), "", "bytes follow"},
		{"a bit of an own position", flipBit(good, positionsStartAt*8+75), "fails its checksum", ""},
		{"a bit of the own checksum", flipBit(good, (lanesOwnEnd-4)*8), "fails its checksum", ""},
		{"a bit of the total", flipBit(good, lanesOwnEnd*8), "", "holds 5 parent positions"},
		{"a bit of a parent position", flipBit(good, lanesTotalEnd*8+3), "", "parent section fails its checksum"},
		{"a bit of the parents checksum", flipBit(good, (end-1)*8), "", "parent section fails its checksum"},
		{"a total one too large", resumLanes(withUint64(good, lanesOwnEnd, 5)), "", "holds 5 parent positions"},
		{"a total one too small", resumLanes(withUint64(good, lanesOwnEnd, 3)), "", "holds 3 parent positions"},
		{"a zero parent position", resumLanes(withUint64(good, lanesTotalEnd+8, None)), "", "parent position 1"},
		{"an invalid parent position", resumLanes(withUint64(good, lanesTotalEnd+16, Pack(3, 0))), "", "parent position 2"},
		{"no own position after node 0", resumLanes(withPosition(good, 1, None)), "node 1", ""},
		{"a position at the placeholder", resumLanes(withPosition(good, 0, Pack(1, 1))), "node 0", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			gotOwn, err := SubtreeOwnPositionsFor(tt.file, st)
			if tt.ownErr == "" {
				require.NoError(t, err)
				require.Equal(t, own, gotOwn)
			} else {
				require.ErrorContains(t, err, tt.ownErr)
				require.Nil(t, gotOwn)
			}

			got, err := ReadSubtreeParentPositions(bytes.NewReader(tt.file), st, counts)
			if tt.parentsErr == "" {
				require.NoError(t, err)
				requireParents(t, got, parents, counts, st.Length())
			} else {
				require.ErrorContains(t, err, tt.parentsErr)
				require.NotErrorIs(t, err, errors.ErrStorageError, "damaged, not unreadable")
				require.Nil(t, got)
			}
		})
	}
}

func TestSubtreeLanesReadersRefuseEveryFlippedBitAndCut(t *testing.T) {
	st := lanesSubtree(t, true)
	own, parents, counts := sampleLanes()
	good := encodeLanes(t, st, own, parents, counts)

	for bit := 0; bit < len(good)*8; bit++ {
		flipped := flipBit(good, bit)

		_, ownErr := SubtreeOwnPositionsFor(flipped, st)
		_, parentsErr := ReadSubtreeParentPositions(bytes.NewReader(flipped), st, counts)

		at := bit / 8
		_, _, _, summaryErr := DecodeSubtreeLanesSummary(flipped)
		require.Error(t, summaryErr, "bit %d, summary", bit)
		require.Equal(t, at < lanesOwnEnd, ownErr != nil, "bit %d, own", bit)
		require.Equal(t, at < positionsStartAt || at >= lanesOwnEnd, parentsErr != nil, "bit %d, parents", bit)
	}

	for n := 0; n < len(good); n++ {
		_, ownErr := SubtreeOwnPositionsFor(good[:n], st)
		require.Equal(t, n < lanesOwnEnd, ownErr != nil, "%d bytes, own", n)

		_, parentsErr := ReadSubtreeParentPositions(bytes.NewReader(good[:n]), st, counts)
		require.ErrorContains(t, parentsErr, "truncated", "%d bytes", n)

		_, _, _, summaryErr := DecodeSubtreeLanesSummary(good[:n])
		require.Error(t, summaryErr, "%d bytes, summary", n)
	}

	// The summary also refuses a position a matching checksum would let through.
	for name, tt := range map[string]struct {
		file    []byte
		wantErr string
	}{
		"another version":                  {resumLanes(append(append([]byte("LNSP"), 2), good[5:]...)), "unsupported version 2"},
		"one trailing byte":                {append(bytes.Clone(good), 0), "claims 4 nodes and 4 parents"},
		"a total one too large":            {resumLanes(withUint64(good, lanesOwnEnd, 5)), "claims 4 nodes and 5 parents"},
		"no own position after node 0":     {resumLanes(withPosition(good, 1, None)), "node 1"},
		"a zero parent position":           {resumLanes(withUint64(good, lanesTotalEnd+8, None)), "parent position 1"},
		"a count of nodes past the length": {resumLanes(withUint32(good, positionsCountAt, 0x7fffffff)), "claims 2147483647 nodes"},
	} {
		_, _, _, err := DecodeSubtreeLanesSummary(tt.file)
		require.ErrorContains(t, err, tt.wantErr, name)
	}
}

// A caller must be able to tell a reader that failed from a file that is damaged.
func TestReadSubtreeParentPositionsKeepsTheReadersError(t *testing.T) {
	st := lanesSubtree(t, true)
	own, parents, counts := sampleLanes()
	good := encodeLanes(t, st, own, parents, counts)

	// A teranode error that names EOF is still the reader's failure, not a short file.
	for _, cause := range []error{io.ErrClosedPipe, errors.NewStorageError("connection lost, unexpected EOF")} {
		for n := 0; n <= len(good); n++ {
			r := io.MultiReader(bytes.NewReader(good[:n]), iotest.ErrReader(cause))

			got, err := ReadSubtreeParentPositions(r, st, counts)
			require.ErrorIs(t, err, cause, "after %d bytes", n)
			require.ErrorIs(t, err, errors.ErrStorageError, "after %d bytes", n)
			require.ErrorContains(t, err, "could not read", "after %d bytes", n)
			require.Nil(t, got)
		}
	}
}

func TestReadSubtreeParentPositionsRefusesBadArguments(t *testing.T) {
	st := lanesSubtree(t, true)
	own, parents, counts := sampleLanes()
	good := encodeLanes(t, st, own, parents, counts)

	for _, tt := range []struct {
		name    string
		subtree *subtreepkg.Subtree
		counts  func(int) int
		wantErr string
	}{
		{"no subtree", nil, counts, "subtree is required"},
		{"another subtree", plainSubtree(t), counts, "are for subtree"},
		{"a negative count", st, countsOf(0, 5, -1, 0), "node 2 has -1 parents"},
		{"counts that overflow", st, countsOf(0, math.MaxInt, math.MaxInt, 0), "too many parents"},
		{"counts for other parents", st, countsOf(0, 1, 0, 2), "holds 4 parent positions"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ReadSubtreeParentPositions(bytes.NewReader(good), tt.subtree, tt.counts)
			require.ErrorContains(t, err, tt.wantErr)
			require.Nil(t, got)
		})
	}

	_, err := SubtreeOwnPositionsFor(good, nil)
	require.ErrorContains(t, err, "subtree is required")
}

// A file claiming 2^40 parents, or 2^31 nodes, is refused before anything is sized from the claim.
func TestReadSubtreeParentPositionsBoundsItsAllocation(t *testing.T) {
	st := lanesSubtree(t, true)
	own, parents, counts := sampleLanes()
	b := withUint64(encodeLanes(t, st, own, parents, counts), lanesOwnEnd, 1<<40)

	var err error

	n := allocatedBy(func() { _, err = ReadSubtreeParentPositions(bytes.NewReader(b), st, counts) })
	require.ErrorContains(t, err, "holds 1099511627776 parent positions")
	require.Less(t, n, uint64(1<<20), "allocated %d bytes for a %d-byte file", n, len(b))

	b = withUint32(b, positionsCountAt, 0x7fffffff)
	n = allocatedBy(func() { _, _, _, err = DecodeSubtreeLanesSummary(b) })
	require.ErrorContains(t, err, "claims 2147483647 nodes")
	require.Less(t, n, uint64(1<<20), "allocated %d bytes for a %d-byte file", n, len(b))
}

// The own positions are skipped, not held.
func TestReadSubtreeParentPositionsDoesNotHoldOwnPositions(t *testing.T) {
	const nodes = 1 << 16

	st, err := subtreepkg.NewTreeByLeafCount(nodes)
	require.NoError(t, err)

	own := make([]uint64, nodes)

	for i := range own {
		require.NoError(t, st.AddNode(chainhash.Hash{byte(i), byte(i >> 8), 1}, 1, 1))
		own[i] = Pack(3, uint64(i)+1)
	}

	none := func(int) int { return 0 }
	b := encodeLanes(t, st, own, nil, none)

	n := allocatedBy(func() { _, err = ReadSubtreeParentPositions(bytes.NewReader(b), st, none) })
	require.NoError(t, err)

	// The offsets take 8 bytes a node and the read buffer less than the rest of the allowance.
	require.Less(t, n, uint64(nodes*PositionSize+1<<18))
}

func FuzzReadSubtreeParentPositions(f *testing.F) {
	st := lanesSubtree(f, true)
	own, parents, counts := sampleLanes()
	f.Add(encodeLanes(f, st, own, parents, counts))

	f.Fuzz(func(t *testing.T, data []byte) {
		inputs := [][]byte{data}

		// Also with matching checksums, or most mutations stop there.
		if len(data) >= lanesTotalEnd+4 {
			inputs = append(inputs, resumLanes(data))
		}

		for _, in := range inputs {
			// The summary takes any bytes without panicking.
			_, _, _, _ = DecodeSubtreeLanesSummary(in)

			got, err := ReadSubtreeParentPositions(bytes.NewReader(in), st, counts)
			if err != nil {
				continue
			}

			flat := make([]uint64, 0, len(parents))
			for node := 0; node < st.Length(); node++ {
				require.Len(t, got.Of(node), counts(node))
				flat = append(flat, got.Of(node)...)
			}

			// The parents reader does not look at the own positions, so only a file whose own
			// section also reads can be encoded again.
			gotOwn, err := SubtreeOwnPositionsFor(in, st)
			if err != nil {
				continue
			}

			again, err := EncodeSubtreeLanes(st, gotOwn, flat, counts)
			require.NoError(t, err)
			require.Equal(t, in, again)
		}
	})
}
