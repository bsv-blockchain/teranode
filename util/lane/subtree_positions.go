package lane

import (
	"encoding/binary"
	"hash/crc32"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
)

// The subtree lane positions file holds the lane position of each node of one subtree, in node
// order, all little endian:
//
//	[4]    magic "LNSP"
//	[1]    format version, 2
//	[32]   subtree root hash
//	[4]    node count n, uint32
//	[8*n]  each node's own position, uint64
//	[4]    CRC-32C (Castagnoli) of every byte before it
//
// The checksum is there because the positions have no other check: one flipped bit can give a
// different valid position, which would later mark the wrong transaction as mined.
//
// Position 0 is allowed at node 0 only, for the coinbase placeholder, which has no position.

const (
	// SubtreePositionsVersion is the version of the subtree lane positions file that is written
	// and read. A file of any other version is refused.
	SubtreePositionsVersion = byte(2)

	subtreePositionsMagic = "LNSP"

	subtreePositionsHead    = len(subtreePositionsMagic) + 1 + chainhash.HashSize + 4
	subtreePositionsSumSize = 4
)

var subtreePositionsCRC = crc32.MakeTable(crc32.Castagnoli)

// checkSubtreePosition is CheckPosition for node i, except that node 0 may have no position.
func checkSubtreePosition(i int, position uint64) error {
	if i == 0 && position == None {
		return nil
	}

	if err := CheckPosition(position); err != nil {
		return errors.NewProcessingError("subtree node %d lane position", i, err)
	}

	return nil
}

// EncodeSubtreePositions serializes a subtree's positions, in node order, in one exactly sized
// allocation. It checks every position first, by the rule DecodeSubtreePositions applies.
func EncodeSubtreePositions(root chainhash.Hash, positions []uint64) ([]byte, error) {
	for i, position := range positions {
		if err := checkSubtreePosition(i, position); err != nil {
			return nil, err
		}
	}

	buf := make([]byte, 0, subtreePositionsHead+len(positions)*PositionSize+subtreePositionsSumSize)
	buf = append(buf, subtreePositionsMagic...)
	buf = append(buf, SubtreePositionsVersion)
	buf = append(buf, root[:]...)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(positions))) //nolint:gosec // a subtree holds far fewer than 2^32 nodes
	buf = AppendPositions(buf, positions)

	return binary.LittleEndian.AppendUint32(buf, crc32.Checksum(buf, subtreePositionsCRC)), nil
}

// EncodeSubtreePositionsFor is EncodeSubtreePositions for st, applying SubtreePositionsFor's rules
// to what it writes: one position per node, and none at node 0 if and only if node 0 is the
// coinbase placeholder.
func EncodeSubtreePositionsFor(st *subtreepkg.Subtree, positions []uint64) ([]byte, error) {
	if st == nil || st.RootHash() == nil {
		return nil, errors.NewProcessingError("subtree lane positions: a subtree with a root hash is required")
	}

	if len(positions) != st.Length() {
		return nil, errors.NewProcessingError("subtree lane positions hold %d nodes, the subtree %d", len(positions), st.Length())
	}

	if len(positions) > 0 && (st.Nodes[0].Hash == subtreepkg.CoinbasePlaceholderHashValue) != (positions[0] == None) {
		return nil, errors.NewProcessingError("subtree node 0: only the coinbase placeholder has no lane position, and it has none")
	}

	return EncodeSubtreePositions(*st.RootHash(), positions)
}

// DecodeSubtreePositions parses a subtree lane positions file and returns its root hash and its
// positions in node order. It allocates the positions only once the file's length is exactly what
// its node count needs and its checksum matches. It does not compare the result with a subtree;
// SubtreePositionsFor does.
func DecodeSubtreePositions(b []byte) (chainhash.Hash, []uint64, error) {
	var root chainhash.Hash

	if len(b) < subtreePositionsHead+subtreePositionsSumSize {
		return root, nil, errors.NewProcessingError("subtree lane positions file is %d bytes, too short", len(b))
	}

	if string(b[:len(subtreePositionsMagic)]) != subtreePositionsMagic {
		return root, nil, errors.NewProcessingError("subtree lane positions file does not start with %q", subtreePositionsMagic)
	}

	if version := b[len(subtreePositionsMagic)]; version != SubtreePositionsVersion {
		return root, nil, errors.NewProcessingError("subtree lane positions file has unsupported version %d", version)
	}

	// In 64 bits, so no node count can wrap the size it needs.
	n := uint64(binary.LittleEndian.Uint32(b[subtreePositionsHead-4:]))
	if uint64(len(b)) != uint64(subtreePositionsHead+subtreePositionsSumSize)+n*PositionSize {
		return root, nil, errors.NewProcessingError("subtree lane positions file claims %d nodes in %d bytes", n, len(b))
	}

	body := b[:len(b)-subtreePositionsSumSize]
	if crc32.Checksum(body, subtreePositionsCRC) != binary.LittleEndian.Uint32(b[len(body):]) {
		return root, nil, errors.NewProcessingError("subtree lane positions file fails its checksum")
	}

	positions := make([]uint64, n)
	for i := range positions {
		positions[i] = binary.LittleEndian.Uint64(body[subtreePositionsHead+i*PositionSize:])
		if err := checkSubtreePosition(i, positions[i]); err != nil {
			return root, nil, err
		}
	}

	copy(root[:], body[len(subtreePositionsMagic)+1:])

	return root, positions, nil
}

// SubtreePositionsFor decodes a subtree lane positions file and checks that it is for st: the same
// root hash and node count, and no position at node 0 if and only if node 0 is the coinbase
// placeholder.
func SubtreePositionsFor(b []byte, st *subtreepkg.Subtree) ([]uint64, error) {
	if st == nil {
		return nil, errors.NewProcessingError("subtree lane positions: the subtree is required")
	}

	root, positions, err := DecodeSubtreePositions(b)
	if err != nil {
		return nil, err
	}

	if stRoot := st.RootHash(); stRoot == nil || *stRoot != root {
		return nil, errors.NewProcessingError("subtree lane positions are for subtree %s, not this one", root.String())
	}

	if len(positions) != st.Length() {
		return nil, errors.NewProcessingError("subtree lane positions hold %d nodes, the subtree %d", len(positions), st.Length())
	}

	if len(positions) > 0 && (st.Nodes[0].Hash == subtreepkg.CoinbasePlaceholderHashValue) != (positions[0] == None) {
		return nil, errors.NewProcessingError("subtree node 0: only the coinbase placeholder has no lane position, and it has none")
	}

	return positions, nil
}
