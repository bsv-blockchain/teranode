package lane

import (
	"bufio"
	"encoding/binary"
	"hash/crc32"
	"io"
	"math"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
)

// Version 3 of the subtree lane positions file adds the lane positions of each node's parents, all
// little endian:
//
//	own section, the version 2 layout with version byte 3:
//	[4]    magic "LNSP"
//	[1]    format version, 3
//	[32]   subtree root hash
//	[4]    node count n, uint32
//	[8*n]  each node's own position, uint64
//	[4]    CRC-32C of every byte before it
//
//	parents section:
//	[8]    total parent count p, uint64
//	[8*p]  parent positions, uint64, node by node in node order and within a node in the order of
//	       its TxInpoints.ParentTxHashes
//	[4]    CRC-32C of the root hash, the node count, the total and the parent positions
//
// The second checksum covers the root hash and node count, so the parents section is bound to its
// subtree and can be checked without checksumming the own positions.
//
// The file does not say which node a parent belongs to. The parent counts come from the caller.

const (
	// SubtreeLanesVersion is the version of the subtree lane positions file with a parents section.
	SubtreeLanesVersion = byte(3)

	subtreeLanesRootAt    = len(subtreePositionsMagic) + 1
	subtreeLanesTotalSize = 8

	// subtreeLanesChunk is how many parent positions are read at a time.
	subtreeLanesChunk = 4096
)

// addParentCount adds node's parent count to total.
func addParentCount(total, node, count int) (int, error) {
	if count < 0 {
		return 0, errors.NewProcessingError("subtree node %d has %d parents", node, count)
	}

	if count > math.MaxInt-total {
		return 0, errors.NewProcessingError("subtree node %d: too many parents", node)
	}

	return total + count, nil
}

// EncodeSubtreeLanes serializes st's own positions and parent positions in one exactly sized
// allocation. parents holds them node by node, and parentCounts says how many each node has. The
// own positions follow the rules of EncodeSubtreePositionsFor, every parent position must be
// valid, and the coinbase placeholder has no parents.
func EncodeSubtreeLanes(st *subtreepkg.Subtree, own []uint64, parents []uint64, parentCounts func(node int) int) ([]byte, error) {
	if st == nil || st.RootHash() == nil {
		return nil, errors.NewProcessingError("subtree lane positions: a subtree with a root hash is required")
	}

	if len(own) != st.Length() {
		return nil, errors.NewProcessingError("subtree lane positions hold %d nodes, the subtree %d", len(own), st.Length())
	}

	placeholder := len(own) > 0 && st.Nodes[0].Hash == subtreepkg.CoinbasePlaceholderHashValue
	if len(own) > 0 && placeholder != (own[0] == None) {
		return nil, errors.NewProcessingError("subtree node 0: only the coinbase placeholder has no lane position, and it has none")
	}

	total := 0

	for i, position := range own {
		if err := checkSubtreePosition(i, position); err != nil {
			return nil, err
		}

		count := parentCounts(i)
		if i == 0 && placeholder && count > 0 {
			return nil, errors.NewProcessingError("subtree node 0: the coinbase placeholder has no parents, not %d", count)
		}

		var err error
		if total, err = addParentCount(total, i, count); err != nil {
			return nil, err
		}
	}

	if total != len(parents) {
		return nil, errors.NewProcessingError("subtree parent counts add to %d for %d parent positions", total, len(parents))
	}

	for i, position := range parents {
		if err := CheckPosition(position); err != nil {
			return nil, errors.NewProcessingError("subtree parent position %d", i, err)
		}
	}

	root := st.RootHash()
	ownSize := subtreePositionsHead + len(own)*PositionSize + subtreePositionsSumSize
	parentsSize := subtreeLanesTotalSize + len(parents)*PositionSize + subtreePositionsSumSize

	buf := make([]byte, 0, ownSize+parentsSize)
	buf = append(buf, subtreePositionsMagic...)
	buf = append(buf, SubtreeLanesVersion)
	buf = append(buf, root[:]...)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(own))) //nolint:gosec // a subtree holds far fewer than 2^32 nodes
	buf = AppendPositions(buf, own)
	buf = binary.LittleEndian.AppendUint32(buf, crc32.Checksum(buf, subtreePositionsCRC))

	section := len(buf)
	buf = binary.LittleEndian.AppendUint64(buf, uint64(len(parents)))
	buf = AppendPositions(buf, parents)

	sum := crc32.Checksum(buf[subtreeLanesRootAt:subtreePositionsHead], subtreePositionsCRC)
	sum = crc32.Update(sum, subtreePositionsCRC, buf[section:])

	return binary.LittleEndian.AppendUint32(buf, sum), nil
}

// checkSubtreeLanesHead checks a version 3 header, subtreePositionsHead bytes, against st.
func checkSubtreeLanesHead(head []byte, st *subtreepkg.Subtree) error {
	if string(head[:len(subtreePositionsMagic)]) != subtreePositionsMagic {
		return errors.NewProcessingError("subtree lane positions file does not start with %q", subtreePositionsMagic)
	}

	if version := head[len(subtreePositionsMagic)]; version != SubtreeLanesVersion {
		return errors.NewProcessingError("subtree lane positions file has unsupported version %d", version)
	}

	root := chainhash.Hash(head[subtreeLanesRootAt : subtreeLanesRootAt+chainhash.HashSize])
	if stRoot := st.RootHash(); stRoot == nil || *stRoot != root {
		return errors.NewProcessingError("subtree lane positions are for subtree %s, not this one", root.String())
	}

	if n := binary.LittleEndian.Uint32(head[subtreePositionsHead-4:]); uint64(n) != uint64(st.Length()) {
		return errors.NewProcessingError("subtree lane positions hold %d nodes, the subtree %d", n, st.Length())
	}

	return nil
}

// SubtreeOwnPositionsFor returns the own positions of a whole version 3 file, with the checks
// SubtreePositionsFor makes. It does not look at the parents section.
func SubtreeOwnPositionsFor(b []byte, st *subtreepkg.Subtree) ([]uint64, error) {
	if st == nil {
		return nil, errors.NewProcessingError("subtree lane positions: the subtree is required")
	}

	if len(b) < subtreePositionsHead {
		return nil, errors.NewProcessingError("subtree lane positions file is %d bytes, too short", len(b))
	}

	if err := checkSubtreeLanesHead(b, st); err != nil {
		return nil, err
	}

	end := subtreePositionsHead + st.Length()*PositionSize
	if len(b) < end+subtreePositionsSumSize {
		return nil, errors.NewProcessingError("subtree lane positions file is %d bytes, too short", len(b))
	}

	if crc32.Checksum(b[:end], subtreePositionsCRC) != binary.LittleEndian.Uint32(b[end:]) {
		return nil, errors.NewProcessingError("subtree lane positions file fails its checksum")
	}

	positions := make([]uint64, st.Length())
	for i := range positions {
		positions[i] = binary.LittleEndian.Uint64(b[subtreePositionsHead+i*PositionSize:])
		if err := checkSubtreePosition(i, positions[i]); err != nil {
			return nil, err
		}
	}

	if len(positions) > 0 && (st.Nodes[0].Hash == subtreepkg.CoinbasePlaceholderHashValue) != (positions[0] == None) {
		return nil, errors.NewProcessingError("subtree node 0: only the coinbase placeholder has no lane position, and it has none")
	}

	return positions, nil
}

// SubtreeParentPositions holds the lane positions of the parents of each node of a subtree.
type SubtreeParentPositions struct {
	positions []uint64
	offsets   []int // node i's parents are positions[offsets[i]:offsets[i+1]]
}

// Of returns the parent positions of a node, nil if it has no parents.
func (p *SubtreeParentPositions) Of(node int) []uint64 {
	from, to := p.offsets[node], p.offsets[node+1]
	if from == to {
		return nil
	}

	return p.positions[from:to:to]
}

// subtreeLanesReadError is the error for a failed read. A file that ends too soon is damaged. Any
// other error is the reader's own and is kept as the cause.
func subtreeLanesReadError(part string, err error) error {
	// Compared directly: errors.Is would also match an error whose message only mentions EOF.
	if err == io.EOF || err == io.ErrUnexpectedEOF { //nolint:errorlint // see above
		return errors.NewProcessingError("subtree lane positions file is truncated in the %s", part)
	}

	return errors.NewStorageError("could not read the %s of a subtree lane positions file", part, err)
}

// ReadSubtreeParentPositions streams a version 3 file and returns the parent positions, split
// between the nodes by parentCounts. It checks the header against st and the parents section
// against its checksum. It skips the own positions without holding or checking them. A read that
// fails, other than by reaching the end of the file, is an ErrStorageError that errors.Is matches
// against the reader's error.
func ReadSubtreeParentPositions(r io.Reader, st *subtreepkg.Subtree, parentCounts func(node int) int) (*SubtreeParentPositions, error) {
	if st == nil {
		return nil, errors.NewProcessingError("subtree lane positions: the subtree is required")
	}

	br := bufio.NewReaderSize(r, subtreeLanesChunk*PositionSize)

	var head [subtreePositionsHead]byte
	if _, err := io.ReadFull(br, head[:]); err != nil {
		return nil, subtreeLanesReadError("header", err)
	}

	if err := checkSubtreeLanesHead(head[:], st); err != nil {
		return nil, err
	}

	if _, err := br.Discard(st.Length()*PositionSize + subtreePositionsSumSize); err != nil {
		return nil, subtreeLanesReadError("own positions", err)
	}

	offsets := make([]int, st.Length()+1)
	total := 0

	for i := range st.Length() {
		var err error
		if total, err = addParentCount(total, i, parentCounts(i)); err != nil {
			return nil, err
		}

		offsets[i+1] = total
	}

	var field [subtreeLanesTotalSize]byte
	if _, err := io.ReadFull(br, field[:]); err != nil {
		return nil, subtreeLanesReadError("parent total", err)
	}

	// Before allocating, so the file's total sizes nothing.
	if claimed := binary.LittleEndian.Uint64(field[:]); claimed != uint64(total) {
		return nil, errors.NewProcessingError("subtree lane positions file holds %d parent positions, the subtree's nodes have %d", claimed, total)
	}

	sum := crc32.Checksum(head[subtreeLanesRootAt:], subtreePositionsCRC)
	sum = crc32.Update(sum, subtreePositionsCRC, field[:])

	positions := make([]uint64, total)
	chunk := make([]byte, min(total, subtreeLanesChunk)*PositionSize)

	for next := 0; next < total; {
		read := chunk[:min(total-next, subtreeLanesChunk)*PositionSize]
		if _, err := io.ReadFull(br, read); err != nil {
			return nil, subtreeLanesReadError("parent positions", err)
		}

		sum = crc32.Update(sum, subtreePositionsCRC, read)

		for at := 0; at < len(read); at += PositionSize {
			positions[next] = binary.LittleEndian.Uint64(read[at:])
			next++
		}
	}

	var stored [subtreePositionsSumSize]byte
	if _, err := io.ReadFull(br, stored[:]); err != nil {
		return nil, subtreeLanesReadError("parent checksum", err)
	}

	if sum != binary.LittleEndian.Uint32(stored[:]) {
		return nil, errors.NewProcessingError("subtree lane positions file's parent section fails its checksum")
	}

	switch _, err := br.ReadByte(); {
	case err == nil:
		return nil, errors.NewProcessingError("subtree lane positions file: bytes follow the parent section")
	case err != io.EOF: //nolint:errorlint // as in subtreeLanesReadError
		return nil, subtreeLanesReadError("end", err)
	}

	for i, position := range positions {
		if err := CheckPosition(position); err != nil {
			return nil, errors.NewProcessingError("subtree parent position %d", i, err)
		}
	}

	return &SubtreeParentPositions{positions: positions, offsets: offsets}, nil
}
