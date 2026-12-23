package txmetacache

import (
	"encoding/binary"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// CachedMeta is the part of a cached txmeta entry that subtree validation
// reads. Unlike *meta.Data it is a value: GetMetaCachedInto fills a caller's
// slice of them without allocating per entry.
type CachedMeta struct {
	Fee         uint64
	SizeInBytes uint64
	IsCoinbase  bool
	Frozen      bool
	Conflicting bool
	Locked      bool
	InBlock     bool
	Creating    bool
	TxInpoints  subtree.TxInpoints
	// LanePosition is the own lane position the entry carries after its MetaBytes (see
	// meta.CacheBytesInto), or 0.
	LanePosition uint64
	// ParentLanePositions is one lane position per parent, in TxInpoints parent order, from an entry
	// in the form of utxostore_laneMigration lanes (meta.LaneCacheBytesInto), or nil. It is a
	// pointer to keep the struct, held once per looked-up transaction, one word here rather than the
	// three of a slice. Read it with Parents.
	ParentLanePositions *[]uint64
}

// Parents returns ParentLanePositions' positions, or nil when there are none.
func (m *CachedMeta) Parents() []uint64 {
	if m.ParentLanePositions == nil {
		return nil
	}

	return *m.ParentLanePositions
}

// metaHeaderBytes is fee (8) + size (8) + flags (1) + parent count (4).
const metaHeaderBytes = 21

// metaArenaNeed returns upper bounds on the parent hashes, vout words and parent
// lane positions that decoding b needs. They come from b's length, not from its
// counts, so a corrupt count cannot make the caller allocate more than b could
// hold.
func metaArenaNeed(b []byte) (parents, vouts, positions int) {
	if len(b) < metaHeaderBytes {
		return 0, 0, 0
	}

	rest := len(b) - metaHeaderBytes
	parents = min(int(binary.LittleEndian.Uint32(b[17:21])), rest/chainhash.HashSize)

	// an entry holds at most one lane position per parent
	return parents, (rest - parents*chainhash.HashSize) / 4, parents
}

// decodeCachedMeta decodes a MetaBytes encoding (trailing bytes ignored, except
// lane positions, which are read: meta.CacheBytesInto) into a CachedMeta. Parent
// hashes and vout words are copied into the caller's parents and vouts, which
// must be at least as large as metaArenaNeed(b) reports; it returns how many of
// each it used. Parents' lane positions are copied into positions when it has
// room for them, and left out when it has none; they are returned as held, nil
// when left out, and the CachedMeta's ParentLanePositions is left for the caller
// to set, which decides where the slice header lives. The decoded TxInpoints and
// held reference those slices, capped so an append cannot run into a neighbour's
// data.
//
// It accepts and rejects exactly what meta.NewMetaDataFromBytes does.
func decodeCachedMeta(b []byte, parents []chainhash.Hash, vouts []uint32, positions []uint64) (m CachedMeta, held []uint64, np, nv int, err error) {
	if len(b) < metaHeaderBytes {
		return CachedMeta{}, nil, 0, 0, errors.NewProcessingError("txmeta entry too short: %d bytes", len(b))
	}

	flags := b[16]

	m = CachedMeta{
		Fee:         binary.LittleEndian.Uint64(b[0:8]),
		SizeInBytes: binary.LittleEndian.Uint64(b[8:16]),
		IsCoinbase:  flags&0b1 != 0,
		Frozen:      flags&0b10 != 0,
		Conflicting: flags&0b100 != 0,
		Locked:      flags&0b1000 != 0,
		InBlock:     flags&0b10000 != 0,
		Creating:    flags&0b100000 != 0,
	}

	n := uint64(binary.LittleEndian.Uint32(b[17:21]))
	if n == 0 {
		m.LanePosition, _ = meta.CachedLanePosition(b[metaHeaderBytes:], 0)

		return m, nil, 0, 0, nil
	}

	pos := uint64(metaHeaderBytes)
	size := uint64(len(b))

	if n*chainhash.HashSize > size-pos {
		return CachedMeta{}, nil, 0, 0, errors.NewProcessingError("txmeta entry truncated in parent hashes")
	}

	if n > uint64(len(parents)) {
		return CachedMeta{}, nil, 0, 0, errors.NewProcessingError("txmeta decode arena too small for %d parents", n)
	}

	for i := uint64(0); i < n; i++ {
		copy(parents[i][:], b[pos:pos+chainhash.HashSize])
		pos += chainhash.HashSize
	}

	used := uint64(0)
	words := uint64(len(vouts))

	for i := uint64(0); i < n; i++ {
		if size-pos < 4 || used >= words {
			return CachedMeta{}, nil, 0, 0, errors.NewProcessingError("txmeta entry truncated in vout counts")
		}

		count := uint64(binary.LittleEndian.Uint32(b[pos:]))
		pos += 4

		if count*4 > size-pos || count > words-used-1 {
			return CachedMeta{}, nil, 0, 0, errors.NewProcessingError("txmeta entry truncated in vouts")
		}

		vouts[used] = uint32(count) //nolint:gosec // read from a uint32
		used++

		for j := uint64(0); j < count; j++ {
			vouts[used] = binary.LittleEndian.Uint32(b[pos:])
			used++
			pos += 4
		}
	}

	m.TxInpoints = subtree.NewTxInpointsFromPacked(parents[:n:n], vouts[:used:used])
	var encoded []byte

	m.LanePosition, encoded = meta.CachedLanePosition(b[pos:], int(n)) //nolint:gosec // bounded by len(b)

	if encoded != nil && n <= uint64(len(positions)) {
		for i := range positions[:n] {
			positions[i] = binary.LittleEndian.Uint64(encoded[i*lane.PositionSize:])
		}

		held = positions[:n:n]
	}

	return m, held, int(n), int(used), nil //nolint:gosec // bounded by len(b)
}
