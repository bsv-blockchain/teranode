package meta

import (
	"bytes"
	"encoding/binary"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// The lane metadata encoding is the versioned form of MetaBytes that carries lane positions. On the
// txmeta topic the action byte says which encoding an entry holds. The txmeta cache keeps the
// embedded MetaBytes, followed at shadow by the own position (CacheBytesInto); the parents'
// positions stay out of it. MetaBytes stays byte for byte what it was:
//
//	[0]      LaneMetaMagic
//	[1]      LaneMetaVersion
//	[2:10]   own lane position, uint64 LE
//	[10:18]  Fee, uint64 LE
//	[18:26]  SizeInBytes, uint64 LE
//	[26]     flags, as MetaBytes (bit 0 IsCoinbase, 1 Frozen, 2 Conflicting, 3 Locked, 4 InBlock)
//	[27:]    TxInpoints, serialized as go-subtree serializes them
//	then     one 8-byte lane position per distinct parent, in TxInpoints parent order
//
// The parent position count is the TxInpoints parent count. A decoder refuses another magic or
// version, a short or long buffer, a zero or invalid position and a parent listed twice. Nothing
// is defaulted: a reader that needs positions treats every refusal as an error, never as a cache
// miss.

const (
	// LaneMetaMagic is the first byte of the lane metadata encoding. It is not a discriminator: a
	// legacy MetaBytes begins with a fee, and a fee whose low 16 bits are 0x01A7 (423 satoshis,
	// say) starts with the same two bytes as LaneMetaMagic and LaneMetaVersion. So whatever carries
	// the lane encoding must say so outside it, never leaving a reader to guess from the bytes. On
	// the txmeta topic each entry's action byte says it (txmetacache.WireActionADDLane); the txmeta
	// cache keeps MetaBytes, followed at shadow by the own position (CacheBytesInto), whose place is
	// found by walking the inpoints, never by these bytes.
	LaneMetaMagic = byte(0xA7)

	// LaneMetaVersion is the only version of the lane metadata encoding.
	LaneMetaVersion = byte(1)

	// laneMetaHeader is magic, version, own position, fee, size and flags.
	laneMetaHeader = 2 + lane.PositionSize + 8 + 8 + 1
)

// LaneMetaBytesInto appends d's metadata, its own lane position and parents, one lane position
// per distinct parent in d.TxInpoints, to dst[:0] in the lane metadata encoding. It checks every
// position first.
func (d *Data) LaneMetaBytesInto(dst []byte, parents []uint64) ([]byte, error) {
	p := lane.TxPositions{Own: d.LanePosition, Parents: parents}
	if err := p.Check(d.TxInpoints.ParentTxHashes); err != nil {
		return nil, errors.NewProcessingError("lane metadata", err)
	}

	inpointsSize, err := d.TxInpoints.SerializedSize()
	if err != nil {
		return nil, errors.NewProcessingError("lane metadata: sizing inpoints", err)
	}

	need := laneMetaHeader + inpointsSize + len(parents)*lane.PositionSize

	buf := dst[:0]
	if cap(buf) < need {
		buf = make([]byte, 0, need)
	}

	buf = append(buf, LaneMetaMagic, LaneMetaVersion)
	buf = lane.AppendPosition(buf, d.LanePosition)
	buf = binary.LittleEndian.AppendUint64(buf, d.Fee)
	buf = binary.LittleEndian.AppendUint64(buf, d.SizeInBytes)
	buf = append(buf, d.metaFlags())

	if buf, err = d.TxInpoints.AppendSerialized(buf); err != nil {
		return nil, errors.NewProcessingError("lane metadata: serializing inpoints", err)
	}

	return lane.AppendPositions(buf, parents), nil
}

// NewDataFromLaneMetaBytes decodes the lane metadata encoding into d and returns the parents'
// lane positions. On error d is left unchanged.
func NewDataFromLaneMetaBytes(b []byte, d *Data) ([]uint64, error) {
	if len(b) < laneMetaHeader+4 {
		return nil, errors.NewProcessingError("lane metadata is %d bytes, too short", len(b))
	}

	if b[0] != LaneMetaMagic {
		return nil, errors.NewProcessingError("lane metadata starts with %#x, not the lane magic", b[0])
	}

	if b[1] != LaneMetaVersion {
		return nil, errors.NewProcessingError("lane metadata has unsupported version %d", b[1])
	}

	r := bytes.NewReader(b[laneMetaHeader:])

	inpoints, err := subtree.NewTxInpointsFromReader(r)
	if err != nil {
		return nil, errors.NewProcessingError("lane metadata inpoints", err)
	}

	parents, rest, err := lane.ReadPositions(b[len(b)-r.Len():], len(inpoints.ParentTxHashes))
	if err != nil {
		return nil, errors.NewProcessingError("lane metadata parent positions", err)
	}

	if len(rest) != 0 {
		return nil, errors.NewProcessingError("lane metadata has %d trailing bytes", len(rest))
	}

	p := lane.TxPositions{Own: binary.LittleEndian.Uint64(b[2:]), Parents: parents}
	if err = p.Check(inpoints.ParentTxHashes); err != nil {
		return nil, errors.NewProcessingError("lane metadata", err)
	}

	flags := b[laneMetaHeader-1]
	if flags&^0b11111 != 0 {
		return nil, errors.NewProcessingError("lane metadata has unknown flag bits %#x", flags)
	}

	d.LanePosition = p.Own
	d.Fee = binary.LittleEndian.Uint64(b[10:18])
	d.SizeInBytes = binary.LittleEndian.Uint64(b[18:26])
	d.IsCoinbase = flags&0b1 != 0
	d.Frozen = flags&0b10 != 0
	d.Conflicting = flags&0b100 != 0
	d.Locked = flags&0b1000 != 0
	d.InBlock = flags&0b10000 != 0
	d.TxInpoints = inpoints

	return parents, nil
}

// metaFlags is the flags byte MetaBytes writes.
func (d *Data) metaFlags() byte {
	var f byte

	if d.IsCoinbase {
		f |= 0b1
	}

	if d.Frozen {
		f |= 0b10
	}

	if d.Conflicting {
		f |= 0b100
	}

	if d.Locked {
		f |= 0b1000
	}

	if d.InBlock {
		f |= 0b10000
	}

	return f
}

// LaneMetaBytesView returns the MetaBytes a lane metadata encoding holds whole, between its header
// and its parent positions, as a sub-slice of b capped at its own length, with nothing parsed into
// objects and nothing allocated. It checks the magic, version, own position and flag bits, walks the
// inpoints' counts to find exactly where they end, and checks that one valid position per parent
// follows and nothing else. It is for a receiver that keeps MetaBytes and not the positions;
// NewDataFromLaneMetaBytes is the full check.
func LaneMetaBytesView(b []byte) ([]byte, error) {
	if len(b) < laneMetaHeader+4 {
		return nil, errors.NewProcessingError("lane metadata is %d bytes, too short", len(b))
	}

	if b[0] != LaneMetaMagic || b[1] != LaneMetaVersion {
		return nil, errors.NewProcessingError("lane metadata starts with %#x %#x, not the lane magic and version", b[0], b[1])
	}

	if err := lane.CheckPosition(binary.LittleEndian.Uint64(b[2:])); err != nil {
		return nil, errors.NewProcessingError("lane metadata own position", err)
	}

	if flags := b[laneMetaHeader-1]; flags&^0b11111 != 0 {
		return nil, errors.NewProcessingError("lane metadata has unknown flag bits %#x", flags)
	}

	size := uint64(len(b))
	parents := uint64(binary.LittleEndian.Uint32(b[laneMetaHeader:]))
	off := uint64(laneMetaHeader) + 4 + parents*32

	for i := uint64(0); i < parents; i++ {
		if off+4 > size {
			return nil, errors.NewProcessingError("lane metadata inpoints truncated at parent %d", i)
		}

		off += 4 + 4*uint64(binary.LittleEndian.Uint32(b[off:]))
	}

	if off > size || size-off != parents*lane.PositionSize {
		return nil, errors.NewProcessingError("lane metadata has %d bytes after its inpoints for %d parent positions", int64(size)-int64(off), parents)
	}

	for p := off; p < size; p += lane.PositionSize {
		if err := lane.CheckPosition(binary.LittleEndian.Uint64(b[p:])); err != nil {
			return nil, errors.NewProcessingError("lane metadata parent position", err)
		}
	}

	return b[2+lane.PositionSize : off : off], nil
}

// StrictLaneMetaBytesView is LaneMetaBytesView plus the one check of NewDataFromLaneMetaBytes the
// view leaves out: it also refuses lane metadata listing a parent twice, in one walk of b. It
// compares the parent hashes in place, allocating nothing for up to 16 parents.
func StrictLaneMetaBytesView(b []byte) ([]byte, error) {
	legacy, err := LaneMetaBytesView(b)
	if err != nil {
		return nil, err
	}

	parents := int(binary.LittleEndian.Uint32(b[laneMetaHeader:]))
	hashes := b[laneMetaHeader+4 : laneMetaHeader+4+parents*chainhash.HashSize]

	hashAt := func(i int) []byte { return hashes[i*chainhash.HashSize : (i+1)*chainhash.HashSize] }

	if parents <= 16 {
		for i := 1; i < parents; i++ {
			for j := 0; j < i; j++ {
				if bytes.Equal(hashAt(i), hashAt(j)) {
					return nil, errors.NewProcessingError("lane metadata lists parent %x twice", hashAt(i))
				}
			}
		}

		return legacy, nil
	}

	seen := make(map[chainhash.Hash]struct{}, parents)

	for i := 0; i < parents; i++ {
		h := chainhash.Hash(hashAt(i))
		if _, ok := seen[h]; ok {
			return nil, errors.NewProcessingError("lane metadata lists parent %x twice", hashAt(i))
		}

		seen[h] = struct{}{}
	}

	return legacy, nil
}

// The txmeta cache form. The cache keeps MetaBytes, and at utxostore_laneMigration shadow the
// record's own lane position after it:
//
//	MetaBytes
//	then     the own lane position, uint64 LE, only when it is a valid position
//
// MetaBytes ends exactly where its TxInpoints end, so the 8 bytes after them are the position and
// nothing else can be: a decoder that walks the inpoints, as every cache decoder does, reads the
// position from what is left, and one that ignores trailing bytes, as NewMetaDataFromBytes does,
// reads the entry as before. A value with no valid position is plain MetaBytes. The parents'
// positions stay out of the cache. Subtree validation reads the cached own position when it builds
// a subtree's lane bitmaps; the block gate later reads those bitmap files, not the cache.

// CacheBytesInto is MetaBytesInto followed by d.LanePosition when that is a valid position: the
// txmeta cache form.
func (d *Data) CacheBytesInto(dst []byte) ([]byte, error) {
	b, err := d.MetaBytesInto(dst)
	if err != nil || !lane.Valid(d.LanePosition) {
		return b, err
	}

	return lane.AppendPosition(b, d.LanePosition), nil
}

// CacheBytes is CacheBytesInto with a fresh buffer.
func (d *Data) CacheBytes() ([]byte, error) {
	return d.CacheBytesInto(nil)
}

// CachedLanePosition returns the own lane position a txmeta cache value carries after its
// MetaBytes, given rest, the bytes after its TxInpoints, or 0 when it carries none.
func CachedLanePosition(rest []byte) uint64 {
	if len(rest) != lane.PositionSize {
		return 0
	}

	return binary.LittleEndian.Uint64(rest)
}

// CachedPositionOf returns the own lane position the txmeta cache value b carries after its
// MetaBytes, or 0 when it carries none or does not check out (OwnCacheBytesView).
func CachedPositionOf(b []byte) uint64 {
	// The walk of OwnCacheBytesView, without building an error for the plain entry every cache
	// holds with lane positions off.
	w := walkCacheForm(b)
	if w.fault != cacheFormOK {
		return lane.None
	}

	return w.own
}

// metaBytesHeader is MetaBytes' fee (8), size (8) and flags (1), before its TxInpoints.
const metaBytesHeader = 17

// cacheFormFault is what is wrong with a txmeta cache value that should carry an own lane position.
type cacheFormFault uint8

const (
	cacheFormOK cacheFormFault = iota
	// cacheFormTooShort: shorter than MetaBytes' header and a parent count.
	cacheFormTooShort
	// cacheFormFlags: a flag bit CacheBytesInto never writes.
	cacheFormFlags
	// cacheFormTruncated: the TxInpoints run past the end.
	cacheFormTruncated
	// cacheFormNoPosition: well-formed MetaBytes with nothing after them, the plain form.
	cacheFormNoPosition
	// cacheFormTrailing: the bytes after the TxInpoints are not one lane position.
	cacheFormTrailing
	// cacheFormBadPosition: one lane position follows, and it is not a valid one.
	cacheFormBadPosition
)

// cacheFormWalk is one walk of a txmeta cache value: where its MetaBytes end, the own position
// after them, and the first fault found.
type cacheFormWalk struct {
	off    uint64
	own    uint64
	fault  cacheFormFault
	parent uint64 // the parent whose inpoints run past the end, for cacheFormTruncated
}

// walkCacheForm walks b's TxInpoints to the end of its MetaBytes and reads the own lane position
// after them. It is the one place that judges the cache form; OwnCacheBytesView, CachedPositionOf
// and OwnCachePositionMissing all read its result.
func walkCacheForm(b []byte) cacheFormWalk {
	if len(b) < metaBytesHeader+4 {
		return cacheFormWalk{fault: cacheFormTooShort}
	}

	// The flags byte ends MetaBytes' header; CacheBytesInto writes only the five known bits, as
	// LaneMetaBytesView requires of the lane encoding.
	if b[metaBytesHeader-1]&^0b11111 != 0 {
		return cacheFormWalk{fault: cacheFormFlags}
	}

	size := uint64(len(b))
	parents := uint64(binary.LittleEndian.Uint32(b[metaBytesHeader:]))
	off := uint64(metaBytesHeader) + 4 + parents*32

	for i := uint64(0); i < parents; i++ {
		if off+4 > size {
			return cacheFormWalk{off: off, fault: cacheFormTruncated, parent: i}
		}

		off += 4 + 4*uint64(binary.LittleEndian.Uint32(b[off:]))
	}

	switch {
	case off == size:
		return cacheFormWalk{off: off, fault: cacheFormNoPosition}
	case off > size || size-off != lane.PositionSize:
		return cacheFormWalk{off: off, fault: cacheFormTrailing}
	}

	own := binary.LittleEndian.Uint64(b[off:])
	if !lane.Valid(own) {
		return cacheFormWalk{off: off, own: own, fault: cacheFormBadPosition}
	}

	return cacheFormWalk{off: off, own: own}
}

// OwnCachePositionMissing reports whether b is well-formed MetaBytes with no own lane position
// after them, the plain form, as against a value that does not check out at all. A refusal of b by
// OwnCacheBytesView is counted as a missing position for the one and as malformed for the other.
func OwnCachePositionMissing(b []byte) bool {
	return walkCacheForm(b).fault == cacheFormNoPosition
}

// OwnCacheBytesView checks b, a txmeta cache form that carries an own lane position, and returns
// its MetaBytes, as a sub-slice of b with nothing copied, and the position. It refuses b unless
// its TxInpoints end exactly one position before its end and that position is valid: the content
// of a WireActionADDOwn entry, which CacheBytesInto writes for a record with a position.
func OwnCacheBytesView(b []byte) ([]byte, uint64, error) {
	w := walkCacheForm(b)

	switch w.fault {
	case cacheFormOK:
		return b[:w.off:w.off], w.own, nil
	case cacheFormTooShort:
		return nil, 0, errors.NewProcessingError("own cache form is %d bytes, too short", len(b))
	case cacheFormFlags:
		return nil, 0, errors.NewProcessingError("own cache form has unknown flag bits %#x", b[metaBytesHeader-1])
	case cacheFormTruncated:
		return nil, 0, errors.NewProcessingError("own cache form inpoints truncated at parent %d", w.parent)
	case cacheFormBadPosition:
		return nil, 0, errors.NewProcessingError("own cache form position", lane.CheckPosition(w.own))
	default:
		return nil, 0, errors.NewProcessingError("own cache form has %d bytes after its inpoints, not one lane position", int64(len(b))-int64(w.off))
	}
}

// AppendCacheFromLaneMetaBytes appends the txmeta cache form of a lane metadata encoding, its
// MetaBytes and own position, to dst, checking the encoding, own position included, as
// LaneMetaBytesView does.
func AppendCacheFromLaneMetaBytes(dst, b []byte) ([]byte, error) {
	return appendCacheFromLaneMetaBytes(dst, b, false)
}

// AppendCacheFromStrictLaneMetaBytes is AppendCacheFromLaneMetaBytes with the checks of
// StrictLaneMetaBytesView, in one walk of b.
func AppendCacheFromStrictLaneMetaBytes(dst, b []byte) ([]byte, error) {
	return appendCacheFromLaneMetaBytes(dst, b, true)
}

func appendCacheFromLaneMetaBytes(dst, b []byte, strict bool) ([]byte, error) {
	view := LaneMetaBytesView
	if strict {
		view = StrictLaneMetaBytesView
	}

	legacy, err := view(b)
	if err != nil {
		return dst, err
	}

	own := binary.LittleEndian.Uint64(b[2:])

	dst = append(dst, legacy...)

	return lane.AppendPosition(dst, own), nil
}

// ParentLanePositionsFromBytes decodes a stored copy of a record's parents' lane positions, as
// lane.AppendPositions writes it, without checking the values. It returns nil when b is empty or is
// not a whole number of positions.
func ParentLanePositionsFromBytes(b []byte) []uint64 {
	if len(b) == 0 || len(b)%lane.PositionSize != 0 {
		return nil
	}

	positions := make([]uint64, len(b)/lane.PositionSize)
	for i := range positions {
		positions[i] = binary.LittleEndian.Uint64(b[i*lane.PositionSize:])
	}

	return positions
}
