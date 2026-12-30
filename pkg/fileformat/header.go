package fileformat

import (
	"bytes"
	"fmt"
	"io"
)

// FileType is an enum-like type for supported file types.
type FileType string

const (
	FileTypeUtxoAdditions  FileType = "utxo-additions"
	FileTypeUtxoDeletions  FileType = "utxo-deletions"
	FileTypeUtxoHeaders    FileType = "utxo-headers"
	FileTypeUtxoSet        FileType = "utxo-set"
	FileTypeUtxoSetHash    FileType = "utxo-set-hash"
	FileTypeBlock          FileType = "block"
	FileTypeSubtree        FileType = "subtree"
	FileTypeSubtreeToCheck FileType = "subtreeToCheck"
	FileTypeSubtreeData    FileType = "subtreeData"
	FileTypeSubtreeMeta    FileType = "subtreeMeta"
	FileTypeTx             FileType = "tx"
	FileTypeOutputs        FileType = "outputs"
	FileTypeBloomFilter    FileType = "bloomfilter"
	FileTypeDat            FileType = "dat"
	FileTypeMsgBlock       FileType = "msgBlock"
	FileTypeTesting        FileType = "testing"
	FileTypeBatchData      FileType = "batch-data"
	FileTypeBatchKeys      FileType = "batch-keys"
	FileTypePreserveUntil  FileType = "preserveUntil"
	FileTypePeerRegistry   FileType = "peer-registry"
	FileTypeSeedChunk      FileType = "seed-chunk"
	FileTypeSeedManifest   FileType = "seed-manifest"
	FileTypeSeedCheckpoint FileType = "seed-checkpoint"
	FileTypeUnknown        FileType = ""

	// FileTypeSubtreeConflicting holds the txs of a peer subtree that were kept aside because
	// they conflict with txs this node accepted, until a block references the subtree.
	FileTypeSubtreeConflicting FileType = "subtreeConflicting"

	// FileTypeReorgDeletedTxs holds the txs block assembly deleted from the UTXO store because they
	// spend the coinbase of a block it moved back, keyed by that block's hash, until the block is
	// moved forward again or the file expires.
	FileTypeReorgDeletedTxs FileType = "reorgDeletedTxs"

	// FileTypeSubtreeLaneBitmaps holds the lane positions a subtree's transactions took, one
	// Roaring bitmap per lane (util/lane EncodeSubtreeBitmaps), keyed by the subtree's hash and
	// written before the subtree file with the same expiry.
	FileTypeSubtreeLaneBitmaps FileType = "subtreeLaneBitmaps"

	// FileTypeSubtreeLanePositions holds the lane position of each node of a subtree, in node order,
	// and then of each node's parents (util/lane EncodeSubtreeLanes), keyed by the subtree's hash.
	FileTypeSubtreeLanePositions FileType = "subtreeLanePositions"

	// FileTypeLaneProof is a block's proof file: its subtrees in block order, each with the lane
	// positions it took, one Roaring bitmap per lane (util/lane EncodeProofFile), keyed by the
	// block's hash and kept as long as the block's subtree files.
	FileTypeLaneProof FileType = "laneProof"
)

func (f FileType) String() string {
	return string(f)
}

func (f FileType) ToMagicBytes() [8]byte {
	return fileTypeToMagic[f]
}

// Magic header types for file identification - exactly 8 ASCII characters (8 bytes)
var (
	magicUtxoAdditions  = [8]byte{'U', '-', 'A', '-', '1', '.', '0', ' '} // U-A-1.0
	magicUtxoDeletions  = [8]byte{'U', '-', 'D', '-', '1', '.', '0', ' '} // U-D-1.0
	magicUtxoHeaders    = [8]byte{'U', '-', 'H', '-', '1', '.', '0', ' '} // U-H-1.0 (legacy, without coinbase)
	magicUtxoHeadersV2  = [8]byte{'U', '-', 'H', '-', '2', '.', '0', ' '} // U-H-2.0 (with coinbase tx)
	magicUtxoSet        = [8]byte{'U', '-', 'S', '-', '1', '.', '0', ' '} // U-S-1.0
	magicUtxoSetHash    = [8]byte{'U', 'S', 'H', '-', '1', '.', '0', ' '} // USH-1.0
	magicBlock          = [8]byte{'B', '-', '1', '.', '0', ' ', ' ', ' '} // B-1.0
	magicSubtree        = [8]byte{'S', '-', '1', '.', '0', ' ', ' ', ' '} // S-1.0
	magicSubtreeToCheck = [8]byte{'S', 'C', '-', '1', '.', '0', ' ', ' '} // SC-1.0
	magicSubtreeData    = [8]byte{'S', 'D', '-', '1', '.', '0', ' ', ' '} // SD-1.0
	magicSubtreeMeta    = [8]byte{'S', 'M', '-', '1', '.', '0', ' ', ' '} // SM-1.0
	magicTx             = [8]byte{'T', '-', '1', '.', '0', ' ', ' ', ' '} // T-1.0
	magicOutputs        = [8]byte{'O', '-', '1', '.', '0', ' ', ' ', ' '} // O-1.0
	magicTxV2           = [8]byte{'T', '-', '2', '.', '0', ' ', ' ', ' '} // T-2.0 (output index footer)
	magicOutputsV2      = [8]byte{'O', '-', '2', '.', '0', ' ', ' ', ' '} // O-2.0 (output index footer)
	magicBloomFilter    = [8]byte{'B', 'F', '-', '1', '.', '0', ' ', ' '} // BF-1.0
	magicMsgBlock       = [8]byte{'M', 'B', '-', '1', '.', '0', ' ', ' '} // MB-1.0
	magicDat            = [8]byte{'D', 'A', 'T', '-', '1', '.', '0', ' '} // DAT-1.0
	magicTesting        = [8]byte{'T', 'E', 'S', 'T', 'I', 'N', 'G', ' '} // TESTING
	magicBatchData      = [8]byte{'B', 'D', '-', '1', '.', '0', ' ', ' '} // BD-1.0
	magicBatchKeys      = [8]byte{'B', 'K', '-', '1', '.', '0', ' ', ' '} // BK-1.0
	magicPreserveUntil  = [8]byte{'P', 'U', '-', '1', '.', '0', ' ', ' '} // PU-1.0
	magicPeerRegistry   = [8]byte{'P', 'R', '-', '1', '.', '0', ' ', ' '} // PR-1.0
	magicSeedChunk      = [8]byte{'S', 'C', 'K', '-', '1', '.', '0', ' '} // SCK-1.0
	magicSeedManifest   = [8]byte{'S', 'M', 'F', '-', '1', '.', '0', ' '} // SMF-1.0
	magicSeedCheckpoint = [8]byte{'S', 'C', 'P', '-', '1', '.', '0', ' '} // SCP-1.0

	magicSubtreeConflicting = [8]byte{'S', 'C', 'F', '-', '1', '.', '0', ' '} // SCF-1.0
	magicReorgDeletedTxs    = [8]byte{'R', 'D', 'T', '-', '1', '.', '0', ' '} // RDT-1.0
	magicSubtreeLaneBitmaps = [8]byte{'S', 'L', 'B', '-', '1', '.', '0', ' '} // SLB-1.0
	magicLaneProof          = [8]byte{'L', 'P', 'F', '-', '1', '.', '0', ' '} // LPF-1.0

	magicSubtreeLanePositions = [8]byte{'S', 'L', 'P', '-', '1', '.', '0', ' '} // SLP-1.0
)

var fileTypeToMagic = map[FileType][8]byte{
	FileTypeUtxoAdditions:  magicUtxoAdditions,
	FileTypeUtxoDeletions:  magicUtxoDeletions,
	FileTypeUtxoHeaders:    magicUtxoHeadersV2, // Default to V2 (with coinbase)
	FileTypeUtxoSet:        magicUtxoSet,
	FileTypeUtxoSetHash:    magicUtxoSetHash,
	FileTypeBlock:          magicBlock,
	FileTypeSubtree:        magicSubtree,
	FileTypeSubtreeToCheck: magicSubtreeToCheck,
	FileTypeSubtreeData:    magicSubtreeData,
	FileTypeSubtreeMeta:    magicSubtreeMeta,
	FileTypeTx:             magicTx,
	FileTypeOutputs:        magicOutputs,
	FileTypeBloomFilter:    magicBloomFilter,
	FileTypeMsgBlock:       magicMsgBlock,
	FileTypeDat:            magicDat,
	FileTypeTesting:        magicTesting,
	FileTypeBatchData:      magicBatchData,
	FileTypeBatchKeys:      magicBatchKeys,
	FileTypePreserveUntil:  magicPreserveUntil,
	FileTypePeerRegistry:   magicPeerRegistry,
	FileTypeSeedChunk:      magicSeedChunk,
	FileTypeSeedManifest:   magicSeedManifest,
	FileTypeSeedCheckpoint: magicSeedCheckpoint,

	FileTypeSubtreeConflicting: magicSubtreeConflicting,
	FileTypeReorgDeletedTxs:    magicReorgDeletedTxs,
	FileTypeSubtreeLaneBitmaps: magicSubtreeLaneBitmaps,
	FileTypeLaneProof:          magicLaneProof,

	FileTypeSubtreeLanePositions: magicSubtreeLanePositions,
}

var magicToFileType = map[[8]byte]FileType{
	magicUtxoAdditions:  FileTypeUtxoAdditions,
	magicUtxoDeletions:  FileTypeUtxoDeletions,
	magicUtxoHeaders:    FileTypeUtxoHeaders,
	magicUtxoHeadersV2:  FileTypeUtxoHeaders, // V2 also maps to same FileType
	magicUtxoSet:        FileTypeUtxoSet,
	magicUtxoSetHash:    FileTypeUtxoSetHash,
	magicBlock:          FileTypeBlock,
	magicSubtree:        FileTypeSubtree,
	magicSubtreeToCheck: FileTypeSubtreeToCheck,
	magicSubtreeData:    FileTypeSubtreeData,
	magicSubtreeMeta:    FileTypeSubtreeMeta,
	magicTx:             FileTypeTx,
	magicOutputs:        FileTypeOutputs,
	magicTxV2:           FileTypeTx,      // V2 adds an output index after the body
	magicOutputsV2:      FileTypeOutputs, // V2 adds an output index after the body
	magicBloomFilter:    FileTypeBloomFilter,
	magicMsgBlock:       FileTypeMsgBlock,
	magicDat:            FileTypeDat,
	magicTesting:        FileTypeTesting,
	magicBatchData:      FileTypeBatchData,
	magicBatchKeys:      FileTypeBatchKeys,
	magicPreserveUntil:  FileTypePreserveUntil,
	magicPeerRegistry:   FileTypePeerRegistry,
	magicSeedChunk:      FileTypeSeedChunk,
	magicSeedManifest:   FileTypeSeedManifest,
	magicSeedCheckpoint: FileTypeSeedCheckpoint,

	magicSubtreeConflicting: FileTypeSubtreeConflicting,
	magicReorgDeletedTxs:    FileTypeReorgDeletedTxs,
	magicSubtreeLaneBitmaps: FileTypeSubtreeLaneBitmaps,
	magicLaneProof:          FileTypeLaneProof,

	magicSubtreeLanePositions: FileTypeSubtreeLanePositions,
}

// fileTypeToMagicV2 holds the file types that have a version 2.0. A tx or outputs file at 2.0 has
// the same body as at 1.0, followed by an index of where its outputs start, so a reader that wants
// one output need not read the whole file. A reader of the whole body reads it as before.
var fileTypeToMagicV2 = map[FileType][8]byte{
	FileTypeTx:      magicTxV2,
	FileTypeOutputs: magicOutputsV2,
}

// Format versions a writer can ask for (options.WithFormatVersion). FormatVersionDefault is the
// magic NewHeader gives each file type.
const (
	FormatVersionDefault = 0
	FormatVersion2       = 2
)

type Header struct {
	magic [8]byte
}

func NewHeader(fileType FileType) Header {
	if fileType == "" {
		panic("empty file type")
	}

	magic, found := fileTypeToMagic[fileType]
	if !found {
		panic(fmt.Sprintf("unknown file type %q", fileType))
	}

	return Header{
		magic: magic,
	}
}

// NewHeaderVersion returns the header for fileType at format version: FormatVersionDefault gives
// NewHeader's magic, and FormatVersion2 the 2.0 magic of a file type that has one. Any other
// version, or a file type with no such version, is an error.
func NewHeaderVersion(fileType FileType, version int) (Header, error) {
	switch version {
	case FormatVersionDefault:
		if _, found := fileTypeToMagic[fileType]; !found {
			// nolint: forbidigo
			return Header{}, fmt.Errorf("unknown file type %q", fileType)
		}

		return NewHeader(fileType), nil
	case FormatVersion2:
		magic, found := fileTypeToMagicV2[fileType]
		if !found {
			// nolint: forbidigo
			return Header{}, fmt.Errorf("file type %q has no format version 2", fileType)
		}

		return Header{magic: magic}, nil
	default:
		// nolint: forbidigo
		return Header{}, fmt.Errorf("unknown format version %d for file type %q", version, fileType)
	}
}

// HasOutputIndex reports whether this is a 2.0 tx or outputs file, whose body is followed by an
// output index.
func (h Header) HasOutputIndex() bool {
	return h.magic == magicTxV2 || h.magic == magicOutputsV2
}

func (h Header) Size() int {
	return 8
}

// IsUtxoHeadersV1 returns true if this is a version 1.0 utxo-headers file (without coinbase transactions).
func (h Header) IsUtxoHeadersV1() bool {
	return h.magic == magicUtxoHeaders
}

// IsUtxoHeadersV2 returns true if this is a version 2.0 utxo-headers file (with coinbase transactions).
func (h Header) IsUtxoHeadersV2() bool {
	return h.magic == magicUtxoHeadersV2
}

// Magic returns the magic bytes of this header for version checking.
func (h Header) Magic() [8]byte {
	return h.magic
}

func (h Header) Bytes() []byte {
	buf := new(bytes.Buffer)

	if err := h.Write(buf); err != nil {
		panic(err)
	}

	return buf.Bytes()
}

func (h Header) Write(w io.Writer) error {
	if _, err := w.Write(h.magic[:]); err != nil {
		// nolint: forbidigo
		return fmt.Errorf("error writing magic: %w", err)
	}

	return nil
}

// normalizeMagic rewrites trailing 0x00 bytes to 0x20 (space) for backward
// compatibility with older files that padded the 8-byte magic with NULs rather
// than spaces. Both header readers must apply it so they agree on which files
// are valid.
func normalizeMagic(magic *[8]byte) {
	for i := 7; i >= 0; i-- {
		if magic[i] == 0 {
			magic[i] = ' '
		} else {
			break
		}
	}
}

// ErrUnknownMagic is wrapped by Read and ReadHeaderFromBytes when the first eight bytes are no
// known file type's magic, so a caller can tell a malformed header from a failed read.
var ErrUnknownMagic = fmt.Errorf("unknown magic")

func (h *Header) Read(r io.Reader) error {
	// Use io.ReadFull, not a single r.Read: io.Reader.Read may return fewer
	// than 8 bytes with a nil error (sockets, TLS, io.Pipe, bufio over a slow
	// source), and a single Read would then reject a valid header that simply
	// arrived in chunks.
	if _, err := io.ReadFull(r, h.magic[:]); err != nil {
		// nolint: forbidigo
		return fmt.Errorf("error reading magic: expected to read 8 bytes: %w", err)
	}

	normalizeMagic(&h.magic)

	if _, ok := magicToFileType[h.magic]; !ok {
		return fmt.Errorf("%w: %v", ErrUnknownMagic, h.magic)
	}

	return nil
}

// ReadHeader reads a Header from the given reader and returns it.
func ReadHeader(r io.Reader) (Header, error) {
	var h Header

	if err := h.Read(r); err != nil {
		return Header{}, err
	}

	return h, nil
}

func ReadHeaderFromBytes(b []byte) (Header, error) {
	if len(b) < 8 {
		// nolint: forbidigo
		return Header{}, fmt.Errorf("not enough bytes to read header")
	}

	var header Header
	header.magic = [8]byte{
		b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
	}

	normalizeMagic(&header.magic)

	if _, ok := magicToFileType[header.magic]; !ok {
		return Header{}, fmt.Errorf("%w: %v", ErrUnknownMagic, header.magic)
	}

	return header, nil
}

func (h Header) FileType() FileType {
	return magicToFileType[h.magic]
}

func FileTypeFromExtension(ext string) (FileType, error) {
	if _, ok := fileTypeToMagic[FileType(ext)]; !ok {
		// nolint: forbidigo
		return "", fmt.Errorf("unknown file type: %s", ext)
	}

	return FileType(ext), nil
}
