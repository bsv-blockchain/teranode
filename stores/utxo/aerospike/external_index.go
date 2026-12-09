package aerospike

import (
	"bytes"
	"context"
	"encoding/binary"
	"hash/crc32"
	"io"
	"math"
	"slices"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
)

// A 2.0 external file (fileformat.FormatVersion2) holds the same body as a 1.0 file, then an
// output index, so a lookup of one output reads that output and not the whole file:
//
//	body     the extended transaction (tx) or utxopersister.UTXOWrapper bytes (outputs), unchanged
//	footer   outputCount u32 | stride u32 | outputsEnd u32 | entries u32 x ceil(outputCount/stride) | crc32c u32
//	trailer  footerPos u32 | footerLen u32
//
// Every number is little-endian and every position counts from the first byte of the body, which
// follows the file's 8-byte header. Entry i is where output i*stride starts. An outputs file
// leaves out the outputs it does not hold, so there entry i is where the first record with an
// index of i*stride or more starts. outputsEnd is where the outputs stop: a tx file's locktime, an
// outputs file's end of body. outputCount is a tx file's number of outputs, or an outputs file's
// highest record index plus one. The crc32c (Castagnoli) covers the footer bytes before it.
// footerPos is the body's length, and footerLen counts the footer including its crc.
//
// A reader of the whole file parses the body as it parses a 1.0 file. readBlob still reads the
// footer and trailer into memory with the body.

const (
	// outputIndexStride is how many outputs one index entry covers. A lookup parses forward at
	// most this many outputs from an entry. 64 outputs of a P2PKH fan-out are about 2.2 KB, inside
	// the one 16 KB record a read from mainnet-aero's external store costs at least. Each footer
	// records its stride and a reader refuses any other (parseOutputIndex), so a change here needs a
	// new format version: every 2.0 file already written would otherwise fault to a whole read.
	outputIndexStride = 64

	outputIndexTrailerBytes = 8

	// outputIndexFixedBytes is the footer without its entries: outputCount, stride, outputsEnd
	// and the crc.
	outputIndexFixedBytes = 16

	// maxOutputIndexSpanRead is the longest run of outputs between two entries a lookup reads in
	// one go. A longer run holds a large script, and the lookup then reads output by output, so
	// it never reads a script it does not want.
	maxOutputIndexSpanRead = 64 << 10

	// maxOutputHeaderBytes is an output's value and the longest script-length varint.
	maxOutputHeaderBytes = 8 + 9
)

var outputIndexCRCTable = crc32.MakeTable(crc32.Castagnoli)

// externalIndexCache bounds: indexes are small, so 32 MiB holds about 2,900 of a 182,701-output
// parent's, and a minute outlives a block's spends from one parent while still dropping the index
// of a parent nothing spends any more.
const (
	externalIndexCacheTTL      = time.Minute
	externalIndexCacheMaxBytes = 32 << 20
)

// outputIndexFor returns the footer and trailer a 2.0 file of fileType appends to body. ok is
// false when body cannot be indexed: it does not parse to its end, it is too long for a 4-byte
// position, or (an outputs file) its record indexes do not rise. The caller then writes a 1.0
// file, which every reader reads whole.
func outputIndexFor(fileType fileformat.FileType, body []byte) (index []byte, ok bool) {
	if uint64(len(body)) > math.MaxUint32 {
		return nil, false
	}

	var (
		entries           []uint32
		count, outputsEnd uint32
	)

	switch fileType {
	case fileformat.FileTypeTx:
		entries, count, outputsEnd, ok = txOutputIndexEntries(body, outputIndexStride)
	case fileformat.FileTypeOutputs:
		entries, count, outputsEnd, ok = outputsFileIndexEntries(body, outputIndexStride)
	default:
		return nil, false
	}

	if !ok {
		return nil, false
	}

	return encodeOutputIndex(count, outputIndexStride, outputsEnd, entries, uint32(len(body))), true //nolint:gosec // len(body) checked above
}

// writeExternalFile writes body, a transaction (fileformat.FileTypeTx) or an outputs-only
// UTXOWrapper (fileformat.FileTypeOutputs), to the external store as a 2.0 file: the body, then
// its output index, so a lookup of one output reads only that output. A body that cannot be
// indexed (outputIndexFor) is written as a 1.0 file, which every reader reads whole. The body is
// streamed in front of its index rather than copied beside it, since it can be hundreds of MB.
func (s *Store) writeExternalFile(ctx context.Context, txHash *chainhash.Hash, fileType fileformat.FileType, body []byte, opts ...options.FileOption) error {
	index, ok := outputIndexFor(fileType, body)
	if !ok {
		s.logger.Warnf("[writeExternalFile][%s] writing a 1.0 %s file, as its body of %d bytes cannot be indexed", txHash.String(), fileType, len(body))

		return s.externalStore.Set(ctx, txHash[:], fileType, body, opts...)
	}

	opts = append(slices.Clip(opts), options.WithFormatVersion(fileformat.FormatVersion2))
	reader := io.NopCloser(io.MultiReader(bytes.NewReader(body), bytes.NewReader(index)))

	return s.externalStore.SetFromReader(ctx, txHash[:], fileType, reader, opts...)
}

// txOutputIndexEntries walks a transaction, standard or extended, as txBlobOutputs parses it,
// and returns where every stride-th output starts. ok is false unless the walk ends exactly at
// the end of body.
func txOutputIndexEntries(body []byte, stride uint32) (entries []uint32, count, outputsEnd uint32, ok bool) {
	c := &blobCursor{blob: body}

	c.take(4)

	inputCount := c.varInt()
	extended := false

	var (
		outputCount     uint64
		haveOutputCount bool
	)

	if inputCount == 0 && !c.short {
		outputCount = c.varInt()
		haveOutputCount = true

		if outputCount == 0 && !c.short {
			lockTime := c.take(4)
			if lockTime != nil && binary.BigEndian.Uint32(lockTime) != 0xEF {
				// A transaction with neither inputs nor outputs.
				return nil, 0, uint32(c.pos - 4), !c.short && c.pos == len(body) //nolint:gosec // body is under 4 GiB
			}

			extended = true
			haveOutputCount = false
			inputCount = c.varInt()
		}
	}

	for i := uint64(0); i < inputCount && !c.short; i++ {
		c.take(36)
		c.take(c.varInt())
		c.take(4)

		if extended {
			c.take(8)
			c.take(c.varInt())
		}
	}

	if !haveOutputCount {
		outputCount = c.varInt()
	}

	if c.short || outputCount > uint64(c.remaining())/minOutputBytes {
		return nil, 0, 0, false
	}

	entries = make([]uint32, 0, (outputCount+uint64(stride)-1)/uint64(stride))

	for i := uint64(0); i < outputCount && !c.short; i++ {
		if i%uint64(stride) == 0 {
			entries = append(entries, uint32(c.pos)) //nolint:gosec // body is under 4 GiB
		}

		c.take(8)
		c.take(c.varInt())
	}

	outputsEnd = uint32(c.pos) //nolint:gosec // body is under 4 GiB

	c.take(4)

	if c.short || c.pos != len(body) {
		return nil, 0, 0, false
	}

	return entries, uint32(outputCount), outputsEnd, true //nolint:gosec // outputCount is under the body length
}

// outputsFileIndexEntries walks an outputs-only body (utxopersister.UTXOWrapper: txid, height,
// record count, then the records) and returns, for each run of stride output indexes, where its
// first record starts. A run with no record points at the next record, or at the end of the body.
// ok is false unless every record index is higher than the one before and the walk ends exactly
// at the end of body.
func outputsFileIndexEntries(body []byte, stride uint32) (entries []uint32, count, outputsEnd uint32, ok bool) {
	c := &blobCursor{blob: body}

	c.take(32)
	c.take(4)

	countBytes := c.take(4)
	if c.short {
		return nil, 0, 0, false
	}

	records := uint64(binary.LittleEndian.Uint32(countBytes))
	if records > uint64(c.remaining())/outputsRecordBytes {
		return nil, 0, 0, false
	}

	var last int64 = -1

	for i := uint64(0); i < records; i++ {
		start := c.pos

		record := c.take(outputsRecordBytes)
		if record == nil {
			return nil, 0, 0, false
		}

		index := int64(binary.LittleEndian.Uint32(record[0:4]))
		if index <= last {
			return nil, 0, 0, false
		}

		for int64(len(entries))*int64(stride) <= index {
			entries = append(entries, uint32(start)) //nolint:gosec // body is under 4 GiB
		}

		last = index

		c.take(uint64(binary.LittleEndian.Uint32(record[12:16])))
	}

	if c.short || c.pos != len(body) {
		return nil, 0, 0, false
	}

	return entries, uint32(last + 1), uint32(c.pos), true //nolint:gosec // last is a uint32 or -1; body is under 4 GiB
}

// encodeOutputIndex returns the footer and trailer for a body of bodyLen bytes.
func encodeOutputIndex(count, stride, outputsEnd uint32, entries []uint32, bodyLen uint32) []byte {
	footerLen := outputIndexFixedBytes + 4*len(entries)
	out := make([]byte, 0, footerLen+outputIndexTrailerBytes)

	out = binary.LittleEndian.AppendUint32(out, count)
	out = binary.LittleEndian.AppendUint32(out, stride)
	out = binary.LittleEndian.AppendUint32(out, outputsEnd)

	for _, entry := range entries {
		out = binary.LittleEndian.AppendUint32(out, entry)
	}

	out = binary.LittleEndian.AppendUint32(out, crc32.Checksum(out, outputIndexCRCTable))
	out = binary.LittleEndian.AppendUint32(out, bodyLen)
	out = binary.LittleEndian.AppendUint32(out, uint32(footerLen)) //nolint:gosec // footerLen is under the body length plus 16

	return out
}

// outputIndex is a 2.0 file's parsed footer.
type outputIndex struct {
	count      uint32
	stride     uint32
	outputsEnd uint32
	entries    []uint32

	// payloadSize is the size of the file after its header, so a cached index is used only for a
	// file of the same size.
	payloadSize int64
}

// heldBytes is about how many bytes ix keeps live, its weight in externalIndexCache.
func (ix *outputIndex) heldBytes() int64 {
	return 64 + 4*int64(cap(ix.entries))
}

// span returns where the run of outputs holding vout starts and ends. ok is false when the file
// has no output at vout or beyond.
func (ix *outputIndex) span(vout uint32) (start, end uint32, ok bool) {
	if vout >= ix.count {
		return 0, 0, false
	}

	group := vout / ix.stride
	start = ix.entries[group]
	end = ix.outputsEnd

	if int(group)+1 < len(ix.entries) {
		end = ix.entries[group+1]
	}

	return start, end, true
}

// parseOutputIndex parses the trailer of a payload of payloadSize bytes, then the footer it
// points at, read through readAt. Any inconsistency is a storage error: the file is corrupt. An
// index of more than maxCount outputs is refused: a footer longer than such an index before it is
// read, and a larger count after. maxCount is maxExternalOutputCount, the bound the whole read of an
// outputs file applies (outputsBlobOutputs). The whole read of a tx file (txBlobOutputs) has no such
// bound, so a tx file of more outputs is refused here and read whole, with a warning each time a
// lookup that is not answered from the whole-parent cache reaches this index.
// A stride other than outputIndexStride is refused once the footer is read.
func parseOutputIndex(readAt func(pos int64, n int) ([]byte, error), payloadSize int64, maxCount uint64) (*outputIndex, error) {
	if payloadSize < outputIndexFixedBytes+outputIndexTrailerBytes {
		return nil, errors.NewStorageError("output index: payload of %d bytes is too short for an index", payloadSize)
	}

	trailer, err := readAt(payloadSize-outputIndexTrailerBytes, outputIndexTrailerBytes)
	if err != nil {
		return nil, errors.NewStorageError("output index: could not read the trailer", err)
	}

	footerPos := int64(binary.LittleEndian.Uint32(trailer[0:4]))
	footerLen := int64(binary.LittleEndian.Uint32(trailer[4:8]))

	if footerLen < outputIndexFixedBytes || footerLen%4 != 0 || footerPos+footerLen+outputIndexTrailerBytes != payloadSize {
		return nil, errors.NewStorageError("output index: trailer gives a footer of %d bytes at %d in a payload of %d bytes", footerLen, footerPos, payloadSize)
	}

	if maxFooterLen := outputIndexFixedBytes + 4*((maxCount+outputIndexStride-1)/outputIndexStride); uint64(footerLen) > maxFooterLen {
		return nil, errors.NewStorageError("output index: footer of %d bytes is longer than an index of %d outputs", footerLen, maxCount)
	}

	footer, err := readAt(footerPos, int(footerLen))
	if err != nil {
		return nil, errors.NewStorageError("output index: could not read the footer", err)
	}

	body := footer[:footerLen-4]
	if crc := binary.LittleEndian.Uint32(footer[footerLen-4:]); crc != crc32.Checksum(body, outputIndexCRCTable) {
		return nil, errors.NewStorageError("output index: footer checksum does not match")
	}

	ix := &outputIndex{
		count:       binary.LittleEndian.Uint32(body[0:4]),
		stride:      binary.LittleEndian.Uint32(body[4:8]),
		outputsEnd:  binary.LittleEndian.Uint32(body[8:12]),
		payloadSize: payloadSize,
	}

	if ix.stride != outputIndexStride {
		return nil, errors.NewStorageError("output index: stride is %d, not %d", ix.stride, outputIndexStride)
	}

	if uint64(ix.count) > maxCount {
		return nil, errors.NewStorageError("output index: %d outputs, more than the %d this node reads", ix.count, maxCount)
	}

	if int64(ix.outputsEnd) > footerPos {
		return nil, errors.NewStorageError("output index: outputs end at %d, past the body's %d bytes", ix.outputsEnd, footerPos)
	}

	entryCount := (int64(footerLen) - outputIndexFixedBytes) / 4
	if want := (int64(ix.count) + int64(ix.stride) - 1) / int64(ix.stride); entryCount != want {
		return nil, errors.NewStorageError("output index: %d entries for %d outputs at stride %d, want %d", entryCount, ix.count, ix.stride, want)
	}

	ix.entries = make([]uint32, entryCount)

	var previous uint32

	for i := range ix.entries {
		entry := binary.LittleEndian.Uint32(body[12+4*i:])
		if entry < previous || entry > ix.outputsEnd {
			return nil, errors.NewStorageError("output index: entry %d at %d is out of order or past the outputs", i, entry)
		}

		ix.entries[i] = entry
		previous = entry
	}

	return ix, nil
}

// spanBytes returns n bytes at pos of the file's body.
type spanBytes func(pos uint32, n uint32) ([]byte, error)

// txOutputInSpan returns output skip of the run of tx outputs that starts at start and ends at
// end. The script is copied, so the output holds nothing of read's buffer.
func txOutputInSpan(read spanBytes, start, end uint32, skip uint32) (*bt.Output, error) {
	pos := uint64(start)

	for i := uint32(0); ; i++ {
		if pos+minOutputBytes > uint64(end) {
			return nil, errors.NewStorageError("output index: output %d of a run starts at %d, past its end at %d", i, pos, end)
		}

		header, err := read(uint32(pos), uint32(min(maxOutputHeaderBytes, uint64(end)-pos))) //nolint:gosec // pos is under end
		if err != nil {
			return nil, err
		}

		c := &blobCursor{blob: header}
		satoshis := c.take(8)
		scriptLen := c.varInt()

		if c.short {
			return nil, errors.NewStorageError("output index: output %d of a run is truncated", i)
		}

		scriptStart := pos + uint64(c.pos)
		if scriptLen > uint64(end)-scriptStart {
			return nil, errors.NewStorageError("output index: output %d of a run has a script of %d bytes, past the run's end", i, scriptLen)
		}

		if i == skip {
			script, err := read(uint32(scriptStart), uint32(scriptLen)) //nolint:gosec // within the run
			if err != nil {
				return nil, err
			}

			locking := bscript.Script(slices.Clone(script))

			return &bt.Output{Satoshis: binary.LittleEndian.Uint64(satoshis), LockingScript: &locking}, nil
		}

		pos = scriptStart + scriptLen
	}
}

// outputsRecordInSpan returns the record for output vout in the run of records that starts at
// start and ends at end, or nil when the run holds none. Every record in the run must have an
// index in [first, first+stride) and above the record before it.
func outputsRecordInSpan(read spanBytes, start, end, first, stride, vout uint32) (*bt.Output, error) {
	pos := uint64(start)
	previous := int64(first) - 1

	for pos < uint64(end) {
		if pos+outputsRecordBytes > uint64(end) {
			return nil, errors.NewStorageError("output index: record at %d is truncated", pos)
		}

		record, err := read(uint32(pos), outputsRecordBytes) //nolint:gosec // pos is under end
		if err != nil {
			return nil, err
		}

		index := int64(binary.LittleEndian.Uint32(record[0:4]))
		if index <= previous || index >= int64(first)+int64(stride) {
			return nil, errors.NewStorageError("output index: record at %d has index %d, outside its run of %d from %d or out of order", pos, index, stride, first)
		}

		scriptLen := uint64(binary.LittleEndian.Uint32(record[12:16]))
		scriptStart := pos + outputsRecordBytes

		if scriptLen > uint64(end)-scriptStart {
			return nil, errors.NewStorageError("output index: record at %d has a script past the run's end", pos)
		}

		if index > int64(vout) {
			return nil, nil
		}

		if index == int64(vout) {
			script, err := read(uint32(scriptStart), uint32(scriptLen)) //nolint:gosec // within the run
			if err != nil {
				return nil, err
			}

			locking := bscript.Script(slices.Clone(script))

			return &bt.Output{Satoshis: binary.LittleEndian.Uint64(record[4:12]), LockingScript: &locking}, nil
		}

		previous = index
		pos = scriptStart + scriptLen
	}

	return nil, nil
}

// payloadReader reads a blob by position, counting from the first byte after its header.
type payloadReader struct {
	rs    io.ReadSeeker
	start int64
	size  int64
}

// openPayload returns a positional reader of r's payload and the header before it. ok is false
// when r cannot seek, or its header is not in front of its position: a reader from a remote or
// long-term store, which a lookup reads whole. The payload reader is returned whenever r may have
// moved, so the caller can put r back at payload.start.
func openPayload(r io.Reader) (_ *payloadReader, _ fileformat.Header, ok bool) {
	rs, isSeeker := r.(io.ReadSeeker)
	if !isSeeker {
		return nil, fileformat.Header{}, false
	}

	start, err := rs.Seek(0, io.SeekCurrent)
	if err != nil || start < 8 {
		return nil, fileformat.Header{}, false
	}

	p := &payloadReader{rs: rs, start: start}

	end, err := rs.Seek(0, io.SeekEnd)
	if err != nil || end < start {
		return p, fileformat.Header{}, false
	}

	p.size = end - start

	magic, err := p.readAt(-8, 8)
	if err != nil {
		return p, fileformat.Header{}, false
	}

	header, err := fileformat.ReadHeaderFromBytes(magic)
	if err != nil {
		return p, fileformat.Header{}, false
	}

	return p, header, true
}

// readAt reads n bytes at pos of the payload; pos may be negative to read the header.
func (p *payloadReader) readAt(pos int64, n int) ([]byte, error) {
	if pos+p.start < 0 || n < 0 || pos+int64(n) > p.size {
		return nil, errors.NewStorageError("read of %d bytes at %d is outside a payload of %d bytes", n, pos, p.size)
	}

	if _, err := p.rs.Seek(p.start+pos, io.SeekStart); err != nil {
		return nil, errors.NewStorageError("could not seek to %d", pos, err)
	}

	buf := make([]byte, n)
	if _, err := io.ReadFull(p.rs, buf); err != nil {
		return nil, errors.NewStorageError("could not read %d bytes at %d", n, pos, err)
	}

	return buf, nil
}

// externalIndexKey keys externalIndexCache. A tx and an outputs file of one transaction have
// different bodies, so different indexes.
type externalIndexKey struct {
	txid     chainhash.Hash
	fileType fileformat.FileType
}

// indexedOutputs is what a 2.0 file gave for the outputs one batch asks of a parent: each index
// asked for, with nil where the file holds no output. Nothing here is checked yet: see
// checkIndexedOutputs.
type indexedOutputs map[uint32]*bt.Output

// openedExternal is an external file a lookup opened and did not read by position, handed to
// the whole read so the file is not opened twice. reader is at the start of the body.
type openedExternal struct {
	reader   io.ReadCloser
	fileType fileformat.FileType
}

// close closes the reader, when there is one.
func (o *openedExternal) close() {
	if o != nil {
		_ = o.reader.Close()
	}
}

// readIndexedOutputs reads outputs vouts of previousTxHash from its external file when that is a
// 2.0 file this store can read by position. handled is false when it is not: a 1.0 file, a reader
// that cannot seek, or a file that cannot be opened. The caller then reads the parent whole, as
// it did before 2.0 files, from opened when it is set (the caller closes it), which also reports
// any open failure. Once handled, err is a fault in the 2.0 file.
func (s *Store) readIndexedOutputs(ctx context.Context, previousTxHash chainhash.Hash, vouts []uint32) (outputs indexedOutputs, handled bool, opened *openedExternal, err error) {
	fileType := fileformat.FileTypeTx

	reader, err := s.externalStore.GetIoReader(ctx, previousTxHash[:], fileType)
	if err != nil {
		if !errors.Is(err, errors.ErrNotFound) {
			return nil, false, nil, nil
		}

		fileType = fileformat.FileTypeOutputs

		if reader, err = s.externalStore.GetIoReader(ctx, previousTxHash[:], fileType); err != nil {
			return nil, false, nil, nil
		}
	}

	payload, header, ok := openPayload(reader)
	if !ok || header.FileType() != fileType || !header.HasOutputIndex() {
		// Hand the file on at the start of its body, where GetIoReader left it.
		if payload != nil {
			if _, seekErr := payload.rs.Seek(payload.start, io.SeekStart); seekErr != nil {
				_ = reader.Close()

				return nil, false, nil, nil
			}
		}

		return nil, false, &openedExternal{reader: reader, fileType: fileType}, nil
	}

	defer reader.Close()

	ix, err := s.externalOutputIndex(previousTxHash, fileType, payload)
	if err != nil {
		return nil, true, nil, errors.NewStorageError("[readIndexedOutputs][%s] %s file", previousTxHash.String(), fileType, err)
	}

	outputs, err = readOutputsByIndex(payload, ix, fileType, vouts)
	if err != nil {
		return nil, true, nil, errors.NewStorageError("[readIndexedOutputs][%s] %s file", previousTxHash.String(), fileType, err)
	}

	return outputs, true, nil, nil
}

// externalOutputIndex returns the index of the open 2.0 file, from externalIndexCache when it
// holds one for a file of the same size.
func (s *Store) externalOutputIndex(txid chainhash.Hash, fileType fileformat.FileType, payload *payloadReader) (*outputIndex, error) {
	parse := func() (*outputIndex, error) {
		return parseOutputIndex(payload.readAt, payload.size, maxExternalOutputCount(s.settings))
	}

	if s.externalIndexCache == nil {
		return parse()
	}

	ix, err := s.externalIndexCache.GetOrSet(externalIndexKey{txid: txid, fileType: fileType}, func() (*outputIndex, bool, error) {
		ix, err := parse()
		return ix, err == nil, err
	})
	if err != nil {
		return nil, err
	}

	if ix.payloadSize != payload.size {
		// A cached index of a file that has since been replaced by one of another size.
		return parse()
	}

	return ix, nil
}

// readOutputsByIndex reads each of vouts from payload through ix, one read per run of outputs
// that holds any of them.
func readOutputsByIndex(payload *payloadReader, ix *outputIndex, fileType fileformat.FileType, vouts []uint32) (indexedOutputs, error) {
	sorted := slices.Clone(vouts)
	slices.Sort(sorted)
	sorted = slices.Compact(sorted)

	outputs := make(indexedOutputs, len(sorted))

	var (
		read               spanBytes
		readStart, readEnd uint32
		haveRun            bool
	)

	for _, vout := range sorted {
		start, end, ok := ix.span(vout)
		if !ok {
			outputs[vout] = nil
			continue
		}

		if !haveRun || start != readStart || end != readEnd {
			read = runReader(payload, start, end)
			readStart, readEnd, haveRun = start, end, true
		}

		first := vout - vout%ix.stride

		var (
			output *bt.Output
			err    error
		)

		if fileType == fileformat.FileTypeTx {
			output, err = txOutputInSpan(read, start, end, vout-first)
		} else {
			output, err = outputsRecordInSpan(read, start, end, first, ix.stride, vout)
		}

		if err != nil {
			return nil, err
		}

		outputs[vout] = output
	}

	return outputs, nil
}

// runReader returns the reads a lookup makes in the run of outputs from start to end. A run of
// up to maxOutputIndexSpanRead bytes is read once, on its first use; a longer one is read in the
// pieces asked for.
func runReader(payload *payloadReader, start, end uint32) spanBytes {
	if end-start > maxOutputIndexSpanRead {
		return func(pos, n uint32) ([]byte, error) {
			return payload.readAt(int64(pos), int(n))
		}
	}

	var run []byte

	return func(pos, n uint32) ([]byte, error) {
		if run == nil {
			var err error
			if run, err = payload.readAt(int64(start), int(end-start)); err != nil {
				return nil, err
			}
		}

		if pos < start || uint64(pos)+uint64(n) > uint64(end) {
			return nil, errors.NewStorageError("read of %d bytes at %d is outside the run %d to %d", n, pos, start, end)
		}

		return run[pos-start : pos-start+n], nil
	}
}

// externalOutputSource answers an external parent's outputs by index, nil for an index it has no
// output at: *externalOutputs for a parent read whole, indexedOutputs for one read by position.
type externalOutputSource interface {
	output(vout uint32) *bt.Output
	oncePerIndex() func(vout uint32) *bt.Output
}

// wholeParent returns outputs as an externalOutputSource, and nil when the read gave none, so a
// failed read is never taken for a parent with no outputs.
func wholeParent(outputs *externalOutputs) externalOutputSource {
	if outputs == nil {
		return nil
	}

	return outputs
}

func (o indexedOutputs) output(vout uint32) *bt.Output {
	return o[vout]
}

// oncePerIndex is output: the map already holds one output per index, which every lookup shares.
func (o indexedOutputs) oncePerIndex() func(vout uint32) *bt.Output {
	return o.output
}

// indexedParent is an external parent of one outpoint batch whose 2.0 file was read by position.
type indexedParent struct {
	txid           chainhash.Hash
	items          []*batchOutpoint
	outputs        indexedOutputs
	readErr        error
	creationHeight uint32
	heights        []uint32
	heightsErr     error
	lane           uint64
	coinbase       bool
}

// batchVouts returns every output index items ask of their parent.
func batchVouts(items []*batchOutpoint) []uint32 {
	vouts := make([]uint32, 0, len(items))

	for _, item := range items {
		if item.parent != nil {
			vouts = append(vouts, item.parent.Vout)
			continue
		}

		for _, input := range item.outpoints {
			vouts = append(vouts, input.PreviousTxOutIndex)
		}
	}

	return vouts
}

// indexedParentOutputs reads the outputs items ask of external parent txid by position, when
// its file is a 2.0 file (readIndexedOutputs). handled is false for a parent externalOutputsCache
// already holds whole, which answers without a read, and for one readIndexedOutputs does not
// handle; the caller then reads it whole, from opened when it is set.
func (s *Store) indexedParentOutputs(ctx context.Context, txid chainhash.Hash, creationHeight uint32, items []*batchOutpoint) (indexedOutputs, bool, *openedExternal, error) {
	if s.externalOutputsCache != nil {
		key := outpointsCacheKey{txid: txid, preGenesis: creationHeight < s.settings.ChainCfgParams.GenesisActivationHeight}
		if _, cached := s.externalOutputsCache.Get(key); cached {
			return nil, false, nil, nil
		}
	}

	outputs, handled, opened, err := s.readIndexedOutputs(ctx, txid, batchVouts(items))
	if handled {
		countExternalOutputRead("indexed")
	}

	return outputs, handled, opened, err
}

// utxoPage is one Aerospike record of a parent's utxo hashes: page 0 is the master record.
type utxoPage struct {
	txid chainhash.Hash
	page uint32
}

// utxoPageRead is what one page record gave: the utxo slots from offset first, or missing when
// the record or its utxos bin is absent, or err when it could not be read (its chunk of the batch
// was refused, or the record gave an error).
type utxoPageRead struct {
	first   uint32
	last    uint32
	slots   []interface{}
	missing bool
	err     error
}

// utxoSlotReadChunk is the most page records one batch read asks for. An Aerospike server refuses
// a batch over its batch-max-requests, 5,000 by default, and a batch of parents with many pages
// each can ask for more.
var utxoSlotReadChunk = 4000

// readUtxoSlots reads the utxo hash slots of every output parents read from their 2.0 files: from
// each page record, the range of slots those outputs fall in, in batches of at most
// utxoSlotReadChunk records. A page whose batch fails, or whose record gives an error, holds that
// error. err is only a key that cannot be built.
func (s *Store) readUtxoSlots(batchPolicy *aerospike.BatchPolicy, parents []*indexedParent) (map[utxoPage]*utxoPageRead, error) {
	batchSize := uint32(s.utxoBatchSize) //nolint:gosec // a positive setting
	pages := make(map[utxoPage]*utxoPageRead)

	for _, parent := range parents {
		if parent.readErr != nil {
			continue
		}

		for vout := range parent.outputs {
			key := utxoPage{txid: parent.txid, page: vout / batchSize}
			offset := vout % batchSize

			if read, ok := pages[key]; ok {
				read.first, read.last = min(read.first, offset), max(read.last, offset)
			} else {
				pages[key] = &utxoPageRead{first: offset, last: offset}
			}
		}
	}

	if len(pages) == 0 {
		return pages, nil
	}

	policy := util.GetAerospikeBatchReadPolicy(s.settings)
	records := make([]aerospike.BatchRecordIfc, 0, len(pages))
	order := make([]utxoPage, 0, len(pages))

	for page, read := range pages {
		key, err := aerospike.NewKey(s.namespace, s.setName, uaerospike.CalculateKeySourceInternal(&page.txid, page.page))
		if err != nil {
			return nil, errors.NewProcessingError("failed to init aerospike key for a utxo page", err)
		}

		records = append(records, aerospike.NewBatchReadOps(policy, key,
			aerospike.ListGetByIndexRangeCountOp(fields.Utxos.String(), int(read.first), int(read.last-read.first)+1, aerospike.ListReturnTypeValue)))
		order = append(order, page)
	}

	for start := 0; start < len(records); start += utxoSlotReadChunk {
		end := min(start+utxoSlotReadChunk, len(records))

		if err := s.batchOperate(batchPolicy, records[start:end]); err != nil {
			chunkErr := errors.NewStorageError("error reading %d utxo pages of external parents read by position", end-start, err)
			for _, page := range order[start:end] {
				pages[page].err = chunkErr
			}

			continue
		}

		s.readUtxoSlotResults(pages, order[start:end], records[start:end])
	}

	return pages, nil
}

// readUtxoSlotResults records what each record of one successful batch read gave for its page.
func (s *Store) readUtxoSlotResults(pages map[utxoPage]*utxoPageRead, order []utxoPage, records []aerospike.BatchRecordIfc) {
	for i, record := range records {
		read := pages[order[i]]
		result := record.BatchRec()

		switch {
		case result.Err != nil && errors.Is(result.Err, aerospike.ErrKeyNotFound):
			read.missing = true
		case result.Err != nil:
			read.err = errors.NewStorageError("error reading utxo page %d of %s", order[i].page, order[i].txid.String(), result.Err)
		case result.Record == nil:
			// No error and no record: the page was not answered, which says nothing about whether it exists.
			read.err = errors.NewStorageError("utxo page %d of %s gave neither a record nor an error", order[i].page, order[i].txid.String())
		default:
			slots, ok := result.Record.Bins[fields.Utxos.String()].([]interface{})
			if !ok {
				read.missing = true
				continue
			}

			read.slots = slots
		}
	}
}

// completeIndexedParents checks the outputs each parent's 2.0 file gave against the utxo hashes
// its records hold, read for every such parent of the batch at once, and answers the parent's
// items. A parent the check cannot settle is read whole, as a 1.0 file is (checkIndexedOutputs).
func (s *Store) completeIndexedParents(batchPolicy *aerospike.BatchPolicy, parents []*indexedParent) {
	if len(parents) == 0 {
		return
	}

	pages, pagesErr := s.readUtxoSlots(batchPolicy, parents)
	batchSize := uint32(s.utxoBatchSize) //nolint:gosec // a positive setting
	genesisHeight := s.settings.ChainCfgParams.GenesisActivationHeight

	for _, parent := range parents {
		var (
			source externalOutputSource
			err    = parent.readErr
			whole  bool
		)

		if err == nil && pagesErr != nil {
			err = pagesErr
		}

		if err == nil {
			// A page that could not be read leaves nothing to check the file's outputs against, and
			// the whole read does not need the record.
			if unreadErr := unreadPage(parent, pages, batchSize); unreadErr != nil {
				s.logger.Warnf("[completeIndexedParents][%s] a utxo page could not be read, so the parent is read whole: %v", parent.txid.String(), unreadErr)
				s.logMissingPages(parent, pages, batchSize)

				whole = true
			} else {
				source, whole = s.checkIndexedParent(parent, pages, batchSize, genesisHeight)
			}
		}

		if whole {
			countExternalOutputRead("indexed_reread_whole")

			source, err = s.rereadWhole(parent)
		}

		completeExternalItems(parent.items, parent.txid, source, err, parent.heights, parent.heightsErr, parent.lane, parent.coinbase)
	}
}

// unreadPage returns the error of a page parent asked for that could not be read, or nil.
func unreadPage(parent *indexedParent, pages map[utxoPage]*utxoPageRead, batchSize uint32) error {
	for vout := range parent.outputs {
		if read := pages[utxoPage{txid: parent.txid, page: vout / batchSize}]; read != nil && read.err != nil {
			return read.err
		}
	}

	return nil
}

// checkIndexedParent checks the outputs parent's 2.0 file gave against the utxo slots its pages
// hold (checkIndexedOutputs), and logs why when the parent has to be read whole.
func (s *Store) checkIndexedParent(parent *indexedParent, pages map[utxoPage]*utxoPageRead, batchSize, genesisHeight uint32) (externalOutputSource, bool) {
	slotOf := func(vout uint32) (slot interface{}, missing bool) {
		read := pages[utxoPage{txid: parent.txid, page: vout / batchSize}]
		if read.missing {
			return nil, true
		}

		if offset := vout%batchSize - read.first; int(offset) < len(read.slots) {
			return read.slots[offset], false
		}

		return nil, false
	}

	verified, whole, unsettled := checkIndexedOutputs(parent.txid, parent.outputs, slotOf, parent.creationHeight, genesisHeight)
	if !whole {
		return verified, false
	}

	// A stop at a missing page is logged by logMissingPages; any other stop is a slot that does not
	// hold a utxo hash, or the record and the file disagreeing on this output.
	if read := pages[utxoPage{txid: parent.txid, page: unsettled / batchSize}]; read != nil && !read.missing {
		if slot, _ := slotOf(unsettled); malformedUtxoSlot(slot) {
			s.logger.Warnf("[completeIndexedParents][%s] the utxo slot of output %d is malformed, so the parent is read whole", parent.txid.String(), unsettled)
		} else {
			s.logger.Warnf("[completeIndexedParents][%s] output %d of the 2.0 file and its utxo slot disagree, so the parent is read whole", parent.txid.String(), unsettled)
		}
	}

	s.logMissingPages(parent, pages, batchSize)

	return nil, true
}

// malformedUtxoSlot reports whether slot is set but does not start with a utxo hash.
func malformedUtxoSlot(slot interface{}) bool {
	if slot == nil {
		return false
	}

	stored, ok := slot.([]byte)

	return !ok || len(stored) < chainhash.HashSize
}

// rereadWhole reads parent whole after its indexed read could not be settled, under a context
// cancelled once every caller waiting for the parent has cancelled.
func (s *Store) rereadWhole(parent *indexedParent) (externalOutputSource, error) {
	ctx, stop := s.externalOutpointReadContext(parent.items)
	defer stop()

	outputs, err := s.externalParentOutputs(ctx, parent.txid, parent.creationHeight)

	return wholeParent(outputs), err
}

// logMissingPages logs each page record a parent's lookup asked for and found missing, once the
// check is done, so the level does not depend on which index the check reached first. A page where
// the file gave an output asked for may have lost data, and is a warning. A page asked for only at
// indexes the file has no output at is usually a bad outpoint from the network, and is logged at
// debug.
func (s *Store) logMissingPages(parent *indexedParent, pages map[utxoPage]*utxoPageRead, batchSize uint32) {
	missing := make(map[uint32]bool)

	for vout, output := range parent.outputs {
		if read := pages[utxoPage{txid: parent.txid, page: vout / batchSize}]; read != nil && read.missing {
			missing[vout/batchSize] = missing[vout/batchSize] || output != nil
		}
	}

	for page, hasOutput := range missing {
		logf := s.logger.Debugf
		if hasOutput {
			logf = s.logger.Warnf
		}

		logf("[completeIndexedParents][%s] page record %d or its utxos bin is missing, so the parent is read whole", parent.txid.String(), page)
	}
}

// checkIndexedOutputs checks the outputs a 2.0 file gave against the record's utxo slots, which
// slotOf returns for an index: the slot (nil for none), or missing when the page record or its
// utxos bin is absent. The record decides which outputs exist and the file supplies only their
// bytes:
//
//   - an output the era rule keeps (as readExternalOutputs applies it) is verified when its slot
//     holds the utxo hash of exactly that output;
//   - an index with no output, or whose output the era rule drops, answers no output when its
//     slot is empty too.
//
// Any other combination, a missing page or a malformed slot, is one the check cannot settle: whole
// is true, unsettled is the output index it stopped at, and the caller reads the parent whole, which
// gives the answer a 1.0 file gives. A slot whose hash differs is one of these, since a reassigned
// output's slot holds its new owner's hash. So a changed output in an outputs file gets the answer a 1.0
// outputs file with the same change gives.
func checkIndexedOutputs(txid chainhash.Hash, outputs indexedOutputs, slotOf func(vout uint32) (interface{}, bool),
	creationHeight, genesisHeight uint32) (verified indexedOutputs, whole bool, unsettled uint32) {
	verified = make(indexedOutputs, len(outputs))

	var scratch []byte

	for vout, output := range outputs {
		slot, missing := slotOf(vout)
		if missing {
			return nil, true, vout
		}

		kept := output != nil && utxo.ShouldStoreScriptAsUTXO(*output.LockingScript, creationHeight, genesisHeight)

		if slot == nil {
			if kept {
				return nil, true, vout
			}

			verified[vout] = nil

			continue
		}

		stored, ok := slot.([]byte)
		if !ok || len(stored) < chainhash.HashSize || !kept {
			return nil, true, vout
		}

		var (
			hash chainhash.Hash
			err  error
		)

		if hash, scratch, err = util.UTXOHashInto(scratch, &txid, vout, output.LockingScript, output.Satoshis); err != nil || !bytes.Equal(hash[:], stored[:chainhash.HashSize]) {
			return nil, true, vout
		}

		verified[vout] = output
	}

	return verified, false, 0
}

// countExternalOutputRead counts one external parent read on path, once the store's metrics exist.
func countExternalOutputRead(path string) {
	if prometheusExternalOutputReads != nil {
		prometheusExternalOutputReads.WithLabelValues(path).Inc()
	}
}
