package seeder

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"hash"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/utxopersister"
	"github.com/klauspost/compress/zstd"
)

// compressedUTXOSetExtension marks a UTXO set compressed with zstd. The path
// is either one .zst file or a directory of .zst pieces, read in name order.
// A concatenation of zstd frames is one valid zstd stream, so a snapshot cut
// into byte ranges and compressed range by range decodes back to the original.
const compressedUTXOSetExtension = ".zst"

// zstdDecoderConcurrency is how many blocks a zstd stream decoder keeps in
// flight; 1 decodes synchronously on the reading goroutine. On a 4 GiB slice
// of the mainnet set, one synchronous decoder ran at 1.8 GB/s and four async
// ones at 1.2 GB/s, both far above the import's own rate (about 53 MB/s into
// PostgreSQL), so the default is the faster and simpler one.
var zstdDecoderConcurrency = 1

// findUTXOSet returns the path of the UTXO set for hash in inputDir: the plain
// <hash>.utxo-set, or <hash>.utxo-set.zst as a file or a directory of pieces.
// When neither exists it returns the plain path, so the caller reports that
// name as missing. Both at once is refused: the seed would read one and the
// operator could not tell which. A path that exists but cannot be checked is an
// error, not an absence.
func findUTXOSet(inputDir, hash string) (string, error) {
	plain := filepath.Join(inputDir, hash+".utxo-set")
	compressed := plain + compressedUTXOSetExtension

	plainExists, err := pathExists(plain)
	if err != nil {
		return "", err
	}

	compressedExists, err := pathExists(compressed)
	if err != nil {
		return "", err
	}

	switch {
	case plainExists && compressedExists:
		return "", errors.NewConfigurationError("both %s and %s exist; remove one so the seed reads the UTXO set you meant", plain, compressed)
	case compressedExists:
		return compressed, nil
	default:
		return plain, nil
	}
}

// pathExists reports whether path exists; any failure other than its absence is an error.
func pathExists(path string) (bool, error) {
	_, err := os.Stat(path)

	switch {
	case err == nil:
		return true, nil
	case os.IsNotExist(err):
		return false, nil
	default:
		return false, errors.NewStorageError("cannot check %s", path, err)
	}
}

// isCompressedUTXOSet reports whether path names a zstd-compressed UTXO set.
func isCompressedUTXOSet(path string) bool {
	return strings.HasSuffix(path, compressedUTXOSetExtension)
}

// uncompressedUTXOSetPath returns the name the UTXO set at path has when
// uncompressed. Its checksum sidecar sits at that name plus ".sha256" and
// hashes the uncompressed bytes.
func uncompressedUTXOSetPath(path string) string {
	return strings.TrimSuffix(path, compressedUTXOSetExtension)
}

// utxoSetPieces returns the zstd files of the compressed UTXO set at path in
// stream order: path itself when it is a file, otherwise every *.zst file in
// the directory, sorted by name. Other files, such as a fetch's unfinished
// .part files, are ignored. Every piece name must have the same length, so
// that name order is numeric order for zero-padded numbers: piece_10000.zst
// would otherwise sort before piece_1001.zst. Nothing here notices a missing
// piece: one that removes records is caught later by the footer counts or the
// checksum.
//
// Every piece must be a regular file. Each import pass opens the pieces itself,
// and two passes on one named pipe would split its bytes between them; a pipe
// can also block a read that cancellation cannot reach. A pipe goes under the
// plain <hash>.utxo-set name instead, which the import checks for itself.
func utxoSetPieces(path string) ([]string, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, errors.NewStorageError("failed to open compressed UTXO set %s", path, err)
	}

	if !info.IsDir() {
		if !info.Mode().IsRegular() {
			return nil, errors.NewConfigurationError("compressed UTXO set %s is not a regular file; a named pipe must use the plain .utxo-set name", path)
		}

		return []string{path}, nil
	}

	entries, err := os.ReadDir(path) // sorted by name
	if err != nil {
		return nil, errors.NewStorageError("failed to list the pieces of %s", path, err)
	}

	var pieces []string

	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), compressedUTXOSetExtension) {
			continue
		}

		piece := filepath.Join(path, e.Name())

		pieceInfo, err := os.Stat(piece)
		if err != nil {
			return nil, errors.NewStorageError("failed to open UTXO set piece %s", piece, err)
		}

		if !pieceInfo.Mode().IsRegular() {
			return nil, errors.NewConfigurationError("UTXO set piece %s is not a regular file; a named pipe must use the plain .utxo-set name", piece)
		}

		if len(pieces) > 0 && len(e.Name()) != len(filepath.Base(pieces[0])) {
			return nil, errors.NewConfigurationError("UTXO set pieces %s and %s in %s have names of different lengths; pieces are read in name order, so zero-pad their numbers to one width", filepath.Base(pieces[0]), e.Name(), path)
		}

		pieces = append(pieces, piece)
	}

	if len(pieces) == 0 {
		return nil, errors.NewProcessingError("compressed UTXO set directory %s holds no *%s pieces", path, compressedUTXOSetExtension)
	}

	return pieces, nil
}

// openRegularFile opens path without blocking and refuses anything but a
// regular file. utxoSetPieces checked the type earlier, but a piece replaced by
// a named pipe since then would otherwise block this open beyond any cancel.
// O_NONBLOCK changes nothing for a regular file's reads.
func openRegularFile(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, errors.NewStorageError("failed to open UTXO set piece %s", path, err)
	}

	info, err := f.Stat()
	if err == nil && !info.Mode().IsRegular() {
		err = errors.NewConfigurationError("UTXO set piece %s is not a regular file; a named pipe must use the plain .utxo-set name", path)
	}

	if err != nil {
		_ = f.Close()
		return nil, err
	}

	return f, nil
}

// pieceReader reads files one after another, with one open at a time.
type pieceReader struct {
	pieces []string
	cur    *os.File
}

func (p *pieceReader) Read(b []byte) (int, error) {
	for {
		if p.cur == nil {
			if len(p.pieces) == 0 {
				return 0, io.EOF
			}

			f, err := openRegularFile(p.pieces[0])
			if err != nil {
				return 0, err
			}

			p.cur, p.pieces = f, p.pieces[1:]
		}

		// An *os.File reports io.EOF only from a read that returned no bytes.
		n, err := p.cur.Read(b)
		if err == io.EOF {
			_ = p.cur.Close()
			p.cur = nil

			continue
		}

		return n, err
	}
}

func (p *pieceReader) Close() error {
	if p.cur == nil {
		return nil
	}

	err := p.cur.Close()
	p.cur = nil

	return err
}

const (
	// readAheadBlockSize is how many bytes one readAhead block holds.
	readAheadBlockSize = 1 << 20

	// readAheadBlocks is how many blocks one readAhead owns, in all states:
	// filled and waiting, being filled, being read. A compressed set runs two
	// readAheads, one for the decompressed bytes and one behind the checksum, and
	// an import runs two passes at the default utxostore_utxoBatchSize, so the
	// blocks hold up to 4 x 1 MiB x 2 x 2 = 16 MiB.
	readAheadBlocks = 4

	// readAheadMaxEmptyReads is how many reads in a row may return no bytes and
	// no error before the source is reported as making no progress, as bufio does.
	readAheadMaxEmptyReads = 100
)

// readAheadBlock is one filled block, and the error that ended the source after it.
type readAheadBlock struct {
	buf []byte
	n   int
	err error
}

// readAhead reads its source on a goroutine of its own, into blocks, so a
// consumer that is busy elsewhere finds the next bytes ready. Blocks pass
// between the goroutine and the consumer over two channels and are reused, so
// the memory is fixed: see readAheadBlocks.
//
// The source's error, io.EOF included, reaches the consumer unchanged, after
// every byte read before it, and again on every later Read. The goroutine
// waits on nothing but the source's own Read, the two channels and stop.
type readAhead struct {
	src  io.Reader
	free chan []byte // blocks the goroutine may fill
	full chan readAheadBlock
	stop chan struct{}
	done chan struct{} // closed once the goroutine has ended

	closeOnce sync.Once
	made      int // blocks made so far; the goroutine only

	// The consumer's side, used only by Read.
	cur    []byte // the unread bytes of the current block
	curBuf []byte // the current block, to give back once cur is empty
	sticky error  // the source's error, once its block has been read
}

func newReadAhead(src io.Reader) *readAhead {
	r := &readAhead{
		src:  src,
		free: make(chan []byte, readAheadBlocks),
		full: make(chan readAheadBlock, readAheadBlocks),
		stop: make(chan struct{}),
		done: make(chan struct{}),
	}

	go func() {
		r.loop()
		close(r.done)
	}()

	return r
}

// nextBlock returns an empty block, making one while fewer than readAheadBlocks
// exist, or false when Close has been called. Blocks are made on demand, so a
// stream read for its first bytes only does not allocate them all.
func (r *readAhead) nextBlock() ([]byte, bool) {
	select {
	case buf := <-r.free:
		return buf, true
	default:
	}

	if r.made < readAheadBlocks {
		r.made++

		return make([]byte, readAheadBlockSize), true
	}

	select {
	case buf := <-r.free:
		return buf, true
	case <-r.stop:
		return nil, false
	}
}

// fill reads the source into buf until buf is full or the source fails, so
// every block but the last is full. It returns the bytes read and the error
// that ended the read, if any. io.ReadFull is not used: it turns the source's
// io.EOF into io.ErrUnexpectedEOF, and the consumer tells those apart.
func (r *readAhead) fill(buf []byte) (int, error) {
	n, empty := 0, 0

	for n < len(buf) {
		select {
		case <-r.stop:
			return n, os.ErrClosed
		default:
		}

		read, err := r.src.Read(buf[n:])
		n += read

		if err != nil {
			return n, err
		}

		if read > 0 {
			empty = 0
			continue
		}

		if empty++; empty >= readAheadMaxEmptyReads {
			return n, io.ErrNoProgress
		}
	}

	return n, nil
}

func (r *readAhead) loop() {
	for {
		select {
		case <-r.stop:
			return
		default:
		}

		buf, ok := r.nextBlock()
		if !ok {
			return
		}

		n, err := r.fill(buf)

		select {
		case r.full <- readAheadBlock{buf: buf, n: n, err: err}:
		case <-r.stop:
			return
		}

		if err != nil {
			return
		}
	}
}

// Read copies from the current block, taking the next one when it is empty. It
// returns the source's error after the last byte before it, and again on every
// later call. After Close it returns os.ErrClosed without blocking, and a Read
// that is waiting for a block when Close is called returns it too.
func (r *readAhead) Read(p []byte) (int, error) {
	select {
	case <-r.stop:
		return 0, os.ErrClosed
	default:
	}

	if len(p) == 0 {
		return 0, nil
	}

	for len(r.cur) == 0 {
		if r.curBuf != nil {
			r.free <- r.curBuf // never blocks: only readAheadBlocks blocks exist
			r.curBuf = nil
		}

		if r.sticky != nil {
			return 0, r.sticky
		}

		select {
		case blk := <-r.full:
			r.cur, r.curBuf, r.sticky = blk.buf[:blk.n], blk.buf, blk.err
		case <-r.stop:
			return 0, os.ErrClosed
		}
	}

	n := copy(p, r.cur)
	r.cur = r.cur[n:]

	return n, nil
}

// Close stops the goroutine and waits until it has ended, so nothing it reads
// from is in use afterwards. It is safe to call at any moment and more than once.
func (r *readAhead) Close() error {
	r.closeOnce.Do(func() { close(r.stop) })

	<-r.done

	return nil
}

// utxoSetDecoder keeps the decoder's terminal error even when the record
// reader treats io.ErrUnexpectedEOF as the snapshot footer boundary. err is
// written by whichever goroutine reads the decoder, which is a readAhead's
// goroutine in a stream, so a reader may look at it only after it has seen the
// end of the stream: the end reaches it over the readAhead's channel, after the
// write.
type utxoSetDecoder struct {
	decoder *zstd.Decoder
	err     error
}

func (d *utxoSetDecoder) Read(b []byte) (int, error) {
	n, err := d.decoder.Read(b)
	if err != nil {
		d.err = err
	}

	return n, err
}

// utxoSetStream reads the uncompressed bytes of a UTXO set, from a plain file
// or through a zstd decoder, optionally hashing every byte it reads.
//
// A compressed set is decompressed on one goroutine and, when hashed, checksummed
// on a second, each ahead of the goroutine that cuts the records out, so the
// three run side by side. A plain file is read on the caller's goroutine, as it
// can be a named pipe, whose blocked read cannot be stopped.
type utxoSetStream struct {
	reader  *bufio.Reader
	file    *os.File // the plain file, so the footer can be read by seeking; nil when compressed
	close   func() error
	decoder *utxoSetDecoder // nil for a plain file
	sum     hash.Hash       // nil unless the stream is being hashed
	stages  []*readAhead    // innermost first; empty for a plain file
}

// openUTXOSetStream opens the UTXO set at path (see findUTXOSet). With hashIt,
// every byte of the stream is also fed to a SHA-256 for verify. For a compressed
// set the bytes flow
//
//	pieces -> zstd decoder -> readAhead -> (hashing) SHA-256 -> readAhead -> bufio
//
// where each readAhead's goroutine runs everything before its arrow.
func openUTXOSetStream(path string, hashIt bool) (*utxoSetStream, error) {
	s := &utxoSetStream{}

	var src io.Reader

	if isCompressedUTXOSet(path) {
		pieces, err := utxoSetPieces(path)
		if err != nil {
			return nil, err
		}

		pr := &pieceReader{pieces: pieces}

		dec, err := zstd.NewReader(pr, zstd.WithDecoderConcurrency(zstdDecoderConcurrency))
		if err != nil {
			return nil, errors.NewProcessingError("failed to start the zstd decoder for %s", path, err)
		}

		s.decoder = &utxoSetDecoder{decoder: dec}
		s.close = func() error {
			dec.Close()
			return pr.Close()
		}

		decompressed := newReadAhead(s.decoder)
		s.stages = append(s.stages, decompressed)
		src = decompressed

		if hashIt {
			// The outer goroutine hashes what the inner one decompressed. It writes
			// s.sum up to the end of the stream, and verify reads it only once the
			// reader has seen that end, which arrives after the last write.
			s.sum = sha256.New()
			checksummed := newReadAhead(io.TeeReader(decompressed, s.sum))
			s.stages = append(s.stages, checksummed)
			src = checksummed
		}
	} else {
		f, err := os.Open(path)
		if err != nil {
			return nil, errors.NewStorageError("failed to open file", err)
		}

		src, s.file, s.close = f, f, f.Close

		if hashIt {
			s.sum = sha256.New()
			src = io.TeeReader(src, s.sum)
		}
	}

	s.reader = bufio.NewReader(src)

	return s, nil
}

// footerSource is what readUTXOFrames may seek to read the footer: the plain
// file, or nil for a compressed stream, whose footer can only come from the
// stream itself. A nil *os.File must not become a non-nil io.Reader.
func (s *utxoSetStream) footerSource() io.Reader {
	if s.file == nil {
		return nil
	}

	return s.file
}

// Close stops the read-ahead goroutines, outer one first, and waits for each,
// then releases the file or the decoder and its open piece. The outer goroutine
// may be waiting for the inner one, which still runs then, so it ends. The
// decoder and the piece reader are closed only once nothing reads them: closing
// the decoder under a goroutine that reads it is a data race.
func (s *utxoSetStream) Close() error {
	for i := len(s.stages) - 1; i >= 0; i-- {
		_ = s.stages[i].Close()
	}

	return s.close()
}

// verify compares the SHA-256 of every byte of the stream with expected. The
// stream must have ended: readUTXOFrames has read it to its end when it finds the
// footer, since the footer is the last 16 bytes of the stream. A stream that has
// not ended is an error and is not hashed, because the hash would then cover a
// prefix, and the goroutine that writes the hash may still be writing it. When the
// reader has seen the end, that goroutine has written its last byte: the end
// reached the reader over a channel, after the write.
func (s *utxoSetStream) verify(expected, path string) error {
	_, err := s.reader.Peek(1)
	if err == nil {
		return errors.NewProcessingError("the stream of %s has not been read to its end, so its checksum cannot be verified", path)
	}

	if err != io.EOF {
		return errors.NewProcessingError("the stream of %s did not end cleanly, so its checksum cannot be verified", path, err)
	}

	actual := hex.EncodeToString(s.sum.Sum(nil))
	if actual != expected {
		return errors.NewProcessingError("checksum mismatch for %s: its sidecar says %s, the uncompressed stream hashes to %s", path, expected, actual)
	}

	return nil
}

// verifyUTXOSetFile reads the whole UTXO set at path through the hash and
// checks it against expected, for a run that uses the set without importing
// it, and returns the tip read from the verified bytes. An empty expected
// checks nothing and returns no tip. It returns as soon as ctx is cancelled,
// even when an open or a read of a named pipe is blocked: that read is left
// to end with the process, which is about to exit.
func verifyUTXOSetFile(ctx context.Context, path, expected string) (*utxoSetTip, error) {
	if expected == "" {
		return nil, nil
	}

	type result struct {
		tip *utxoSetTip
		err error
	}

	done := make(chan result, 1)

	go func() {
		tip, err := readAndVerifyUTXOSetFile(ctx, path, expected)
		done <- result{tip, err}
	}()

	select {
	case r := <-done:
		return r.tip, r.err
	case <-ctx.Done():
		return nil, errors.NewProcessingError("checksum verification of %s cancelled", path, ctx.Err())
	}
}

// readAndVerifyUTXOSetFile is verifyUTXOSetFile's read, checking ctx between reads.
func readAndVerifyUTXOSetFile(ctx context.Context, path, expected string) (*utxoSetTip, error) {
	s, hash, height, err := openUTXOSetFile(path, true)
	if err != nil {
		return nil, err
	}

	defer func() {
		_ = s.Close()
	}()

	buf := make([]byte, 1<<20)

	for {
		if err = ctx.Err(); err != nil {
			return nil, errors.NewProcessingError("checksum verification of %s cancelled", path, err)
		}

		if _, err = s.reader.Read(buf); err == io.EOF {
			break
		}

		if err != nil {
			return nil, errors.NewStorageError("failed to read %s for checksum verification", path, err)
		}
	}

	if err = s.verify(expected, path); err != nil {
		return nil, err
	}

	return &utxoSetTip{hash: hash, height: height}, nil
}

const (
	// countHeadStart is the first size of the buffer a piece's first record start is looked for
	// in, or countHeadMax when that is less; the buffer doubles up to countHeadMax.
	countHeadStart = 1 << 20

	// countStartRecords is how many whole records in a row must parse and look right, from an
	// offset, for the side-by-side count to take it as a record start.
	countStartRecords = 16

	// recordHeaderBytes is a record's txid (32), encoded height and coinbase flag (4) and number
	// of outputs (4); recordOutputBytes is an output's index (4), value (8) and script length (4).
	recordHeaderBytes = 32 + 4 + 4
	recordOutputBytes = 4 + 8 + 4
)

// countHeadMax is the most bytes a piece's first record start is looked for in. It bounds that search
// only: a record may hold any number of bytes, and a piece whose first record starts further in is
// counted from where the record before it ends. A variable so that a test can lower it.
var countHeadMax = 64 << 20

// scanRecord measures the record at the start of b, reading nothing but the lengths it holds, and
// returns its size, or false when it is cut short or, with strict, does not look like a record of a
// set with the given tip: a height above the tip, no output, or an output index above
// utxopersister.MaxOutputIndex. A length is checked against the bytes in b before it is followed, so
// a record claiming more than b holds costs no allocation. Each output it walks takes one step from
// budget, and when that falls below zero scanRecord gives up and returns false.
func scanRecord(b []byte, tipHeight uint32, strict bool, budget *int) (int, bool) {
	if len(b) < recordHeaderBytes {
		return 0, false
	}

	if strict && binary.LittleEndian.Uint32(b[32:36])>>1 > tipHeight {
		return 0, false
	}

	outputs := uint64(binary.LittleEndian.Uint32(b[36:40]))

	if strict && outputs == 0 {
		return 0, false
	}

	if outputs*recordOutputBytes > uint64(len(b)-recordHeaderBytes) {
		return 0, false
	}

	off := recordHeaderBytes

	for range outputs {
		*budget--
		if *budget < 0 || len(b)-off < recordOutputBytes {
			return 0, false
		}

		if strict && binary.LittleEndian.Uint32(b[off:off+4]) > utxopersister.MaxOutputIndex {
			return 0, false
		}

		script := uint64(binary.LittleEndian.Uint32(b[off+12 : off+16]))
		off += recordOutputBytes

		if script > uint64(len(b)-off) {
			return 0, false
		}

		off += int(script)
	}

	return off, true
}

// findRecordStart returns the first offset in b from which countStartRecords whole records in a
// row, each inside b, look right (see scanRecord), or false when there is none. It reads b in
// place and allocates nothing. Each offset it tries takes one step from budget, as does each output
// scanRecord walks: a record of many small outputs tried at many offsets would otherwise keep it busy
// for as long as b is long times its length. When budget falls below zero it returns false, so a
// false with a negative budget means it gave up, not that b holds no start.
func findRecordStart(b []byte, tipHeight uint32, budget *int) (int, bool) {
	for start := range b {
		*budget--
		if *budget < 0 {
			return 0, false
		}

		off := start

		for range countStartRecords {
			n, ok := scanRecord(b[off:], tipHeight, true, budget)
			if !ok {
				off = -1

				break
			}

			off += n
		}

		if off >= 0 {
			return start, true
		}
	}

	return 0, false
}

// countStreamError is a fault of the bytes a count reads and not of the records in them: a piece
// that cannot be opened or read, a damaged zstd frame, a cancelled context.
type countStreamError struct{ err error }

func (e *countStreamError) Error() string { return e.err.Error() }

func (e *countStreamError) Unwrap() error { return e.err }

// isStreamError reports whether err is a countStreamError as a stream or a walk returned it: the
// package's errors.As does not look past the first teranode error in a chain, which a stream error wraps.
func isStreamError(err error) bool {
	_, ok := err.(*countStreamError) //nolint:errorlint // the type itself, as returned

	return ok
}

// recordSource is a stream of records from which the bytes of a script can be skipped. Read gives
// io.EOF only at the end of the stream, and Discard io.ErrUnexpectedEOF when it ends before n bytes.
// Any other error is a countStreamError.
type recordSource interface {
	io.Reader
	Discard(n int64) error
}

// walkedRecord is what the count of a record needs: its height and coinbase flag, and the number of
// outputs it holds.
type walkedRecord struct {
	height   uint32
	coinbase bool
	outputs  uint32
}

// walkRecord reads the record at the start of src and skips its scripts, holding nothing of it, so a
// record of any size takes no memory. It refuses what utxopersister.ReadUTXOWrapperFrame refuses and
// nothing else, and returns what it returns at the end of the stream: io.EOF when no byte is left,
// and *utxopersister.ErrRecordBoundary, holding the bytes, when exactly utxopersister.FooterSize are.
// A record the stream ends in is an error; so is any error src gives. header is scratch space.
func walkRecord(src recordSource, header *[recordHeaderBytes]byte) (walkedRecord, error) {
	n, err := io.ReadFull(src, header[:32])
	if err != nil {
		if err == io.EOF {
			return walkedRecord{}, io.EOF
		}

		if n == utxopersister.FooterSize && err == io.ErrUnexpectedEOF {
			boundary := &utxopersister.ErrRecordBoundary{}
			copy(boundary.FooterBytes[:], header[:utxopersister.FooterSize])

			return walkedRecord{}, boundary
		}

		return walkedRecord{}, cutShort(err, "txid")
	}

	if _, err = io.ReadFull(src, header[32:recordHeaderBytes]); err != nil {
		return walkedRecord{}, cutShort(err, "height and number of outputs")
	}

	encodedHeight := binary.LittleEndian.Uint32(header[32:36])
	rec := walkedRecord{height: encodedHeight >> 1, coinbase: encodedHeight&1 == 1, outputs: binary.LittleEndian.Uint32(header[36:40])}

	for range rec.outputs {
		if _, err = io.ReadFull(src, header[:recordOutputBytes]); err != nil {
			return walkedRecord{}, cutShort(err, "output")
		}

		if err = src.Discard(int64(binary.LittleEndian.Uint32(header[12:16]))); err != nil {
			return walkedRecord{}, cutShort(err, "script")
		}
	}

	return rec, nil
}

// cutShort is the error for a record the stream ends in, in the part of it named what, or err itself
// when the stream failed.
func cutShort(err error, what string) error {
	if isStreamError(err) {
		return err
	}

	return errors.NewProcessingError("the set ends inside the %s of a record", what)
}
