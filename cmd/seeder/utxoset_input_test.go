package seeder

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/utxopersister"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
)

const compressedTestHash = "abc123"

// compressedSnapshot writes the bytes of the plain snapshot as
// <hash>.utxo-set.zst in a new directory: one zstd file when pieceSize is 0,
// otherwise a directory of byte-range pieces compressed one by one, the way
// seed-fetch.sh writes them. A sidecar over the uncompressed bytes sits beside
// it. It returns the compressed path and the uncompressed set's SHA-256.
func compressedSnapshot(t *testing.T, plain string, pieceSize int) (string, string) {
	t.Helper()

	data, err := os.ReadFile(plain)
	require.NoError(t, err)

	enc, err := zstd.NewWriter(nil)
	require.NoError(t, err)

	defer func() { _ = enc.Close() }()

	dir := t.TempDir()
	path := filepath.Join(dir, compressedTestHash+".utxo-set"+compressedUTXOSetExtension)

	if pieceSize == 0 {
		require.NoError(t, os.WriteFile(path, enc.EncodeAll(data, nil), 0o600))
	} else {
		require.NoError(t, os.Mkdir(path, 0o700))

		for i, off := 0, 0; off < len(data); i, off = i+1, off+pieceSize {
			piece := enc.EncodeAll(data[off:min(off+pieceSize, len(data))], nil)
			require.NoError(t, os.WriteFile(filepath.Join(path, fmt.Sprintf("piece_%04d.zst", i)), piece, 0o600))
		}
	}

	writeSidecar(t, filepath.Join(dir, compressedTestHash+".utxo-set"), data)

	sum := sha256.Sum256(data)

	return path, hex.EncodeToString(sum[:])
}

func piecePath(dir string, i int) string {
	return filepath.Join(dir, fmt.Sprintf("piece_%04d.zst", i))
}

// largeSet is a compressed UTXO set whose uncompressed bytes are more than a
// read-ahead pipeline holds, so a reader that stops early leaves the stages
// with work still to do. It is built once: the pieces are the compressed bytes
// of each 1 MiB of the plain set.
type largeSet struct {
	pieces    [][]byte
	plainSize int
	sum       string
}

const largeSetTxs = 100_000

var (
	largeSetOnce  sync.Once
	largeSetBuilt largeSet
)

func buildLargeSet(t *testing.T) *largeSet {
	t.Helper()

	largeSetOnce.Do(func() {
		plain := writeCompleteSnapshotFile(t, withDistinctOutputs(benchWrappers("large", largeSetTxs, 2000)))

		data, err := os.ReadFile(plain)
		require.NoError(t, err)

		enc, err := zstd.NewWriter(nil)
		require.NoError(t, err)

		defer func() { _ = enc.Close() }()

		const pieceSize = 1 << 20

		for off := 0; off < len(data); off += pieceSize {
			largeSetBuilt.pieces = append(largeSetBuilt.pieces, enc.EncodeAll(data[off:min(off+pieceSize, len(data))], nil))
		}

		require.Greater(t, len(data), 2*readAheadBlocks*readAheadBlockSize+(2<<20), "the set must hold more than both stages' blocks")

		sum := sha256.Sum256(data)
		largeSetBuilt.plainSize, largeSetBuilt.sum = len(data), hex.EncodeToString(sum[:])
	})

	require.NotEmpty(t, largeSetBuilt.pieces, "the large set failed to build in an earlier test")

	return &largeSetBuilt
}

// write puts the set's pieces in a new directory and returns its path.
func (l *largeSet) write(t *testing.T) string {
	t.Helper()

	dir := filepath.Join(t.TempDir(), compressedTestHash+".utxo-set"+compressedUTXOSetExtension)
	require.NoError(t, os.Mkdir(dir, 0o700))

	for i, piece := range l.pieces {
		require.NoError(t, os.WriteFile(piecePath(dir, i), piece, 0o600))
	}

	return dir
}

// readAheadGoroutines counts the goroutines running a readAhead's loop, and
// how many of those wait on a channel instead of reading their source. It
// reads the goroutine stacks, so it needs nothing from the code under test.
func readAheadGoroutines() (total, waiting int) {
	buf := make([]byte, 1<<20)

	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}

		buf = make([]byte, 2*len(buf))
	}

	for _, stack := range strings.Split(string(buf), "\n\n") {
		if !strings.Contains(stack, "(*readAhead).loop(") {
			continue
		}

		total++

		if !strings.Contains(stack, "(*readAhead).fill(") {
			waiting++
		}
	}

	return total, waiting
}

// requireNoReadAheadGoroutines fails when a readAhead goroutine is running.
// Close waits for its goroutine, so none may be left once the stream is closed.
func requireNoReadAheadGoroutines(t *testing.T) {
	t.Helper()

	total, _ := readAheadGoroutines()
	require.Zero(t, total, "a read-ahead goroutine outlived the stream")
}

// requireReadAheadsFull waits until exactly want read-ahead goroutines run and
// every one waits on a channel, with its blocks full and nobody to take them,
// and sees that for several samples in a row.
func requireReadAheadsFull(t *testing.T, want int) {
	t.Helper()

	deadline := time.Now().Add(30 * time.Second)

	for steady := 0; steady < 5; {
		if time.Now().After(deadline) {
			total, waiting := readAheadGoroutines()
			t.Fatalf("the read-ahead goroutines never all waited: %d running, %d waiting, want %d", total, waiting, want)
		}

		time.Sleep(20 * time.Millisecond)

		if total, waiting := readAheadGoroutines(); total == want && waiting == want {
			steady++
		} else {
			steady = 0
		}
	}
}

// Close must stop the stream: a decoder or a read-ahead goroutine left running would go on reading
// the pieces for whoever holds the reader. Each case closes the stream at one point, hashed or not,
// and nothing may be left running.
func TestUTXOSetStream_CloseStopsReading(t *testing.T) {
	plain := writeCompleteSnapshotFile(t, benchWrappers("close", 3000, 0))
	zstFile, _ := compressedSnapshot(t, plain, 0)
	pieceDir, _ := compressedSnapshot(t, plain, 16<<10)
	largeDir := buildLargeSet(t).write(t)

	type point struct {
		name string
		open func(path string, hashIt bool) (*utxoSetStream, error)
		then func(s *utxoSetStream) error
	}

	points := []point{
		{"after peeking", openUTXOSetStream, func(s *utxoSetStream) error {
			_, err := s.reader.Peek(1)

			return err
		}},
		{"part-way through", openUTXOSetStream, func(s *utxoSetStream) error {
			// A set shorter than 3 MiB ends here.
			if _, err := io.CopyN(io.Discard, s.reader, 3<<20); err != io.EOF {
				return err
			}

			return nil
		}},
		{"right after openUTXOSetFile", func(path string, hashIt bool) (*utxoSetStream, error) {
			s, _, _, err := openUTXOSetFile(path, hashIt)

			return s, err
		}, func(*utxoSetStream) error { return nil }},
	}

	inputs := []struct{ name, path string }{
		{"plain file", plain},
		{"zst file", zstFile},
		{"small piece directory", pieceDir},
		{"large piece directory", largeDir},
	}

	for _, in := range inputs {
		path := in.path

		for _, hashIt := range []bool{false, true} {
			for _, pt := range points {
				t.Run(fmt.Sprintf("%s/hashed=%t/%s", in.name, hashIt, pt.name), func(t *testing.T) {
					requireNoReadAheadGoroutines(t)

					s, err := pt.open(path, hashIt)
					require.NoError(t, err)

					require.NoError(t, within(t, "reading to the point", func() error { return pt.then(s) }))

					wantStages := 0
					if isCompressedUTXOSet(path) {
						wantStages = 1
						if hashIt {
							wantStages = 2
						}
					}

					require.Len(t, s.stages, wantStages)

					if path == largeDir && pt.name == "part-way through" {
						requireReadAheadsFull(t, wantStages)
					}

					require.NoError(t, within(t, "Close", s.Close))

					for _, stage := range s.stages {
						select {
						case <-stage.done:
						default:
							t.Fatal("Close returned while a read-ahead goroutine still ran")
						}
					}

					requireNoReadAheadGoroutines(t)

					err = within(t, "Read after Close", func() error {
						_, copyErr := io.Copy(io.Discard, s.reader)

						return copyErr
					})
					require.Error(t, err, in.name)
				})
			}
		}
	}
}

// Every form of the set reads back to the same bytes, hashed or not, and verify
// holds the stream to its checksum: not before the stream has ended, whatever
// the bytes read so far, and not when the checksum is wrong.
func TestUTXOSetStream_VerifyNeedsTheEnd(t *testing.T) {
	plain := writeCompleteSnapshotFile(t, benchWrappers("verify", 3000, 50))
	want, err := os.ReadFile(plain)
	require.NoError(t, err)

	zstFile, sum := compressedSnapshot(t, plain, 0)
	pieceDir, _ := compressedSnapshot(t, plain, 16<<10)

	for _, in := range []struct{ name, path string }{{"plain file", plain}, {"zst file", zstFile}, {"piece directory", pieceDir}} {
		path := in.path

		t.Run(in.name, func(t *testing.T) {
			s, err := openUTXOSetStream(path, true)
			require.NoError(t, err)

			defer func() { require.NoError(t, s.Close()) }()

			_, err = s.reader.Peek(1)
			require.NoError(t, err)
			require.ErrorContains(t, s.verify(sum, path), "has not been read to its end")

			got := make([]byte, 1000)
			_, err = io.ReadFull(s.reader, got)
			require.NoError(t, err)
			require.ErrorContains(t, s.verify(sum, path), "has not been read to its end", "part-way through")

			rest, err := io.ReadAll(s.reader)
			require.NoError(t, err)
			require.Equal(t, want, append(got, rest...))

			require.NoError(t, s.verify(sum, path))
			require.ErrorContains(t, s.verify(hex.EncodeToString(make([]byte, sha256.Size)), path), "checksum mismatch")
		})
	}

	// A read error is no end: the checksum of what was read is not looked at, even when it matches.
	failed := &utxoSetStream{reader: bufio.NewReader(iotest.ErrReader(errors.NewProcessingError("the read failed"))), sum: sha256.New()}
	require.ErrorContains(t, failed.verify(hex.EncodeToString(failed.sum.Sum(nil)), "a failing file"), "did not end cleanly")
}

// scanRecord measures a record whole, and with strict refuses what no record of the set looks like.
func TestScanRecord(t *testing.T) {
	const tip = 100

	record := func(height uint32, utxos ...*utxopersister.UTXO) []byte {
		return (&utxopersister.UTXOWrapper{TxID: chainhash.HashH([]byte("scan")), Height: height, UTXOs: utxos}).Bytes()
	}

	output := func(index uint32) *utxopersister.UTXO {
		return &utxopersister.UTXO{Index: index, Value: 1, Script: []byte{0x51, 0x52}}
	}

	whole := record(5, output(0), output(1))

	cases := []struct {
		name       string
		b          []byte
		size       int
		strictSize int // 0 when strict refuses it
	}{
		{"a record", whole, len(whole), len(whole)},
		{"a record and the bytes after it", append(bytes.Clone(whole), 1, 2, 3), len(whole), len(whole)},
		{"no outputs", record(5), recordHeaderBytes, 0},
		{"a height above the tip", record(tip+1, output(0)), len(record(tip+1, output(0))), 0},
		{"an output index above the most", record(5, output(utxopersister.MaxOutputIndex+1)), len(record(5, output(0))), 0},
		{"the highest output index", record(5, output(utxopersister.MaxOutputIndex)), len(record(5, output(0))), len(record(5, output(0)))},
		{"cut inside the header", whole[:recordHeaderBytes-1], 0, 0},
		{"cut inside an output", whole[:len(whole)-3], 0, 0},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			budget := 100

			size, ok := scanRecord(c.b, tip, false, &budget)
			require.Equal(t, c.size > 0, ok)
			require.Equal(t, c.size, size)

			size, ok = scanRecord(c.b, tip, true, &budget)
			require.Equal(t, c.strictSize > 0, ok)
			require.Equal(t, c.strictSize, size)
		})
	}

	t.Run("a budget used up", func(t *testing.T) {
		two := record(5, output(0), output(1))

		budget := 2
		size, ok := scanRecord(two, tip, true, &budget)
		require.True(t, ok, "a step for each of the two outputs")
		require.Equal(t, len(two), size)
		require.Zero(t, budget)

		budget = 1
		_, ok = scanRecord(two, tip, true, &budget)
		require.False(t, ok, "the second output has no step left")
		require.Negative(t, budget)
	})
}

// hostileOutputs is a record header that claims claimed outputs, and outputs of 24 bytes each whose
// script holds the height and output count of such a header, so that every 24th offset from the first
// looks like the start of a record that claims claimed outputs. The value of an output is all ones, which
// makes the record after claimed outputs claim too many to be one.
func hostileOutputs(claimed, outputs int) []byte {
	b := make([]byte, recordHeaderBytes+outputs*24)
	binary.LittleEndian.PutUint32(b[36:40], uint32(claimed)) //nolint:gosec // a test count

	for off := recordHeaderBytes; off+24 <= len(b); off += 24 {
		binary.LittleEndian.PutUint64(b[off+4:], ^uint64(0))
		binary.LittleEndian.PutUint32(b[off+12:], 8)
		binary.LittleEndian.PutUint32(b[off+20:], uint32(claimed)) //nolint:gosec // a test count
	}

	return b
}

// findRecordStart takes a step for each offset and each output, finds the start of whole records, and
// gives up, with a budget below zero, on bytes that look like a record at every 24th offset.
func TestFindRecordStartBudget(t *testing.T) {
	s := newPieceSnapshot(t, pieceSnapshotRecords(60))
	cut := s.starts[3] + 17

	budget := 1 << 20
	start, ok := findRecordStart(s.data[cut:], 200, &budget)
	require.True(t, ok)
	require.Equal(t, s.starts[4]-cut, start)
	require.Positive(t, budget)
	require.Less(t, budget, 1<<20, "the steps were taken")

	// With nothing to walk, each offset takes one step.
	budget = 5000
	_, ok = findRecordStart(make([]byte, 1000), 200, &budget)
	require.False(t, ok)
	require.Equal(t, 4000, budget)

	hostile := hostileOutputs(1000, 4000)

	budget = 1 << 20
	_, ok = findRecordStart(hostile, 200, &budget)
	require.False(t, ok)
	require.Negative(t, budget, "gave up: the budget is used up")
	require.Greater(t, budget, -3, "and stopped at once")

	budget = 1 << 30
	_, ok = findRecordStart(hostile, 200, &budget)
	require.False(t, ok, "no start in it")
	require.Positive(t, budget, "with enough steps it ends having found none")
}

// sliceSource is a recordSource over bytes.
type sliceSource struct{ *bytes.Reader }

func (s sliceSource) Discard(n int64) error {
	if _, err := io.CopyN(io.Discard, s.Reader, n); err != nil {
		return io.ErrUnexpectedEOF
	}

	return nil
}

// failingSource gives data and then err, at a read or a skip that goes past it.
type failingSource struct {
	data []byte
	err  error
}

func (f *failingSource) Read(p []byte) (int, error) {
	if len(f.data) == 0 {
		return 0, f.err
	}

	n := copy(p, f.data)
	f.data = f.data[n:]

	return n, nil
}

func (f *failingSource) Discard(n int64) error {
	if int64(len(f.data)) < n {
		return f.err
	}

	f.data = f.data[n:]

	return nil
}

// walkOutcome is what reading a stream of records gives: the height, coinbase flag and number of outputs of
// each record, and how the stream ended: at io.EOF, at a footer (with its bytes), or in an error.
type walkOutcome struct {
	records []walkedRecord
	end     string
}

func frameOutcome(stream []byte) walkOutcome {
	var (
		out     walkOutcome
		reader  = bytes.NewReader(stream)
		scratch []byte
	)

	for {
		frame, _, err := utxopersister.ReadUTXOWrapperFrame(reader, scratch)
		if err != nil {
			var boundary *utxopersister.ErrRecordBoundary

			switch {
			case errors.As(err, &boundary):
				out.end = fmt.Sprintf("footer %x", boundary.FooterBytes)
			case err == io.EOF:
				out.end = "eof"
			default:
				out.end = "error"
			}

			return out
		}

		scratch = frame
		height, coinbase := frameHeight(frame)
		out.records = append(out.records, walkedRecord{height: height, coinbase: coinbase, outputs: utxopersister.FrameUTXOCount(frame)})
	}
}

func walkOutcomeOf(stream []byte) walkOutcome {
	var (
		out    walkOutcome
		src    = sliceSource{bytes.NewReader(stream)}
		header [recordHeaderBytes]byte
	)

	for {
		rec, err := walkRecord(src, &header)
		if err != nil {
			if boundary, ok := err.(*utxopersister.ErrRecordBoundary); ok { //nolint:errorlint // the type itself
				out.end = fmt.Sprintf("footer %x", boundary.FooterBytes)
			} else if err == io.EOF { //nolint:errorlint // the sentinel itself
				out.end = "eof"
			} else {
				out.end = "error"
			}

			return out
		}

		out.records = append(out.records, rec)
	}
}

// walkRecord reads the records of a stream, and ends it, as utxopersister.ReadUTXOWrapperFrame does,
// at every length the stream can be cut to and for lengths and counts that claim more than it holds.
func TestWalkRecordMatchesFrameReader(t *testing.T) {
	records := []*utxopersister.UTXOWrapper{
		{TxID: chainhash.HashH([]byte("a")), Height: 7, UTXOs: []*utxopersister.UTXO{{Index: 0, Value: 5, Script: []byte{1, 2, 3}}}},
		{TxID: chainhash.HashH([]byte("b")), Height: 9, Coinbase: true, UTXOs: []*utxopersister.UTXO{{Index: 3, Value: 6}, {Index: 4, Value: 7, Script: bytes.Repeat([]byte{9}, 40)}}},
		{TxID: chainhash.HashH([]byte("c")), Height: 11},
		{TxID: chainhash.HashH([]byte("d")), Height: 300, UTXOs: []*utxopersister.UTXO{{Index: 1, Value: 8, Script: []byte{4}}}},
	}

	var stream []byte

	for _, record := range records {
		stream = append(stream, record.Bytes()...)
	}

	whole := len(stream)
	stream = append(stream, bytes.Repeat([]byte{0xF0}, utxopersister.FooterSize)...)

	// A header that claims four billion outputs, and an output that claims a four billion byte script,
	// over bytes that hold neither.
	claims := binary.LittleEndian.AppendUint32(bytes.Repeat([]byte{1}, 36), 0xFFFFFFFF)
	claims = append(claims, make([]byte, 40)...)

	script := (&utxopersister.UTXOWrapper{TxID: chainhash.HashH([]byte("e")), UTXOs: []*utxopersister.UTXO{{Index: 0, Value: 1}}}).Bytes()
	binary.LittleEndian.PutUint32(script[len(script)-4:], 0xFFFFFFFF)

	streams := map[string][]byte{"claimed outputs": claims, "a claimed script": script, "empty": nil}
	for cut := 1; cut <= len(stream); cut++ {
		streams[fmt.Sprintf("cut at %d", cut)] = stream[:cut]
	}

	// Bytes after a whole record that are not a footer, whatever their length.
	for extra := 1; extra < 2*utxopersister.FooterSize+recordHeaderBytes; extra++ {
		streams[fmt.Sprintf("%d bytes after the records", extra)] = append(bytes.Clone(stream[:whole]), bytes.Repeat([]byte{0xF0}, extra)...)
	}

	for name, data := range streams {
		require.Equal(t, frameOutcome(data), walkOutcomeOf(data), name)
	}

	// A stream that fails is no end of it: at every length the error comes back as it was given,
	// and 16 bytes are no footer.
	streamErr := &countStreamError{errors.NewProcessingError("the disk failed")}
	whole0 := records[1].Bytes()

	for cut := range whole0 {
		_, err := walkRecord(&failingSource{data: whole0[:cut], err: streamErr}, &[recordHeaderBytes]byte{})
		require.Same(t, streamErr, err, "failing after %d bytes", cut)
	}

	// The whole stream is the records and a footer, so the comparison above reached both.
	require.Equal(t, walkOutcome{records: []walkedRecord{{7, false, 1}, {9, true, 2}, {11, false, 0}, {300, false, 1}}, end: fmt.Sprintf("footer %x", stream[whole:])}, walkOutcomeOf(stream))
}

// within runs fn and fails the test, naming what, when it has not returned in five seconds.
func within[T any](t *testing.T, what string, fn func() T) T {
	t.Helper()

	ch := make(chan T, 1)

	go func() { ch <- fn() }()

	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatalf("%s did not return", what)

		var zero T

		return zero
	}
}

// requireEnded fails unless the readAhead's goroutine has ended.
func requireEnded(t *testing.T, r *readAhead) {
	t.Helper()

	select {
	case <-r.done:
	default:
		t.Fatal("the read-ahead goroutine is still running")
	}
}

type readResult struct {
	data []byte
	err  error
}

// drain reads r until it returns an error, and returns the bytes and that error as Read gave it.
func drain(t *testing.T, r io.Reader) ([]byte, error) {
	t.Helper()

	res := within(t, "reading to the end", func() readResult {
		var (
			data []byte
			buf  = make([]byte, 64<<10)
		)

		for {
			n, err := r.Read(buf)
			data = append(data, buf[:n]...)

			if err != nil {
				return readResult{data, err}
			}
		}
	})

	return res.data, res.err
}

// requireEndsWith fails unless Read returns exactly want, with no bytes, now and twice more.
func requireEndsWith(t *testing.T, r io.Reader, want error) {
	t.Helper()

	for i := 0; i < 3; i++ {
		res := within(t, "Read", func() readResult {
			buf := make([]byte, 10)
			n, err := r.Read(buf)

			return readResult{buf[:n], err}
		})

		require.Empty(t, res.data)
		require.True(t, res.err == want, "Read %d returned %v, want %v itself", i, res.err, want)
	}
}

func patternBytes(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i*131 + i>>8)
	}

	return b
}

// readerOfAtMost returns at most n bytes from each Read.
type readerOfAtMost struct {
	io.Reader
	n int
}

func (r readerOfAtMost) Read(p []byte) (int, error) {
	return r.Reader.Read(p[:min(len(p), r.n)])
}

// endingWith reads data, then returns err, alone or together with the last bytes.
type endingWith struct {
	data     []byte
	err      error
	withLast bool
}

func (e *endingWith) Read(p []byte) (int, error) {
	n := copy(p, e.data)
	e.data = e.data[n:]

	if len(e.data) == 0 && (e.withLast || n == 0) {
		return n, e.err
	}

	return n, nil
}

// stutter returns no bytes and no error empties times, then its data, then tail for ever;
// a nil tail makes it return no bytes and no error for ever.
type stutter struct {
	empties int
	data    []byte
	tail    error
}

func (s *stutter) Read(p []byte) (int, error) {
	if s.empties > 0 {
		s.empties--

		return 0, nil
	}

	if len(s.data) > 0 {
		n := copy(p, s.data)
		s.data = s.data[n:]

		return n, nil
	}

	return 0, s.tail
}

// trickle returns an empty read, then one byte, until its data ends with io.EOF.
type trickle struct {
	data  []byte
	empty bool
}

func (s *trickle) Read(p []byte) (int, error) {
	if len(s.data) == 0 {
		return 0, io.EOF
	}

	s.empty = !s.empty
	if s.empty {
		return 0, nil
	}

	p[0], s.data = s.data[0], s.data[1:]

	return 1, nil
}

// endless fills every Read, and counts them.
type endless struct {
	calls atomic.Int64
}

func (e *endless) Read(p []byte) (int, error) {
	e.calls.Add(1)

	return len(p), nil
}

// gated blocks its first Read until release is closed, and closes entered when that Read starts.
type gated struct {
	entered, release chan struct{}
	once             sync.Once
}

func newGated() *gated {
	return &gated{entered: make(chan struct{}), release: make(chan struct{})}
}

func (g *gated) Read([]byte) (int, error) {
	g.once.Do(func() { close(g.entered) })
	<-g.release

	return 0, io.EOF
}

// The bytes arrive intact whatever the source's read sizes and the size of the
// set, including none, a part-filled last block, and more than all the blocks hold.
func TestReadAhead_DeliversEveryByte(t *testing.T) {
	sizes := []int{0, 1, readAheadBlockSize - 1, readAheadBlockSize, readAheadBlockSize + 1, 2 * readAheadBlockSize, readAheadBlocks*readAheadBlockSize + 12345, 2*readAheadBlocks*readAheadBlockSize + 7}

	wrappers := []struct {
		name    string
		wrap    func(io.Reader) io.Reader
		maxSize int
	}{
		{"whole reads", func(r io.Reader) io.Reader { return r }, 1 << 30},
		{"short reads", func(r io.Reader) io.Reader { return readerOfAtMost{r, 7} }, 1 << 30},
		{"one byte at a time", iotest.OneByteReader, readAheadBlockSize + 1},
		{"data with EOF", iotest.DataErrReader, 1 << 30},
	}

	for _, w := range wrappers {
		for _, size := range sizes {
			if size > w.maxSize {
				continue
			}

			t.Run(fmt.Sprintf("%s/%d bytes", w.name, size), func(t *testing.T) {
				want := patternBytes(size)
				r := newReadAhead(w.wrap(bytes.NewReader(want)))

				defer func() { _ = r.Close() }()

				got, err := drain(t, r)
				require.True(t, err == io.EOF, "ended with %v, want io.EOF itself", err)
				require.True(t, bytes.Equal(want, got), "the bytes differ")

				requireEndsWith(t, r, io.EOF)
			})
		}
	}
}

// A source's error arrives as it was, after every byte read before it, and stays,
// io.EOF and io.ErrUnexpectedEOF each apart from the other. Bytes that come with
// the error arrive first.
func TestReadAhead_ErrorComesAfterTheBytesAndStays(t *testing.T) {
	for _, want := range []error{io.EOF, io.ErrUnexpectedEOF, io.ErrClosedPipe} {
		for _, size := range []int{0, 5, readAheadBlockSize, readAheadBlockSize + 3, readAheadBlocks*readAheadBlockSize + 9} {
			for _, withLast := range []bool{false, true} {
				t.Run(fmt.Sprintf("%v/%d bytes/with the last bytes=%t", want, size, withLast), func(t *testing.T) {
					data := patternBytes(size)
					r := newReadAhead(&endingWith{data: bytes.Clone(data), err: want, withLast: withLast})

					defer func() { _ = r.Close() }()

					got, err := drain(t, r)
					require.True(t, err == want, "ended with %v, want %v itself", err, want)
					require.True(t, bytes.Equal(data, got), "the bytes differ")

					requireEndsWith(t, r, want)
				})
			}
		}
	}
}

// A source that returns nothing and no error does not make the reader spin for ever.
func TestReadAhead_NoProgress(t *testing.T) {
	cases := []struct {
		name string
		src  io.Reader
		want error
		data string
	}{
		{"for ever from the start", &stutter{}, io.ErrNoProgress, ""},
		{"for ever after some bytes", &stutter{data: []byte("abc")}, io.ErrNoProgress, "abc"},
		{"empty reads that are not in a row", &trickle{data: bytes.Repeat([]byte("x"), 3*readAheadMaxEmptyReads)}, io.EOF, strings.Repeat("x", 3*readAheadMaxEmptyReads)},
		{"a few times, then the set", &stutter{empties: readAheadMaxEmptyReads - 1, data: []byte("abc"), tail: io.EOF}, io.EOF, "abc"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newReadAhead(tc.src)

			defer func() { _ = r.Close() }()

			got, err := drain(t, r)
			require.True(t, err == tc.want, "ended with %v, want %v itself", err, tc.want)
			require.Equal(t, tc.data, string(got))
		})
	}
}

// Close stops the goroutine and waits for it, wherever the goroutine and the consumer are.
func TestReadAhead_Close(t *testing.T) {
	closeAndCheck := func(t *testing.T, r *readAhead) {
		t.Helper()

		require.NoError(t, within(t, "Close", r.Close))
		requireEnded(t, r)
		require.NoError(t, within(t, "a second Close", r.Close))
		requireNoReadAheadGoroutines(t)
	}

	t.Run("every block full and the consumer slow", func(t *testing.T) {
		src := &endless{}
		r := newReadAhead(src)

		requireReadAheadsFull(t, 1)
		require.Equal(t, int64(readAheadBlocks), src.calls.Load(), "the goroutine reads one block for each block it owns, then waits")

		closeAndCheck(t, r)
		require.Equal(t, int64(readAheadBlocks), src.calls.Load())
	})

	t.Run("source slow", func(t *testing.T) {
		src := newGated()
		r := newReadAhead(src)
		<-src.entered

		closed := make(chan struct{})

		go func() {
			_ = r.Close()

			close(closed)
		}()

		select {
		case <-closed:
			t.Fatal("Close returned while the source's Read was still running")
		case <-time.After(100 * time.Millisecond):
		}

		close(src.release)
		within(t, "Close once the source returned", func() struct{} { <-closed; return struct{}{} })
		closeAndCheck(t, r)
	})

	t.Run("before any Read", func(t *testing.T) {
		closeAndCheck(t, newReadAhead(&endless{}))
	})

	t.Run("after the end", func(t *testing.T) {
		r := newReadAhead(bytes.NewReader(patternBytes(100)))

		_, err := drain(t, r)
		require.True(t, err == io.EOF)
		closeAndCheck(t, r)
	})

	t.Run("after an error", func(t *testing.T) {
		r := newReadAhead(&endingWith{data: patternBytes(100), err: io.ErrClosedPipe})

		_, err := drain(t, r)
		require.True(t, err == io.ErrClosedPipe)
		closeAndCheck(t, r)
	})

	t.Run("Read after Close", func(t *testing.T) {
		r := newReadAhead(&endless{})
		buf := make([]byte, 10)

		res := within(t, "Read", func() readResult { n, err := r.Read(buf); return readResult{buf[:n], err} })
		require.NoError(t, res.err)
		require.Len(t, res.data, 10)

		closeAndCheck(t, r)

		res = within(t, "Read after Close", func() readResult { n, err := r.Read(buf); return readResult{buf[:n], err} })
		require.Empty(t, res.data)
		require.ErrorIs(t, res.err, os.ErrClosed)
	})

	t.Run("a Read is waiting for a block", func(t *testing.T) {
		src := newGated()
		r := newReadAhead(src)
		readDone := make(chan error, 1)

		go func() {
			_, err := r.Read(make([]byte, 10))
			readDone <- err
		}()

		<-src.entered

		closed := make(chan struct{})

		go func() {
			_ = r.Close()

			close(closed)
		}()

		select {
		case err := <-readDone:
			require.ErrorIs(t, err, os.ErrClosed)
		case <-time.After(10 * time.Second):
			t.Fatal("the waiting Read did not return after Close")
		}

		close(src.release)
		within(t, "Close once the source returned", func() struct{} { <-closed; return struct{}{} })
		closeAndCheck(t, r)
	})
}

func TestFindUTXOSet(t *testing.T) {
	plainName := compressedTestHash + ".utxo-set"
	zstName := plainName + compressedUTXOSetExtension

	cases := []struct {
		name    string
		files   []string
		dirs    []string
		want    string
		wantErr string
	}{
		{"plain only", []string{plainName}, nil, plainName, ""},
		{"zst file only", []string{zstName}, nil, zstName, ""},
		{"piece directory only", nil, []string{zstName}, zstName, ""},
		{"neither names the plain file as missing", nil, nil, plainName, ""},
		{"both are refused", []string{plainName, zstName}, nil, "", "remove one"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()

			for _, f := range tc.files {
				require.NoError(t, os.WriteFile(filepath.Join(dir, f), nil, 0o600))
			}

			for _, d := range tc.dirs {
				require.NoError(t, os.Mkdir(filepath.Join(dir, d), 0o700))
			}

			got, err := findUTXOSet(dir, compressedTestHash)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}

			require.NoError(t, err)
			require.Equal(t, filepath.Join(dir, tc.want), got)
		})
	}
}

// A set whose existence cannot be checked is an error, not an absence: otherwise an
// unreadable plain set would silently give way to the compressed one.
func TestFindUTXOSet_UncheckablePathIsAnError(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores the directory permissions this test relies on")
	}

	dir := t.TempDir()
	locked := filepath.Join(dir, "locked")
	require.NoError(t, os.Mkdir(locked, 0o700))
	require.NoError(t, os.Symlink(filepath.Join(locked, "set"), filepath.Join(dir, compressedTestHash+".utxo-set")))
	require.NoError(t, os.WriteFile(filepath.Join(dir, compressedTestHash+".utxo-set.zst"), nil, 0o600))
	require.NoError(t, os.Chmod(locked, 0))
	t.Cleanup(func() { _ = os.Chmod(locked, 0o700) })

	_, err := findUTXOSet(dir, compressedTestHash)
	require.ErrorContains(t, err, "cannot check")
}

// Only *.zst files are pieces, taken in name order; a fetch's unfinished
// .part files and anything else in the directory are not.
func TestUTXOSetPieces(t *testing.T) {
	dir := filepath.Join(t.TempDir(), compressedTestHash+".utxo-set.zst")
	require.NoError(t, os.Mkdir(dir, 0o700))

	_, err := utxoSetPieces(dir)
	require.ErrorContains(t, err, "holds no")

	for _, f := range []string{"piece_0002.zst", "piece_0000.zst", "piece_0003.zst.part", "fetch.log", "piece_0001.zst"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, f), nil, 0o600))
	}

	require.NoError(t, os.Mkdir(filepath.Join(dir, "sub.zst"), 0o700))

	pieces, err := utxoSetPieces(dir)
	require.NoError(t, err)
	require.Equal(t, []string{piecePath(dir, 0), piecePath(dir, 1), piecePath(dir, 2)}, pieces)

	_, err = utxoSetPieces(filepath.Join(dir, "missing.zst"))
	require.Error(t, err)

	// piece_10000.zst sorts before piece_1001.zst by name, so names must be one length.
	require.NoError(t, os.WriteFile(filepath.Join(dir, "piece_10000.zst"), nil, 0o600))

	_, err = utxoSetPieces(dir)
	require.ErrorIs(t, err, errors.ErrConfiguration)
	require.ErrorContains(t, err, "different lengths")
}

// cancelAfterCtx reports cancellation from its n-th Err call on, so a test can
// cancel a loop part-way through without timing.
type cancelAfterCtx struct {
	context.Context
	calls, n int
}

func (c *cancelAfterCtx) Err() error {
	c.calls++
	if c.calls >= c.n {
		return context.Canceled
	}

	return nil
}

// Verifying a set without importing it stops when the seed is cancelled part-way
// through the read, not only before it starts.
func TestVerifyUTXOSetFile_StopsOnCancel(t *testing.T) {
	path, sum := compressedSnapshot(t, writeCompleteSnapshotFile(t, benchWrappers("verify-cancel", 40_000, 0)), 1<<20)

	tip, err := verifyUTXOSetFile(context.Background(), path, sum)
	require.NoError(t, err)
	require.Equal(t, uint32(200), tip.height)

	ctx := &cancelAfterCtx{Context: context.Background(), n: 3}
	_, err = verifyUTXOSetFile(ctx, path, sum)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 3, ctx.calls, "the read must stop at the first check that sees the cancel")
}
