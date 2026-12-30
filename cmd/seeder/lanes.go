package seeder

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/utxopersister"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blockchain"
	blockchainoptions "github.com/bsv-blockchain/teranode/stores/blockchain/options"
	sqlstore "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	utxofactory "github.com/bsv-blockchain/teranode/stores/utxo/factory"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/klauspost/compress/zstd"
)

// Lane positions for a seed, at utxostore_laneMigration shadow or lanes.
//
// The seeder gives every record it imports a lane position (util/lane), and writes map rows for
// every block of the snapshot's main chain. A .utxo-set file is sorted by txid, so a block's records
// are spread over the whole file. A record that is not a coinbase takes its position from one grant,
// handed out by height, not in file order: a first pass counts those records of each height, and
// each record then takes the next position of its height's stretch. A coinbase takes no position
// from the grant: it takes lane.CoinbaseLane at the ID of its block (lane.CoinbasePosition), the
// position the mined step gives a coinbase. Take a file of five records: A and C at height 7, B at
// height 9, coinbase D at height 7 and E at height 8, in that order, with a grant from 100. The
// stretches are height 7 at 100 to 101, height 8 at 102 and height 9 at 103, so A takes 100, B
// 103, C 101 and E 102. D takes lane 254 at the ID of block 7, so block 7's rows are 100 to 101 in
// the seed's lane and D's position in lane 254. Each block above genesis has its row in lane 254,
// whether the snapshot holds its coinbase or not, and each block that holds a record other than a
// coinbase has its range row in the seed's lane. The genesis block, whose ID 0 has no coinbase
// position, has no row. A position follows from the grant, the file and the blockchain store's
// block IDs alone, so a seed run again over the same file gives each record the position it
// already has.

// The blockchain store state keys of one snapshot's seed, each the prefix and the first 14 bytes of
// the snapshot's tip hash in hex, under the state table's 32-character key limit. The grant key
// holds the grant the seed takes its positions from, so a seed run again reuses it; a seed of
// another snapshot, whose tip differs in those bytes, leaves it alone. The rows key holds the tip hash once every seeded row of that
// seed is written, and is cleared when an import starts.
const (
	seederGrantKeyPrefix    = "sg:"
	seederRowsKeyPrefix     = "sr:"
	seederPendingKeyPrefix  = "sp:"
	seederImportedKeyPrefix = "si:"
	seederKeyHashBytes      = 14
)

// seederLastLeaseKey holds the tip hash of the last seed to open a lane lease in this database,
// one key for every snapshot.
const seederLastLeaseKey = "seeder:last-lease"

func seederStateKey(prefix string, tip chainhash.Hash) string {
	return prefix + hex.EncodeToString(tip[:seederKeyHashBytes])
}

// seederDBTimeout bounds the database work of each blockchain store call the seed's lanes make, so
// a lock another transaction holds fails the seed instead of stalling it. On SQLite a call first
// takes an in-process mutex, which the bound does not cover.
var seederDBTimeout = 2 * time.Minute

// withDBTimeout runs fn with a context bounded by seederDBTimeout.
func withDBTimeout(ctx context.Context, fn func(ctx context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, seederDBTimeout)
	defer cancel()

	return fn(ctx)
}

// seederGrantRecordBytes is the size of the grant record: a version byte, the snapshot's tip hash,
// the number of ordinary records, the lane, and the grant's first and last positions.
const seederGrantRecordBytes = 1 + 32 + 8 + 1 + 8 + 8

// seedLayout is where each height's records go in a seed's grant.
type seedLayout struct {
	// counts is how many records other than coinbases each height holds, and base where the
	// height's stretch starts, as an offset from the grant's first position.
	counts []uint32
	base   []uint64
	// coinbaseAt is set for each height that holds a coinbase record.
	coinbaseAt []bool
	// nonCoinbase and coinbase count the file's records of each kind.
	nonCoinbase uint64
	coinbase    uint64
}

// total is the number of records in the file.
func (l *seedLayout) total() uint64 {
	return l.nonCoinbase + l.coinbase
}

// grantRecords is the number of positions the seed's grant holds (grantPositions).
func (l *seedLayout) grantRecords() uint64 {
	return grantPositions(l.nonCoinbase)
}

// grantPositions is the number of positions a grant holds for ordinary records, those that are not
// coinbases: one each, and at least one, so that a file of only coinbases still takes a grant.
func grantPositions(ordinary uint64) uint64 {
	return max(ordinary, 1)
}

// seededLanes is what a seed at shadow hands from the UTXO pass to the rows it writes after both
// passes: the layout, the grant and the block ID of each height.
type seededLanes struct {
	layout *seedLayout
	grant  lane.Grant
	// blockIDs is the ID of the main chain's block at each height, 0 to the snapshot's tip.
	blockIDs []uint32
}

// maxSeedTipHeight bounds the tip height countSeedLayout sizes its arrays from: 2^24 heights, about
// 200 MB of counts and offsets, far above mainnet's height near one million.
const maxSeedTipHeight = 1 << 24

// countSeedLayout reads every record of utxoFile and counts the records of each height, refusing a
// height above the file's tip, a second coinbase at one height, or a file whose footer does not
// match what it read. A compressed set in two or more pieces is first counted piece by piece side
// by side (countSeedLayoutParallel); when that cannot give the answer for any reason but a
// cancelled context, it warns why and counts the whole set in one pass (countSeedLayoutSerial),
// which gives the answer or the error. A set the side-by-side count found damaged by its checksum
// is refused as it is, without that pass.
func countSeedLayout(ctx context.Context, logger ulogger.Logger, utxoFile string) (*seedLayout, error) {
	return countSeedLayoutWithChecksum(ctx, logger, utxoFile, "")
}

// countSeedLayoutWithChecksum is countSeedLayout that also checks the set against expectedSHA256,
// when that is not empty, so that a damaged set is refused before the seed records a grant. A
// compressed set in several pieces has its checksum read in one pass beside the count of its pieces
// (countSeedLayoutParallel), and any set whose checksum fails there is refused with that error.
func countSeedLayoutWithChecksum(ctx context.Context, logger ulogger.Logger, utxoFile, expectedSHA256 string) (*seedLayout, error) {
	// A pipe can be read once, and a seed at shadow reads the file to count it, again to check the
	// store, and again to import it.
	if info, statErr := os.Stat(utxoFile); statErr == nil && info.Mode()&os.ModeNamedPipe != 0 {
		return nil, errors.NewConfigurationError("%s is a named pipe, but a seed at utxostore_laneMigration shadow reads the snapshot more than once: unpack it to disk", utxoFile)
	}

	// A set the side-by-side count took is answered: with its layout, or with the damage it found.
	layout, taken, err := countSeedLayoutParallel(ctx, logger, utxoFile, expectedSHA256)
	if taken {
		return layout, err
	}

	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, ctxErr
	}

	if err != nil {
		logger.Warnf("[seeder lanes] counting the pieces of %s side by side did not give the answer, counting it in one pass instead: %v", utxoFile, err)
	}

	return countSeedLayoutSerial(ctx, utxoFile, expectedSHA256)
}

// countSeedLayoutSerial counts utxoFile's records in one pass over its stream, as countSeedLayout
// describes, and checks it against expectedSHA256 as countSeedLayoutWithChecksum does.
func countSeedLayoutSerial(ctx context.Context, utxoFile, expectedSHA256 string) (*seedLayout, error) {
	s, _, tipHeight, err := openUTXOSetFile(utxoFile, expectedSHA256 != "")
	if err != nil {
		return nil, err
	}

	defer func() {
		_ = s.Close()
	}()

	reader := s.reader

	// The tip height sizes the per-height arrays, so one read from the file is bounded first.
	if tipHeight > maxSeedTipHeight {
		return nil, errors.NewProcessingError("%s names tip height %d, above the %d a seed at shadow counts", utxoFile, tipHeight, maxSeedTipHeight)
	}

	l := &seedLayout{counts: make([]uint32, uint64(tipHeight)+1), coinbaseAt: make([]bool, uint64(tipHeight)+1)}

	var (
		scratch []byte
		utxos   uint64
		footer  []byte
	)

	for {
		if err = ctx.Err(); err != nil {
			return nil, err
		}

		frame, _, readErr := utxopersister.ReadUTXOWrapperFrame(reader, scratch)
		if readErr != nil {
			var boundary *utxopersister.ErrRecordBoundary
			if errors.As(readErr, &boundary) {
				footer = boundary.FooterBytes[:]

				break
			}

			if errors.Is(readErr, io.EOF) {
				break
			}

			return nil, errors.NewProcessingError("counting the records of %s", utxoFile, readErr)
		}

		scratch = frame
		utxos += uint64(utxopersister.FrameUTXOCount(frame))

		height, coinbase := frameHeight(frame)
		if height > tipHeight {
			return nil, errors.NewProcessingError("record %d of %s is at height %d, above the file's tip %d", l.total()+1, utxoFile, height, tipHeight)
		}

		if coinbase {
			// Both would take the one coinbase lane position of the block.
			if l.coinbaseAt[height] {
				return nil, errors.NewProcessingError("%s holds a second coinbase at height %d", utxoFile, height)
			}

			l.coinbaseAt[height] = true
			l.coinbase++

			continue
		}

		l.counts[height]++
		l.nonCoinbase++
	}

	if err = checkCountedFooter(s.footerSource(), footer, l.total(), utxos); err != nil {
		return nil, errors.NewProcessingError("counting the records of %s", utxoFile, err)
	}
	if s.decoder != nil && s.decoder.err != io.EOF {
		return nil, errors.NewProcessingError("compressed UTXO set did not reach a clean decoder EOF", s.decoder.err)
	}
	if expectedSHA256 != "" {
		if err = s.verify(expectedSHA256, utxoFile); err != nil {
			return nil, err
		}
	}

	l.setBases()

	return l, nil
}

// setBases sets where each height's stretch starts, from the counts.
func (l *seedLayout) setBases() {
	l.base = make([]uint64, len(l.counts))

	var next uint64

	for h, n := range l.counts {
		l.base[h] = next
		next += uint64(n)
	}
}

// countWorkers is how many pieces of a compressed set countSeedLayoutParallel reads at once. With
// fewer than two, the count is made in one pass.
var countWorkers = min(8, runtime.GOMAXPROCS(0))

// countReadBuffer is the size of the buffer a worker reads a piece through.
const countReadBuffer = 1 << 20

// countStartSteps is the steps one piece's search for its first record start may take (see
// findRecordStart): above the about 127 million offsets a piece whose cut falls in a script of 64 MiB
// of random bytes tries over all its buffer sizes, and a few seconds of work when used up. A variable
// so that a test can lower it.
var countStartSteps = 1 << 29

// seedCounterBytesPerHeight is what a seedCounter holds per height: a record count and a coinbase flag.
const seedCounterBytesPerHeight = 4 + 1

// countCounterBytesMax is the most that the counters of all the pieces of a set may hold together, for
// the count side by side to be taken. A variable so that a test can lower it.
var countCounterBytesMax uint64 = 1 << 30

// countSeedLayoutParallel counts the records of a compressed set that comes as two or more pieces,
// side by side, and returns the layout countSeedLayoutSerial gives. It is a fast path that may fail
// where the count in one pass would not, and so reports whether it was taken: when it was not, err
// says why, or is nil when the set is not one it applies to (a plain file, one piece, a tip height
// above maxSeedTipHeight, or so many pieces for the tip that their counters would hold more than
// countCounterBytesMax), and the caller counts in one pass.
//
// With expectedSHA256 the set is also checked against it, as the count in one pass does. A SHA-256
// cannot be split across pieces, so once the set is known to take this count, readAndVerifyUTXOSetFile
// reads the whole set in one pass on a goroutine of its own, beside the count: this step then takes
// as long as the slower of the two, and at least one decompression and hash of the whole set. A hash
// that fails (a mismatch, a read error, a stream that does not end cleanly) means the set is damaged,
// and counting it again in one pass would read it only to refuse it again, so the call returns taken
// true with that error, and the caller returns it. A taken call with an error is therefore the
// answer; a call that is not taken still leaves the caller to count in one pass, which hashes
// itself. The hash goroutine is cancelled and waited for whenever the count does not give the
// answer, and none outlives the call.
//
// Each piece is a stretch of the set compressed on its own, so pieces can be read at once, but a
// record may run from one piece into the next, and be of any size. Piece 0 starts with the file header,
// so its first record starts where the header ends. For any other piece, a worker guesses where its
// first record starts: the first offset from which countStartRecords whole records in a row parse and
// look right (findRecordStart), searched for in at most countHeadMax bytes. It counts the records
// from the guess, and finishes the last one, which the piece cuts short, by reading on into the next
// piece, where it stops: the bytes it took there are where the next piece's first record really
// starts. Once every piece is counted, the pieces are judged in order, each against the true start the
// walk before it gave, and the first is true. A guess that equals the true start keeps its count. Any
// other piece, whether it had no guess, or a wrong one, or its count from the guess failed on a record,
// is counted again from the true start, which also gives the true start of the piece after it. A piece
// that lies inside one record has no record to count, and what it counted is dropped. Counting a piece
// again reads it from the true start to the end of its last record, which may lie in a later piece. So
// a set whose every guess is wrong is read side by side and then again piece by piece in order, more
// slowly than in one pass. A fault of the bytes read (a piece that cannot be read, a
// damaged zstd frame), a fault of the records from a true start, or a footer that does not match
// stops the count, and the caller then reads the whole set in one pass, which gives the answer or its
// own error.
//
// What a call holds is that of countSeedPieces and, with expectedSHA256, one more stream: one zstd
// decoder with the window of the frames it reads (at most 512 MiB, as for the import) on
// zstdDecoderConcurrency goroutines, two read-ahead stages of readAheadBlocks blocks of
// readAheadBlockSize bytes each (8 MiB), and the 1 MiB buffer readAndVerifyUTXOSetFile reads
// through; and goroutines for the read (the one startBesideHash starts), the two read-ahead stages
// (decompression and hash) and the decoder's own.
func countSeedLayoutParallel(ctx context.Context, logger ulogger.Logger, utxoFile, expectedSHA256 string) (*seedLayout, bool, error) {
	pieces := piecesForParallelCount(utxoFile)
	if pieces == nil {
		return nil, false, nil
	}

	if err := ctx.Err(); err != nil {
		return nil, false, err
	}

	tipHeight, err := readPieceTip(pieces[0])
	if err != nil {
		return nil, false, errors.NewProcessingError("counting the pieces of %s side by side", utxoFile, err)
	}

	if tipHeight > maxSeedTipHeight || uint64(len(pieces))*seedCounterBytesPerHeight*(uint64(tipHeight)+1) > countCounterBytesMax {
		return nil, false, nil
	}

	var hash *besideHash

	if expectedSHA256 != "" {
		hash = startBesideHash(ctx, utxoFile, expectedSHA256)

		defer hash.stop()
	}

	workers := min(countWorkers, len(pieces))
	started := time.Now()

	total, footer, again, err := countSeedPieces(ctx, pieces, tipHeight, workers)
	if err == nil {
		err = checkCountedFooter(nil, footer, total.layout.total(), total.utxos)
	}

	if err != nil {
		return nil, false, errors.NewProcessingError("counting the pieces of %s side by side", utxoFile, err)
	}

	total.layout.setBases()

	logger.Infof("[seeder lanes] counted %d records of %s in %d pieces with %d workers in %.1f seconds (%d counted again from the previous piece's end)", total.layout.total(), utxoFile, len(pieces), workers, time.Since(started).Seconds(), again)

	if hash == nil {
		return total.layout, true, nil
	}

	if err = hash.wait(); err != nil {
		// A hash the caller's own cancellation stopped says nothing of the set.
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, false, ctxErr
		}

		return nil, true, err
	}

	logger.Infof("[seeder lanes] checked the checksum of %s beside the count in %.1f seconds", utxoFile, hash.took.Seconds())

	return total.layout, true, nil
}

// verifySetBesideCount reads a set through its hash and checks it against the expected checksum. A
// variable so that a test can slow it.
var verifySetBesideCount = readAndVerifyUTXOSetFile

// besideHash is the check of a set's checksum that countSeedLayoutParallel runs beside its count, on a
// goroutine of its own.
type besideHash struct {
	cancel context.CancelFunc
	done   chan struct{} // closed once the goroutine has ended
	err    error         // set before done is closed
	took   time.Duration // set before done is closed
}

// startBesideHash starts reading the set at path through its hash, until it ends or ctx is cancelled.
func startBesideHash(ctx context.Context, path, expected string) *besideHash {
	hashCtx, cancel := context.WithCancel(ctx)
	h := &besideHash{cancel: cancel, done: make(chan struct{})}

	go func() {
		defer close(h.done)

		started := time.Now()
		_, h.err = verifySetBesideCount(hashCtx, path, expected)
		h.took = time.Since(started)
	}()

	return h
}

// wait returns the result of the check once it has ended.
func (h *besideHash) wait() error {
	<-h.done

	return h.err
}

// stop cancels the check and waits for its goroutine to end; it does nothing more once it has.
func (h *besideHash) stop() {
	h.cancel()
	<-h.done
}

// piecesForParallelCount returns the pieces of utxoFile when it is a compressed set in a directory
// of two or more, and there are workers enough to read them side by side, and nil otherwise. A
// directory that cannot be listed is left for the count in one pass to report.
func piecesForParallelCount(utxoFile string) []string {
	if countWorkers < 2 || !isCompressedUTXOSet(utxoFile) {
		return nil
	}

	if info, err := os.Stat(utxoFile); err != nil || !info.IsDir() {
		return nil
	}

	pieces, err := utxoSetPieces(utxoFile)
	if err != nil || len(pieces) < 2 {
		return nil
	}

	return pieces
}

// readPieceTip reads the tip height from the header at the start of piece 0.
func readPieceTip(path string) (uint32, error) {
	f, err := openRegularFile(path)
	if err != nil {
		return 0, err
	}

	defer func() { _ = f.Close() }()

	dec, err := zstd.NewReader(f, zstd.WithDecoderConcurrency(1))
	if err != nil {
		return 0, errors.NewProcessingError("failed to start the zstd decoder for %s", path, err)
	}

	defer dec.Close()

	_, height, err := readUTXOSetHeader(bufio.NewReader(dec))

	return height, err
}

// seedCounter counts records by height: one worker's, or the sum of several.
type seedCounter struct {
	layout    *seedLayout
	utxos     uint64
	tipHeight uint32
}

func newSeedCounter(tipHeight uint32) *seedCounter {
	return &seedCounter{
		layout:    &seedLayout{counts: make([]uint32, uint64(tipHeight)+1), coinbaseAt: make([]bool, uint64(tipHeight)+1)},
		tipHeight: tipHeight,
	}
}

// addRecord counts one whole record from its height, coinbase flag and number of outputs, refusing a
// height above the tip or a second coinbase at one height.
func (c *seedCounter) addRecord(height uint32, coinbase bool, outputs uint32) error {
	if height > c.tipHeight {
		return errors.NewProcessingError("a record is at height %d, above the tip %d", height, c.tipHeight)
	}

	c.utxos += uint64(outputs)

	if coinbase {
		if c.layout.coinbaseAt[height] {
			return errors.NewProcessingError("a second coinbase at height %d", height)
		}

		c.layout.coinbaseAt[height] = true
		c.layout.coinbase++

		return nil
	}

	c.layout.counts[height]++
	c.layout.nonCoinbase++

	return nil
}

// merge adds the counts of other, refusing a coinbase at a height where c has one.
func (c *seedCounter) merge(other *seedCounter) error {
	for height, n := range other.layout.counts {
		c.layout.counts[height] += n
	}

	for height, has := range other.layout.coinbaseAt {
		if !has {
			continue
		}

		if c.layout.coinbaseAt[height] {
			return errors.NewProcessingError("a second coinbase at height %d, in another piece", height)
		}

		c.layout.coinbaseAt[height] = true
	}

	c.layout.nonCoinbase += other.layout.nonCoinbase
	c.layout.coinbase += other.layout.coinbase
	c.utxos += other.utxos

	return nil
}

// walkEnd is where a walk over records stopped: in the first piece after the one it began in, at the
// offset of the next record, or at the end of the set.
type walkEnd struct {
	piece  int    // the piece the walk stopped in
	offset int64  // the bytes of that piece the walk took, which is where its first record starts
	ended  bool   // the walk reached the end of the set, which is then in the last piece
	footer []byte // the 16 bytes the set ends in, or nil when it ends after a whole record
}

// pieceResult is what a worker made of one piece: where it started counting, the records counted
// from there in counter, and where the walk stopped. The counter is nil when the piece was not
// counted: no start was found in it, or the count from the start found failed on a record.
type pieceResult struct {
	counter *seedCounter
	start   int64 // the offset in the piece counted from, or -1 when no start was found
	end     walkEnd
}

// countSeedPieces counts the records of the pieces of a compressed set by height, on workers
// goroutines that each take the next piece, and returns the sum, the footer (the 16 bytes the set
// ends in, or nil when it ends after a whole record) and how many pieces were counted again. It
// checks the pieces against each other, but not the footer, which only the caller needs to hold to
// what it counted.
//
// Each worker counts its piece from the start it found (see countSeedLayoutParallel) and carries on
// into the next pieces until it has counted the record the piece ends in, where the next piece's
// first record really starts. Once every piece is counted, the pieces are judged in order, from the
// start of the first record of piece 0: a piece whose start found is where the record before it ended
// keeps its count, a piece the record before it runs over is not counted, and any other is counted
// again from where the record before it ended. The workers all stop when one fails or ctx is
// cancelled, and none outlives the call.
//
// What a call holds is bounded. Each piece has a counter, 5 bytes per height up to the tip (about
// 5 MB at a tip near one million, 80 MiB at maxSeedTipHeight) that lives until the pieces are judged
// and its count is added to the sum, which countSeedLayoutParallel keeps at most countCounterBytesMax
// over all pieces. Each worker has one zstd decoder, whose window is that of the frames it reads (at
// most 512 MiB, as for the import), a 1 MiB read buffer, and at most countHeadMax bytes while it looks
// for a piece's first record start. A record is skipped as it is read, whatever its size.
func countSeedPieces(ctx context.Context, pieces []string, tipHeight uint32, workers int) (*seedCounter, []byte, int, error) {
	stop, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		next     atomic.Int64
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
		results  = make([]pieceResult, len(pieces))
	)

	fail := func(err error) {
		mu.Lock()
		defer mu.Unlock()

		if firstErr == nil {
			firstErr = err
		}

		cancel()
	}

	for range workers {
		wg.Go(func() {
			worker, err := newCountWorker(tipHeight)
			if err != nil {
				fail(err)

				return
			}

			defer worker.close()

			for stop.Err() == nil {
				i := int(next.Add(1)) - 1
				if i >= len(pieces) {
					return
				}

				if results[i], err = worker.countPiece(stop, pieces, i); err != nil {
					fail(errors.NewProcessingError("piece %s", filepath.Base(pieces[i]), err))

					return
				}
			}
		})
	}

	wg.Wait()

	// The caller's own cancellation first, so that it is reported as such, whichever worker saw it.
	if err := ctx.Err(); err != nil {
		return nil, nil, 0, err
	}

	if firstErr != nil {
		return nil, nil, 0, firstErr
	}

	return judgePieces(ctx, pieces, tipHeight, results)
}

// judgePieces adds the counts of the pieces in order, as countSeedPieces describes, and counts a piece
// again where its own start found is not where the records before it end. Piece 0 starts at its first
// record, so the true start of each next piece is where the last walk it trusts ended, and a walk
// from a start that was not the true one is never trusted.
func judgePieces(ctx context.Context, pieces []string, tipHeight uint32, results []pieceResult) (*seedCounter, []byte, int, error) {
	total := newSeedCounter(tipHeight)
	end := results[0].end

	if err := total.merge(results[0].counter); err != nil {
		return nil, nil, 0, err
	}

	results[0] = pieceResult{}

	var (
		again  int
		worker *countWorker
	)

	defer func() {
		if worker != nil {
			worker.close()
		}
	}()

	for i := 1; i < len(pieces); i++ {
		result := results[i]
		results[i] = pieceResult{}

		// The record before it runs over this piece, or on to the end of the set: it holds no record.
		if end.ended || i < end.piece {
			continue
		}

		if result.counter == nil || result.start != end.offset {
			var err error

			if worker == nil {
				if worker, err = newCountWorker(tipHeight); err != nil {
					return nil, nil, 0, err
				}
			}

			if result.counter, result.end, err = worker.countFrom(ctx, pieces, i, end.offset); err != nil {
				return nil, nil, 0, errors.NewProcessingError("piece %s", filepath.Base(pieces[i]), err)
			}

			again++
		}

		if err := total.merge(result.counter); err != nil {
			return nil, nil, 0, err
		}

		end = result.end
	}

	return total, end.footer, again, nil
}

// countWorker reads pieces for countSeedPieces with one zstd decoder and one read buffer.
type countWorker struct {
	dec       *zstd.Decoder
	reader    *bufio.Reader
	tipHeight uint32
}

func newCountWorker(tipHeight uint32) (*countWorker, error) {
	dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
	if err != nil {
		return nil, errors.NewProcessingError("failed to start a zstd decoder", err)
	}

	return &countWorker{dec: dec, reader: bufio.NewReaderSize(nil, countReadBuffer), tipHeight: tipHeight}, nil
}

func (w *countWorker) close() { w.dec.Close() }

// countPiece counts the records of pieces[index], from its first record start (see
// countSeedLayoutParallel): from the end of the file header for piece 0, and from the first offset
// at which records are found to start for any other. A piece with no such offset, or whose count from
// it fails on its records, is returned with no counter, for the judge to count again. A fault of the
// bytes read, or any fault in piece 0, is an error.
func (w *countWorker) countPiece(ctx context.Context, pieces []string, index int) (pieceResult, error) {
	if index == 0 {
		counter, end, err := w.countFrom(ctx, pieces, 0, -1)

		return pieceResult{counter: counter, end: end}, err
	}

	chain := &pieceChain{ctx: ctx, worker: w, pieces: pieces}
	defer chain.close()

	if err := chain.open(index); err != nil {
		return pieceResult{}, err
	}

	start, found, err := w.findStart(ctx, chain)
	chain.close()

	if err != nil || !found {
		return pieceResult{start: -1}, err
	}

	counter, end, err := w.countFrom(ctx, pieces, index, start)

	if isStreamError(err) {
		return pieceResult{}, err
	}

	if err != nil {
		return pieceResult{start: start}, nil
	}

	return pieceResult{counter: counter, start: start, end: end}, nil
}

// countFrom counts the records from byte offset of pieces[index], or from the end of the file header
// with a negative offset, on into the later pieces until it has counted the last record that starts in
// pieces[index]. It returns the counter and where the walk stopped (see walkEnd).
func (w *countWorker) countFrom(ctx context.Context, pieces []string, index int, offset int64) (*seedCounter, walkEnd, error) {
	chain := &pieceChain{ctx: ctx, worker: w, pieces: pieces}
	defer chain.close()

	if err := chain.open(index); err != nil {
		return nil, walkEnd{}, err
	}

	if offset < 0 {
		if _, _, err := readUTXOSetHeader(chain.worker.reader); err != nil {
			return nil, walkEnd{}, err
		}
	} else if err := chain.Discard(offset); err != nil {
		return nil, walkEnd{}, err
	}

	counter := newSeedCounter(w.tipHeight)

	end, err := chain.walk(counter)
	if err != nil {
		return nil, walkEnd{}, err
	}

	return counter, end, nil
}

// findStart reads the start of a piece into a buffer that starts at countHeadStart bytes (countHeadMax
// when that is less) and doubles to countHeadMax, until findRecordStart finds a first record start in
// it, and returns its offset. It returns found false when there is none: the piece ends first, the
// buffer is full, or the search takes more than countStartSteps steps (see findRecordStart) over all
// the buffer sizes together, so that a piece built to look like records at every offset does not keep
// the worker busy. A start found is a guess, which the judge holds to where the record before the
// piece ends.
func (w *countWorker) findStart(ctx context.Context, chain *pieceChain) (int64, bool, error) {
	buf := make([]byte, 0, min(countHeadStart, countHeadMax))
	budget := countStartSteps

	for {
		n, err := io.ReadFull(chain.worker.reader, buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		ended := err != nil

		if ended && chain.src.err != io.EOF {
			return 0, false, &countStreamError{errors.NewProcessingError("reading the start of the piece", err)}
		}

		if err = ctx.Err(); err != nil {
			return 0, false, &countStreamError{err}
		}

		if off, ok := findRecordStart(buf, w.tipHeight, &budget); ok {
			return int64(off), true, nil
		}

		if budget < 0 || ended || cap(buf) >= countHeadMax {
			return 0, false, nil
		}

		grown := make([]byte, len(buf), 2*cap(buf))
		copy(grown, buf)
		buf = grown
	}
}

// countDiscardChunk is the most bytes a skip takes before it looks at its context again. A variable
// so that a test can lower it.
var countDiscardChunk = 64 << 20

// pieceChain reads the pieces of a set, from one on, as a single stream of records: piece after piece,
// through its worker's one decoder and read buffer. It takes the bytes of a piece through that
// piece's own buffer, so offset is exact: the bytes taken from the piece it is in.
type pieceChain struct {
	ctx    context.Context
	worker *countWorker
	pieces []string
	index  int
	file   *os.File
	src    *utxoSetDecoder
	offset int64
}

// open starts reading pieces[index] from its first byte.
func (c *pieceChain) open(index int) error {
	c.close()

	if err := c.ctx.Err(); err != nil {
		return &countStreamError{err}
	}

	f, err := openRegularFile(c.pieces[index])
	if err != nil {
		return &countStreamError{err}
	}

	if err = c.worker.dec.Reset(f); err != nil {
		_ = f.Close()

		return &countStreamError{errors.NewProcessingError("failed to start the zstd decoder", err)}
	}

	c.file, c.index, c.offset = f, index, 0
	c.src = &utxoSetDecoder{decoder: c.worker.dec}
	c.worker.reader.Reset(c.src)

	return nil
}

func (c *pieceChain) close() {
	if c.file != nil {
		_ = c.file.Close()
		c.file = nil
	}
}

// endOrNext handles err, which the current piece's reader gave when it could give no more bytes. A clean
// end of the piece is only the decoder's own end of stream: a truncated or damaged frame is a fault of
// the bytes. At the clean end of a piece it opens the next, or reports the end of the set when there is
// none.
func (c *pieceChain) endOrNext(err error) (bool, error) {
	if err != io.EOF {
		return false, &countStreamError{errors.NewProcessingError("reading the records", err)}
	}

	if c.index+1 >= len(c.pieces) {
		return true, nil
	}

	return false, c.open(c.index + 1)
}

// Read reads from the current piece, and from the next when it has ended: io.EOF is the end of the
// last piece.
func (c *pieceChain) Read(p []byte) (int, error) {
	for {
		n, err := c.worker.reader.Read(p)
		c.offset += int64(n)

		if n > 0 || err == nil {
			return n, nil
		}

		ended, nextErr := c.endOrNext(err)
		if nextErr != nil {
			return 0, nextErr
		}

		if ended {
			return 0, io.EOF
		}
	}
}

// Discard skips n bytes, over as many pieces as it takes, looking at the context before each chunk of
// countDiscardChunk bytes it skips after the first. It returns io.ErrUnexpectedEOF when the set ends
// first.
func (c *pieceChain) Discard(n int64) error {
	chunk := int64(countDiscardChunk)

	for first := true; n > 0; first = false {
		if !first {
			if err := c.ctx.Err(); err != nil {
				return &countStreamError{err}
			}
		}

		skipped, err := c.worker.reader.Discard(int(min(n, chunk)))
		c.offset += int64(skipped)
		n -= int64(skipped)

		if err == nil {
			continue
		}

		ended, nextErr := c.endOrNext(err)
		if nextErr != nil {
			return nextErr
		}

		if ended {
			return io.ErrUnexpectedEOF
		}
	}

	return nil
}

// atEnd moves on past pieces that are used up, and reports whether the whole set is.
func (c *pieceChain) atEnd() (bool, error) {
	for {
		_, err := c.worker.reader.Peek(1)
		if err == nil {
			return false, nil
		}

		if ended, nextErr := c.endOrNext(err); ended || nextErr != nil {
			return ended, nextErr
		}
	}
}

// walk counts whole records into counter from where the chain is, until it has counted the last record
// that starts in the piece it began in, or reaches the end of the set. When a piece ends on a record
// boundary the walk stops in the next piece at offset 0 without reading from it. It refuses what the
// count in one pass refuses, and returns a countStreamError for a fault of the bytes read, which a
// caller that guessed its start must not take for a fault of the set.
func (c *pieceChain) walk(counter *seedCounter) (walkEnd, error) {
	var (
		start  = c.index
		header [recordHeaderBytes]byte
	)

	for n := 0; ; n++ {
		if n%256 == 0 {
			if err := c.ctx.Err(); err != nil {
				return walkEnd{}, &countStreamError{err}
			}
		}

		ended, err := c.atEnd()
		if err != nil {
			return walkEnd{}, err
		}

		if ended {
			return walkEnd{piece: c.index, ended: true}, nil
		}

		if c.index > start {
			return walkEnd{piece: c.index, offset: c.offset}, nil
		}

		rec, err := walkRecord(c, &header)
		if err != nil {
			if boundary, ok := err.(*utxopersister.ErrRecordBoundary); ok { //nolint:errorlint // the type itself, not wrapped
				return walkEnd{piece: c.index, ended: true, footer: bytes.Clone(boundary.FooterBytes[:])}, nil
			}

			return walkEnd{}, err
		}

		if err = counter.addRecord(rec.height, rec.coinbase, rec.outputs); err != nil {
			return walkEnd{}, err
		}
	}
}

// checkCountedFooter compares the counts read with the file's footer: the bytes the records ended
// at, or, when they ended at a clean EOF, the footer read by seeking f. A compressed set has no f,
// so its footer comes from the stream or not at all.
func checkCountedFooter(f io.Reader, footer []byte, txs, utxos uint64) error {
	var (
		wantTxs, wantUTXOs uint64
		err                error
	)

	switch {
	case footer != nil:
		wantTxs, wantUTXOs, err = utxopersister.DecodeFooter(footer)
	case f == nil:
		err = errors.NewProcessingError("the records ended without a footer")
	default:
		wantTxs, wantUTXOs, err = utxopersister.GetFooter(f)
	}

	if err != nil {
		return errors.NewProcessingError("reading the footer", err)
	}

	if wantTxs != txs || wantUTXOs != utxos {
		return errors.NewProcessingError("the footer says %d transactions and %d UTXOs, the records hold %d and %d", wantTxs, wantUTXOs, txs, utxos)
	}

	return nil
}

// frameHeight reads a record's height and coinbase flag from its raw frame.
func frameHeight(frame []byte) (uint32, bool) {
	encoded := binary.LittleEndian.Uint32(frame[32:36])

	return encoded >> 1, encoded&1 == 1
}

// seedPositioner hands out one pass's positions: each pass reads every record of the file in the
// same order, so each pass's own positioner gives a record the same position.
type seedPositioner struct {
	layout       *seedLayout
	grant        lane.Grant
	blockIDs     []uint32
	seen         []uint32
	coinbaseSeen []bool
}

func (s *seededLanes) positioner() *seedPositioner {
	return &seedPositioner{layout: s.layout, grant: s.grant, blockIDs: s.blockIDs, seen: make([]uint32, len(s.layout.counts)), coinbaseSeen: make([]bool, len(s.layout.coinbaseAt))}
}

// next returns the packed lane position of the record in frame, the next one read: a coinbase takes
// its block's coinbase lane position, any other record the next position of its height's stretch.
// A record the count did not see, as a file changed since, is refused rather than given a position
// outside its height's stretch, and so is a coinbase of a block with no coinbase lane position.
func (p *seedPositioner) next(frame []byte) (uint64, error) {
	height, coinbase := frameHeight(frame)

	var offset uint64

	switch {
	case coinbase:
		if uint64(height) >= uint64(len(p.layout.coinbaseAt)) || !p.layout.coinbaseAt[height] {
			return lane.None, errors.NewProcessingError("the file holds a coinbase at height %d that was not counted", height)
		}

		// Both would take the one coinbase lane position of the block.
		if p.coinbaseSeen[height] {
			return lane.None, errors.NewProcessingError("the file holds a second coinbase at height %d", height)
		}

		if uint64(height) >= uint64(len(p.blockIDs)) {
			return lane.None, errors.NewProcessingError("the coinbase at height %d has no block ID to take its position from", height)
		}

		position := lane.CoinbasePosition(p.blockIDs[height])
		if position == lane.None {
			return lane.None, errors.NewProcessingError("the coinbase at height %d is of block ID 0, which has no coinbase lane position", height)
		}

		p.coinbaseSeen[height] = true

		return position, nil
	case uint64(height) >= uint64(len(p.seen)) || p.seen[height] >= p.layout.counts[height]:
		return lane.None, errors.NewProcessingError("the file holds more records at height %d than were counted", height)
	default:
		offset = p.layout.base[height] + uint64(p.seen[height])
		p.seen[height]++
	}

	return lane.Pack(p.grant.Lane, p.grant.First+offset), nil
}

// prepareSeedLanes readies a seed at shadow: it checks the UTXO store can hold every lane column,
// counts the file's records by height, reads the block ID of each height, takes the grant, and
// refuses a store already holding this file's records at other positions. The block IDs are read
// before the grant, so a main chain it cannot read leaves nothing recorded.
func prepareSeedLanes(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, bcStore blockchain.Store,
	utxoStore utxo.Store, utxoFile string, tip chainhash.Hash, expectedSHA256 string) (*seededLanes, error) {
	if err := checkLaneSchema(ctx, utxoStore); err != nil {
		return nil, err
	}

	logger.Infof("[seeder lanes] counting the records of %s by height", utxoFile)

	layout, err := countSeedLayoutWithChecksum(ctx, logger, utxoFile, expectedSHA256)
	if err != nil {
		return nil, err
	}

	if layout.total() == 0 {
		return nil, errors.NewProcessingError("%s holds no record to give a lane position", utxoFile)
	}

	blockIDs, err := seedBlockIDs(ctx, bcStore, tip, layout)
	if err != nil {
		return nil, err
	}

	grant, err := takeSeederGrant(ctx, logger, bcStore, tSettings, tip, layout.nonCoinbase)
	if err != nil {
		return nil, err
	}

	lanes := &seededLanes{layout: layout, grant: grant, blockIDs: blockIDs}

	if err = checkExistingPositions(ctx, utxoStore, utxoFile, lanes, missingPass); err != nil {
		return nil, err
	}

	return lanes, nil
}

// checkRecordedPositions opens the UTXO store and checks it holds the file's first records at the
// positions lanes gives them, for a run that relies on an earlier import instead of importing.
// missing says what a record the store does not hold does.
func checkRecordedPositions(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, utxoFile string, lanes *seededLanes, missing missingRecords) error {
	store, err := utxofactory.NewStore(ctx, logger, tSettings, "seeder", false)
	if err != nil {
		return errors.NewStorageError("failed to create utxostore", err)
	}

	defer func() {
		if closeErr := store.Close(ctx); closeErr != nil {
			logger.Warnf("[seeder lanes] closing the UTXO store opened to check positions: %v", closeErr)
		}
	}()

	return checkExistingPositions(ctx, store, utxoFile, lanes, missing)
}

// checkRecordsHavePositions refuses a UTXO store holding any of the file's first records at a position
// outside grant, as an import at off or a store seeded from another grant leaves; grants never
// overlap, so a position inside it is this seed's. A coinbase record must hold a position in the
// coinbase lane instead, which no grant covers. A record it does not hold, such as one spent and
// pruned since, passes.
func checkRecordsHavePositions(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, utxoFile string, grant lane.Grant) error {
	store, err := utxofactory.NewStore(ctx, logger, tSettings, "seeder", false)
	if err != nil {
		return errors.NewStorageError("failed to create utxostore", err)
	}

	defer func() {
		if closeErr := store.Close(ctx); closeErr != nil {
			logger.Warnf("[seeder lanes] closing the UTXO store opened to check positions: %v", closeErr)
		}
	}()

	s, _, _, err := openUTXOSetFile(utxoFile, false)
	if err != nil {
		return err
	}

	defer func() {
		_ = s.Close()
	}()

	reader := s.reader

	for i := 0; i < probedRecords; i++ {
		frame, _, readErr := utxopersister.ReadUTXOWrapperFrame(reader, nil)
		if readErr != nil {
			var boundary *utxopersister.ErrRecordBoundary
			if errors.As(readErr, &boundary) || errors.Is(readErr, io.EOF) {
				return nil
			}

			return errors.NewProcessingError("reading %s", utxoFile, readErr)
		}

		var txid chainhash.Hash

		copy(txid[:], frame[:32])

		md, getErr := store.Get(ctx, &txid, fields.LanePosition)
		if getErr != nil {
			if errors.Is(getErr, errors.ErrTxNotFound) {
				continue
			}

			return errors.NewStorageError("could not read the lane position of %s", txid.String(), getErr)
		}

		_, coinbase := frameHeight(frame)
		if coinbase {
			if !lane.InCoinbaseLane(md.LanePosition) {
				l, p := lane.Unpack(md.LanePosition)

				return errors.NewProcessingError("the UTXO store holds the coinbase %s at lane %d position %d, outside the coinbase lane %d: it was imported again at off, or from another grant, since. Wipe the UTXO store, and the blockchain database too if any process has run at shadow on it since, then re-run with -force", txid.String(), l, p, lane.CoinbaseLane)
			}

			continue
		}

		if l, p := lane.Unpack(md.LanePosition); !lane.Valid(md.LanePosition) || l != grant.Lane || p < grant.First || p > grant.Last {
			return errors.NewProcessingError("the UTXO store holds %s at lane %d position %d, outside this seed's grant of lane %d positions %d to %d: it was imported again at off, or from another grant, since. Wipe the UTXO store, and the blockchain database too if any process has run at shadow on it since, then re-run with -force", txid.String(), l, p, grant.Lane, grant.First, grant.Last)
		}
	}

	return nil
}

// checkSeededAtShadow refuses to call a completed seed done at shadow unless it was stamped. The
// blockchain store must record the grant of the seed of utxoFile's tip, and the seed is done when
// it also records every row written. Otherwise, as after a forced re-run that stopped before its
// rows over an earlier checkpoint, the block store's imported-tip record must name this tip, since
// an import of another snapshot since leaves this seed's records in place, and the UTXO store must
// hold the file's first records at the grant's positions: a grant alone proves nothing, because a
// seed refused after taking one leaves it recorded. A record it does not hold passes, as one a node
// spent and pruned since, unless it holds none of them. It then returns the tip with the lanes. The caller reads the stored BlockAssembler
// checkpoint first: one it cannot read or decode stops the run before any write; otherwise it writes
// the rows, then this tip's checkpoint unless the stored one is above the tip, which it keeps. A
// done seed returns nil.
func checkSeededAtShadow(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, store blockchain.Store, blockStore blob.Store, utxoFile string) (*utxoSetTip, error) {
	tip, err := readUTXOSetTip(utxoFile)
	if err != nil {
		return nil, err
	}

	recorded, ok, err := readSeederGrant(ctx, store, tip.hash)
	if err != nil || !ok {
		if err == nil {
			err = errors.NewProcessingError("utxostore_laneMigration is shadow but the blockchain store records no lane grant for the seed of %s: either lastProcessed.dat is from another snapshot's seed, or this snapshot was imported at off and its records have no lane position. Only in the second case, wipe the UTXO store, and the blockchain database too if any process has run at shadow on it since, then re-run with -force", tip.hash.String())
		}

		return nil, err
	}

	// Once every row is written the seed is done. Its records may have been spent and pruned since,
	// so a missing one proves nothing, but one the store holds without a position was imported again
	// at off since.
	written, err := seededRowsWritten(ctx, store, tip.hash)
	if err != nil {
		return nil, err
	}

	if written {
		return nil, checkRecordsHavePositions(ctx, logger, tSettings, utxoFile, recorded.grant)
	}

	matches, err := importedTipMatches(ctx, logger, blockStore, tip, utxoFile)
	if err != nil {
		return nil, err
	}

	if !matches {
		return nil, errors.NewProcessingError("the seed of %s has its rows not all written, but the block store's imported-tip record does not name it (the warning above says whether it is missing, unreadable or names another snapshot): if it is missing or unreadable and no node has run on these stores since the import, re-run with -force over them; otherwise wipe the UTXO store, and the blockchain database too if any process has run at shadow on it since, then re-run with -force", tip.hash.String())
	}

	if tip.lanes, err = recordedSeedLanes(ctx, logger, store, utxoFile, tip.hash, recorded); err != nil {
		return nil, err
	}

	if err = checkRecordedPositions(ctx, logger, tSettings, utxoFile, tip.lanes, missingPassUnlessAll); err != nil {
		return nil, err
	}

	logger.Warnf("[seeder lanes] the seed of %s is imported but its rows are not all written; once the stored checkpoint reads, writing them, and its checkpoint unless the stored one is above the tip", tip.hash.String())

	tip.rowsOnly = true

	return tip, nil
}

// laneGrantAtOrAbove returns one grant handed out at or above height, or false when there is none.
func laneGrantAtOrAbove(ctx context.Context, store blockchain.Store, height uint32) (lane.CapGrant, bool, error) {
	var (
		g  lane.CapGrant
		ok bool
	)

	if err := withDBTimeout(ctx, func(ctx context.Context) error {
		var readErr error

		g, ok, readErr = store.LaneGrantAtOrAbove(ctx, height)

		return readErr
	}); err != nil {
		return lane.CapGrant{}, false, errors.NewStorageError("could not read the lane grants already handed out", err)
	}

	return g, ok, nil
}

// checkOwnAbandonedGrants refuses a new grant over the grants already handed out unless they come
// from runs that opened a lease and stopped before recording a grant: this seed left its pending
// record, no grant is at a later height, and no other snapshot's seed opened the last lease. Such
// grants, at height 0 like every seed's, hold no row. A grant at a later height came from something
// else, such as a node run since, whose blocks may hold rows.
func checkOwnAbandonedGrants(ctx context.Context, store blockchain.Store, tip chainhash.Hash, earlier lane.CapGrant) error {
	refuse := func() error {
		return errors.NewProcessingError("the blockchain store has handed out lane positions before (lane %d from position %d), so its blocks may already hold lane rows this seed cannot replace: seed at shadow into a blockchain database and UTXO store that are both empty", earlier.Lane, earlier.First)
	}

	pending, err := readState(ctx, store, seederStateKey(seederPendingKeyPrefix, tip))
	if err != nil {
		return err
	}

	if !bytes.Equal(pending, tip[:]) {
		return refuse()
	}

	later, laterOK, err := laneGrantAtOrAbove(ctx, store, 1)
	if err != nil {
		return err
	}

	if laterOK {
		earlier = later

		return refuse()
	}

	// Another snapshot's seed that opened its lease after this one stopped owns a grant here.
	owner, err := readState(ctx, store, seederLastLeaseKey)
	if err != nil {
		return err
	}

	if len(owner) > 0 && !bytes.Equal(owner, tip[:]) {
		var other chainhash.Hash

		copy(other[:], owner)

		return errors.NewProcessingError("the blockchain store holds the lane grant of the seed of %s, which opened its lease after this seed of %s stopped: seed this snapshot into a blockchain database and UTXO store that are both empty", other.String(), tip.String())
	}

	return nil
}

// seederHolder names the seeder's lane lease.
func seederHolder() string {
	host, err := os.Hostname()
	if err != nil {
		host = "unknown-host"
	}

	return lane.SeedHolderPrefix + host
}

// takeSeederGrant returns the grant a seed of the snapshot at tip takes its positions from: the one
// an earlier run of this seed recorded, or a new one. A new grant is one lease's first grant, sized
// for ordinary, the file's records that are not coinbases: one position each, and at least one,
// so the seed needs no renewals; a file of more than
// settings.MaxLaneGrant such records, 2^40, is refused; the lease is released at once, which
// leaves the grant the seeder's, since every later grant in the lane starts above it. It is
// recorded at height 0, because every record it numbers is mined below the snapshot's tip.
func takeSeederGrant(ctx context.Context, logger ulogger.Logger, store blockchain.Store, tSettings *settings.Settings,
	tip chainhash.Hash, ordinary uint64) (lane.Grant, error) {
	records := grantPositions(ordinary)
	recorded, ok, err := readSeederGrant(ctx, store, tip)
	if err != nil {
		return lane.Grant{}, err
	}

	if ok && recorded.grant.Len() == records && recorded.records == ordinary {
		logger.Infof("[seeder lanes] reusing the grant of an earlier run of this seed: lane %d positions %d to %d", recorded.grant.Lane, recorded.grant.First, recorded.grant.Last)

		return recorded.grant, nil
	}

	if ok {
		return lane.Grant{}, errors.NewProcessingError("the blockchain store's lane grant for the seed of %s was taken for %d ordinary records, and this file of that tip holds %d: seed it into a blockchain database and UTXO store that are both empty", tip.String(), recorded.records, ordinary)
	}

	// Rows are insert-only, so a block that already has rows, from another seed or from live
	// blocks, could never take this seed's. A database that ever handed out a position may hold
	// such rows, so a new grant needs one that never did.
	earlier, handedOut, err := laneGrantAtOrAbove(ctx, store, 0)
	if err != nil {
		return lane.Grant{}, err
	}

	if handedOut {
		if err = checkOwnAbandonedGrants(ctx, store, tip, earlier); err != nil {
			return lane.Grant{}, err
		}
	}

	if err = withDBTimeout(ctx, func(ctx context.Context) error {
		return store.SetState(ctx, seederStateKey(seederPendingKeyPrefix, tip), tip[:])
	}); err != nil {
		return lane.Grant{}, errors.NewStorageError("could not record the seeder's pending lane grant", err)
	}

	var (
		id lane.LeaseID
		g  lane.Grant
	)

	if err = withDBTimeout(ctx, func(ctx context.Context) error {
		var openErr error

		id, g, _, openErr = store.OpenLaneLease(ctx, blockchainoptions.LaneLeaseOpen{
			Holder:     seederHolder(),
			Height:     0,
			GrantMin:   records,
			CloseAfter: tSettings.BlockChain.LaneLeaseCloseAfter,
		})

		return openErr
	}); err != nil {
		return lane.Grant{}, errors.NewServiceError("could not open the seeder's lane lease", err)
	}

	release := func(lastTaken uint64) {
		if relErr := withDBTimeout(ctx, func(ctx context.Context) error {
			_, err := store.ReleaseLaneLease(ctx, blockchainoptions.LaneLeaseRelease{Lease: id, Lane: g.Lane, LastTaken: lastTaken})
			return err
		}); relErr != nil {
			logger.Warnf("[seeder lanes] could not release the seeder's lane lease on lane %d, it closes as lapsed: %v", g.Lane, relErr)
		}
	}

	// Names this tip as the last seed to open a lease, so a retry of another snapshot's seed
	// that stopped before opening its own does not take a grant over this one.
	if err = setSeederState(ctx, store, seederLastLeaseKey, tip[:]); err != nil {
		release(0)

		return lane.Grant{}, err
	}

	if g.Len() < records {
		release(0)

		return lane.Grant{}, errors.NewProcessingError("lane %d granted %d positions, the seed needs %d", g.Lane, g.Len(), records)
	}

	g.Last = g.First + records - 1

	if err = withDBTimeout(ctx, func(ctx context.Context) error {
		return store.SetState(ctx, seederStateKey(seederGrantKeyPrefix, tip), encodeSeederGrant(tip, ordinary, g))
	}); err != nil {
		release(0)

		return lane.Grant{}, errors.NewStorageError("could not record the seeder's lane grant", err)
	}

	release(g.Last)

	// The grant is recorded, so the pending record has done its job; left set, it would let a later
	// seed of this tip past the check for earlier grants.
	if err = withDBTimeout(ctx, func(ctx context.Context) error {
		return store.SetState(ctx, seederStateKey(seederPendingKeyPrefix, tip), []byte{})
	}); err != nil {
		return lane.Grant{}, errors.NewStorageError("could not clear the seeder's pending lane grant", err)
	}

	logger.Infof("[seeder lanes] took lane %d positions %d to %d", g.Lane, g.First, g.Last)

	return g, nil
}

// seederGrantVersion is the version of the grant record. Version 1 numbered coinbases in the
// grant, and version 2 recorded the grant size instead of the number of ordinary records.
// readSeederGrant refuses both.
const seederGrantVersion = 3

// seederGrant is the grant record an earlier run left; records is the number of ordinary records,
// those that are not coinbases.
type seederGrant struct {
	tip     chainhash.Hash
	records uint64
	grant   lane.Grant
}

func encodeSeederGrant(tip chainhash.Hash, records uint64, g lane.Grant) []byte {
	b := make([]byte, seederGrantRecordBytes)
	b[0] = seederGrantVersion
	copy(b[1:33], tip[:])
	binary.LittleEndian.PutUint64(b[33:41], records)
	b[41] = g.Lane
	binary.LittleEndian.PutUint64(b[42:50], g.First)
	binary.LittleEndian.PutUint64(b[50:58], g.Last)

	return b
}

// readState reads a blockchain store state key, nil when it holds nothing.
func readState(ctx context.Context, store blockchain.Store, key string) ([]byte, error) {
	var b []byte

	err := withDBTimeout(ctx, func(ctx context.Context) error {
		var getErr error

		b, getErr = store.GetState(ctx, key)

		return getErr
	})
	if err != nil {
		if isNoState(err) {
			return nil, nil
		}

		return nil, errors.NewStorageError("could not read the seeder's state %s", key, err)
	}

	return b, nil
}

// readSeederGrant returns the grant record an earlier run of the seed of tip left, if any.
func readSeederGrant(ctx context.Context, store blockchain.Store, tip chainhash.Hash) (seederGrant, bool, error) {
	b, err := readState(ctx, store, seederStateKey(seederGrantKeyPrefix, tip))
	if err != nil || len(b) == 0 {
		return seederGrant{}, false, err
	}

	if b[0] == 1 || b[0] == 2 {
		return seederGrant{}, false, errors.NewProcessingError("the seeder's lane grant record of the seed of %s is version %d, from an earlier build whose record this build cannot use: wipe the UTXO store, the blockchain database AND the block store, then run the seeder again without -force", tip.String(), b[0])
	}

	if len(b) != seederGrantRecordBytes || b[0] != seederGrantVersion {
		return seederGrant{}, false, errors.NewProcessingError("the seeder's lane grant record is %d bytes of version %d, not %d bytes of version %d", len(b), b[0], seederGrantRecordBytes, seederGrantVersion)
	}

	var r seederGrant

	copy(r.tip[:], b[1:33])
	r.records = binary.LittleEndian.Uint64(b[33:41])
	r.grant = lane.Grant{Lane: b[41], First: binary.LittleEndian.Uint64(b[42:50]), Last: binary.LittleEndian.Uint64(b[50:58])}

	if !lane.Valid(lane.Pack(r.grant.Lane, r.grant.First)) || r.grant.Len() != grantPositions(r.records) {
		return seederGrant{}, false, errors.NewProcessingError("the seeder's lane grant record holds lane %d positions %d to %d for %d records", r.grant.Lane, r.grant.First, r.grant.Last, r.records)
	}

	// Two tips that share the key's hash prefix are two different seeds.
	if r.tip != tip {
		return seederGrant{}, false, nil
	}

	return r, true, nil
}

// seededRowsWritten reports whether every seeded row of the seed of tip was written.
func seededRowsWritten(ctx context.Context, store blockchain.Store, tip chainhash.Hash) (bool, error) {
	b, err := readState(ctx, store, seederStateKey(seederRowsKeyPrefix, tip))
	if err != nil {
		return false, err
	}

	return bytes.Equal(b, tip[:]), nil
}

// forgetSeededRows clears the rows-done and imported records of the seed of tip if they are set,
// for an import at off. It writes nothing when neither is set, so a node that never ran at shadow
// sees no change.
func forgetSeededRows(ctx context.Context, store blockchain.Store, tip chainhash.Hash) error {
	for _, prefix := range []string{seederRowsKeyPrefix, seederImportedKeyPrefix} {
		b, err := readState(ctx, store, seederStateKey(prefix, tip))
		if err != nil {
			return err
		}

		if len(b) == 0 {
			continue
		}

		if err = setSeederState(ctx, store, seederStateKey(prefix, tip), nil); err != nil {
			return err
		}
	}

	return nil
}

// holdsSeedRecords reports whether the blockchain store holds the done records of a shadow seed of
// the snapshot in utxoFile, which an import at off clears. A named pipe is not read here, because
// it can be read once, and a set that cannot be read is reported by the import.
func holdsSeedRecords(ctx context.Context, store blockchain.Store, utxoFile string) (bool, error) {
	if info, err := os.Stat(utxoFile); err != nil || info.Mode()&os.ModeNamedPipe != 0 {
		return false, nil
	}

	tip, err := readUTXOSetTip(utxoFile)
	if err != nil {
		return false, nil //nolint:nilerr // the import reads the file again and reports it
	}

	for _, prefix := range []string{seederRowsKeyPrefix, seederImportedKeyPrefix} {
		b, err := readState(ctx, store, seederStateKey(prefix, tip.hash))
		if err != nil {
			return false, err
		}

		if len(b) > 0 {
			return true, nil
		}
	}

	return false, nil
}

// setSeederState writes a seeder state key, an empty value for unset.
func setSeederState(ctx context.Context, store blockchain.Store, key string, data []byte) error {
	if data == nil {
		data = []byte{}
	}

	return withDBTimeout(ctx, func(ctx context.Context) error {
		if err := store.SetState(ctx, key, data); err != nil {
			return errors.NewStorageError("could not write the seeder's state %s", key, err)
		}

		return nil
	})
}

// seedImported reports whether an import of the seed of tip ran to its end at shadow with the
// recorded grant, and setSeedImported records it, or, with done false, that an import has started.
func seedImported(ctx context.Context, store blockchain.Store, tip chainhash.Hash) (bool, error) {
	b, err := readState(ctx, store, seederStateKey(seederImportedKeyPrefix, tip))
	if err != nil {
		return false, err
	}

	return bytes.Equal(b, tip[:]), nil
}

func setSeedImported(ctx context.Context, store blockchain.Store, tip chainhash.Hash, done bool) error {
	var data []byte
	if done {
		data = tip[:]
	}

	return setSeederState(ctx, store, seederStateKey(seederImportedKeyPrefix, tip), data)
}

// setSeededRowsWritten records that the seeded rows of the seed of tip are all written, or, with
// done false, that an import has started and they may not be.
func setSeededRowsWritten(ctx context.Context, store blockchain.Store, tip chainhash.Hash, done bool) error {
	data := []byte{}
	if done {
		data = tip[:]
	}

	return withDBTimeout(ctx, func(ctx context.Context) error {
		if err := store.SetState(ctx, seederStateKey(seederRowsKeyPrefix, tip), data); err != nil {
			return errors.NewStorageError("could not record the seeded rows' state", err)
		}

		return nil
	})
}

// recordedSeedLanes rebuilds what a completed seed of the snapshot at tip used, for a run that does
// not import: from the grant an earlier run recorded, once an import with it ran to its end, the
// file counted again and the block IDs read again.
func recordedSeedLanes(ctx context.Context, logger ulogger.Logger, store blockchain.Store, utxoFile string, tip chainhash.Hash, recorded seederGrant) (*seededLanes, error) {
	imported, err := seedImported(ctx, store, tip)
	if err != nil {
		return nil, err
	}

	if !imported {
		return nil, errors.NewProcessingError("the blockchain store records a lane grant for the seed of %s but no import with it that ran to its end, so its records may lack positions: re-run with -force", tip.String())
	}

	layout, err := countSeedLayout(ctx, logger, utxoFile)
	if err != nil {
		return nil, err
	}

	if layout.nonCoinbase != recorded.records {
		return nil, errors.NewProcessingError("%s holds %d ordinary records, the recorded import held %d", utxoFile, layout.nonCoinbase, recorded.records)
	}

	blockIDs, err := seedBlockIDs(ctx, store, tip, layout)
	if err != nil {
		return nil, err
	}

	return &seededLanes{layout: layout, grant: recorded.grant, blockIDs: blockIDs}, nil
}

// probedRecords is how many of the file's first records checkExistingPositions looks up.
const probedRecords = 16

// missingRecords says what checkExistingPositions does with a probed record the UTXO store does not
// hold.
type missingRecords int

const (
	// missingPass passes it, for a seed about to import.
	missingPass missingRecords = iota
	// missingRefused refuses it, for -recover-checkpoint, which relies on a completed import that no
	// node has run on since: no checkpoint exists.
	missingRefused
	// missingPassUnlessAll passes it unless the store holds none of the probed records, for a plain
	// re-run that finishes the rows: a node may have run since and spent and pruned some of them,
	// but a store holding none cannot be told from a wiped one or another one.
	missingPassUnlessAll
)

// checkExistingPositions refuses a seed over a UTXO store that already holds records of this file
// with other positions: an import made at off, or from a grant the blockchain store no longer
// records. A create of an existing record is skipped, so those records would keep their positions
// while the rows name the new ones. missing says what a record missing from the store does. It
// looks up the file's first records only.
func checkExistingPositions(ctx context.Context, store utxo.Store, utxoFile string, lanes *seededLanes, missing missingRecords) error {
	s, _, _, err := openUTXOSetFile(utxoFile, false)
	if err != nil {
		return err
	}

	defer func() {
		_ = s.Close()
	}()

	reader := s.reader

	p := lanes.positioner()

	var probed, held int

	for ; probed < probedRecords; probed++ {
		frame, _, readErr := utxopersister.ReadUTXOWrapperFrame(reader, nil)
		if readErr != nil {
			// A file of fewer records ends at its footer, or at a clean end.
			var boundary *utxopersister.ErrRecordBoundary
			if errors.As(readErr, &boundary) || errors.Is(readErr, io.EOF) {
				break
			}

			return errors.NewProcessingError("reading %s", utxoFile, readErr)
		}

		want, posErr := p.next(frame)
		if posErr != nil {
			return posErr
		}

		var txid chainhash.Hash

		copy(txid[:], frame[:32])

		md, getErr := store.Get(ctx, &txid, fields.LanePosition)
		if getErr != nil {
			if errors.Is(getErr, errors.ErrTxNotFound) {
				if missing == missingRefused {
					return errors.NewProcessingError("the UTXO store does not hold %s, which a completed import of this seed wrote: it was spent and pruned since, or the store was wiped or is another one. Wipe the UTXO store, and the blockchain database too if any process has run at shadow on it since, then re-run with -force", txid.String())
				}

				continue
			}

			return errors.NewStorageError("could not read the lane position of %s", txid.String(), getErr)
		}

		if md.LanePosition != want {
			wantLane, wantPos := lane.Unpack(want)
			haveLane, havePos := lane.Unpack(md.LanePosition)

			return errors.NewProcessingError("the UTXO store already holds %s at lane %d position %d, and this seed gives it lane %d position %d: the store holds an import made at off or from another grant, and a record keeps the position it has. Wipe the UTXO store, and the blockchain database too if any process has run at shadow on it since, then re-run with -force", txid.String(), haveLane, havePos, wantLane, wantPos)
		}

		held++
	}

	if missing == missingPassUnlessAll && probed > 0 && held == 0 {
		return errors.NewProcessingError("the UTXO store holds none of the first %d records of %s, which a completed import of this seed wrote: the store was wiped or is another one, or a node has spent and pruned every one of them since. Either way the store cannot be checked against this seed: wipe the UTXO store, and the blockchain database too if any process has run at shadow on it since, then re-run with -force", probed, utxoFile)
	}

	return nil
}

// checkExistingPosition refuses a record the store already holds at another position than the
// seed gives it, as an import made at off or from another grant leaves: the seeded rows would name
// a position the record never received. At off, with position lane.None, it reads nothing.
func checkExistingPosition(ctx context.Context, store utxo.Store, txid *chainhash.Hash, position uint64) error {
	if position == lane.None {
		return nil
	}

	md, err := store.Get(ctx, txid, fields.LanePosition)
	if err != nil {
		return errors.NewStorageError("could not read the lane position of %s, which the UTXO store already holds", txid.String(), err)
	}

	if md.LanePosition != position {
		haveLane, havePos := lane.Unpack(md.LanePosition)
		wantLane, wantPos := lane.Unpack(position)

		return errors.NewProcessingError("the UTXO store already holds %s at lane %d position %d, and this seed gives it lane %d position %d: the store holds an import made at off or from another grant. Wipe the UTXO store, and the blockchain database too if any process has run at shadow on it since, then re-run with -force", txid.String(), haveLane, havePos, wantLane, wantPos)
	}

	return nil
}

// checkLaneSchema refuses a seed at shadow into a store whose lane columns are not all installed,
// such as utxoset before teranode-cli prepare-lane-schema: its outputs and spend-journal rows would
// carry no position.
func checkLaneSchema(ctx context.Context, store utxo.Store) error {
	checker, ok := utxo.As[utxo.LaneSchemaChecker](store)
	if !ok {
		return nil
	}

	installed, err := checker.LaneSchemaInstalled(ctx)
	if err != nil {
		return errors.NewStorageError("could not check the UTXO store's lane columns", err)
	}

	if !installed {
		return errors.NewConfigurationError("utxostore_laneMigration is shadow but the UTXO store's lane columns are not all installed; run teranode-cli prepare-lane-schema first")
	}

	return nil
}

// seededRowsBatch is how many blocks one WriteLaneMapBatch call of writeSeededRows takes. A variable so
// the benchmark can set it; it must not pass lane.MaxRowsBatch.
var seededRowsBatch = 1000

// seededHeadersBatch is how many heights of headers one read fetches.
const seededHeadersBatch = 10_000

// readSeededBlockIDs returns the ID of the main chain's block at each height, 0 to tipHeight, read
// once in batches of seededHeadersBatch. It first creates the blocks height index, which the
// seeder's store skips on Postgres and every row insert reads through. It refuses a main chain that
// does not hold the snapshot's tip at tipHeight, a height with no block, and a block above height 0
// with ID 0, which a coinbase lane position cannot name. The calls take the bound of the seed's
// other lane calls, and the index build its own (sqlstore.CreateHeightIndex).
func readSeededBlockIDs(ctx context.Context, store blockchain.Store, tip chainhash.Hash, tipHeight uint32) ([]uint32, error) {
	if err := sqlstore.CreateHeightIndex(ctx, store.GetDB(), store.GetDBEngine()); err != nil {
		return nil, errors.NewStorageError("could not create the blocks height index the seeded rows are written through", err)
	}

	var (
		tipHeaders []*model.BlockHeader
		tipMetas   []*model.BlockHeaderMeta
	)

	err := withDBTimeout(ctx, func(ctx context.Context) error {
		var readErr error

		tipHeaders, tipMetas, readErr = store.GetBlockHeadersByHeight(ctx, tipHeight, tipHeight)

		return readErr
	})
	if err != nil {
		return nil, errors.NewStorageError("could not read the main chain at the snapshot's tip height %d", tipHeight, err)
	}

	if len(tipHeaders) != 1 || *tipHeaders[0].Hash() != tip || tipMetas[0].Height != tipHeight {
		return nil, errors.NewProcessingError("the blockchain store's main chain does not hold the snapshot's tip %s at height %d, so the seeded rows cannot name its blocks", tip.String(), tipHeight)
	}

	ids := make([]uint32, uint64(tipHeight)+1)

	for lo := uint64(0); lo <= uint64(tipHeight); lo += seededHeadersBatch {
		hi := min(lo+seededHeadersBatch-1, uint64(tipHeight))

		var metas []*model.BlockHeaderMeta

		if err = withDBTimeout(ctx, func(ctx context.Context) error {
			var readErr error

			_, metas, readErr = store.GetBlockHeadersByHeight(ctx, uint32(lo), uint32(hi)) //nolint:gosec // both are at most tipHeight

			return readErr
		}); err != nil {
			return nil, errors.NewStorageError("could not read the main chain at heights %d to %d", lo, hi, err)
		}

		found := make([]bool, hi-lo+1)

		for _, m := range metas {
			if uint64(m.Height) < lo || uint64(m.Height) > hi {
				continue
			}

			ids[m.Height] = m.ID
			found[uint64(m.Height)-lo] = true
		}

		for i, ok := range found {
			h := lo + uint64(i) //nolint:gosec // an index of the batch

			switch {
			case !ok:
				return nil, errors.NewProcessingError("the blockchain store's main chain has no block at height %d", h)
			case h > 0 && ids[h] == 0:
				return nil, errors.NewProcessingError("the blockchain store's main chain holds block ID 0 at height %d, above genesis, which a coinbase lane position cannot name", h)
			}
		}
	}

	return ids, nil
}

// seedBlockIDs reads the block IDs of the seed of tip (readSeededBlockIDs) and checks each coinbase
// of the layout is of a block with a coinbase lane position, so a refusal comes before the seed
// records anything.
func seedBlockIDs(ctx context.Context, store blockchain.Store, tip chainhash.Hash, layout *seedLayout) ([]uint32, error) {
	ids, err := readSeededBlockIDs(ctx, store, tip, uint32(len(layout.counts)-1)) //nolint:gosec // one per height up to the tip
	if err != nil {
		return nil, err
	}

	for h, has := range layout.coinbaseAt {
		if has && ids[h] == 0 {
			return nil, errors.NewProcessingError("the file holds a coinbase at height %d, whose block has ID 0 and no coinbase lane position", h)
		}
	}

	return ids, nil
}

// writeSeededRows writes the rows of every block of the snapshot's main chain, seededRowsBatch blocks
// to each WriteLaneMapBatch call, one call at a time in height order: a RowTagSeededRange row in the
// seed's lane when the block holds a record other than a coinbase, and for each block with an ID other
// than 0 a RowTagSeededRange row for its coinbase in lane.CoinbaseLane. The seeded tag lets the lane
// reader take the seeded coinbase record's stand-in block ID 0 for its block. A call is one
// transaction, rows are insert-only and a retry with the same rows writes nothing, so a run stopped
// between calls leaves whole batches and is safe to run again. After the last batch it stores the
// first lane floors (storeFirstLaneFloors), then records the rows as written.
func writeSeededRows(ctx context.Context, logger ulogger.Logger, store blockchain.Store, lanes *seededLanes, tip *utxoSetTip, depth uint32) error {
	if len(lanes.blockIDs) != len(lanes.layout.counts) {
		return errors.NewProcessingError("the seed holds %d block IDs for %d heights", len(lanes.blockIDs), len(lanes.layout.counts))
	}

	if seededRowsBatch < 1 || seededRowsBatch > lane.MaxRowsBatch {
		return errors.NewConfigurationError("the seeded rows batch is %d blocks, outside 1 to %d", seededRowsBatch, lane.MaxRowsBatch)
	}

	var seedRows, coinbaseRows int

	batch := make([]lane.BlockRowSet, 0, seededRowsBatch)

	write := func() error {
		if len(batch) == 0 {
			return nil
		}

		if err := ctx.Err(); err != nil {
			return err
		}

		if err := withDBTimeout(ctx, func(ctx context.Context) error {
			_, err := store.WriteLaneMapBatch(ctx, lane.RowsInsert, batch)

			return err
		}); err != nil {
			return errors.NewStorageError("could not write the seeded lane rows of %d blocks from block %d", len(batch), batch[0].BlockID, err)
		}

		batch = make([]lane.BlockRowSet, 0, seededRowsBatch)

		return nil
	}

	for h, id := range lanes.blockIDs {
		var rows []lane.MapRow

		if n := lanes.layout.counts[h]; n > 0 {
			first := lanes.grant.First + lanes.layout.base[h]
			rows = append(rows, lane.MapRow{Lane: lanes.grant.Lane, First: first, Last: first + uint64(n) - 1, Tag: lane.RowTagSeededRange})
			seedRows++
		}

		if id != 0 {
			rows = append(rows, lane.MapRow{Lane: lane.CoinbaseLane, First: uint64(id), Last: uint64(id), Tag: lane.RowTagSeededRange})
			coinbaseRows++
		}

		if len(rows) == 0 {
			continue
		}

		slices.SortFunc(rows, func(a, b lane.MapRow) int { return int(a.Lane) - int(b.Lane) })

		batch = append(batch, lane.BlockRowSet{BlockID: id, Rows: rows})

		if len(batch) == seededRowsBatch {
			if err := write(); err != nil {
				return err
			}
		}
	}

	if err := write(); err != nil {
		return err
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	if err := storeFirstLaneFloors(ctx, logger, store, lanes, tip, depth); err != nil {
		return err
	}

	if err := setSeededRowsWritten(ctx, store, tip.hash, true); err != nil {
		return err
	}

	logger.Infof("[seeder lanes] wrote %d seeded lane rows in lane %d and %d coinbase rows in lane %d", seedRows, lanes.grant.Lane, coinbaseRows, lane.CoinbaseLane)

	return nil
}

// storeFirstLaneFloors stores each lane's floor at the anchor depth blocks below the snapshot's tip,
// as the pruner does on every block (services/pruner), using the same calculator
// (lanereader.ComputeFloors). A lane floor says up to which position a lane's positions are taken as
// of the anchor, so a node's lane index starts from it instead of walking the chain from genesis,
// which the node does at each start until the pruner stores its first floors. It stores nothing
// when the tip is not above the anchor depth. A failed read, calculation or insert is logged and the
// seed goes on, since the pruner stores the floors later; a cancelled context is returned, so the
// seed is not recorded complete. Floors already stored by an earlier run are stored again as
// nothing.
func storeFirstLaneFloors(ctx context.Context, logger ulogger.Logger, store blockchain.Store, lanes *seededLanes, tip *utxoSetTip, depth uint32) error {
	if tip.height <= depth || uint64(tip.height-depth) >= uint64(len(lanes.blockIDs)) {
		return nil
	}

	start := time.Now()

	// A failure other than the seed's own cancellation costs the node a walk from genesis at its
	// starts until the pruner stores floors, which is not worth failing the seed for.
	failed := func(what string, err error) error {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}

		logger.Warnf("[seeder lanes] could not %s, so the node's starts walk from genesis until the pruner stores lane floors: %v", what, err)

		return nil
	}

	// Read before any floor or row of this call, so a late row insert after it changes the count.
	var (
		lateRows uint64
		err      error
	)

	if err = withDBTimeout(ctx, func(ctx context.Context) error {
		lateRows, err = store.LaneLateRows(ctx)

		return err
	}); err != nil {
		return failed("read the late lane map rows count", err)
	}

	// Each read of the floor step gets seederDBTimeout, as every other call of the seed's lanes does.
	bounded := lanereader.BoundedFloorSource{Source: store, Timeout: seederDBTimeout}

	anchor, ok, err := lanereader.FloorAnchor(ctx, bounded, tip.hash, depth)
	if err != nil {
		return failed("find the lane floor anchor", err)
	}

	if !ok {
		return nil
	}

	computed, err := lanereader.ComputeFloors(ctx, bounded, anchor, true)
	if err != nil {
		return failed("compute the lane floors", err)
	}

	floors := make([]lane.Floor, 0, len(computed))

	for _, f := range computed {
		if f.Err != nil {
			logger.Warnf("[seeder lanes] lane %d gets no floor at anchor %s: %v", f.Lane, anchor.String(), f.Err)

			continue
		}

		floors = append(floors, f.Floor)
	}

	anchorID := lanes.blockIDs[tip.height-depth]

	if err = withDBTimeout(ctx, func(ctx context.Context) error {
		return store.InsertLaneFloors(ctx, anchorID, lateRows, floors)
	}); err != nil {
		return failed("store the lane floors", err)
	}

	logger.Infof("[seeder lanes] stored %d lane floors at anchor height %d in %s", len(floors), tip.height-depth, time.Since(start))

	return nil
}
