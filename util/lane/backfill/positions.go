package backfill

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/util/lane"
	"golang.org/x/sync/errgroup"
)

// Position files give the coin step "transaction to position" for one group of transactions at a
// time. A run builds them in one pass over the manifest and the numbering index, in a directory
// the caller removes: nothing in them is synced or kept, and a killed run builds them again.
// Records are a 32-byte txid then the position, 8 bytes big-endian, in one file per first txid byte.

const (
	positionRecordSize  = chainhash.HashSize + 8
	positionBuckets     = 256
	positionFileBuffer  = 64 << 10
	positionSortWorkers = 8
	positionLoadWorkers = 4
	positionCheckEvery  = 1 << 16
)

// posRecord is one record of a position file.
type posRecord struct {
	txid chainhash.Hash
	pos  uint64
}

func compareRecords(a, b posRecord) int { return bytes.Compare(a.txid[:], b.txid[:]) }

// PositionFiles are sorted files of every position one run writes, by first txid byte.
type PositionFiles struct {
	dir    string
	counts [positionBuckets]int64
}

// Positions is the loaded buckets of a PositionFiles, read-only once loaded.
type Positions struct {
	buckets [positionBuckets][]posRecord
	n       int
}

// Len is how many transactions the loaded buckets hold.
func (p *Positions) Len() int { return p.n }

// Position is the position of txid, and false when the loaded buckets hold none for it. It is safe
// for concurrent readers.
func (p *Positions) Position(txid chainhash.Hash) (uint64, bool) {
	bucket := p.buckets[txid[0]]

	i, found := slices.BinarySearchFunc(bucket, txid, func(r posRecord, t chainhash.Hash) int {
		return bytes.Compare(r.txid[:], t[:])
	})
	if !found {
		return 0, false
	}

	return bucket[i].pos, true
}

func (f *PositionFiles) sortedPath(b int) string {
	return filepath.Join(f.dir, fmt.Sprintf("s-%02x", b))
}

func rawPath(dir, kind string, b int) string {
	return filepath.Join(dir, fmt.Sprintf("%s-%02x", kind, b))
}

// bucketWriters appends records to one file per first txid byte, opening each file on its first
// record.
type bucketWriters struct {
	dir    string
	kind   string
	files  [positionBuckets]*os.File
	bufs   [positionBuckets]*bufio.Writer
	counts [positionBuckets]int64
}

func (w *bucketWriters) add(txid chainhash.Hash, position uint64) error {
	b := int(txid[0])

	if w.bufs[b] == nil {
		f, err := os.OpenFile(rawPath(w.dir, w.kind, b), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err != nil {
			return errors.NewStorageError("could not create a position file in %s", w.dir, err)
		}

		w.files[b], w.bufs[b] = f, bufio.NewWriterSize(f, positionFileBuffer)
	}

	var rec [positionRecordSize]byte

	copy(rec[:], txid[:])
	binary.BigEndian.PutUint64(rec[chainhash.HashSize:], position)

	if _, err := w.bufs[b].Write(rec[:]); err != nil {
		return errors.NewStorageError("could not write a position file in %s", w.dir, err)
	}

	w.counts[b]++

	return nil
}

// close flushes and closes every file it opened, and returns the first error.
func (w *bucketWriters) close() error {
	var first error

	for b := range w.files {
		if w.files[b] == nil {
			continue
		}

		if err := w.bufs[b].Flush(); err != nil && first == nil {
			first = errors.NewStorageError("could not write a position file in %s", w.dir, err)
		}

		if err := w.files[b].Close(); err != nil && first == nil {
			first = errors.NewStorageError("could not close a position file in %s", w.dir, err)
		}

		w.files[b] = nil
	}

	return first
}

// WritePositionFiles writes into the new directory dir a sorted file of every position the run
// writes, by first txid byte: the manifest's (when m is not nil), each coinbase's lane 254 position
// and each position copied between rows. One txid has one position: a repeat with the same position
// is kept once, and two positions for one txid stop it. A copy fill whose position lies in m's own
// segment is one of m's transactions that a killed run left part written, so the manifest must list
// it with that position.
func WritePositionFiles(ctx context.Context, dir string, m *Manifest, index *SourceIndex) (*PositionFiles, error) {
	var seg lane.ConversionSegment

	if m != nil {
		var err error
		if seg, err = m.Segment(); err != nil {
			return nil, err
		}
	}

	if err := os.Mkdir(dir, 0o700); err != nil {
		return nil, errors.NewStorageError("could not create the position directory %s", dir, err)
	}

	mainFiles := &bucketWriters{dir: dir, kind: "p"}
	fillFiles := &bucketWriters{dir: dir, kind: "f"}

	err := buildRawFiles(ctx, m, index, mainFiles, fillFiles)
	// Both are closed on every path (the main files already are when the first pass finished), and a
	// flush that fails is an error.
	for _, w := range []*bucketWriters{mainFiles, fillFiles} {
		if cErr := w.close(); cErr != nil && err == nil {
			err = cErr
		}
	}

	if err != nil {
		return nil, err
	}

	files := &PositionFiles{dir: dir}
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(positionSortWorkers)

	for b := range positionBuckets {
		g.Go(func() error {
			if err := gctx.Err(); err != nil {
				return err
			}

			n, sErr := sortBucket(files, b, mainFiles.counts[b], fillFiles.counts[b], m != nil, seg)
			files.counts[b] = n

			return sErr
		})
	}

	if err = g.Wait(); err != nil {
		return nil, err
	}

	return files, nil
}

// buildRawFiles is the first pass: every source's records appended to its bucket's file.
func buildRawFiles(ctx context.Context, m *Manifest, index *SourceIndex, mainFiles, fillFiles *bucketWriters) error {
	added := 0

	add := func(w *bucketWriters, txid chainhash.Hash, position uint64) error {
		if added++; added%positionCheckEvery == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}

		if err := lane.CheckPosition(position); err != nil {
			return errors.NewProcessingError("position of %s", txid.String(), err)
		}

		return w.add(txid, position)
	}

	if m != nil {
		for _, b := range m.Blocks() {
			if err := ctx.Err(); err != nil {
				return err
			}

			txids, err := m.BlockTxIDs(b.Seq)
			if err != nil {
				return err
			}

			for i, txid := range txids {
				if err = add(mainFiles, txid, lane.Pack(lane.BackfillLane, b.First+uint64(i))); err != nil {
					return err
				}
			}
		}

		if m.HasSuffix() {
			txids, first, err := m.SuffixTxIDs()
			if err != nil {
				return err
			}

			for i, txid := range txids {
				if err = add(mainFiles, txid, lane.Pack(lane.BackfillLane, first+uint64(i))); err != nil {
					return err
				}
			}
		}
	}

	if err := index.Coinbases(ctx, func(txid chainhash.Hash, blockID uint32) error {
		position, err := CoinbasePosition(blockID)
		if err != nil {
			return err
		}

		return add(mainFiles, txid, position)
	}); err != nil {
		return err
	}

	// Nothing more goes to the main files: they are finished before the fill files open, so at most
	// one set of bucket files is open at a time.
	if err := mainFiles.close(); err != nil {
		return err
	}

	return index.CopyFills(ctx, func(txid chainhash.Hash, position uint64) error {
		return add(fillFiles, txid, position)
	})
}

// sortBucket is the second pass for one bucket: it sorts the main records, drops repeats, merges
// the fills in, writes the sorted file and removes the two it read. It returns the records written.
func sortBucket(files *PositionFiles, b int, mainCount, fillCount int64, haveManifest bool, seg lane.ConversionSegment) (int64, error) {
	main, err := readRawRecords(rawPath(files.dir, "p", b), mainCount)
	if err != nil {
		return 0, err
	}

	fills, err := readRawRecords(rawPath(files.dir, "f", b), fillCount)
	if err != nil {
		return 0, err
	}

	if main, err = sortUnique(main); err != nil {
		return 0, err
	}

	if fills, err = sortUnique(fills); err != nil {
		return 0, err
	}

	inSegment := func(position uint64) bool {
		l, p := lane.Unpack(position)
		return haveManifest && l == lane.BackfillLane && p >= seg.First && p <= seg.Last
	}

	merged, err := mergeFills(main, fills, inSegment)
	if err != nil {
		return 0, err
	}

	if len(merged) > 0 {
		if err = writeSortedFile(files.sortedPath(b), merged); err != nil {
			return 0, err
		}
	}

	for _, p := range []string{rawPath(files.dir, "p", b), rawPath(files.dir, "f", b)} {
		if rmErr := os.Remove(p); rmErr != nil && !os.IsNotExist(rmErr) {
			return 0, errors.NewStorageError("could not remove %s", p, rmErr)
		}
	}

	return int64(len(merged)), nil
}

// readRawRecords reads a file of want records. A file that is not exactly that size is damaged.
func readRawRecords(path string, want int64) ([]posRecord, error) {
	if want == 0 {
		return nil, nil
	}

	return readRecords(path, want, false)
}

// readRecords reads the want records of a position file; with ordered it also requires strictly
// ascending txids and valid positions, as a sorted file holds them.
func readRecords(path string, want int64, ordered bool) ([]posRecord, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, errors.NewStorageError("could not open the position file %s", path, err)
	}

	defer func() { _ = f.Close() }()

	st, err := f.Stat()
	if err != nil {
		return nil, errors.NewStorageError("could not read the size of the position file %s", path, err)
	}

	if st.Size()%positionRecordSize != 0 || st.Size() != want*positionRecordSize {
		return nil, errors.NewProcessingError("the position file %s holds %d bytes; %d records of %d bytes were written", path, st.Size(), want, positionRecordSize)
	}

	out := make([]posRecord, want)
	r := bufio.NewReaderSize(f, 1<<20)

	var rec [positionRecordSize]byte

	for i := range out {
		if _, err = io.ReadFull(r, rec[:]); err != nil {
			return nil, errors.NewStorageError("could not read the position file %s", path, err)
		}

		copy(out[i].txid[:], rec[:chainhash.HashSize])
		out[i].pos = binary.BigEndian.Uint64(rec[chainhash.HashSize:])

		if !ordered {
			continue
		}

		if i > 0 && compareRecords(out[i-1], out[i]) >= 0 {
			return nil, errors.NewProcessingError("the position file %s is not sorted at record %d", path, i)
		}

		if err = lane.CheckPosition(out[i].pos); err != nil {
			return nil, errors.NewProcessingError("the position file %s holds a bad position at record %d", path, i, err)
		}
	}

	return out, nil
}

// sortUnique sorts records by txid and keeps one of each txid, refusing a txid with two positions.
func sortUnique(recs []posRecord) ([]posRecord, error) {
	slices.SortFunc(recs, compareRecords)

	out := recs[:0]

	for _, r := range recs {
		if n := len(out); n > 0 && out[n-1].txid == r.txid {
			if out[n-1].pos != r.pos {
				return nil, errors.NewProcessingError("%s is given positions %#x and %#x", r.txid.String(), out[n-1].pos, r.pos)
			}

			continue
		}

		out = append(out, r)
	}

	return out, nil
}

// mergeFills merges sorted, unique fills into sorted, unique main records. A fill for a txid main
// holds must give main's position. A fill for which inSegment holds is one of the manifest's
// transactions, so main must list it, with that position, and the fill adds nothing.
func mergeFills(main, fills []posRecord, inSegment func(uint64) bool) ([]posRecord, error) {
	out := make([]posRecord, 0, len(main)+len(fills))
	i, j := 0, 0

	for i < len(main) || j < len(fills) {
		if j == len(fills) || (i < len(main) && compareRecords(main[i], fills[j]) < 0) {
			out = append(out, main[i])
			i++

			continue
		}

		fill := fills[j]
		j++

		if i < len(main) && main[i].txid == fill.txid {
			if main[i].pos != fill.pos {
				return nil, errors.NewProcessingError("%s is given positions %#x and %#x", fill.txid.String(), main[i].pos, fill.pos)
			}

			out = append(out, main[i])
			i++

			continue
		}

		if inSegment(fill.pos) {
			return nil, errors.NewProcessingError("%s holds position %#x of this run's manifest, which does not list it", fill.txid.String(), fill.pos)
		}

		out = append(out, fill)
	}

	return out, nil
}

func writeSortedFile(path string, recs []posRecord) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return errors.NewStorageError("could not create the position file %s", path, err)
	}

	w := bufio.NewWriterSize(f, 1<<20)

	var rec [positionRecordSize]byte

	for _, r := range recs {
		copy(rec[:], r.txid[:])
		binary.BigEndian.PutUint64(rec[chainhash.HashSize:], r.pos)

		if _, err = w.Write(rec[:]); err != nil {
			_ = f.Close()
			return errors.NewStorageError("could not write the position file %s", path, err)
		}
	}

	if err = w.Flush(); err != nil {
		_ = f.Close()
		return errors.NewStorageError("could not write the position file %s", path, err)
	}

	if err = f.Close(); err != nil {
		return errors.NewStorageError("could not close the position file %s", path, err)
	}

	return nil
}

// Load reads into memory the buckets whose first txid byte keep accepts (every one when keep is
// nil), checking each file against the count written.
func (f *PositionFiles) Load(ctx context.Context, keep func(firstByte byte) bool) (*Positions, error) {
	p := &Positions{}
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(positionLoadWorkers)

	for b := range positionBuckets {
		if f.counts[b] == 0 || (keep != nil && !keep(byte(b))) { //nolint:gosec // b < 256
			continue
		}

		g.Go(func() error {
			if err := gctx.Err(); err != nil {
				return err
			}

			recs, err := readRecords(f.sortedPath(b), f.counts[b], true)
			if err != nil {
				return err
			}

			for _, r := range recs {
				if int(r.txid[0]) != b {
					return errors.NewProcessingError("the position file %s holds %s, which belongs to another bucket", f.sortedPath(b), r.txid.String())
				}
			}

			p.buckets[b] = recs

			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return nil, err
	}

	for _, bucket := range p.buckets {
		p.n += len(bucket)
	}

	return p, nil
}
