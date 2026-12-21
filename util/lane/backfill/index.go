package backfill

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"io"
	"slices"
	"sync"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/cockroachdb/pebble/v2"
	"golang.org/x/sync/errgroup"
)

// MainChain is the frozen main chain a source index places transactions on.
type MainChain interface {
	// MainHeight returns the height of the main-chain block with this ID.
	MainHeight(blockID uint32) (uint32, bool)

	// MainBlock returns the ID and hash of the main-chain block at height.
	MainBlock(height uint32) (uint32, chainhash.Hash, bool)
}

// Copy is what one stored copy of a transaction says about it: a store's own record of it, or a
// row or output that carries part of it.
type Copy struct {
	// Identity is set on the transaction's own record: an Aerospike master record, or a utxoset
	// identity row. A transaction with one is readable even when no copy names a block.
	Identity bool
	Coinbase bool

	// Own is the lane position the copy holds, lane.None for none.
	Own uint64

	// Mined is set when the copy names a block the transaction is mined in: BlockID, at Height,
	// in its subtree Subtree. Height is read only for block ID 0, which a seed writes in place of
	// a real block: the transaction goes to the main-chain block at that height.
	Mined   bool
	BlockID uint32
	Height  uint32
	Subtree uint32
}

// Outcome is what numbering does with a transaction, judged from all its copies.
type Outcome uint8

// The outcomes. The last five are faults: the conversion refuses a store holding one.
const (
	// Positioned: a copy holds a valid position, which the transaction keeps.
	Positioned Outcome = iota

	// CoinbaseUnpositioned: a coinbase with no position. It takes the coinbase lane's position of
	// its block, not a backfill position, so numbering leaves it out.
	CoinbaseUnpositioned

	// NumberedInBlock: no position, mined in one main-chain block; it takes a backfill position in
	// that block's stretch.
	NumberedInBlock

	// NumberedInSuffix: no position and in no main-chain block (unmined, mined only off the main
	// chain, or a conflict loser); it takes a position in the segment's suffix.
	NumberedInSuffix

	// CopiesDisagree: two copies hold different valid positions.
	CopiesDisagree

	// TwoPlaces: no position, not a coinbase, and mined in two main-chain places (two blocks, or
	// two subtrees of one block). A transaction holding a position keeps it wherever it was mined.
	TwoPlaces

	// Unplaced: no copy names a block and no copy is the transaction's own record, so nothing says
	// whether it is unmined or its block was lost.
	Unplaced

	// SeededPastTip: a seeded copy names a height the main chain has no block at.
	SeededPastTip

	// CoinbaseOffMain: a coinbase with no position that no copy places in a main-chain block, so it
	// has no block whose coinbase lane position it could take.
	CoinbaseOffMain
)

// Fault reports whether the outcome means the store is wrong and the conversion must stop.
func (o Outcome) Fault() bool { return o >= CopiesDisagree }

// placement is one main-chain place a transaction is mined in. seeded is set when only a seeded
// copy (block ID 0) names the block.
type placement struct {
	height, subtree, blockID uint32
	seeded                   bool
}

// judge decides from every copy of a transaction whether it takes a backfill position and where.
// A copy holding a value that is not a valid position is read as holding none; the audit counts
// that value as a fault on its own. A seeded copy (block ID 0) places the transaction at the
// main-chain block at its height only when no other copy names that block: a record the seeder
// wrote keeps block ID 0 beside the real block when that block is mined again, and the real copy
// knows the subtree.
func judge(copies []Copy, chain MainChain) (Outcome, []placement) {
	var (
		own                         uint64
		coinbase, identity, offMain bool
		seededPastTip               bool
		placed, seeded              []placement
	)

	for _, c := range copies {
		coinbase = coinbase || c.Coinbase
		identity = identity || c.Identity

		if lane.Valid(c.Own) {
			if own != lane.None && own != c.Own {
				return CopiesDisagree, nil
			}

			own = c.Own
		}

		if !c.Mined {
			continue
		}

		if c.BlockID == 0 {
			id, _, ok := chain.MainBlock(c.Height)
			if !ok {
				seededPastTip = true
				continue
			}

			seeded = append(seeded, placement{height: c.Height, subtree: c.Subtree, blockID: id, seeded: true})

			continue
		}

		height, ok := chain.MainHeight(c.BlockID)
		if !ok {
			offMain = true
			continue
		}

		placed = append(placed, placement{height: height, subtree: c.Subtree, blockID: c.BlockID})
	}

	// A seeded copy above the frozen tip contradicts the chain whatever the other copies say.
	switch {
	case seededPastTip:
		return SeededPastTip, nil
	case own != lane.None:
		return Positioned, nil
	case coinbase && len(placed)+len(seeded) == 0:
		return CoinbaseOffMain, nil
	case coinbase:
		return CoinbaseUnpositioned, nil
	}

	for _, s := range seeded {
		if !slices.ContainsFunc(placed, func(p placement) bool { return p.blockID == s.blockID }) {
			placed = append(placed, s)
		}
	}

	slices.SortFunc(placed, func(a, b placement) int {
		return cmp.Or(cmp.Compare(a.height, b.height), cmp.Compare(a.subtree, b.subtree))
	})
	placed = slices.Compact(placed)

	switch {
	case len(placed) > 1:
		return TwoPlaces, nil
	case len(placed) == 1:
		return NumberedInBlock, placed
	case offMain || identity:
		return NumberedInSuffix, nil
	default:
		return Unplaced, nil
	}
}

// The source index's key spaces. A block key is the prefix, the height and the subtree index,
// both big-endian, and the txid, so the index reads back in numbering order; its value is the
// block ID. A suffix key is the prefix and the txid. A copy key is the prefix and the txid, and
// its value the copies a merge gathered.
const (
	blockKeyPrefix    byte = 'b'
	coinbaseKeyPrefix byte = 'c'
	fillKeyPrefix     byte = 'f'
	copyKeyPrefix     byte = 'm'
	suffixKeyPrefix   byte = 's'
)

const (
	blockKeyLen = 1 + 4 + 4 + chainhash.HashSize
	copyLen     = 1 + 8 + 4 + 4 + 4
)

// Copy flags in an encoded copy.
const (
	copyIdentity byte = 1 << iota
	copyCoinbase
	copyMined
)

// indexBatchOps is how many writes an index writer gathers before it commits them.
const indexBatchOps = 1 << 16

// SourceIndex is the frozen source of one numbering, built on disk by the scan of a stopped store
// and read back by NumberStream: each transaction that takes a backfill position, under its
// main-chain block and subtree or in the suffix. A transaction that keeps a position gets no block
// or suffix entry, so a store synced at shadow numbers nothing; copies added with AddCopy stay in
// the index as they were added.
//
// The order within a subtree is txid order: the store keeps which block and subtree a transaction
// is in, not where in the subtree.
//
// Every access is a bulk write or a read in key order, never a lookup by key, so its database runs
// no compaction and has no Bloom filter: the tables a flush writes stay as they are.
type SourceIndex struct {
	db *scratchDB

	// seededBlocks holds the blocks a seeded placement names, merged in as each writer closes.
	seededMu     sync.Mutex
	seededBlocks *roaring.Bitmap
}

// indexMemTable is the size of the index's memtable, large so that the tables it flushes are few; a
// test lowers it to flush often.
var indexMemTable int64 = 256 << 20

// OpenSourceIndex creates an empty index in dir, which must not exist, and never reads one a killed
// run left behind. Close removes dir.
func OpenSourceIndex(dir string) (*SourceIndex, error) {
	db, err := openScratchDB(dir, &pebble.Merger{Name: "teranode.lane.numbering.copies.v1", Merge: mergeCopies}, ScratchCacheMiB<<20, scratchShape{memTable: indexMemTable, bulk: true})
	if err != nil {
		return nil, err
	}

	return &SourceIndex{db: db, seededBlocks: roaring.New()}, nil
}

// SeededBlocks returns the IDs of the blocks that hold a transaction, or a coinbase, which only a
// seeded copy places there, among what the closed writers recorded. A writer adds what it saw when
// it closes, and nothing is stored: a new index starts empty.
func (x *SourceIndex) SeededBlocks() *roaring.Bitmap {
	x.seededMu.Lock()
	defer x.seededMu.Unlock()

	return x.seededBlocks.Clone()
}

// Close closes the index and removes its directory.
func (x *SourceIndex) Close() error {
	return x.db.close()
}

// FlushForTest writes the memtable to disk, so a test can leave files behind as a killed run does.
func (x *SourceIndex) FlushForTest() error {
	return x.db.Flush()
}

// FailWritesForTest makes later index commits return err, including a writer's final close.
func (x *SourceIndex) FailWritesForTest(err error) {
	x.db.fault.Store(&err)
}

// IndexWriter writes to a SourceIndex in batches. One goroutine uses each writer; several writers
// may write to one index at once.
type IndexWriter struct {
	index *SourceIndex
	db    *scratchDB
	batch *pebble.Batch
	ops   int

	// seeded gathers the blocks this writer recorded a seeded placement in, without a lock.
	seeded roaring.Bitmap
}

// Writer returns a writer. Flush it before the index is read.
func (x *SourceIndex) Writer() *IndexWriter {
	return &IndexWriter{index: x, db: x.db, batch: x.db.NewBatch()}
}

// Record judges a transaction whose copies are all given at once, such as an Aerospike master
// record, and writes it where it takes its position, if it takes one.
func (w *IndexWriter) Record(txid chainhash.Hash, copies []Copy, chain MainChain) (Outcome, error) {
	outcome, placed := judge(copies, chain)

	var err error

	switch outcome {
	case NumberedInBlock:
		for _, p := range placed {
			if p.seeded {
				w.seeded.Add(p.blockID)
			}

			var id [4]byte

			binary.BigEndian.PutUint32(id[:], p.blockID)

			if err = w.batch.Set(blockKey(p.height, p.subtree, txid), id[:], nil); err != nil {
				break
			}
		}
	case NumberedInSuffix:
		err = w.batch.Set(suffixKey(txid), nil, nil)
	default:
		return outcome, nil
	}

	if err != nil {
		return outcome, errors.NewStorageError("could not write %s to the numbering index", txid.String(), err)
	}

	return outcome, w.count()
}

// AddCopy adds one copy of a transaction whose copies are read one at a time, such as utxoset's
// rows. Resolve judges each transaction from every copy added.
func (w *IndexWriter) AddCopy(txid chainhash.Hash, c Copy) error {
	if err := w.batch.Merge(copyKey(txid), encodeCopy(c), nil); err != nil {
		return errors.NewStorageError("could not add a copy of %s to the numbering index", txid.String(), err)
	}

	return w.count()
}

func (w *IndexWriter) count() error {
	if w.ops++; w.ops < indexBatchOps {
		return nil
	}

	return w.Flush()
}

// Flush commits what the writer holds.
func (w *IndexWriter) Flush() error {
	if w.ops == 0 {
		return nil
	}

	if err := w.db.commit(w.batch); err != nil {
		return errors.NewStorageError("could not write the numbering index", err)
	}

	w.batch.Reset()
	w.ops = 0

	return nil
}

// CloseInto closes the writer from a defer: when *err is nil, it takes the close's error, so a
// write the close could not commit fails the caller.
func (w *IndexWriter) CloseInto(err *error) {
	if cErr := w.Close(); cErr != nil && *err == nil {
		*err = cErr
	}
}

// Close flushes the writer and frees its batch.
func (w *IndexWriter) Close() error {
	if w.batch == nil {
		// Closed already: pebble pools a closed batch, so closing it again could release a batch
		// another writer now holds.
		return nil
	}

	err := w.Flush()

	if !w.seeded.IsEmpty() {
		w.index.seededMu.Lock()
		w.index.seededBlocks.Or(&w.seeded)
		w.index.seededMu.Unlock()
	}

	// After a background error a commit may still hold the batch.
	if w.db.failed() == nil {
		_ = w.batch.Close()
	}

	w.batch = nil

	return err
}

// resolveRanges is how many ranges of txid Resolve judges at once, split by the txid's first byte.
const resolveRanges = 8

// Resolve judges every transaction whose copies AddCopy gathered, writes those that take a
// position, and once every one is judged calls count from the calling goroutine with each outcome
// and how many transactions took it. It judges resolveRanges ranges of txid at once, so chain is
// read by several goroutines: its methods must be safe for that.
func (x *SourceIndex) Resolve(ctx context.Context, chain MainChain, count func(o Outcome, n int64)) error {
	var counts [resolveRanges]map[Outcome]int64

	g, gctx := errgroup.WithContext(ctx)

	for i := range resolveRanges {
		counts[i] = map[Outcome]int64{}

		lower := []byte{copyKeyPrefix, byte(i * (256 / resolveRanges))}
		upper := []byte{copyKeyPrefix, byte((i + 1) * (256 / resolveRanges))}

		if i == resolveRanges-1 {
			upper = []byte{copyKeyPrefix + 1}
		}

		g.Go(func() error { return x.resolveRange(gctx, chain, lower, upper, counts[i]) })
	}

	if err := g.Wait(); err != nil {
		return err
	}

	for _, byOutcome := range counts {
		for o, n := range byOutcome {
			count(o, n)
		}
	}

	return nil
}

// resolveRange judges the transactions whose copy keys lie in [lower, upper), with its own iterator
// and writer, and adds each outcome to counts.
func (x *SourceIndex) resolveRange(ctx context.Context, chain MainChain, lower, upper []byte, counts map[Outcome]int64) (err error) {
	if err = ctx.Err(); err != nil {
		return err
	}

	it, err := x.db.NewIter(&pebble.IterOptions{LowerBound: lower, UpperBound: upper})
	if err != nil {
		return errors.NewStorageError("could not read the numbering index", err)
	}

	defer func() { _ = it.Close() }()

	w := x.Writer()
	defer w.CloseInto(&err)

	for it.First(); it.Valid(); it.Next() {
		if err = ctx.Err(); err != nil {
			return err
		}

		var txid chainhash.Hash

		copy(txid[:], it.Key()[1:])

		copies, err := decodeCopies(it.Value())
		if err != nil {
			return errors.NewProcessingError("copies of %s in the numbering index", txid.String(), err)
		}

		outcome, err := w.Record(txid, copies, chain)
		if err != nil {
			return err
		}

		if err = w.noteWrites(txid, copies, outcome, chain); err != nil {
			return err
		}

		counts[outcome]++
	}

	if err = it.Error(); err != nil {
		return errors.NewStorageError("could not read the numbering index", err)
	}

	return nil
}

// noteWrites records what a conversion that writes positions writes for a transaction besides its
// numbering, from the copies Resolve gathered: a coinbase without a position takes the coinbase lane
// position of its lowest main-chain block (Coinbases), and a transaction that holds a position on
// one copy and none on another has it copied to the others (CopyFills).
func (w *IndexWriter) noteWrites(txid chainhash.Hash, copies []Copy, outcome Outcome, chain MainChain) error {
	var err error

	switch outcome {
	case CoinbaseUnpositioned:
		blockID, seeded, ok := coinbaseBlock(copies, chain)
		if !ok {
			return nil
		}

		if seeded {
			w.seeded.Add(blockID)
		}

		var id [4]byte

		binary.BigEndian.PutUint32(id[:], blockID)
		err = w.batch.Set(append([]byte{coinbaseKeyPrefix}, txid[:]...), id[:], nil)
	case Positioned:
		own, missing := lane.None, false

		for _, c := range copies {
			if lane.Valid(c.Own) {
				own = c.Own
			} else {
				missing = true
			}
		}

		if !missing {
			return nil
		}

		var p [8]byte

		binary.BigEndian.PutUint64(p[:], own)
		err = w.batch.Set(append([]byte{fillKeyPrefix}, txid[:]...), p[:], nil)
	default:
		return nil
	}

	if err != nil {
		return errors.NewStorageError("could not write %s to the numbering index", txid.String(), err)
	}

	return w.count()
}

// coinbaseBlock is the lowest main-chain block a coinbase's copies name, and false when none names
// a main-chain block. A duplicate coinbase (BIP30) sits in two blocks; the lower one holds its
// position, as lane 254's audit expects. seeded is set when only a seeded copy names that block.
func coinbaseBlock(copies []Copy, chain MainChain) (blockID uint32, seeded, found bool) {
	var (
		height     uint32
		bestSeeded bool
	)

	for _, c := range copies {
		if !c.Mined {
			continue
		}

		id, h, ok := c.BlockID, uint32(0), false

		if id == 0 {
			id, _, ok = chain.MainBlock(c.Height)
			h = c.Height
		} else {
			h, ok = chain.MainHeight(id)
		}

		if ok && (!found || h < height) {
			blockID, height, found, bestSeeded = id, h, true, c.BlockID == 0
		}
	}

	// A real copy naming the block as well is the one that knows it.
	seeded = bestSeeded && !slices.ContainsFunc(copies, func(c Copy) bool { return c.Mined && c.BlockID == blockID })

	return blockID, seeded, found
}

// Coinbases calls fn with each coinbase Resolve found without a position and the block whose
// coinbase lane position it takes, in txid order.
func (x *SourceIndex) Coinbases(ctx context.Context, fn func(txid chainhash.Hash, blockID uint32) error) error {
	return x.each(ctx, coinbaseKeyPrefix, func(txid chainhash.Hash, v []byte) error {
		return fn(txid, binary.BigEndian.Uint32(v))
	})
}

// CopyFills calls fn with each transaction Resolve found holding a position on one copy and none on
// another, and that position, in txid order.
func (x *SourceIndex) CopyFills(ctx context.Context, fn func(txid chainhash.Hash, position uint64) error) error {
	return x.each(ctx, fillKeyPrefix, func(txid chainhash.Hash, v []byte) error {
		return fn(txid, binary.BigEndian.Uint64(v))
	})
}

// each calls fn with every txid key under prefix and its value.
func (x *SourceIndex) each(ctx context.Context, prefix byte, fn func(chainhash.Hash, []byte) error) error {
	it, err := x.db.NewIter(&pebble.IterOptions{LowerBound: []byte{prefix}, UpperBound: []byte{prefix + 1}})
	if err != nil {
		return errors.NewStorageError("could not read the numbering index", err)
	}

	defer func() { _ = it.Close() }()

	for it.First(); it.Valid(); it.Next() {
		if err = ctx.Err(); err != nil {
			return err
		}

		var txid chainhash.Hash

		copy(txid[:], it.Key()[1:])

		if err = fn(txid, it.Value()); err != nil {
			return err
		}
	}

	if err = it.Error(); err != nil {
		return errors.NewStorageError("could not read the numbering index", err)
	}

	return nil
}

// Source returns the index as the source of a numbering at the given tip. It reads the suffix
// into memory; the blocks are read as NumberStream asks for them.
func (x *SourceIndex) Source(ctx context.Context, tipBlockID uint32, tipHash chainhash.Hash, chain MainChain) (StreamSource, error) {
	suffix, err := x.suffix(ctx)
	if err != nil {
		return StreamSource{}, err
	}

	return StreamSource{SourceTipBlockID: tipBlockID, SourceTipHash: tipHash, Suffix: suffix, Blocks: x.blocks(chain)}, nil
}

// Number numbers the index into m, whose header names the best block the index was built at.
func (x *SourceIndex) Number(ctx context.Context, m *Manifest, chain MainChain, seen Seen) (lane.ConversionSegment, error) {
	h := m.Header()

	src, err := x.Source(ctx, h.SourceTipBlockID, h.SourceTipHash, chain)
	if err != nil {
		return lane.ConversionSegment{}, err
	}

	return NumberStream(ctx, m, src, IndexFacts{}, seen)
}

func (x *SourceIndex) suffix(ctx context.Context) ([]chainhash.Hash, error) {
	it, err := x.db.NewIter(&pebble.IterOptions{LowerBound: []byte{suffixKeyPrefix}, UpperBound: []byte{suffixKeyPrefix + 1}})
	if err != nil {
		return nil, errors.NewStorageError("could not read the numbering index", err)
	}

	defer func() { _ = it.Close() }()

	var out []chainhash.Hash

	for it.First(); it.Valid(); it.Next() {
		if err = ctx.Err(); err != nil {
			return nil, err
		}

		var txid chainhash.Hash

		copy(txid[:], it.Key()[1:])
		out = append(out, txid)
	}

	if err = it.Error(); err != nil {
		return nil, errors.NewStorageError("could not read the numbering index", err)
	}

	return out, nil
}

// blocks yields the index's main-chain blocks in rising height, each with its subtrees in rising
// index and their transactions in txid order. A subtree the index holds nothing for is left out.
func (x *SourceIndex) blocks(chain MainChain) func(yield func(SourceBlock, error) bool) {
	return func(yield func(SourceBlock, error) bool) {
		it, err := x.db.NewIter(&pebble.IterOptions{LowerBound: []byte{blockKeyPrefix}, UpperBound: []byte{blockKeyPrefix + 1}})
		if err != nil {
			yield(SourceBlock{}, errors.NewStorageError("could not read the numbering index", err))
			return
		}

		defer func() { _ = it.Close() }()

		var (
			cur         SourceBlock
			have        bool
			lastSubtree uint32
		)

		for it.First(); it.Valid(); it.Next() {
			key := it.Key()
			height := binary.BigEndian.Uint32(key[1:5])
			subtree := binary.BigEndian.Uint32(key[5:9])
			blockID := binary.BigEndian.Uint32(it.Value())

			if !have || height != cur.Height {
				if have && !yield(cur, nil) {
					return
				}

				id, hash, ok := chain.MainBlock(height)
				if !ok || id != blockID {
					yield(SourceBlock{}, errors.NewProcessingError("the numbering index places block ID %d at height %d, which the main chain does not hold", blockID, height))
					return
				}

				cur, have = SourceBlock{BlockID: blockID, Height: height, Hash: hash}, true
				cur.Subtrees = append(cur.Subtrees, SourceSubtree{})
				lastSubtree = subtree
			} else if subtree != lastSubtree {
				cur.Subtrees = append(cur.Subtrees, SourceSubtree{})
				lastSubtree = subtree
			}

			var txid chainhash.Hash

			copy(txid[:], key[9:])

			last := &cur.Subtrees[len(cur.Subtrees)-1]
			last.TxIDs = append(last.TxIDs, txid)
		}

		if err = it.Error(); err != nil {
			yield(SourceBlock{}, errors.NewStorageError("could not read the numbering index", err))
			return
		}

		if have {
			yield(cur, nil)
		}
	}
}

// IndexFacts are the facts of a source a SourceIndex built: the index holds only transactions the
// scan judged readable and without a position, so each one it lists takes a position.
type IndexFacts struct{}

// Readable implements Facts.
func (IndexFacts) Readable(chainhash.Hash) (bool, error) { return true, nil }

// Existing implements Facts.
func (IndexFacts) Existing(chainhash.Hash) (uint64, bool, error) { return lane.None, false, nil }

func blockKey(height, subtree uint32, txid chainhash.Hash) []byte {
	key := make([]byte, blockKeyLen)
	key[0] = blockKeyPrefix
	binary.BigEndian.PutUint32(key[1:], height)
	binary.BigEndian.PutUint32(key[5:], subtree)
	copy(key[9:], txid[:])

	return key
}

func suffixKey(txid chainhash.Hash) []byte {
	return append([]byte{suffixKeyPrefix}, txid[:]...)
}

func copyKey(txid chainhash.Hash) []byte {
	return append([]byte{copyKeyPrefix}, txid[:]...)
}

func encodeCopy(c Copy) []byte {
	b := make([]byte, copyLen)

	if c.Identity {
		b[0] |= copyIdentity
	}

	if c.Coinbase {
		b[0] |= copyCoinbase
	}

	if c.Mined {
		b[0] |= copyMined
	}

	binary.BigEndian.PutUint64(b[1:], c.Own)
	binary.BigEndian.PutUint32(b[9:], c.BlockID)
	binary.BigEndian.PutUint32(b[13:], c.Height)
	binary.BigEndian.PutUint32(b[17:], c.Subtree)

	return b
}

func decodeCopies(b []byte) ([]Copy, error) {
	if len(b)%copyLen != 0 {
		return nil, errors.NewProcessingError("%d bytes is not a whole number of copies", len(b))
	}

	out := make([]Copy, 0, len(b)/copyLen)

	for ; len(b) > 0; b = b[copyLen:] {
		out = append(out, Copy{
			Identity: b[0]&copyIdentity != 0,
			Coinbase: b[0]&copyCoinbase != 0,
			Mined:    b[0]&copyMined != 0,
			Own:      binary.BigEndian.Uint64(b[1:]),
			BlockID:  binary.BigEndian.Uint32(b[9:]),
			Height:   binary.BigEndian.Uint32(b[13:]),
			Subtree:  binary.BigEndian.Uint32(b[17:]),
		})
	}

	return out, nil
}

// mergeCopies gathers a transaction's copies into one value, keeping each distinct copy once: a
// transaction with a thousand unspent outputs that say the same thing keeps one copy.
func mergeCopies(_, value []byte) (pebble.ValueMerger, error) {
	m := &copyMerger{}

	return m, m.add(value)
}

type copyMerger struct {
	copies [][]byte
}

func (m *copyMerger) add(value []byte) error {
	if len(value)%copyLen != 0 {
		return errors.NewProcessingError("%d bytes is not a whole number of copies", len(value))
	}

	for ; len(value) > 0; value = value[copyLen:] {
		c := value[:copyLen]
		if !slices.ContainsFunc(m.copies, func(have []byte) bool { return bytes.Equal(have, c) }) {
			m.copies = append(m.copies, slices.Clone(c))
		}
	}

	return nil
}

func (m *copyMerger) MergeNewer(value []byte) error { return m.add(value) }

func (m *copyMerger) MergeOlder(value []byte) error { return m.add(value) }

func (m *copyMerger) Finish(bool) ([]byte, io.Closer, error) {
	slices.SortFunc(m.copies, bytes.Compare)

	return bytes.Join(m.copies, nil), nil, nil
}
