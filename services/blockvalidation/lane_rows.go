package blockvalidation

import (
	"context"
	"slices"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// A block's lane map rows from its subtrees' lane bitmaps files, at utxostore_laneMigration shadow
// (lanes Phase 1). Every route that creates a subtree's records writes the subtree's file: subtree
// validation before the subtree file, quick validation before it stores the block. The mined step
// reads the block's files, merges them lane by lane with the coinbase's position in the coinbase
// lane into the block's rows and inserts them before mined_set goes true (storeMinedLaneRows). A
// failure leaves mined_set false, and the retry for blocks not yet mined runs the step again. A
// block whose files hold no position has only its coinbase's row.

// laneBitmapReadConcurrency bounds the subtree bitmap reads in flight across every block, not per
// block, and a read a block stopped waiting for keeps its slot until it returns. The file subtree
// store's reads share one process-wide pool of read permits with the block store
// (filestore_read_concurrency), and a read stuck on a hung disk keeps its permit until the disk
// answers. So however many blocks give up on stuck reads, those reads hold at most this many
// permits: a later block finds no free slot, times out and is retried.
const laneBitmapReadConcurrency = 16

// laneBlockValidationService is the service label the mined step counts a coinbase without a
// coinbase-lane position under (lane.CountCoinbaseWithoutBlockID).
const laneBlockValidationService = "blockvalidation"

// laneBitmapReadTimeout bounds how long the reads of one block's lane bitmaps files may hold up the
// mined step, which marks blocks one at a time: past the deadline the step fails and is retried,
// even if a read is still stuck in the store (readSubtreeLaneBitmaps). A variable so a test can
// shorten it.
var laneBitmapReadTimeout = 5 * time.Second

// laneRows builds block's lane map rows from its subtrees' lane bitmaps files and its coinbase's
// position, for the mined step. It returns no rows when lanes are off. Before strict lane input, a
// missing or unreadable file is written again from its subtree's records
// (rewriteSubtreeLaneBitmaps), and the subtree's other files are kept, since the block is stored.
// At strict it is refused (refuseMinedStep). A file not read in time, or rows that cannot be built,
// is an error, which leaves the block not yet mined for the retry. blockID is the stored block's ID:
// the block's coinbase takes it in the coinbase lane (lane.CoinbasePosition), as block assembly
// gives it when it creates the coinbase record, so the rows list the coinbase whether or not its
// record exists yet. Block ID 0 has no coinbase position. The member count leaves out the
// transactions the files list as stored without a record, as catch-up stores one it skipped as
// unspendable.
func (u *BlockValidation) laneRows(ctx context.Context, block *model.Block, blockID uint32) ([]lane.MapRow, error) {
	rows, err := u.laneBlockRows(ctx, block, blockID, nil)

	return rows.Rows, err
}

// minedLaneFiles is what a block's subtrees' lane bitmaps files hold, in subtree order: the
// positions each took, by lane, and the node indexes of its transactions stored without a record,
// nil for a file that does not list them (version 1) or that was not read, as one written again
// from the records.
type minedLaneFiles struct {
	bitmaps  []lane.LaneBitmaps
	noRecord []*roaring64.Bitmap
}

// withoutRecord is how many of the block's transactions the files list as stored without a record.
// A file that does not list them counts none: the setMined worker's mined write then reaches every
// one of that subtree's transactions, and fails on one without a record.
func (f *minedLaneFiles) withoutRecord() uint64 {
	var n uint64

	for _, bm := range f.noRecord {
		if bm != nil {
			n += bm.GetCardinality()
		}
	}

	return n
}

// noRecordBySubtree is the files' no-record lists by subtree index, for the mined write.
func (f *minedLaneFiles) noRecordBySubtree() map[int]*roaring64.Bitmap {
	if f == nil {
		return nil
	}

	out := make(map[int]*roaring64.Bitmap, len(f.noRecord))

	for i, bm := range f.noRecord {
		if bm != nil {
			out[i] = bm
		}
	}

	return out
}

// readMinedLaneFiles reads block's subtrees' lane bitmaps files for the mined step
// (subtreeLaneBitmaps), or returns nil when lanes are off.
func (u *BlockValidation) readMinedLaneFiles(ctx context.Context, block *model.Block) (*minedLaneFiles, error) {
	if u.settings == nil || !u.settings.UtxoStore.LaneMigration.Stamps() || u.subtreeStore == nil {
		return nil, nil
	}

	bitmaps, noRecord, err := u.subtreeLaneBitmaps(ctx, block, u.settings.UtxoStore.LaneStrict())
	if err != nil {
		return nil, err
	}

	return &minedLaneFiles{bitmaps: bitmaps, noRecord: noRecord}, nil
}

// laneBlockRows is laneRows returning the rows with what was measured building them, the positions
// they hold per lane included, which the membership check compares with the block's members.
// files are the block's lane bitmaps files read already, or nil to read them here.
func (u *BlockValidation) laneBlockRows(ctx context.Context, block *model.Block, blockID uint32, files *minedLaneFiles) (lane.BlockRows, error) {
	if u.settings == nil || !u.settings.UtxoStore.LaneMigration.Stamps() || u.subtreeStore == nil {
		return lane.BlockRows{}, nil
	}

	strict := u.settings.UtxoStore.LaneStrict()
	start := time.Now()

	if files == nil {
		var err error

		if files, err = u.readMinedLaneFiles(ctx, block); err != nil {
			return lane.BlockRows{}, err
		}
	}

	bitmaps := slices.Clone(files.bitmaps)

	var coinbaseMembers uint64

	if coinbase := lane.CoinbaseLaneBitmaps(blockID); coinbase != nil {
		bitmaps = append(bitmaps, coinbase)
		coinbaseMembers = 1
	} else {
		lane.CountCoinbaseWithoutBlockID(laneBlockValidationService)
	}

	rows, err := lane.BuildBlockRows(bitmaps)
	if err != nil {
		lane.CountRowInsertFailure(lane.BlockPeer)

		return lane.BlockRows{}, errors.NewProcessingError("[laneRows][%s] building the block's lane map rows", block.Hash().String(), err)
	}

	lane.ObserveGate(lane.BlockPeer, lane.GateStageBuild, time.Since(start))
	lane.ObserveBlockRows(lane.BlockPeer, rows)
	// Before strict lane input a mismatch is counted and logged, and the rows still go in (plan P2
	// and P2b): a transaction can lack a position, and every retry would find the same count. At
	// strict every member has a position, so a mismatch is refused.
	if err = u.checkLaneRowCount(block, rows.Members, files.withoutRecord(), coinbaseMembers); err != nil && strict {
		return lane.BlockRows{}, refuseMinedStep(block, lane.StrictReasonCountMismatch, 1, err)
	}

	return rows, nil
}

// refuseMinedStep counts n strict refusals of block's mined step for reason and returns the error
// that leaves the block not yet mined; the refused attempt inserts no rows, and rows an earlier
// attempt inserted stay. The block is not marked invalid: the setMined retry runs the step again,
// and it halts there until the fault is cleared.
func refuseMinedStep(block *model.Block, reason string, n int, cause error) error {
	lane.CountStrictRefusal(laneBlockValidationService, lane.StrictMinedStep, reason, n)

	err := errors.NewProcessingError("[laneRows][%s] strict lanes leave the block not yet mined (%s)", block.Hash().String(), reason, cause)
	err.SetData(strictRefusalKey, true)

	return err
}

// strictRefusalKey marks the error of a strict refusal (refuseMinedStep), which the stored-rows
// shortcut at the row step must not override.
const strictRefusalKey = "lane_strict_refusal"

// subtreeLaneBitmaps reads the lane bitmaps file of each of block's subtrees. Before strict lane
// input it writes a missing, unreadable or foreign one again from its subtree's records; at strict
// it refuses the block, with no rewrite and no store read. It also returns each file's no-record
// list (minedLaneFiles). A block with no subtrees has none.
func (u *BlockValidation) subtreeLaneBitmaps(ctx context.Context, block *model.Block, strict bool) ([]lane.LaneBitmaps, []*roaring64.Bitmap, error) {
	if len(block.Subtrees) == 0 {
		return nil, nil, nil
	}

	bitmaps, noRecord, outcomes := u.readSubtreeLaneBitmaps(ctx, block)

	var missing, unreadable, foreign, timedOut int

	for _, o := range outcomes {
		switch o {
		case bitmapsAbsent:
			missing++
		case bitmapsUnreadable:
			unreadable++
		case bitmapsForeign:
			foreign++
		case bitmapsTimedOut:
			timedOut++
		}
	}

	lane.CountMissingBitmaps(lane.BlockPeer, lane.MissingBitmapsAbsent, missing)
	lane.CountMissingBitmaps(lane.BlockPeer, lane.MissingBitmapsUnreadable, unreadable+foreign)
	lane.CountMissingBitmaps(lane.BlockPeer, lane.MissingBitmapsTimedOut, timedOut)

	if strict && missing+unreadable+foreign+timedOut > 0 {
		lane.CountStrictRefusal(laneBlockValidationService, lane.StrictMinedStep, lane.StrictReasonBitmapsAbsent, missing)
		lane.CountStrictRefusal(laneBlockValidationService, lane.StrictMinedStep, lane.StrictReasonBitmapsUnreadable, unreadable)
		lane.CountStrictRefusal(laneBlockValidationService, lane.StrictMinedStep, lane.StrictReasonBitmapsForeign, foreign)
		lane.CountStrictRefusal(laneBlockValidationService, lane.StrictMinedStep, lane.StrictReasonBitmapsTimedOut, timedOut)

		return nil, nil, errors.NewProcessingError("[laneRows][%s] strict lanes leave the block not yet mined: of its %d subtrees' lane bitmaps files, %d absent, %d unreadable, %d naming another subtree, %d not read in time",
			block.Hash().String(), len(block.Subtrees), missing, unreadable, foreign, timedOut)
	}

	if timedOut > 0 {
		return nil, nil, errors.NewProcessingError("[laneRows][%s] %d of its %d subtrees' lane bitmaps were not read in time", block.Hash().String(), timedOut, len(block.Subtrees))
	}

	if err := u.reconcileLaneBitmapsAfterStop(ctx, block, outcomes); err != nil {
		return nil, nil, err
	}

	for i, o := range outcomes {
		if o != bitmapsAbsent && o != bitmapsUnreadable && o != bitmapsForeign {
			continue
		}

		var err error
		if bitmaps[i], err = u.rewriteSubtreeLaneBitmaps(ctx, block, i); err != nil {
			return nil, nil, err
		}
	}

	return bitmaps, noRecord, nil
}

// checkLaneRowCount compares the members of a block's rows with its transactions less withoutRecord,
// the transactions the block was stored without a record for, and counts and logs a difference.
// coinbaseMembers is 1 when the rows list the coinbase, in the coinbase lane, and 0 when the block
// has no coinbase position (block ID 0), so the coinbase is left out of both sides. It returns a
// difference as an error, which the strict gate refuses.
func (u *BlockValidation) checkLaneRowCount(block *model.Block, members, withoutRecord, coinbaseMembers uint64) error {
	var want uint64
	if block.TransactionCount > 0 {
		want = block.TransactionCount - 1
	}

	want -= min(want, withoutRecord)
	want += coinbaseMembers

	if members == want {
		return nil
	}

	direction := lane.MismatchFewer
	if members > want {
		direction = lane.MismatchMore
	}

	lane.CountRowMismatch(lane.BlockPeer, direction)
	u.logger.Warnf("[laneRows][%s] lane rows hold %d members, the block has %d transactions with a record and a position the rows can list", block.Hash().String(), members, want)

	return errors.NewProcessingError("[laneRows][%s] lane rows hold %d members, the block has %d transactions with a record and a position the rows can list", block.Hash().String(), members, want)
}

// Outcomes of one subtree's lane bitmaps read.
const (
	bitmapsRead = iota
	bitmapsAbsent
	bitmapsUnreadable
	bitmapsForeign
	bitmapsTimedOut
)

// subtreeBitmapsRead is one subtree's read: its index in the block, its outcome and, when read,
// its lanes and its no-record list.
type subtreeBitmapsRead struct {
	index    int
	outcome  int
	lanes    lane.LaneBitmaps
	noRecord *roaring64.Bitmap
}

// readSubtreeLaneBitmaps reads and decodes the lane bitmaps of every subtree of block, in subtree
// order, and returns within laneBitmapReadTimeout, or when ctx ends, whether or not every read has.
// It reports each subtree's outcome: read, file absent, file that could not be read or decoded,
// file that belongs to another subtree, or not read by the deadline.
//
// It does not wait for a read past the deadline, because the file subtree store does not stop a
// read for its context once the read holds its read permit: a hung disk would otherwise hold the
// block for as long as the disk does. Each read reports on a channel with room for every subtree,
// so a read that finishes late never blocks, and one that never finishes keeps only its own
// goroutine, its store's read permit and its slot of the shared pool until the disk answers.
func (u *BlockValidation) readSubtreeLaneBitmaps(ctx context.Context, block *model.Block) ([]lane.LaneBitmaps, []*roaring64.Bitmap, []int) {
	n := len(block.Subtrees)

	readCtx, cancel := context.WithTimeout(ctx, laneBitmapReadTimeout)
	defer cancel()

	results := make(chan subtreeBitmapsRead, n)

	go u.dispatchSubtreeLaneBitmapReads(readCtx, block, results)

	bitmaps := make([]lane.LaneBitmaps, n)
	noRecord := make([]*roaring64.Bitmap, n)
	outcome := make([]int, n)
	reported := make([]bool, n)

	for got := 0; got < n; {
		select {
		case r := <-results:
			reported[r.index] = true
			outcome[r.index] = r.outcome
			bitmaps[r.index] = r.lanes
			noRecord[r.index] = r.noRecord
			got++
		case <-readCtx.Done():
			for i := range reported {
				if !reported[i] {
					outcome[i] = bitmapsTimedOut
				}
			}

			got = n
		}
	}

	for i, o := range outcome {
		if o != bitmapsRead {
			bitmaps[i], noRecord[i] = nil, nil
		}
	}

	return bitmaps, noRecord, outcome
}

// laneBitmapReadSlots is the slot pool every block's bitmap reads share; see
// laneBitmapReadConcurrency.
func (u *BlockValidation) laneBitmapReadSlots() chan struct{} {
	u.laneBitmapSlotsOnce.Do(func() { u.laneBitmapSlots = make(chan struct{}, laneBitmapReadConcurrency) })

	return u.laneBitmapSlots
}

// dispatchSubtreeLaneBitmapReads starts one read per subtree of block, each once it holds a slot
// of the pool every block shares, and each read reports once on results and frees its slot when
// it returns. It stops when readCtx ends, and no read starts after that: readSubtreeLaneBitmaps,
// which stops waiting at the same moment, counts every subtree it has no report for as timed out.
func (u *BlockValidation) dispatchSubtreeLaneBitmapReads(readCtx context.Context, block *model.Block, results chan<- subtreeBitmapsRead) {
	slots := u.laneBitmapReadSlots()

	for i, hash := range block.Subtrees {
		select {
		case slots <- struct{}{}:
		case <-readCtx.Done():
			return
		}

		// A slot that came free as the deadline passed can win the select above, which picks at
		// random between ready cases. Check again, so no read starts after the deadline, and hand
		// the slot back: only the read it was taken for frees it, and every block shares the pool.
		if readCtx.Err() != nil {
			<-slots

			return
		}

		go func() {
			defer func() { <-slots }()

			results <- u.readSubtreeLaneBitmapsFile(readCtx, i, hash)
		}()
	}
}

// readSubtreeLaneBitmapsFile reads and decodes the lane bitmaps file of the subtree at index i.
func (u *BlockValidation) readSubtreeLaneBitmapsFile(readCtx context.Context, i int, hash *chainhash.Hash) subtreeBitmapsRead {
	data, err := u.subtreeStore.Get(readCtx, hash[:], fileformat.FileTypeSubtreeLaneBitmaps)
	if err != nil {
		switch {
		case readCtx.Err() != nil:
			return subtreeBitmapsRead{index: i, outcome: bitmapsTimedOut}
		case errors.Is(err, errors.ErrNotFound):
			return subtreeBitmapsRead{index: i, outcome: bitmapsAbsent}
		default:
			return subtreeBitmapsRead{index: i, outcome: bitmapsUnreadable}
		}
	}

	s, err := lane.DecodeSubtreeBitmaps(data)
	if err != nil {
		return subtreeBitmapsRead{index: i, outcome: bitmapsUnreadable}
	}

	if s.SubtreeHash != *hash {
		return subtreeBitmapsRead{index: i, outcome: bitmapsForeign}
	}

	return subtreeBitmapsRead{index: i, outcome: bitmapsRead, lanes: s.Lanes, noRecord: s.NoRecord}
}
