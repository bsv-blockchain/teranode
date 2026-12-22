package lane

import (
	"bytes"
	"cmp"
	"context"
	"maps"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
)

// The reader's index of the map, Phase 1 (utxostore_laneMigration shadow): the rows of the recent
// blocks a reader has loaded, by lane, and a floor per lane, so a reader can say which block took a
// position without a database read. Nothing acts on its answers yet; they are compared with
// today's mined lists and counted.
//
// Take lane 7 at a tip of height 1,200. Block 1,150 took positions 1 to 1,000 with a hole at 977,
// and block 1,160 took 977 and 1,001 to 1,400. Both rows are in lane 7's interval tree, keyed by
// their ranges, so a lookup of 977 finds both rows and their bitmaps decide: block 1,150 says hole,
// block 1,160 says taken. Once block 1,160 is the fold depth deep (settled; 288 blocks at the
// default retention, settings.LaneDepth), its rows and every older block's are folded into lane 7's
// floor: the floor moves to 1,401 and every position below it that no folded row took stays listed.
// A lookup below the floor that is not listed is answered with one comparison and one bitmap test:
// mined, in a settled main-chain block, which block not said. The rows themselves leave memory.
//
// Rows are folded by block, never by position. A transaction mined a day late, at position 600
// below the floor, keeps its row in the tree until its own block settles; only then does 600 leave
// the floor's list.
//
// A reader starts each lane's floor from the lane's stored floor (StartFloor), the newest one whose
// anchor is an ancestor of its tip, and folds the rows of the blocks above that anchor into it, so
// every floor it holds rests on a floor the database holds and on rows. A lane with no stored floor
// starts from position 1 once the reader has folded every row of the chain from genesis, or has
// proved at its start that the lane has no row at or below the anchor (FromGenesis). Only a lane the index starts without either, as an index built block by block does,
// gets a floor of what it saw: below the first row it folded, where it saw nothing settle, no
// position counts as settled unless a later block that took it folds, so the index never calls a
// position settled that it did not see settle (BeforeStart).
//
// The listed positions are trimmed only by later rows: every hole a folded row leaves stays listed
// until a later block takes it. That covers burnt positions, positions never mined, and every
// position of a block with no rows until FillRows gives them; teranode_lane_reader_index_listed_positions
// shows how many.
//
// Two writers add blocks and publish: the follower, which also moves the tip, and block
// validation loading a block's own ancestry. They take turns, one load at a time, and every change
// is made under the Index's mutex and published as an immutable IndexSnapshot, so a lookup takes
// no lock.

// KeepFoldedBlocks is how many folded blocks below the tip an index keeps the metadata of, so a
// reader can still say a block an old mined list names was loaded and folded. An unfinished block
// without rows stays until its mined step finishes. About four weeks otherwise.
const KeepFoldedBlocks = 4_032

// Via says what answered a lookup.
type Via uint8

const (
	// ViaNone is no answer: no row on the judged chain takes the position, and the floor does not
	// cover it.
	ViaNone Via = iota
	// ViaRow is a row of a block on the judged chain that takes the position.
	ViaRow
	// ViaFloor is the floor: the position is below its lane's floor and not listed, so a settled
	// main-chain block took it.
	ViaFloor
	// ViaUnread is no answer because a row the lookup needed was spilled past the index's budget and
	// its hole data was not in memory (its read queued or failed): the index cannot judge the position.
	ViaUnread
)

// String is the metric label for v.
func (v Via) String() string {
	switch v {
	case ViaRow:
		return "row"
	case ViaFloor:
		return "floor"
	case ViaUnread:
		return "unread"
	default:
		return "none"
	}
}

// Answer is the index's answer for one position on one chain.
type Answer struct {
	Mined bool
	Via   Via
	// BlockID and Height name the block whose row takes the position, with ViaRow; zero otherwise.
	BlockID uint32
	Height  uint32
	// Seeded is set with ViaRow when that row is one the seeder wrote (RowTagSeededRange).
	Seeded bool
}

// IndexBlock is one block as the index knows it: from its header, not from the map.
type IndexBlock struct {
	ID     uint32
	Height uint32
	Hash   chainhash.Hash
	Parent chainhash.Hash
	// TxCount is the block's transaction count, its coinbase included; 0 when not known. A block of
	// only its coinbase stored before coinbases took the coinbase lane has no row, and its empty rows
	// are complete; one stored since has its coinbase's row in the coinbase lane.
	TxCount uint64
	// RowsPending is set for a block whose rows can still come: loaded before its mined step finished,
	// or mined again during the load. A block of only its coinbase loaded with none then has no rows
	// until FillRows gives them.
	RowsPending bool
}

// indexRow is one loaded row. A range row, whose block took first to last, has neither bits nor
// taken. A row with holes has one of them: bits, a plain bitset of its span from first, when that
// costs little more than its Roaring bitmap, or taken.
//
// The plain bitset is for mainnet's backlog shape, where a block takes a thin scatter of a day of
// positions and many rows overlap: Roaring stores such a row as sorted arrays, and a lookup tests
// every overlapping row, each test a binary search that misses the cache. A bitset test is one
// read.
//
// A spilled row is one whose hole data the index dropped past its byte budget (Overflow): it keeps
// its entry, and a lookup at or above its first hole reads the bitmap back through the overflow's
// cache. It has neither bits nor taken, like a range row, and spilled tells the two apart.
type indexRow struct {
	blockID   uint32
	lane      uint8
	spilled   bool
	first     uint64
	last      uint64
	firstHole uint64
	bits      []uint64
	taken     *roaring64.Bitmap
	// seeded is a row the seeder wrote (RowTagSeededRange), a range row.
	seeded bool
}

// Plain bitsets: a row gets one when it costs at most plainBitsetSlack times its Roaring bitmap
// plus plainBitsetAllowance, and the row holds at most plainBitsetMaxTaken positions, which bounds
// what building it costs.
const (
	plainBitsetSlack     = 2
	plainBitsetAllowance = 64 << 10
	plainBitsetMaxTaken  = 1 << 22
)

// takes reports whether the row's block took p, which lies within first to last. known is false
// for a spilled row at or above its first hole: its hole data must be read back first.
func (r *indexRow) takes(p uint64) (taken, known bool) {
	if p < r.firstHole {
		return true, true
	}

	if r.bits != nil {
		off := p - r.first

		return r.bits[off>>6]&(1<<(off&63)) != 0, true
	}

	if r.taken != nil {
		return r.taken.Contains(p), true
	}

	return true, !r.spilled
}

// holeBytes is the memory the row's hole data holds: its bitset or loaded bitmap, 0 for a range or
// spilled row.
func (r *indexRow) holeBytes() uint64 {
	switch {
	case r.bits != nil:
		return uint64(len(r.bits)) * 8
	case r.taken != nil:
		return r.taken.GetSizeInBytes()
	default:
		return 0
	}
}

// spilledCopy is the row without its hole data.
func (r *indexRow) spilledCopy() *indexRow {
	return &indexRow{blockID: r.blockID, lane: r.lane, spilled: true, first: r.first, last: r.last, firstHole: r.firstHole, seeded: r.seeded}
}

// bitmap is the positions the row took, built for a range row or a plain bitset. A spilled row must
// be read back first (IndexSnapshot.resident).
func (r *indexRow) bitmap() *roaring64.Bitmap {
	if r.taken != nil {
		return r.taken
	}

	bm := roaring64.New()

	if r.spilled {
		panic("lane index: bitmap of a spilled row")
	}

	if r.bits == nil {
		bm.AddRange(r.first, r.last+1)

		return bm
	}

	for w, word := range r.bits {
		for word != 0 {
			bit := uint64(bits.TrailingZeros64(word))
			bm.Add(r.first + uint64(w)<<6 + bit) //nolint:gosec // w is a slice index
			word &= word - 1
		}
	}

	return bm
}

// bytes is what the row holds in memory: the entry and its bitset or loaded bitmap.
func (r *indexRow) bytes() uint64 {
	const entry = 72 + 8 // the struct and its pointer in the lane's slice

	switch {
	case r.bits != nil:
		return entry + uint64(len(r.bits))*8
	case r.taken != nil:
		return entry + r.taken.GetSizeInBytes()
	default:
		return entry
	}
}

// plainBits returns bm as a bitset of first to last, or nil when that would cost too much.
func plainBits(bm *roaring64.Bitmap, first, last uint64) []uint64 {
	words := (last - first + 64) / 64
	if bm.GetCardinality() > plainBitsetMaxTaken || words*8 > plainBitsetSlack*bm.GetSizeInBytes()+plainBitsetAllowance {
		return nil
	}

	out := make([]uint64, words)
	it := bm.ManyIterator()
	buf := make([]uint64, 4096)

	for n := it.NextMany(buf); n > 0; n = it.NextMany(buf) {
		for _, p := range buf[:n] {
			off := p - first
			out[off>>6] |= 1 << (off & 63)
		}
	}

	return out
}

// laneState is one lane: its rows sorted by first position in an implicit interval tree, and its
// floor. A laneState is immutable once published.
type laneState struct {
	rows []*indexRow
	// maxLast[i] is the highest last position in the subtree rooted at rows[i], where the root of
	// rows[lo:hi] is rows[(lo+hi)/2].
	maxLast []uint64
	// fl is the lane's floor, nil before its first fold.
	fl *laneFloor
}

func newLaneState(rows []*indexRow, fl *laneFloor) *laneState {
	slices.SortFunc(rows, func(a, b *indexRow) int {
		switch {
		case a.first != b.first:
			if a.first < b.first {
				return -1
			}

			return 1
		case a.blockID != b.blockID:
			if a.blockID < b.blockID {
				return -1
			}

			return 1
		default:
			return 0
		}
	})

	ls := &laneState{rows: rows, maxLast: make([]uint64, len(rows)), fl: fl}
	ls.build(0, len(rows))

	return ls
}

func (ls *laneState) build(lo, hi int) uint64 {
	if lo >= hi {
		return 0
	}

	mid := lo + (hi-lo)/2
	m := ls.rows[mid].last
	m = max(m, ls.build(lo, mid), ls.build(mid+1, hi))
	ls.maxLast[mid] = m

	return m
}

// covering calls fn for every row whose range holds p, until fn returns false.
func (ls *laneState) covering(p uint64, fn func(*indexRow) bool) bool {
	return ls.visit(0, len(ls.rows), p, fn)
}

func (ls *laneState) visit(lo, hi int, p uint64, fn func(*indexRow) bool) bool {
	for lo < hi {
		mid := lo + (hi-lo)/2
		if ls.maxLast[mid] < p {
			return true
		}

		if !ls.visit(lo, mid, p, fn) {
			return false
		}

		r := ls.rows[mid]
		if r.first > p {
			// Every row to the right starts above p too.
			return true
		}

		if r.last >= p && !fn(r) {
			return false
		}

		lo = mid + 1
	}

	return true
}

// belowFloor reports whether the lane's floor settles p.
func (ls *laneState) belowFloor(p uint64) bool {
	return ls.fl.settled(p)
}

// snapshotBlock is a block as a snapshot holds it.
type snapshotBlock struct {
	id     uint32
	height uint32
	parent uint32
	// parentLoaded is whether the parent is loaded; parent is meaningful only then.
	parentLoaded bool
	hasRows      bool
	rowsPending  bool // IndexBlock.RowsPending
	folded       bool
	rows         []*indexRow
	lanes        []uint8 // rows[i] is in lanes[i]
}

// IndexSnapshot is the index at one moment. It is never changed, so lookups need no lock.
type IndexSnapshot struct {
	lanes  [MaxLane + 1]*laneState
	blocks map[uint32]*snapshotBlock
	byHash map[chainhash.Hash]uint32
	// main maps each loaded block on the main chain, folded ones included, to its height, and
	// mainByHeight the other way.
	main         map[uint32]uint32
	mainByHeight map[uint32]uint32
	tipID        uint32
	tipHeight    uint32
	// anchorHeight is the height of the newest folded block, the block every floor's claims rest
	// on; 0 before any fold. anchorID is that block, valid when anchored.
	anchorHeight uint32
	anchored     bool
	anchorID     uint32
	// startHeight is the lowest height on the main chain the index loaded.
	startHeight uint32
	// forkHeights are the heights of off-main blocks the index cannot judge: forgotten ones, whose
	// rows are gone, and loaded ones with no rows.
	forkHeights map[uint32]struct{}
	// mainNoRows counts the loaded main-chain blocks with no rows, and mainNoRowsLow is the lowest
	// height of one.
	mainNoRows    int
	mainNoRowsLow uint32
	// fromGenesis is the index's: a lane with no floor and no row has no row on the chain.
	fromGenesis bool
	// eraHeights are the index's, and eras the floors loaded at each, nil where none is loaded.
	eraHeights []uint32
	eras       []*eraFloors
	// over reads spilled rows back; nil for an index without a budget, which spills nothing.
	over     *Overflow
	stats    IndexStats
	mainView *ChainView
}

// resident returns r with its hole data: r itself, or, for a spilled row, the row from the overflow's
// cache. A spilled row not in the cache answers an error at once, and its block is queued for a read.
// question names the index call that asks (Overflow.question), so the rows it needs stay cached together.
func (s *IndexSnapshot) resident(r *indexRow, question uint64) (*indexRow, error) {
	if !r.spilled {
		return r, nil
	}

	return s.over.row(r, s.spilledOf, question)
}

// spilledOf is block id's spilled rows, for the overflow to read back together.
func (s *IndexSnapshot) spilledOf(id uint32) []*indexRow {
	b, ok := s.blocks[id]
	if !ok {
		return nil
	}

	var spilled []*indexRow

	for _, r := range b.rows {
		if r.spilled {
			spilled = append(spilled, r)
		}
	}

	return spilled
}

// IndexStats is the index's size, for the metrics.
type IndexStats struct {
	// Bytes is the memory the rows and floors hold, as Roaring reports its bitmaps; the Go heap
	// behind them is larger, and the benchmarks measure that.
	Bytes uint64
	// Rows is how many rows the tree holds; Blocks how many blocks the index knows, folded ones
	// included.
	Rows   int
	Blocks int
	// Listed is how many positions below the floors are listed, over every lane.
	Listed uint64
	// HoleBytes is the hole data the held rows keep in memory, at most the overflow's budget, and
	// Spilled how many held rows dropped theirs past it.
	HoleBytes uint64
	Spilled   int
}

// Stats is the snapshot's size.
func (s *IndexSnapshot) Stats() IndexStats { return s.stats }

// TipHeight is the height of the main chain's tip, and AnchorHeight the height of the newest
// folded block (0 before any fold).
func (s *IndexSnapshot) TipHeight() uint32 { return s.tipHeight }

// AnchorHeight is the height of the newest folded block, 0 before any fold.
func (s *IndexSnapshot) AnchorHeight() uint32 { return s.anchorHeight }

// TipID is the block ID of the main chain's tip.
func (s *IndexSnapshot) TipID() uint32 { return s.tipID }

// StartHeight is the lowest main-chain height the index loaded.
func (s *IndexSnapshot) StartHeight() uint32 { return s.startHeight }

// BlockState says what the index knows of a block.
type BlockState uint8

const (
	// BlockNotLoaded is a block the index never loaded, or has forgotten.
	BlockNotLoaded BlockState = iota
	// BlockNoRows is a loaded block the map holds no row for: one taken by quick validation, or one
	// of our own before block assembly writes rows. A block of only its coinbase loaded without
	// RowsPending is not one: it has no row from before the coinbase lane, or its row was loaded.
	BlockNoRows
	// BlockHasRows is a loaded block with rows.
	BlockHasRows
)

// Block says what the index knows of block id, and its height if loaded.
func (s *IndexSnapshot) Block(id uint32) (BlockState, uint32) {
	b, ok := s.blocks[id]
	if !ok {
		return BlockNotLoaded, 0
	}

	if !b.hasRows {
		return BlockNoRows, b.height
	}

	return BlockHasRows, b.height
}

// MainBlockAt is the loaded main-chain block at height, if any.
func (s *IndexSnapshot) MainBlockAt(height uint32) (uint32, bool) {
	id, ok := s.mainByHeight[height]

	return id, ok
}

// OnMain reports whether block id is a loaded main-chain block.
func (s *IndexSnapshot) OnMain(id uint32) bool {
	_, ok := s.main[id]

	return ok
}

// ChainView is one chain as a reader judges it: the main chain, or the chain behind a block under
// validation, which may leave the main chain at a fork.
type ChainView struct {
	snap *IndexSnapshot
	// fork holds the blocks of the chain that are not on the main chain, by ID to height; nil on
	// the main chain.
	fork map[uint32]uint32
	// joinHeight is the height of the newest main-chain block on the chain.
	joinHeight uint32
	// floorValid is whether the floors hold on this chain: the chain holds the anchor.
	floorValid bool
	// ids, when set, is the chain as a set of block IDs, given by the caller, in place of fork and
	// joinHeight.
	ids map[uint32]bool
	// disconnected is a fork whose ancestry leaves what the index holds before it meets the main
	// chain: the chain's older blocks are unknown to the view.
	disconnected bool
}

// Disconnected reports whether the view is a fork whose older ancestry the index no longer holds,
// so a block missing from it may still be on the chain.
func (v *ChainView) Disconnected() bool { return v.disconnected }

// IDSet reports whether the view is a chain given as a set of block IDs (ViewOfIDs), which a
// caller may have cut to a recent window.
func (v *ChainView) IDSet() bool { return v.ids != nil }

// Snapshot is the view's snapshot.
func (v *ChainView) Snapshot() *IndexSnapshot { return v.snap }

// HasBlocksWithoutRows reports whether a loaded block of the view has no rows, so a position no
// row takes may be in it: BlocksWithoutRows() > 0 without its walk of every block the index holds.
// Main-chain blocks above the view's join with the main chain are not on it.
func (v *ChainView) HasBlocksWithoutRows() bool {
	if v.ids != nil {
		for id, on := range v.ids {
			if b, ok := v.snap.blocks[id]; on && ok && !b.hasRows {
				return true
			}
		}

		return false
	}

	if v.snap.mainNoRows > 0 && v.snap.mainNoRowsLow <= v.joinHeight {
		return true
	}

	for id := range v.fork {
		if b, ok := v.snap.blocks[id]; ok && !b.hasRows {
			return true
		}
	}

	return false
}

// FloorValid reports whether the floors hold on the chain.
func (v *ChainView) FloorValid() bool { return v.floorValid }

// Height returns block id's height and whether it is on the chain.
func (v *ChainView) Height(id uint32) (uint32, bool) {
	if v.ids != nil {
		b, ok := v.snap.blocks[id]
		if !ok || !v.ids[id] {
			return 0, false
		}

		return b.height, true
	}

	if h, ok := v.fork[id]; ok {
		return h, true
	}

	h, ok := v.snap.main[id]
	if !ok || h > v.joinHeight {
		return 0, false
	}

	return h, true
}

// Main is the view of the main chain.
func (s *IndexSnapshot) Main() *ChainView { return s.mainView }

// ViewFrom is the view of the chain ending at the loaded block hash, and false only when hash
// itself is not loaded. When the walk back leaves the loaded blocks before it meets the main
// chain, it returns a disconnected view, on which the floors do not hold.
func (s *IndexSnapshot) ViewFrom(hash chainhash.Hash) (*ChainView, bool) {
	id, ok := s.byHash[hash]
	if !ok {
		return nil, false
	}

	if h, onMain := s.main[id]; onMain {
		if h == s.tipHeight {
			return s.mainView, true
		}

		return &ChainView{snap: s, joinHeight: h, floorValid: h >= s.anchorHeight}, true
	}

	fork := map[uint32]uint32{}

	for {
		b, loaded := s.blocks[id]
		if !loaded {
			return nil, false
		}

		if h, onMain := s.main[id]; onMain {
			return &ChainView{snap: s, fork: fork, joinHeight: h, floorValid: h >= s.anchorHeight}, true
		}

		fork[id] = b.height

		if !b.parentLoaded {
			// The chain leaves what the index loaded before it meets the main chain.
			return &ChainView{snap: s, fork: fork, floorValid: false, disconnected: true}, true
		}

		id = b.parent
	}
}

// ViewOfIDs is the view of the chain whose blocks are ids, as a caller that already holds its
// chain's block IDs, such as subtree validation's already-mined check, judges it. The floors hold
// only if ids holds the anchor.
func (s *IndexSnapshot) ViewOfIDs(ids map[uint32]bool) *ChainView {
	return &ChainView{snap: s, ids: ids, floorValid: s.anchored && ids[s.anchorID]}
}

// Lookup answers whether the chain holds a block that took the packed lane position pos, and
// which. A pos that is not a valid lane position is not mined. It never waits for a read: a spilled
// row it needs that is not in the overflow's cache makes it answer ViaUnread (Overflow.row).
func (v *ChainView) Lookup(pos uint64) Answer {
	if !Valid(pos) {
		return Answer{}
	}

	laneNum, p := Unpack(pos)

	ls := v.snap.lanes[laneNum]
	if ls == nil {
		return Answer{}
	}

	if v.floorValid && ls.belowFloor(p) {
		return Answer{Mined: true, Via: ViaFloor}
	}

	var (
		a Answer
		// spilled is a spilled row on the chain whose hole data would decide p.
		spilled bool
	)

	ls.covering(p, func(r *indexRow) bool {
		// The bitmap first: of the rows covering p usually only one took it, so the chain test
		// runs about once.
		taken, known := r.takes(p)
		if !taken {
			return true
		}

		h, onChain := v.Height(r.blockID)
		if !onChain {
			return true
		}

		if !known {
			spilled = true

			return true
		}

		a = Answer{Mined: true, Via: ViaRow, BlockID: r.blockID, Height: h, Seeded: r.seeded}

		return false
	})

	// One row on a chain takes a position, so a held row's answer needs no spilled row read.
	if a.Mined || !spilled {
		return a
	}

	return v.lookupSpilled(ls, p)
}

// lookupWaitTries bounds LookupWait: how many times the overflow's reader may go idle with the row
// still unread, as when its read fails, before it answers ViaUnread, as lanereader.JudgeTakenWait
// does.
const lookupWaitTries = 3

// lookupWaitBound bounds all of one LookupWait's waits.
var lookupWaitBound = 30 * time.Second

// LookupWait is Lookup for a caller that may wait, such as block assembly's reload: while the answer
// needs a spilled row the lookup queued (ViaUnread), it waits for the overflow's reader to settle a
// block and asks again, until the row answers, the reader has gone idle lookupWaitTries times without
// it, lookupWaitBound has passed or ctx ends. It asks after each block rather than waiting for the
// whole queue, which other lookups can keep busy. A row that cannot be read back still answers
// ViaUnread.
func (v *ChainView) LookupWait(ctx context.Context, pos uint64) Answer {
	over := v.snap.over
	if over == nil {
		return v.Lookup(pos)
	}

	// Settled is taken before each look, so a read that lands between the look and the wait wakes it.
	seen := over.Settled()

	a := v.Lookup(pos)
	if a.Via != ViaUnread {
		return a
	}

	waitCtx, cancel := context.WithTimeout(ctx, lookupWaitBound)
	defer cancel()

	for idles := 0; a.Via == ViaUnread && idles < lookupWaitTries; {
		idle, err := over.WaitRead(waitCtx, seen)
		if err != nil {
			// The row may have been read as the wait ended.
			return v.Lookup(pos)
		}

		if idle {
			idles++
		}

		seen = over.Settled()
		a = v.Lookup(pos)
	}

	return a
}

// lookupSpilled answers p from the spilled rows of the chain that cover it, once no held row took p.
// It answers ViaUnread when a row was not in the overflow's cache and no other row took p.
func (v *ChainView) lookupSpilled(ls *laneState, p uint64) Answer {
	var (
		a        Answer
		unread   bool
		question = v.snap.over.question()
	)

	ls.covering(p, func(r *indexRow) bool {
		if _, known := r.takes(p); known {
			return true
		}

		h, onChain := v.Height(r.blockID)
		if !onChain {
			return true
		}

		full, err := v.snap.resident(r, question)
		if err != nil {
			unread = true

			return true
		}

		if taken, _ := full.takes(p); !taken {
			return true
		}

		a = Answer{Mined: true, Via: ViaRow, BlockID: r.blockID, Height: h, Seeded: r.seeded}

		return false
	})

	if !a.Mined && unread {
		return Answer{Via: ViaUnread}
	}

	return a
}

// TakenBefore counts the positions block id took that one of its ancestors on the chain also
// took: a block re-including a mined transaction. byRow counts those an ancestor's row took and
// byFloor those below the floor. hasRows is false when the index does not hold the block's rows
// complete: not loaded, folded, or loaded with no rows while they can still come. A block of only its
// coinbase loaded without RowsPending has complete rows: none from before the coinbase lane, or its
// coinbase's row since. judged is false when a spilled row the count needs was not in the overflow's
// cache; the counts are then zero. It still asks for every such row, so a later call can count.
func (v *ChainView) TakenBefore(id uint32) (byRow, byFloor uint64, hasRows, judged bool) {
	b, ok := v.snap.blocks[id]
	if !ok || !b.hasRows || b.folded {
		return 0, 0, false, true
	}

	byRow, byFloor, judged = v.takenBelow(b.rows, b.height, func(blockID uint32) bool { return blockID == id })

	return byRow, byFloor, true, judged
}

// TakenByRows is TakenBefore for a block the index does not hold, given by its rows: how many of the
// positions rows take a block of the chain already took, by a row (byRow) or below a lane's floor
// (byFloor). The chain is the view, so it is called on the view of the block's parent, and every row
// on it counts as an ancestor's. judged is false when a spilled row the count needs is not in the
// overflow's cache (its read is queued). A row that is not a well-formed range is an error.
func (v *ChainView) TakenByRows(rows []MapRow) (byRow, byFloor uint64, judged bool, err error) {
	own := make([]*indexRow, 0, len(rows))

	for _, r := range rows {
		ir, err := loadRow(0, r)
		if err != nil {
			return 0, 0, false, err
		}

		own = append(own, ir)
	}

	byRow, byFloor, judged = v.takenBelow(own, ^uint32(0), func(uint32) bool { return false })

	return byRow, byFloor, judged, nil
}

// takenBelow counts the positions the rows own take that a block of the chain below height took, by
// a row, or below a lane's floor when the floors hold on the chain. A row whose block skip names is
// passed over. judged is false when a spilled row it needs is not in the overflow's cache.
func (v *ChainView) takenBelow(own []*indexRow, height uint32, skip func(uint32) bool) (byRow, byFloor uint64, judged bool) {
	unread, question := false, v.snap.over.question()

	for _, o := range own {
		ls := v.snap.lanes[o.lane]

		if ls == nil {
			continue
		}

		ownRow, err := v.snap.resident(o, question)
		if err != nil {
			unread = true
		}

		// The own row's bitmap is built once, not once per ancestor row.
		var ownBits *roaring64.Bitmap
		if !unread {
			ownBits = ownRow.bitmap()
		}

		if !unread && v.floorValid && ls.fl != nil && ls.fl.floor > o.first {
			byFloor += ls.fl.settledIn(ownBits).GetCardinality()
		}

		for _, r := range ls.rows {
			if skip(r.blockID) || r.last < o.first || r.first > o.last {
				continue
			}

			// Only the block's ancestors: blocks on the chain below it.
			if h, onChain := v.Height(r.blockID); !onChain || h >= height {
				continue
			}

			full, err := v.snap.resident(r, question)
			if err != nil {
				unread = true
			}

			if !unread {
				byRow += ownBits.AndCardinality(full.bitmap())
			}
		}
	}

	if unread {
		return 0, 0, false
	}

	return byRow, byFloor, true
}

// BlocksWithoutRows counts the blocks of the chain the index holds, folded ones included, that hold
// no row: blocks loaded before their mined step inserted rows, and blocks stored without any. A
// position no row of the chain takes may be in one of them, so a reader cannot call it unmined, or a
// block's rows unrepeated, while any is left. It walks every block the index holds.
func (v *ChainView) BlocksWithoutRows() int {
	n := 0

	for id, b := range v.snap.blocks {
		if b.hasRows {
			continue
		}

		if _, onChain := v.Height(id); onChain {
			n++
		}
	}

	return n
}

// RowsPendingBelow counts the blocks of the chain below height that the index holds with no rows while
// their mined step can still insert some. The floors lack a folded one's positions until FillRows gives
// them, so a position it took reads unmined.
func (v *ChainView) RowsPendingBelow(height uint32) uint64 {
	n := uint64(0)

	for id, b := range v.snap.blocks {
		if b.hasRows || !b.rowsPending || b.height >= height {
			continue
		}

		if _, onChain := v.Height(id); onChain {
			n++
		}
	}

	return n
}

// WithoutRows is the blocks BlocksWithoutRows counts, by ID with their hash, for a reader to read
// their rows again.
func (v *ChainView) WithoutRows() map[uint32]chainhash.Hash {
	out := map[uint32]chainhash.Hash{}

	for hash, id := range v.snap.byHash {
		b, ok := v.snap.blocks[id]
		if !ok || b.hasRows {
			continue
		}

		if _, onChain := v.Height(id); onChain {
			out[id] = hash
		}
	}

	return out
}

// OffChainTaker is a loaded block off the chain that took the packed lane position pos, if any, as
// OffMainTaker is for the main chain: a fork's block on the main chain's view, or a main-chain block
// above the fork point on a fork's view. judged is false when no such block was found and a spilled
// row that might have taken pos was not in the overflow's cache.
func (v *ChainView) OffChainTaker(pos uint64) (id uint32, ok, judged bool) {
	id, _, ok, judged = v.snap.takerWhere(pos, func(blockID uint32) bool {
		_, onChain := v.Height(blockID)

		return onChain
	})

	return id, ok, judged
}

// TakenOffMain reports whether a loaded block at height that is not on the main chain took the
// packed lane position pos: a fork block, such as one a reorg replaced. A height above the tip is
// never one: a block there is a new tip block validation loaded before the follower moved, or a
// fork about to become the main chain. judged is false when no such block was found and a spilled
// row of one was not in memory (its read queued or failed).
func (s *IndexSnapshot) TakenOffMain(pos uint64, height uint32) (taken, judged bool) {
	if height > s.tipHeight {
		return false, true
	}

	laneNum, p := Unpack(pos)

	ls := s.lanes[laneNum]
	if ls == nil {
		return false, true
	}

	found, unread, question := false, false, s.over.question()

	ls.covering(p, func(r *indexRow) bool {
		b, ok := s.blocks[r.blockID]
		if !ok || b.height != height {
			return true
		}

		if _, onMain := s.main[r.blockID]; onMain {
			return true
		}

		if !s.rowTakes(r, p, question, &unread) {
			return true
		}

		found = true

		return false
	})

	return found, found || !unread
}

// rowTakes reports whether row r took p, taking a spilled row from the overflow's cache for question;
// one not there sets *unread and reports false.
func (s *IndexSnapshot) rowTakes(r *indexRow, p uint64, question uint64, unread *bool) bool {
	taken, known := r.takes(p)
	if known {
		return taken
	}

	full, err := s.resident(r, question)
	if err != nil {
		*unread = true

		return false
	}

	taken, _ = full.takes(p)

	return taken
}

// ForkAt reports whether the index has, at height, a block off the main chain it cannot judge: one
// it forgot, such as a reorg's loser the floors passed, or one with no rows. A store that answers
// with a height alone may mean that block. A loaded fork block with rows is judged by TakenOffMain.
func (s *IndexSnapshot) ForkAt(height uint32) bool {
	_, ok := s.forkHeights[height]

	return ok
}

// OffMainTaker returns a loaded block off the main chain whose row takes the packed lane position
// pos, with its height: a fork block, such as one a reorg replaced. The pruner's lane rule uses it to
// tell a spender only a fork block took from one no block took. judged is false when none was found
// and a spilled row of a loaded block off the main chain was not in memory (its read queued or failed).
func (s *IndexSnapshot) OffMainTaker(pos uint64) (id, height uint32, ok, judged bool) {
	return s.takerWhere(pos, func(blockID uint32) bool {
		_, onMain := s.main[blockID]

		return onMain
	})
}

// Takers returns every loaded block, on the main chain or off it, whose row takes the packed lane
// position pos. It names no settled block below a floor, which keeps no row. judged is false when a
// spilled row that might have taken pos was not in the overflow's cache.
func (s *IndexSnapshot) Takers(pos uint64) (ids []uint32, judged bool) {
	if !Valid(pos) {
		return nil, true
	}

	laneNum, p := Unpack(pos)

	ls := s.lanes[laneNum]
	if ls == nil {
		return nil, true
	}

	unread, question := false, s.over.question()

	ls.covering(p, func(r *indexRow) bool {
		if _, loaded := s.blocks[r.blockID]; loaded && s.rowTakes(r, p, question, &unread) {
			ids = append(ids, r.blockID)
		}

		return true
	})

	return ids, !unread
}

// takerWhere is a loaded block that took pos and that skip does not pass over, its height, whether
// one was found, and whether the answer is judged: false when none was found and a spilled row that
// might have taken pos was not in the overflow's cache.
func (s *IndexSnapshot) takerWhere(pos uint64, skip func(uint32) bool) (id, height uint32, ok, judged bool) {
	if !Valid(pos) {
		return 0, 0, false, true
	}

	laneNum, p := Unpack(pos)

	ls := s.lanes[laneNum]
	if ls == nil {
		return 0, 0, false, true
	}

	unread, question := false, s.over.question()

	ls.covering(p, func(r *indexRow) bool {
		if skip(r.blockID) {
			return true
		}

		b, loaded := s.blocks[r.blockID]
		if !loaded || !s.rowTakes(r, p, question, &unread) {
			return true
		}

		id, height, ok = r.blockID, b.height, true

		return false
	})

	return id, height, ok, ok || !unread
}

// BeforeStart reports whether the packed lane position pos lies below everything the index saw of
// its lane, so it cannot say whether a block took it: the lane has no row or floor in the index, or
// pos is below both the lane's first folded row and its lowest held row, and no later block that
// folded took it. A lane started from a stored floor has nothing before its start, and an index
// that holds every lane from position 1 (FromGenesis) has nothing before its start in any lane.
func (s *IndexSnapshot) BeforeStart(pos uint64) bool {
	if s.fromGenesis {
		return false
	}

	laneNum, p := Unpack(pos)

	ls := s.lanes[laneNum]
	if ls == nil {
		return true
	}

	lowest := uint64(MaxPosition) + 1

	if ls.fl != nil {
		if ls.fl.settledBelow.Contains(p) {
			return false
		}

		lowest = ls.fl.seenFrom
	}

	// Rows are sorted by first position.
	if len(ls.rows) > 0 {
		lowest = min(lowest, ls.rows[0].first)
	}

	return p < lowest
}

// MainBlocksWithoutRows counts the loaded main-chain blocks the map holds no rows for: blocks taken
// by quick validation and our own blocks before block assembly writes rows. A position no row takes
// may be in one of them, so a reader cannot call it unmined. A block of only its coinbase loaded
// without RowsPending is not counted: one from before the coinbase lane has no row to be missing,
// since no row then listed a coinbase. One loaded with RowsPending and no rows counts like any
// other block above.
func (s *IndexSnapshot) MainBlocksWithoutRows() int { return s.mainNoRows }

// Folded reports whether block id's rows were folded into the floors and left memory.
func (s *IndexSnapshot) Folded(id uint32) bool {
	b, ok := s.blocks[id]

	return ok && b.folded
}

// ErrDeepReorg is SetTip's answer, returned unwrapped, so a caller compares it by identity:
// teranode's errors.Is matches every processing error. It means the new main chain no longer holds the anchor: a reorg
// deeper than the fold depth, past rows already folded. The index must be rebuilt.
var ErrDeepReorg = errors.NewProcessingError("lane index: the main chain no longer holds the floor's anchor block")

// Index is the writer's side: it loads blocks and moves the tip, and publishes snapshots.
type Index struct {
	mu        sync.Mutex
	foldDepth uint32
	cur       atomic.Pointer[IndexSnapshot]

	blocks    map[uint32]*indexBlockState
	byHash    map[chainhash.Hash]uint32
	lanes     [MaxLane + 1]*laneState
	main      map[uint32]uint32
	tipID     uint32
	tipHeight uint32
	// forkHeights are the heights of off-main blocks forget dropped, kept as long as folded
	// blocks' metadata.
	forkHeights map[uint32]struct{}
	// anchored is whether any block has folded; anchorID and anchorH are the newest folded block.
	anchored bool
	anchorID uint32
	anchorH  uint32
	// fromGenesis is set once the index holds every lane from position 1: every row of the chain up
	// to the anchor has been folded from genesis, or a start from stored floors proved that a lane with
	// no floor has no row at or below the anchor. A lane with no floor then has no row at or below the
	// anchor, so its floor starts at position 1 rather than at the first row it folds.
	fromGenesis bool
	// eraHeights are the era heights (EraHeights), and eras the stored floors loaded at them, by
	// height (SetEraFloors).
	eraHeights []uint32
	eras       map[uint32]*eraFloors
	// over is the byte budget for held rows' hole data and the cache that reads spilled rows back;
	// nil holds every row's hole data.
	over *Overflow
	// heldHoleBytes is the hole data of the blocks' rows, kept as rows come and go so a load under the
	// budget does not walk them.
	heldHoleBytes uint64
}

type indexBlockState struct {
	IndexBlock
	hasRows bool
	folded  bool
	rows    []*indexRow
	lanes   []uint8 // rows[i] is in lanes[i]
}

// NewIndexWithOverflow returns an empty index like NewIndex that keeps at most over's budget of hole
// data in memory: past it, the oldest held rows drop theirs and are read back through over.
func NewIndexWithOverflow(foldDepth uint32, over *Overflow) *Index {
	x := NewIndex(foldDepth)
	x.over = over

	return x
}

// NewIndex returns an empty index whose blocks fold foldDepth blocks below the tip: the lane depth,
// settings.LaneDepth, outside tests. A depth of 0 folds as 1, so the tip's own rows are always held.
func NewIndex(foldDepth uint32) *Index {
	if foldDepth == 0 {
		foldDepth = 1
	}

	return &Index{
		foldDepth:   foldDepth,
		blocks:      map[uint32]*indexBlockState{},
		byHash:      map[chainhash.Hash]uint32{},
		main:        map[uint32]uint32{},
		forkHeights: map[uint32]struct{}{},
	}
}

// FoldDepth is how deep a main-chain block is when the index folds its rows into the floors.
func (x *Index) FoldDepth() uint32 { return x.foldDepth }

// Snapshot is the newest published snapshot, nil before the first SetTip.
func (x *Index) Snapshot() *IndexSnapshot { return x.cur.Load() }

// Has reports whether block hash is loaded.
func (x *Index) Has(hash chainhash.Hash) bool {
	x.mu.Lock()
	defer x.mu.Unlock()

	_, ok := x.byHash[hash]

	return ok
}

// AddBlock loads one block and its rows, which must be the block's every row. Adding a block
// already loaded does nothing. It is published with the next SetTip or Publish.
func (x *Index) AddBlock(b IndexBlock, rows []MapRow) error {
	loaded := make([]*indexRow, len(rows))
	lanes := make([]uint8, len(rows))

	for i, r := range rows {
		ir, err := loadRow(b.ID, r)
		if err != nil {
			return err
		}

		loaded[i], lanes[i] = ir, r.Lane
	}

	x.mu.Lock()
	defer x.mu.Unlock()

	if _, ok := x.blocks[b.ID]; ok {
		return nil
	}

	// A block of only its coinbase mined before the coinbase lane has no row, so its empty rows are
	// complete. Since then it has its coinbase's row, which can land after the load.
	st := &indexBlockState{IndexBlock: b, hasRows: len(rows) > 0 || (b.TxCount == 1 && !b.RowsPending), rows: loaded, lanes: lanes}
	x.blocks[b.ID] = st
	x.heldHoleBytes += rowsHoleBytes(loaded)
	x.byHash[b.Hash] = b.ID

	byLane := map[uint8][]*indexRow{}
	for i, r := range loaded {
		byLane[lanes[i]] = append(byLane[lanes[i]], r)
	}

	for l, add := range byLane {
		x.replaceLane(l, add, nil)
	}

	x.spill()

	return nil
}

// spill drops the hole data of the oldest held rows, lowest height first and the larger of a height
// first, until the held rows' hole data fits the overflow's budget. Each keeps its entry. A spilled row
// replaces its row in the block and the lane, so a published snapshot never changes. The caller holds
// the mutex.
func (x *Index) spill() {
	if x.over == nil || x.heldHoleBytes <= x.over.budget {
		return
	}

	type heldRow struct {
		b     *indexBlockState
		i     int
		bytes uint64
	}

	var (
		held  []heldRow
		total uint64
	)

	for _, b := range x.blocks {
		for i, r := range b.rows {
			if n := r.holeBytes(); n > 0 {
				held = append(held, heldRow{b: b, i: i, bytes: n})
				total += n
			}
		}
	}

	x.heldHoleBytes = total

	if total <= x.over.budget {
		return
	}

	slices.SortFunc(held, func(a, b heldRow) int {
		switch {
		case a.b.Height != b.b.Height:
			return cmp.Compare(a.b.Height, b.b.Height)
		case a.bytes != b.bytes:
			return cmp.Compare(b.bytes, a.bytes)
		case a.b.ID != b.b.ID:
			return cmp.Compare(a.b.ID, b.b.ID)
		default:
			return cmp.Compare(a.i, b.i)
		}
	})

	var (
		drops  = map[uint8]map[*indexRow]bool{}
		adds   = map[uint8][]*indexRow{}
		copied = map[*indexBlockState]bool{}
	)

	for _, h := range held {
		if total <= x.over.budget {
			break
		}

		// A snapshot shares the block's slice, so the block gets its own before a row is replaced.
		if !copied[h.b] {
			h.b.rows, copied[h.b] = slices.Clone(h.b.rows), true
		}

		r, l := h.b.rows[h.i], h.b.lanes[h.i]
		sp := r.spilledCopy()
		h.b.rows[h.i] = sp

		if drops[l] == nil {
			drops[l] = map[*indexRow]bool{}
		}

		drops[l][r] = true
		adds[l] = append(adds[l], sp)
		total -= h.bytes
	}

	x.heldHoleBytes = total

	for l, d := range drops {
		x.replaceLane(l, adds[l], d)
	}
}

// rowsHoleBytes is the hole data rows hold in memory.
func rowsHoleBytes(rows []*indexRow) uint64 {
	var n uint64

	for _, r := range rows {
		n += r.holeBytes()
	}

	return n
}

// FillRows gives rows to block id, loaded with none, for rows its store inserted after the index
// loaded it. A block already folded into the floors, a settled main-chain block whose rows came
// late, has them folded straight into the floors, which take rows in any order: its positions leave
// the lists. It does nothing, and reports false, for a block not loaded or forgotten, one that has
// rows (rows are insert-only, so those held are never replaced), or no rows. It is published with
// the next SetTip or Publish.
func (x *Index) FillRows(id uint32, rows []MapRow) (bool, error) {
	if len(rows) == 0 {
		return false, nil
	}

	loaded := make([]*indexRow, len(rows))
	lanes := make([]uint8, len(rows))

	for i, r := range rows {
		ir, err := loadRow(id, r)
		if err != nil {
			return false, err
		}

		loaded[i], lanes[i] = ir, r.Lane
	}

	x.mu.Lock()
	defer x.mu.Unlock()

	b, ok := x.blocks[id]
	if !ok || b.hasRows {
		return false, nil
	}

	b.hasRows = true

	if b.folded {
		x.foldRows(loaded, lanes)

		// A late row under an era floor makes it wrong, so the floors at its height and above are
		// no longer loaded.
		for height := range x.eras {
			if height >= b.Height {
				delete(x.eras, height)
			}
		}

		return true, nil
	}

	b.rows, b.lanes = loaded, lanes
	x.heldHoleBytes += rowsHoleBytes(loaded)

	byLane := map[uint8][]*indexRow{}
	for i, r := range loaded {
		byLane[lanes[i]] = append(byLane[lanes[i]], r)
	}

	for l, add := range byLane {
		x.replaceLane(l, add, nil)
	}

	x.spill()

	return true, nil
}

// FinishRowsWithoutRows records that a block's mined step finished without adding rows. A folded
// block held past the metadata window can then leave it on the next tip update. It reports whether the
// block was still waiting for rows.
func (x *Index) FinishRowsWithoutRows(id uint32) bool {
	x.mu.Lock()
	defer x.mu.Unlock()

	b := x.blocks[id]
	if b == nil || b.hasRows || !b.RowsPending {
		return false
	}

	b.RowsPending = false

	return true
}

// loadRow parses one row. Rows come from the blockchain store, which checked them, so this parses
// without checking the encoding again.
func loadRow(blockID uint32, r MapRow) (*indexRow, error) {
	if r.First == 0 || r.First > r.Last || r.Last > MaxPosition {
		return nil, errors.NewProcessingError("lane index: block %d lane %d row %d to %d is not a range", blockID, r.Lane, r.First, r.Last)
	}

	ir := &indexRow{blockID: blockID, lane: r.Lane, first: r.First, last: r.Last, firstHole: r.FirstHole, seeded: r.Tag == RowTagSeededRange}

	if r.Tag.IsRange() {
		return ir, nil
	}

	if r.Tag != RowTagRoaring64 {
		return nil, errors.NewProcessingError("lane index: block %d lane %d row has tag %d", blockID, r.Lane, r.Tag)
	}

	bm := roaring64.New()
	if _, err := bm.ReadPortableFrom(bytes.NewReader(r.HoleData)); err != nil {
		return nil, errors.NewProcessingError("lane index: block %d lane %d row's hole data does not parse", blockID, r.Lane, err)
	}

	if bm.IsEmpty() || bm.Minimum() != r.First || bm.Maximum() != r.Last {
		return nil, errors.NewProcessingError("lane index: block %d lane %d row's hole data does not match its range", blockID, r.Lane)
	}

	if ir.bits = plainBits(bm, r.First, r.Last); ir.bits == nil {
		ir.taken = bm
	}

	return ir, nil
}

// floorToFold returns a copy of lane l's floor to fold into. A lane with no floor gets a new one: at
// position 1 once the index holds every lane from position 1 (FromGenesis), otherwise one that starts
// at the first row it folds.
func (x *Index) floorToFold(l uint8) *laneFloor {
	var old *laneFloor
	if ls := x.lanes[l]; ls != nil {
		old = ls.fl
	}

	if old == nil && x.fromGenesis {
		return &laneFloor{floor: 1, seenFrom: 1, listed: roaring64.New(), settledBelow: roaring64.New()}
	}

	return old.copyForFold()
}

// setFloor gives lane l the floor fl, keeping its rows.
func (x *Index) setFloor(l uint8, fl *laneFloor) {
	if ls := x.lanes[l]; ls != nil {
		x.lanes[l] = &laneState{rows: ls.rows, maxLast: ls.maxLast, fl: fl}

		return
	}

	x.lanes[l] = newLaneState(nil, fl)
}

// foldRows folds rows, rows[i] in lanes[i], into the floors. The caller holds the mutex.
func (x *Index) foldRows(rows []*indexRow, lanes []uint8) {
	folds := map[uint8]*laneFloor{}

	for i, r := range rows {
		fl, ok := folds[lanes[i]]
		if !ok {
			fl = x.floorToFold(lanes[i])
			folds[lanes[i]] = fl
		}

		fl.fold(r)
	}

	for l, fl := range folds {
		fl.seal()
		x.setFloor(l, fl)
	}
}

// StartFloor gives lane f.Lane the stored floor f to fold on: every position below it is settled
// unless listed, on every chain holding the floor's anchor. The caller then folds into it the rows
// of the blocks above that anchor on its chain, and the older rows of the chain that end above the
// floor, before it publishes. It is for an index that has not folded the lane yet.
func (x *Index) StartFloor(f Floor) error {
	fl, err := storedLaneFloor(f)
	if err != nil {
		return err
	}

	x.mu.Lock()
	defer x.mu.Unlock()

	if ls := x.lanes[f.Lane]; ls != nil && ls.fl != nil {
		return errors.NewProcessingError("lane index: lane %d already has a floor", f.Lane)
	}

	x.setFloor(f.Lane, fl)

	return nil
}

// eraFloors is every lane's stored floor at one era height, and the lanes whose floor there is
// missing. It is never changed.
type eraFloors struct {
	floors     [MaxLane + 1]*laneFloor
	missing    [MaxLane + 1]bool
	incomplete bool
}

// SetEraHeights gives the index its era heights (EraHeights), before it publishes.
func (x *Index) SetEraHeights(heights []uint32) {
	x.mu.Lock()
	defer x.mu.Unlock()

	x.eraHeights = heights
}

// SetEraFloors gives the index the stored floors at the era height height, at the era block on the
// chain of the index's anchor, and the lanes whose floor there is missing, for the next publish.
func (x *Index) SetEraFloors(height uint32, floors []Floor, missing []uint8) error {
	era := &eraFloors{incomplete: len(missing) > 0}

	for _, f := range floors {
		fl, err := storedLaneFloor(f)
		if err != nil {
			return err
		}

		era.floors[f.Lane] = fl
	}

	for _, l := range missing {
		era.missing[l] = true
	}

	x.mu.Lock()
	defer x.mu.Unlock()

	if x.eras == nil {
		x.eras = map[uint32]*eraFloors{}
	}

	x.eras[height] = era

	return nil
}

// EraMissing returns the lanes whose floor the loaded era at height marks missing.
func (s *IndexSnapshot) EraMissing(height uint32) []uint8 {
	var missing []uint8

	for i, h := range s.eraHeights {
		if h != height || s.eras[i] == nil {
			continue
		}

		for l, m := range s.eras[i].missing {
			if m {
				missing = append(missing, uint8(l)) //nolint:gosec // l is at most MaxLane
			}
		}
	}

	return missing
}

// ErasDue returns the era heights at or below the anchor whose floors are not all loaded.
func (s *IndexSnapshot) ErasDue() []uint32 {
	var due []uint32

	for i, height := range s.eraHeights {
		if height <= s.anchorHeight && (s.eras[i] == nil || s.eras[i].incomplete) {
			due = append(due, height)
		}
	}

	return due
}

// RulesHeight is the height that can stand, in script rules, for the block of a position a floor
// settles: the lowest era height at or below the anchor whose floor settles pos, else the anchor
// height. It reports false when an era that decides this is not loaded, or pos's lane's floor there
// is missing.
func (s *IndexSnapshot) RulesHeight(pos uint64) (uint32, bool) {
	laneNum, p := Unpack(pos)

	for i, height := range s.eraHeights {
		if height > s.anchorHeight {
			break
		}

		era := s.eras[i]
		if era == nil || era.missing[laneNum] {
			return 0, false
		}

		if era.floors[laneNum].settled(p) {
			return height, true
		}
	}

	return s.anchorHeight, true
}

// storedLaneFloor is the floor a stored floor gives: every position below it is settled unless
// listed.
func storedLaneFloor(f Floor) (*laneFloor, error) {
	listed, err := f.Check()
	if err != nil {
		return nil, err
	}

	if listed == nil {
		listed = roaring64.New()
	}

	fl := &laneFloor{floor: f.Position, seenFrom: 1, listed: listed, settledBelow: roaring64.New()}
	fl.seal()

	return fl, nil
}

// StartFrom gives the index base's floors to fold on, its era floors, and whether base holds every lane from position 1,
// for an index that loads base's chain on from base's anchor, which it returns (ok false when base
// has folded nothing). base's rows are not taken: the caller loads the blocks above the anchor
// again. base's folded blocks below the anchor are taken, so one with no rows yet still takes its
// late rows through FillRows, linked by parent to the anchor the caller loads. Floors are immutable once published, so the two indexes share them.
func (x *Index) StartFrom(base *Index) (anchorID, anchorHeight uint32, ok bool) {
	base.mu.Lock()
	floors := make(map[uint8]*laneFloor)

	for l, ls := range base.lanes {
		if ls != nil && ls.fl != nil {
			floors[uint8(l)] = ls.fl //nolint:gosec // l indexes a [MaxLane+1] array
		}
	}

	fromGenesis, anchored, id, h := base.fromGenesis, base.anchored, base.anchorID, base.anchorH
	eras := maps.Clone(base.eras)

	var folded []indexBlockState

	for _, b := range base.blocks {
		if b.folded && b.Height < h {
			folded = append(folded, indexBlockState{IndexBlock: b.IndexBlock, hasRows: b.hasRows, folded: true})
		}
	}
	base.mu.Unlock()

	x.mu.Lock()
	defer x.mu.Unlock()

	for l, fl := range floors {
		x.setFloor(l, fl)
	}

	for i := range folded {
		b := &folded[i]
		x.blocks[b.ID] = b
		x.byHash[b.Hash] = b.ID
	}

	x.fromGenesis = fromGenesis
	x.eras = eras

	return id, h, anchored
}

// Anchor is the newest folded block, ok false before any fold.
func (x *Index) Anchor() (id, height uint32, ok bool) {
	x.mu.Lock()
	defer x.mu.Unlock()

	return x.anchorID, x.anchorH, x.anchored
}

// FoldSettled folds blocks straight into the floors without holding their rows: rows[i] is every row
// of blocks[i]. Each must be a block on the chain the index's tip will be, at least the fold depth
// below it, so a start that walks the chain down from its tip holds only the blocks above the
// anchor. The newest becomes the anchor if it is above the current one. A block below keepFrom is
// folded and not remembered unless its rows are pending, so a long walk holds no metadata of
// finished blocks far below the tip. One remembered with RowsPending and no rows takes its late
// rows through FillRows. A block already loaded is skipped.
func (x *Index) FoldSettled(blocks []IndexBlock, rows [][]MapRow, keepFrom uint32) error {
	if len(rows) != len(blocks) {
		return errors.NewProcessingError("folding %d blocks with the rows of %d", len(blocks), len(rows))
	}

	loaded := make([][]*indexRow, len(blocks))
	lanes := make([][]uint8, len(blocks))

	for i, b := range blocks {
		loaded[i] = make([]*indexRow, len(rows[i]))
		lanes[i] = make([]uint8, len(rows[i]))

		for j, r := range rows[i] {
			ir, err := loadRow(b.ID, r)
			if err != nil {
				return err
			}

			loaded[i][j], lanes[i][j] = ir, r.Lane
		}
	}

	x.mu.Lock()
	defer x.mu.Unlock()

	var (
		all      []*indexRow
		allLanes []uint8
	)

	for i, b := range blocks {
		if _, ok := x.blocks[b.ID]; ok {
			continue
		}

		all, allLanes = append(all, loaded[i]...), append(allLanes, lanes[i]...)

		if b.Height >= keepFrom || (b.RowsPending && len(loaded[i]) == 0) {
			x.blocks[b.ID] = &indexBlockState{IndexBlock: b, hasRows: len(loaded[i]) > 0 || (b.TxCount == 1 && !b.RowsPending), folded: true}
			x.byHash[b.Hash] = b.ID
		}

		if !x.anchored || b.Height > x.anchorH {
			x.anchored, x.anchorID, x.anchorH = true, b.ID, b.Height
		}
	}

	x.foldRows(all, allLanes)

	return nil
}

// FromGenesis records that the index holds every lane from position 1: every row of the chain from
// genesis up to the anchor has been folded, or the caller started each lane with a stored floor from
// it (StartFloor) and proved that every other lane has no row at or below the anchor. Each floor then
// holds its lane from position 1: a floor that started at the first row it folded lists every
// position below that row no folded row took, and a lane with no floor starts at position 1 when its
// first row folds.
func (x *Index) FromGenesis() {
	x.mu.Lock()
	defer x.mu.Unlock()

	x.fromGenesis = true

	for l, ls := range x.lanes {
		if ls == nil || ls.fl == nil || ls.fl.seenFrom <= 1 {
			continue
		}

		fl := ls.fl.copyForFold()

		below := roaring64.New()
		below.AddRange(1, fl.seenFrom)
		below.AndNot(fl.settledBelow)

		fl.listed.Or(below)
		fl.seenFrom, fl.settledBelow = 1, roaring64.New()
		fl.seal()

		x.lanes[l] = &laneState{rows: ls.rows, maxLast: ls.maxLast, fl: fl}
	}
}

// replaceLane gives lane l a new state with add's rows added and drop's removed, keeping its floor.
func (x *Index) replaceLane(l uint8, add []*indexRow, drop map[*indexRow]bool) {
	old := x.lanes[l]

	var (
		rows []*indexRow
		fl   *laneFloor
	)

	if old != nil {
		rows = make([]*indexRow, 0, len(old.rows)+len(add))

		for _, r := range old.rows {
			if !drop[r] {
				rows = append(rows, r)
			}
		}

		fl = old.fl
	}

	rows = append(rows, add...)
	x.lanes[l] = newLaneState(rows, fl)
}

// SetTip makes the loaded block hash the main chain's tip, folds every main-chain block at least
// the fold depth below it into the floors, forgets the rows of fork blocks the floors pass, and
// publishes a snapshot. The tip's ancestry must be loaded back to the anchor, or to the first block
// loaded. It returns ErrDeepReorg if the new chain does not hold the anchor; the index is then
// unchanged and must be rebuilt.
func (x *Index) SetTip(hash chainhash.Hash) error {
	// A fold's rows read back different are reported once the index's lock is released.
	var mismatches []error

	defer func() {
		for _, e := range mismatches {
			x.over.reportMismatch(e)
		}
	}()

	x.mu.Lock()
	defer x.mu.Unlock()

	tipID, ok := x.byHash[hash]
	if !ok {
		return errors.NewProcessingError("lane index: tip %s is not loaded", hash.String())
	}

	main := map[uint32]uint32{}

	for id := tipID; ; {
		b, loaded := x.blocks[id]
		if !loaded {
			break
		}

		main[id] = b.Height

		parent, ok := x.byHash[b.Parent]
		if !ok || parent == id {
			// The walk leaves what the index loaded; a block naming itself as parent ends it too.
			break
		}

		id = parent
	}

	if x.anchored {
		if _, ok := main[x.anchorID]; !ok {
			return ErrDeepReorg
		}
	}
	for id, b := range x.blocks {
		if b.folded && b.Height <= x.anchorH {
			_, wasMain := x.main[id]
			if wasMain || b.RowsPending {
				main[id] = b.Height
			}
		}
	}

	due := x.due(main, x.blocks[tipID].Height)

	// The floors fold into copies before anything changes, so a spilled row that cannot be read back
	// leaves the index as it was and the caller tries again.
	folds, err := x.foldDue(due, &mismatches)
	if err != nil {
		return err
	}

	x.main, x.tipID, x.tipHeight = main, tipID, x.blocks[tipID].Height

	x.commitFold(due, folds)
	x.forget()
	x.publish()

	return nil
}

// due is every unfolded block of main at least the fold depth below tipHeight, lowest first.
func (x *Index) due(main map[uint32]uint32, tipHeight uint32) []*indexBlockState {
	if tipHeight < x.foldDepth {
		return nil
	}

	limit := tipHeight - x.foldDepth

	var due []*indexBlockState

	for id, h := range main {
		if b := x.blocks[id]; h <= limit && !b.folded {
			due = append(due, b)
		}
	}

	slices.SortFunc(due, func(a, b *indexBlockState) int { return int(a.Height) - int(b.Height) })

	return due
}

// laneFold is one lane's floor with due blocks folded in, and the rows those blocks leave the tree.
type laneFold struct {
	fl   *laneFloor
	drop map[*indexRow]bool
}

// foldDue folds the due blocks' rows into copies of their lanes' floors, lowest first. A block with
// spilled rows is read once, past the cache, and its rows let go once folded, so one block's read
// rows are held at a time. It changes nothing in x.
func (x *Index) foldDue(due []*indexBlockState, mismatches *[]error) (map[uint8]*laneFold, error) {
	folds := map[uint8]*laneFold{}

	for _, b := range due {
		if err := x.foldBlock(b, folds, mismatches); err != nil {
			return nil, errors.NewProcessingError("lane index: folding block %d", b.ID, err)
		}
	}

	return folds, nil
}

// foldBlock folds block b's rows into folds, reading the block's rows once if any of b's are spilled.
func (x *Index) foldBlock(b *indexBlockState, folds map[uint8]*laneFold, mismatches *[]error) error {
	var read []MapRow

	if slices.ContainsFunc(b.rows, func(r *indexRow) bool { return r.spilled }) {
		rows, release, err := x.over.foldRows(b.ID)
		if err != nil {
			return err
		}

		defer release()

		read = rows
	}

	for i, r := range b.rows {
		l := b.lanes[i]

		f, ok := folds[l]
		if !ok {
			f = &laneFold{fl: x.floorToFold(l), drop: map[*indexRow]bool{}}
			folds[l] = f
		}

		full := r

		if r.spilled {
			var err error
			if full, err = pick(r, read); err != nil {
				// Every spilled row of the read is checked, so each mismatch is reported.
				*mismatches = append(*mismatches, err)

				continue
			}
		}

		f.fl.fold(full)
		f.drop[r] = true
	}

	if len(*mismatches) > 0 {
		return (*mismatches)[0]
	}

	return nil
}

// commitFold marks the due blocks folded and gives each lane its folded floor and the rows left.
func (x *Index) commitFold(due []*indexBlockState, folds map[uint8]*laneFold) {
	for _, b := range due {
		x.heldHoleBytes -= rowsHoleBytes(b.rows)
		b.folded = true
		b.rows, b.lanes = nil, nil

		if !x.anchored || b.Height >= x.anchorH {
			x.anchored, x.anchorID, x.anchorH = true, b.ID, b.Height
		}
	}

	for l, f := range folds {
		f.fl.seal()

		old := x.lanes[l]
		rows := make([]*indexRow, 0, len(old.rows))

		for _, r := range old.rows {
			if !f.drop[r] {
				rows = append(rows, r)
			}
		}

		x.lanes[l] = newLaneState(rows, f.fl)
	}
}

// keepFolded is how far below the tip the index keeps folded blocks' metadata: KeepFoldedBlocks,
// or the fold depth where that is deeper, so the anchor block is always kept.
func (x *Index) keepFolded() uint32 { return max(KeepFoldedBlocks, x.foldDepth) }

// forget drops the rows of fork blocks at or below the anchor, which no chain holding the anchor
// reaches, and the metadata of blocks far below the tip.
func (x *Index) forget() {
	keep := x.keepFolded()

	drops := map[uint8]map[*indexRow]bool{}

	for id, b := range x.blocks {
		_, onMain := x.main[id]

		if !onMain && x.anchored && b.Height <= x.anchorH {
			x.forkHeights[b.Height] = struct{}{}

			for i, r := range b.rows {
				if drops[b.lanes[i]] == nil {
					drops[b.lanes[i]] = map[*indexRow]bool{}
				}

				drops[b.lanes[i]][r] = true
			}

			x.heldHoleBytes -= rowsHoleBytes(b.rows)
			delete(x.blocks, id)
			delete(x.byHash, b.Hash)

			continue
		}

		if b.folded && (b.hasRows || !b.RowsPending) && x.tipHeight > keep && b.Height < x.tipHeight-keep {
			delete(x.blocks, id)
			delete(x.byHash, b.Hash)
			delete(x.main, id)
		}
	}

	for l, d := range drops {
		x.replaceLane(l, nil, d)
	}

	for h := range x.forkHeights {
		if x.tipHeight > keep && h < x.tipHeight-keep {
			delete(x.forkHeights, h)
		}
	}
}

// Publish publishes a snapshot of what the index holds now, for blocks added since the last
// SetTip, such as a fork block's ancestry loaded for its validation.
func (x *Index) Publish() {
	x.mu.Lock()
	defer x.mu.Unlock()

	// Genesis has block ID 0, so a published snapshot, not the tip's ID, says the index has a tip.
	if x.cur.Load() != nil {
		x.publish()
	}
}

func (x *Index) publish() {
	s := &IndexSnapshot{
		lanes:        x.lanes,
		blocks:       make(map[uint32]*snapshotBlock, len(x.blocks)),
		byHash:       make(map[chainhash.Hash]uint32, len(x.byHash)),
		main:         make(map[uint32]uint32, len(x.main)),
		mainByHeight: make(map[uint32]uint32, len(x.main)),
		tipID:        x.tipID,
		tipHeight:    x.tipHeight,
		anchorHeight: x.anchorH,
		anchored:     x.anchored,
		anchorID:     x.anchorID,
		startHeight:  x.tipHeight,
		fromGenesis:  x.fromGenesis,
		over:         x.over,
		eraHeights:   x.eraHeights,
		eras:         make([]*eraFloors, len(x.eraHeights)),
	}

	for i, height := range x.eraHeights {
		s.eras[i] = x.eras[height]
	}

	for h, id := range x.byHash {
		s.byHash[h] = id
	}

	for id, h := range x.main {
		s.main[id] = h
		s.mainByHeight[h] = id
		s.startHeight = min(s.startHeight, h)
	}

	for id, b := range x.blocks {
		sb := &snapshotBlock{id: id, height: b.Height, hasRows: b.hasRows, rowsPending: b.RowsPending, folded: b.folded, rows: b.rows, lanes: b.lanes}

		if p, ok := x.byHash[b.Parent]; ok && p != id {
			sb.parent, sb.parentLoaded = p, true
		}

		s.blocks[id] = sb
	}

	s.stats.Blocks = len(x.blocks)

	s.forkHeights = make(map[uint32]struct{}, len(x.forkHeights))
	for h := range x.forkHeights {
		s.forkHeights[h] = struct{}{}
	}

	// A loaded fork block with no rows cannot be judged either.
	for id, b := range x.blocks {
		_, onMain := x.main[id]

		switch {
		case !onMain && !b.hasRows:
			s.forkHeights[b.Height] = struct{}{}
		case onMain && !b.hasRows:
			if s.mainNoRows == 0 || b.Height < s.mainNoRowsLow {
				s.mainNoRowsLow = b.Height
			}

			s.mainNoRows++
		}
	}

	for _, ls := range x.lanes {
		if ls == nil {
			continue
		}

		s.stats.Rows += len(ls.rows)
		s.stats.Bytes += uint64(len(ls.rows)) * 8 // maxLast

		for _, r := range ls.rows {
			s.stats.Bytes += r.bytes()
			s.stats.HoleBytes += r.holeBytes()

			if r.spilled {
				s.stats.Spilled++
			}
		}

		if ls.fl != nil {
			s.stats.Bytes += ls.fl.bytes
			s.stats.Listed += ls.fl.listedCount
		}
	}

	s.stats.Bytes += uint64(len(x.blocks)) * 128 // block metadata and the snapshot's maps

	s.mainView = &ChainView{snap: s, joinHeight: s.tipHeight, floorValid: true}
	x.cur.Store(s)
}
