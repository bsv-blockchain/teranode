// Package audit counts how far a UTXO store's records carry lane positions, and whether the lane
// map rows of the main chain cover the positions the records hold. The stores hand it what they
// read; it writes nothing. teranode-cli audit-lane-coverage runs it over a stopped node.
package audit

import (
	"cmp"
	"fmt"
	"io"
	"math"
	"slices"
	"sort"
	"strings"
	"sync/atomic"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// Count names one thing the audit counts. Its text is the report line.
type Count string

// What a record's own position is.
const (
	OwnNone              Count = "own position: none"
	OwnInvalid           Count = "own position: not a valid position (FAULT)"
	OwnLane              Count = "own position: lanes 0 to 253"
	OwnCoinbaseLane      Count = "own position: coinbase lane 254 at one of its blocks"
	OwnCoinbaseLaneWrong Count = "own position: coinbase lane 254 naming none of its blocks (FAULT)"
	OwnCoinbaseLaneNotCB Count = "own position: coinbase lane 254 on a record that is not a coinbase (FAULT)"
	OwnCoinbaseElsewhere Count = "own position: a coinbase outside lane 254 (stored before coinbases took that lane, or seeded)"
	OwnConversionLane    Count = "own position: conversion lane 255"
)

// What a record's copy of its parents' positions is.
const (
	ParentsNotApplicable Count = "parent copy: none needed (coinbase)"
	ParentsMissing       Count = "parent copy: missing"
	ParentsMalformed     Count = "parent copy: unreadable, holds an invalid position, holds more or fewer entries than the record has distinct parents, or sits beside inputs that cannot be read (FAULT)"
	ParentsPresent       Count = "parent copy: present, one entry per distinct parent"
	ParentsUncounted     Count = "parent copy: present, but the store keeps no inputs to count its parents by (body not stored, inpoints not stored, or no stored transaction)"
)

// What a sampled parent copy holds against each parent's own position, read from the parent's
// records. Only the first records with a counted copy are sampled.
const (
	ParentsSampleMatch     Count = "parent copy, sampled: every entry is its parent's own position"
	ParentsSampleWrong     Count = "parent copy, sampled: an entry is not its parent's own position (FAULT)"
	ParentsSampleUnchecked Count = "parent copy, sampled: a parent has no record holding a position, so it is not checked"
	ParentsSampleUnread    Count = "parent copy, sampled: a parent's record could not be read, so it is not checked (INCOMPLETE)"
)

// What the slot of a spent output holds: the spender's position.
const (
	SlotPosition         Count = "spent slot: spender position"
	SlotCheckpoint       Count = "spent slot: checkpoint marker (spender stored no record)"
	SlotConversionMarker Count = "spent slot: conversion marker (spender pruned before the conversion)"
	SlotEmpty            Count = "spent slot: empty"
	SlotFrozen           Count = "spent slot: frozen output, not a spend"
	SlotInvalid          Count = "spent slot: not a position or the marker (FAULT)"
	SlotUnreadable       Count = "spent slot: record whose slot bin is unreadable (FAULT)"
)

// Aerospike page records and moves still owed.
const (
	PageWithOwn      Count = "page record: holds a position"
	PageOwnWrong     Count = "page record: holds a position its master record does not hold (FAULT)"
	PageNoMaster     Count = "page record: holds a position, but its master record is gone"
	PageMasterUnread Count = "page record: its master could not be read, so it is not compared (INCOMPLETE)"
	PageWithoutOwn   Count = "page record: holds no position"
	PageInvalidOwn   Count = "page record: holds a value that is not a valid position (FAULT)"
	OwedMoves        Count = "master record: slot moves still owed"
	Unrecognised     Count = "record that is not a transaction record"

	// BlockIDsUnreadable counts records whose block IDs hold a value that is not a block ID; the
	// record is judged by the IDs that are.
	BlockIDsUnreadable Count = "block IDs: record holding a value that is not a block ID (FAULT)"
)

// Whether the audit can check a record's own position against the map rows.
const (
	CoverUnmined           Count = "rows check: not mined, so no row lists it"
	CoverOffMain           Count = "rows check: mined only off the main chain"
	CoverBlockZero         Count = "rows check: names block ID 0 (seeded), so no row lists it"
	CoverCoinbase          Count = "rows check: coinbase outside lane 254, which no row lists"
	CoverBelowWalk         Count = "rows check: mined only in blocks the walk did not reach (below --from-height, or off the main chain)"
	CoverQueued            Count = "rows check: queued against its main-chain block (rows sharing a block and position are checked once)"
	CoverNoOwn             Count = "rows check: no own position, or a faulty one, to check"
	CoverCoinQueued        Count = "rows check: utxoset coin (unspent output or journal row) queued against its creator's main-chain block"
	CoverCoinNotCB         Count = "rows check: utxoset coin in coinbase lane 254 whose creator is not a coinbase (FAULT)"
	CoverCoinCoinbaseWrong Count = "rows check: utxoset coinbase coin whose lane 254 position names no block ID, a block off the main chain, or a block above its own (FAULT)"
	CoverCoinSkipped       Count = "rows check: utxoset coin not checked: names no block yet (its creator is unmined or not stamped), block ID 0, a coinbase outside lane 254, or not a walked main-chain block"
	CoverCovered           Count = "rows check: a queued block and position its block's rows list"
	CoverNoRows            Count = "rows check: a queued block and position whose block has no rows"
	CoverMissed            Count = "rows check: a queued block and position its block's rows do not list (FAULT)"
	CoverBadRow            Count = "rows check: a queued block and position whose map rows fail their check (FAULT)"
	BlocksWithRows         Count = "blocks: on the main chain with rows"
	BlocksBefore           Count = "blocks: on the main chain without rows, below the first with rows"
	BlocksBeforeWalk       Count = "blocks: on the main chain without rows, below the first walked block with rows (--from-height hides any lower block with rows)"
	BlocksGap              Count = "blocks: on the main chain without rows, above the first with rows"
	BlocksGapMined         Count = "blocks: of those above, mined_set (FAULT)"
	BlocksBadRows          Count = "blocks: on the main chain whose stored rows fail their check (FAULT)"
)

// faults are the counts that mean a store or the rows are wrong, not merely not yet filled.
var faults = map[Count]bool{
	OwnInvalid: true, OwnCoinbaseLaneWrong: true, OwnCoinbaseLaneNotCB: true, ParentsMalformed: true, ParentsSampleWrong: true,
	SlotInvalid: true, SlotUnreadable: true, PageInvalidOwn: true, PageOwnWrong: true, CoverMissed: true, CoverBadRow: true, CoverCoinNotCB: true, CoverCoinCoinbaseWrong: true, BlocksBadRows: true, BlocksGapMined: true, CoinInvalid: true, JournalInvalid: true,
	BlockIDsUnreadable: true,
}

// IsFault reports whether c counts something wrong rather than something not yet filled.
func IsFault(c Count) bool { return faults[c] }

// Block is one main-chain block.
type Block struct {
	ID       uint32
	Height   uint32
	MinedSet bool
}

// Chain is the main chain the audit checks against: its blocks from FromHeight to the tip, in
// rising height.
type Chain struct {
	Blocks     []Block
	FromHeight uint32
	main       *roaring.Bitmap
	heights    map[uint32]uint32 // block ID to height
}

// NewChain builds a Chain from its blocks, which it orders by rising height.
func NewChain(blocks []Block, fromHeight uint32) *Chain {
	blocks = slices.Clone(blocks)
	slices.SortStableFunc(blocks, func(a, b Block) int { return cmp.Compare(a.Height, b.Height) })

	c := &Chain{Blocks: blocks, FromHeight: fromHeight, main: roaring.New(), heights: make(map[uint32]uint32, len(blocks))}

	for _, b := range blocks {
		c.main.Add(b.ID)
		c.heights[b.ID] = b.Height
	}

	return c
}

// OnMain reports whether the block with this ID is on the walked main chain.
func (c *Chain) OnMain(id uint32) bool { return c.main.Contains(id) }

// height is the height of a walked main-chain block, and whether the walk holds it.
func (c *Chain) height(id uint32) (uint32, bool) {
	h, ok := c.heights[id]
	return h, ok
}

// UnreadablePosition is what a store hands Add for a stored own position that is not an integer:
// it is not None and not a valid position, so it counts as OwnInvalid.
const UnreadablePosition = uint64(1) << 56

// Record is what a store read about one transaction record.
type Record struct {
	Kind     string // the store's name for where it came from, for the report
	Coinbase bool
	Own      uint64   // lane.None when the record holds no own position
	BlockIDs []uint32 // the blocks it is mined in; none for an unmined record
	Parents  Count    // one of the parent copy counts
}

// Tally adds up what an audit read. A Tally is not safe for concurrent use: give each worker its
// own and Merge them.
type Tally struct {
	ReadFailure string // the error of one read counted as INCOMPLETE, for the report
	Counts      map[Count]int64
	Kinds       map[string]int64
	Lanes       map[uint8]int64 // valid own positions by lane
	chain       *Chain
	want        map[uint32]lane.LaneBitmaps // main-chain block ID to the positions its records hold
	Scope       []string                    // what the run read, for the report
}

// NewTally starts a Tally that checks records against chain.
func NewTally(chain *Chain) *Tally {
	return &Tally{Counts: map[Count]int64{}, Kinds: map[string]int64{}, Lanes: map[uint8]int64{}, chain: chain, want: map[uint32]lane.LaneBitmaps{}}
}

// Add counts one transaction record.
func (t *Tally) Add(r Record) {
	t.Kinds[r.Kind]++
	t.Counts[r.Parents]++

	own := t.own(r)
	t.Counts[own]++

	switch {
	case !lane.Valid(r.Own) || IsFault(own):
		t.Counts[CoverNoOwn]++
	case len(r.BlockIDs) == 0:
		t.Counts[CoverUnmined]++
	case own == OwnCoinbaseElsewhere:
		t.Counts[CoverCoinbase]++
	default:
		t.queue(r, own)
	}
}

func (t *Tally) own(r Record) Count {
	if r.Own == lane.None {
		return OwnNone
	}

	if !lane.Valid(r.Own) {
		return OwnInvalid
	}

	l := lane.Lane(r.Own)
	t.Lanes[l]++

	switch {
	case l == lane.CoinbaseLane && !r.Coinbase:
		return OwnCoinbaseLaneNotCB
	case l == lane.CoinbaseLane:
		for _, id := range r.BlockIDs {
			if lane.CoinbasePosition(id) == r.Own {
				return OwnCoinbaseLane
			}
		}

		return OwnCoinbaseLaneWrong
	case r.Coinbase:
		return OwnCoinbaseElsewhere
	case l == lane.BackfillLane:
		return OwnConversionLane
	default:
		return OwnLane
	}
}

// queue adds the record's position to the block whose row must list it: for a coinbase in its lane
// the block it names (a duplicate coinbase, BIP30, sits in two blocks and only one row lists it),
// otherwise each main-chain block it is mined in.
func (t *Tally) queue(r Record, own Count) {
	var blocks []uint32

	seenZero, seenBelow := false, false

	for _, id := range r.BlockIDs {
		switch {
		case id == 0:
			// Seeded. Genesis also has ID 0, and its coinbase cannot be spent, so 0 is never checked.
			seenZero = true
		case t.chain.OnMain(id):
			if own == OwnCoinbaseLane && lane.CoinbasePosition(id) != r.Own {
				continue
			}

			blocks = append(blocks, id)
		case t.chain.FromHeight > 0:
			// Not walked: a main-chain block below --from-height and an off-chain block look the
			// same here, since the walk read no height for either.
			seenBelow = true
		}
	}

	switch {
	case len(blocks) > 0:
	case seenZero:
		t.Counts[CoverBlockZero]++
		return
	case seenBelow:
		t.Counts[CoverBelowWalk]++
		return
	default:
		t.Counts[CoverOffMain]++
		return
	}

	t.Counts[CoverQueued]++

	l, position := lane.Unpack(r.Own)

	for _, id := range blocks {
		t.wantPosition(id, l, position)
	}
}

// AddCoin queues the position a coin holds of the transaction that created it against the block
// whose rows must list it: for a coinbase in lane 254 the block its position names, otherwise
// blockID, the block the coin names as its creator's. A coin in lane 254 whose creator is not a
// coinbase is a fault and is not queued. So is a coinbase coin whose position names no block ID
// at all, or, for one mined in a walked main-chain block, a block above that one or a block off
// the main chain on a walk from height 0. A duplicate coinbase (BIP30) names the earlier of its
// two blocks, so a named block below the coin's own is not a fault. AddCoin has no txid, so this
// holds for every coinbase coin, not only mainnet's two duplicates (heights 91,842 and 91,880): a
// wrong position that names an earlier main-chain block is not caught. A value that is not a valid position is neither counted nor queued: the caller counts the
// value itself. mined is false for a coin that names no block yet.
func (t *Tally) AddCoin(blockID uint32, mined, coinbase bool, own uint64) {
	if !lane.Valid(own) {
		return
	}

	l, position := lane.Unpack(own)
	target := blockID

	switch {
	case !coinbase && l == lane.CoinbaseLane:
		t.Counts[CoverCoinNotCB]++
		return
	case coinbase && l == lane.CoinbaseLane:
		named, ok := t.coinbaseBlock(blockID, mined, position)
		if !ok {
			t.Counts[CoverCoinCoinbaseWrong]++
			return
		}

		target = named
	case coinbase:
		target = 0 // no row lists a coinbase outside lane 254
	}

	if !mined || target == 0 || !t.chain.OnMain(target) {
		t.Counts[CoverCoinSkipped]++
		return
	}

	t.Counts[CoverCoinQueued]++
	t.wantPosition(target, l, position)
}

// coinbaseBlock is the block a coinbase coin's lane 254 position names, and false when that
// cannot be its block: a position past any block ID, or, for a coin mined in a walked main-chain
// block, a named block off the main chain or above the coin's own. A named block the walk did not
// reach may lie below --from-height, so it is judged off the main chain only on a walk from 0.
func (t *Tally) coinbaseBlock(blockID uint32, mined bool, position uint64) (uint32, bool) {
	if position > math.MaxUint32 {
		return 0, false
	}

	named := uint32(position)

	ownHeight, ownWalked := t.chain.height(blockID)
	if !mined || !ownWalked {
		return named, true
	}

	namedHeight, namedWalked := t.chain.height(named)

	switch {
	case namedWalked:
		return named, namedHeight <= ownHeight
	default:
		return named, t.chain.FromHeight > 0
	}
}

// wantPosition adds a position to those the rows of block id must list.
func (t *Tally) wantPosition(id uint32, l uint8, position uint64) {
	lanes := t.want[id]
	if lanes == nil {
		lanes = lane.LaneBitmaps{}
		t.want[id] = lanes
	}

	bm := lanes[l]
	if bm == nil {
		bm = roaring64.New()
		lanes[l] = bm
	}

	bm.Add(position)
}

// Inc adds n to a count that is not about a whole record: a slot, a page, an owed move.
func (t *Tally) Inc(c Count, n int64) {
	if n != 0 {
		t.Counts[c] += n
	}
}

// Merge adds other's counts and queued positions into t. Both must check against the same chain.
func (t *Tally) Merge(other *Tally) {
	for c, n := range other.Counts {
		t.Counts[c] += n
	}

	for k, n := range other.Kinds {
		t.Kinds[k] += n
	}

	for l, n := range other.Lanes {
		t.Lanes[l] += n
	}

	for id, lanes := range other.want {
		mine := t.want[id]
		if mine == nil {
			t.want[id] = lanes
			continue
		}

		for l, bm := range lanes {
			if mine[l] == nil {
				mine[l] = bm
			} else {
				mine[l].Or(bm)
			}
		}
	}

	t.Scope = append(t.Scope, other.Scope...)
	t.ReadFailure = cmp.Or(t.ReadFailure, other.ReadFailure) // workers merge as they finish, so not the earliest
}

// ReadError is a read of the store that failed. A store returns it for a read the audit counts as
// INCOMPLETE, and goes on, rather than stopping the run.
type ReadError struct{ Err error }

// Error is the failed read's error. ReadError has no Unwrap: teranode's errors.As stops at the
// first wrapped teranode error it finds, so a ReadError that unwrapped to one would not match.
func (e *ReadError) Error() string { return e.Err.Error() }

// ReadFailed counts a failed read as c and keeps its error when the tally holds none yet.
func (t *Tally) ReadFailed(c Count, err error) {
	t.Counts[c]++
	t.noteReadFailure(err)
}

func (t *Tally) noteReadFailure(err error) {
	if t.ReadFailure == "" {
		t.ReadFailure = strings.ReplaceAll(err.Error(), "\n", " ")
	}
}

// readFailureCounts are the counts of reads that failed, so of pages and parent copies unchecked.
var readFailureCounts = []Count{PageMasterUnread, ParentsSampleUnread}

// IsReadFailure reports whether c counts reads that failed (Incomplete), not records.
func IsReadFailure(c Count) bool {
	return slices.Contains(readFailureCounts, c)
}

// Incomplete is how many reads failed, so how many pages and parent copies went unchecked.
func (t *Tally) Incomplete() int64 {
	var n int64

	for _, c := range readFailureCounts {
		n += t.Counts[c]
	}

	return n
}

// Faults is the total of the fault counts.
func (t *Tally) Faults() int64 {
	var n int64

	for c, v := range t.Counts {
		if IsFault(c) {
			n += v
		}
	}

	return n
}

// Sample is one finding the report names by place.
type Sample struct {
	Height   uint32
	BlockID  uint32
	Lane     uint8
	Position uint64 // 0 for a block finding
	What     Count
	Detail   string // the store's reason, when it gave one
}

// Report writes the counts, one per line, in a fixed order, then the samples.
func (t *Tally) Report(w io.Writer, samples []Sample) error {
	var lines []string

	for _, s := range t.Scope {
		lines = append(lines, "scope: "+s)
	}

	kinds := make([]string, 0, len(t.Kinds))
	for k := range t.Kinds {
		kinds = append(kinds, k)
	}

	sort.Strings(kinds)

	for _, k := range kinds {
		lines = append(lines, fmt.Sprintf("records: %-40s %d", k, t.Kinds[k]))
	}

	for _, c := range reportOrder {
		if n, ok := t.Counts[c]; ok {
			lines = append(lines, fmt.Sprintf("%-100s %d", string(c), n))
		}
	}

	lanes := make([]int, 0, len(t.Lanes))
	for l := range t.Lanes {
		lanes = append(lanes, int(l))
	}

	sort.Ints(lanes)

	for _, l := range lanes {
		lines = append(lines, fmt.Sprintf("own positions in lane %d: %d", l, t.Lanes[uint8(l)])) //nolint:gosec // from a uint8
	}

	for _, s := range samples {
		switch {
		case s.What == CoverBadRow:
			lines = append(lines, fmt.Sprintf("sample: height %d (block ID %d) lane %d: %s", s.Height, s.BlockID, s.Lane, s.What))
		case s.Position == 0 && s.Detail != "":
			lines = append(lines, fmt.Sprintf("sample: height %d (block ID %d): %s: %s", s.Height, s.BlockID, s.What, strings.ReplaceAll(s.Detail, "\n", " ")))
		case s.Position == 0:
			lines = append(lines, fmt.Sprintf("sample: height %d (block ID %d): %s", s.Height, s.BlockID, s.What))
		default:
			lines = append(lines, fmt.Sprintf("sample: height %d (block ID %d) lane %d position %d: %s", s.Height, s.BlockID, s.Lane, s.Position, s.What))
		}
	}

	lines = append(lines, fmt.Sprintf("faults: %d", t.Faults()))

	if n := t.Incomplete(); n > 0 {
		lines = append(lines, fmt.Sprintf("incomplete: %d reads failed, one of them: %s", n, t.ReadFailure))
	}

	for _, l := range lines {
		if _, err := fmt.Fprintln(w, l); err != nil {
			return err
		}
	}

	return nil
}

var reportOrder = []Count{
	OwnNone, OwnInvalid, OwnLane, OwnCoinbaseLane, OwnCoinbaseLaneWrong, OwnCoinbaseLaneNotCB, OwnCoinbaseElsewhere, OwnConversionLane,
	ParentsNotApplicable, ParentsMissing, ParentsMalformed, ParentsPresent, ParentsUncounted,
	ParentsSampleMatch, ParentsSampleWrong, ParentsSampleUnchecked, ParentsSampleUnread,
	SlotPosition, SlotCheckpoint, SlotConversionMarker, SlotEmpty, SlotFrozen, SlotInvalid, SlotUnreadable,
	PageWithOwn, PageOwnWrong, PageNoMaster, PageMasterUnread, PageWithoutOwn, PageInvalidOwn, OwedMoves, Unrecognised, BlockIDsUnreadable,
	CoinWithPosition, CoinWithoutPosition, CoinInvalid, JournalWithPosition, JournalWithoutPosition, JournalInvalid,
	CoverNoOwn, CoverUnmined, CoverOffMain, CoverBlockZero, CoverCoinbase, CoverBelowWalk, CoverQueued, CoverCoinSkipped, CoverCoinQueued, CoverCoinNotCB, CoverCoinCoinbaseWrong, CoverCovered, CoverNoRows, CoverMissed, CoverBadRow,
	BlocksWithRows, BlocksBefore, BlocksBeforeWalk, BlocksGap, BlocksGapMined, BlocksBadRows,
}

// The utxoset copies of a coin's creating position: on the unspent output, and on the journal row
// a spend keeps of it.
const (
	CoinWithPosition       Count = "unspent output: holds its creator's position"
	CoinWithoutPosition    Count = "unspent output: holds no position"
	CoinInvalid            Count = "unspent output: not a valid position (FAULT)"
	JournalWithPosition    Count = "spend journal row: holds its coin's position"
	JournalWithoutPosition Count = "spend journal row: holds no position"
	JournalInvalid         Count = "spend journal row: not a valid position (FAULT)"
)

// ParentCopy judges a parent copy that holds only valid positions against the record's distinct
// parents. counted is false when the store keeps nothing to count them by.
func ParentCopy(entries, parents int, counted bool) Count {
	switch {
	case !counted:
		return ParentsUncounted
	case entries != parents:
		return ParentsMalformed
	default:
		return ParentsPresent
	}
}

// Sampler hands out at most a fixed number of turns, to any number of goroutines.
type Sampler struct {
	left atomic.Int64
}

// NewSampler returns a Sampler with n turns; n of 0 or less gives none.
func NewSampler(n int) *Sampler {
	s := &Sampler{}
	s.left.Store(int64(max(n, 0)))

	return s
}

// Stop ends the turns.
func (s *Sampler) Stop() {
	if s != nil {
		s.left.Store(0)
	}
}

// Take reports whether the caller has a turn.
func (s *Sampler) Take() bool {
	return s != nil && s.left.Add(-1) >= 0
}

// JudgeParentSample checks each entry of a parent copy against the own positions that parent's
// records hold. positions reads them for parent i, with none when the parent has no record left.
// One entry that is not among its parent's positions makes the copy wrong. A read that fails with a
// ReadError ends the sample unread, its error kept in tally, unless an entry before it was already
// wrong.
func JudgeParentSample(tally *Tally, entries []uint64, positions func(i int) ([]uint64, error)) (Count, error) {
	result := ParentsSampleMatch

	for i, entry := range entries {
		held, err := positions(i)

		var failed *ReadError
		if errors.As(err, &failed) {
			tally.noteReadFailure(failed)
			return ParentsSampleUnread, nil
		}

		if err != nil {
			return "", err
		}

		switch {
		case len(held) == 0:
			result = ParentsSampleUnchecked
		case !slices.Contains(held, entry):
			return ParentsSampleWrong, nil
		}
	}

	return result, nil
}
