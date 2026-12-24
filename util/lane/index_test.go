package lane

import (
	"context"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/stretchr/testify/require"
)

// testFoldDepth is the fold depth most index tests run at: the lane depth at mainnet's coinbase
// maturity with a retention at or below it.
const testFoldDepth uint32 = 100

// testChain builds blocks for index tests: block hashes are derived from IDs, so a test names
// blocks by ID alone.
type testChain struct {
	t   *testing.T
	idx *Index
}

func blockHash(id uint32) chainhash.Hash {
	var h chainhash.Hash
	h[0], h[1], h[2], h[3] = byte(id), byte(id>>8), byte(id>>16), byte(id>>24)
	h[31] = 1

	return h
}

func newTestChain(t *testing.T, settleDepth uint32) *testChain {
	return &testChain{t: t, idx: NewIndex(settleDepth)}
}

// rowsOf builds the rows of one lane taking positions.
func rowsOf(t *testing.T, laneNum uint8, positions ...uint64) []MapRow {
	bm := roaring64.New()
	bm.AddMany(positions)

	rows, err := BuildMapRows(laneNum, bm)
	require.NoError(t, err)

	return rows
}

func rangeRows(t *testing.T, laneNum uint8, first, last uint64) []MapRow {
	bm := roaring64.New()
	bm.AddRange(first, last+1)

	rows, err := BuildMapRows(laneNum, bm)
	require.NoError(t, err)

	return rows
}

// add loads block id at height on parent with rows.
func (c *testChain) add(id, parent, height uint32, rows ...[]MapRow) {
	var all []MapRow
	for _, r := range rows {
		all = append(all, r...)
	}

	require.NoError(c.t, c.idx.AddBlock(IndexBlock{ID: id, Height: height, Hash: blockHash(id), Parent: blockHash(parent)}, all))
}

// line loads blocks from..to as a line, each block's ID its height, with no rows unless given.
func (c *testChain) line(from, to uint32) {
	for h := from; h <= to; h++ {
		c.add(h, h-1, h)
	}
}

func (c *testChain) tip(id uint32) {
	require.NoError(c.t, c.idx.SetTip(blockHash(id)))
}

func (c *testChain) main() *ChainView { return c.idx.Snapshot().Main() }

func TestIndexLookupOverlappingRows(t *testing.T) {
	c := newTestChain(t, 100)

	// Block 10 took 1 to 1,000 except 977; block 11 took 977 and 1,001 to 1,400.
	took10 := roaring64.New()
	took10.AddRange(1, 1001)
	took10.Remove(977)
	rows10, err := BuildMapRows(7, took10)
	require.NoError(t, err)

	took11 := roaring64.New()
	took11.Add(977)
	took11.AddRange(1001, 1401)
	rows11, err := BuildMapRows(7, took11)
	require.NoError(t, err)

	c.add(10, 9, 10, rows10)
	c.add(11, 10, 11, rows11)
	c.add(12, 11, 12, []MapRow{{Lane: 9, First: 1, Last: 10, Tag: RowTagSeededRange}})
	c.tip(12)

	v := c.main()

	// A seeded row answers like a range row and says it is the seeder's.
	require.Equal(t, Answer{Mined: true, Via: ViaRow, BlockID: 12, Height: 12, Seeded: true}, v.Lookup(Pack(9, 4)))
	require.Equal(t, Answer{}, v.Lookup(Pack(9, 11)))

	require.Equal(t, Answer{Mined: true, Via: ViaRow, BlockID: 10, Height: 10}, v.Lookup(Pack(7, 150)))
	require.Equal(t, Answer{Mined: true, Via: ViaRow, BlockID: 11, Height: 11}, v.Lookup(Pack(7, 977)))
	require.Equal(t, Answer{Mined: true, Via: ViaRow, BlockID: 11, Height: 11}, v.Lookup(Pack(7, 1400)))
	require.Equal(t, Answer{}, v.Lookup(Pack(7, 1401)))
	require.Equal(t, Answer{}, v.Lookup(Pack(8, 150)), "another lane")
}

func TestIndexFoldsSettledBlocksIntoTheFloor(t *testing.T) {
	c := newTestChain(t, 3)

	// Block 1 takes 10 to 20 but not 15; positions 1 to 9 were never seen.
	c.add(1, 0, 1, rowsOf(t, 2, 10, 11, 12, 13, 14, 16, 17, 18, 19, 20))
	c.line(2, 3)
	c.tip(3)

	require.Equal(t, ViaRow, c.main().Lookup(Pack(2, 12)).Via)
	require.Equal(t, uint32(0), c.idx.Snapshot().AnchorHeight())

	c.line(4, 4)
	c.tip(4) // block 1 is now 3 deep: folded

	snap := c.idx.Snapshot()
	require.Equal(t, uint32(1), snap.AnchorHeight())
	require.Equal(t, 0, snap.Stats().Rows, "the folded row left the tree")

	v := c.main()
	require.Equal(t, Answer{Mined: true, Via: ViaFloor}, v.Lookup(Pack(2, 12)))
	require.Equal(t, Answer{Mined: true, Via: ViaFloor}, v.Lookup(Pack(2, 20)))
	require.Equal(t, Answer{}, v.Lookup(Pack(2, 15)), "a hole stays listed")
	require.Equal(t, Answer{}, v.Lookup(Pack(2, 5)), "below the first row seen is not settled")
	require.Equal(t, Answer{}, v.Lookup(Pack(2, 21)), "above the floor")
	require.Equal(t, uint64(1), snap.Stats().Listed, "only the hole is listed, not the history before the first row")
	require.Greater(t, snap.Stats().Bytes, uint64(snap.Stats().Blocks)*128, "the floor's bitmaps are counted")

	state, height := snap.Block(1)
	require.Equal(t, BlockHasRows, state)
	require.Equal(t, uint32(1), height)
}

// TestIndexLateMinedPositionKeepsItsRow is the design's day-5 example: a position listed below the
// floor is taken by a late block, whose row answers until that block settles.
func TestIndexLateMinedPositionKeepsItsRow(t *testing.T) {
	c := newTestChain(t, 2)

	// Block 1 takes 1 to 1,000 except 600 (stuck transaction T).
	took := roaring64.New()
	took.AddRange(1, 1001)
	took.Remove(600)
	rows1, err := BuildMapRows(7, took)
	require.NoError(t, err)

	c.add(1, 0, 1, rows1)
	c.line(2, 3)
	c.tip(3)

	require.Equal(t, Answer{}, c.main().Lookup(Pack(7, 600)))
	require.Equal(t, ViaFloor, c.main().Lookup(Pack(7, 599)).Via)

	// Block 4 takes T: a row entirely below the floor.
	c.add(4, 3, 4, rowsOf(t, 7, 600))
	c.tip(4)
	require.Equal(t, Answer{Mined: true, Via: ViaRow, BlockID: 4, Height: 4}, c.main().Lookup(Pack(7, 600)))

	c.line(5, 6)
	c.tip(6) // block 4 settles and folds: 600 leaves the list

	require.Equal(t, Answer{Mined: true, Via: ViaFloor}, c.main().Lookup(Pack(7, 600)))
	require.Equal(t, uint64(0), c.idx.Snapshot().Stats().Listed)
}

func TestIndexReorgMovesTheAnswer(t *testing.T) {
	c := newTestChain(t, 100)

	c.line(1, 5)
	// Block 6 and its rival 106 at the same height take different positions of lane 3.
	c.add(6, 5, 6, rowsOf(t, 3, 1, 2, 3))
	c.add(106, 5, 6, rowsOf(t, 3, 2, 3, 4))
	c.tip(6)

	require.Equal(t, Answer{Mined: true, Via: ViaRow, BlockID: 6, Height: 6}, c.main().Lookup(Pack(3, 1)))
	require.Equal(t, Answer{}, c.main().Lookup(Pack(3, 4)), "the rival's row does not count off its chain")

	c.add(107, 106, 7)
	c.tip(107)

	require.Equal(t, Answer{}, c.main().Lookup(Pack(3, 1)))
	require.Equal(t, Answer{Mined: true, Via: ViaRow, BlockID: 106, Height: 6}, c.main().Lookup(Pack(3, 4)))
	require.Equal(t, Answer{Mined: true, Via: ViaRow, BlockID: 106, Height: 6}, c.main().Lookup(Pack(3, 2)))
	require.False(t, c.idx.Snapshot().OnMain(6))
}

// A 101-block reorg, inside the 288 blocks block assembly accepts at the default retention, moves the
// answer in place at that retention's lane depth; folding at the coinbase maturity it could not.
func TestIndexTakesA101BlockReorgAtTheLaneDepth(t *testing.T) {
	params := chaincfg.MainNetParams

	for _, tc := range []struct {
		retention uint32
		deep      bool
	}{{retention: 288}, {retention: 100, deep: true}} {
		s := &settings.Settings{ChainCfgParams: &params, GlobalBlockHeightRetention: tc.retention}
		c := newTestChain(t, s.LaneDepth())

		c.line(1, 399)
		c.add(400, 399, 400, rowsOf(t, 3, 1))
		c.tip(400)

		// A rival branch from block 299, its blocks at heights 300 to 401: 101 blocks move back.
		c.add(1300, 299, 300, rowsOf(t, 3, 2))

		for h := uint32(301); h <= 401; h++ {
			c.add(1000+h, 999+h, h)
		}

		err := c.idx.SetTip(blockHash(1401))
		if tc.deep {
			require.ErrorIs(t, err, ErrDeepReorg, "retention %d", tc.retention)

			continue
		}

		require.NoError(t, err)
		require.Equal(t, Answer{}, c.main().Lookup(Pack(3, 1)), "the old branch's row no longer counts")
		require.Equal(t, Answer{Mined: true, Via: ViaRow, BlockID: 1300, Height: 300}, c.main().Lookup(Pack(3, 2)))
	}
}

// An index keeps its anchor block whatever its fold depth, past KeepFoldedBlocks too, so growing
// past the fold depth never reads as a deep reorg; a fold depth of 0 folds as 1.
func TestIndexKeepsItsAnchorAtAnyFoldDepth(t *testing.T) {
	require.Equal(t, uint32(1), NewIndex(0).FoldDepth())

	const depth = KeepFoldedBlocks + 100

	c := newTestChain(t, depth)

	// Block IDs differ from heights, so a keep or anchor check that used the ID would fail.
	const off = 1_000_000

	for h := uint32(1); h <= depth+50; h++ {
		if h == 1 {
			c.add(off+h, 0, h, rowsOf(t, 3, 1))
		} else {
			c.add(off+h, off+h-1, h)
		}

		if h == 50 {
			c.add(2*off+h, off+h-1, h) // a fork block beside block 50, forgotten once the anchor reaches it
		}

		c.tip(off + h)
	}

	require.Equal(t, uint32(50), c.idx.Snapshot().AnchorHeight())
	require.True(t, c.idx.Snapshot().ForkAt(50), "a forgotten fork height at the anchor is kept past KeepFoldedBlocks")
	height, ok := c.main().Height(off + 50)
	require.True(t, ok)
	require.Equal(t, uint32(50), height)
	require.Equal(t, Answer{Mined: true, Via: ViaFloor}, c.main().Lookup(Pack(3, 1)))
}

func TestIndexViewFromAForkBlock(t *testing.T) {
	c := newTestChain(t, 100)

	c.line(1, 5)
	c.add(6, 5, 6, rowsOf(t, 3, 1))
	c.add(106, 5, 6, rowsOf(t, 3, 2))
	c.add(107, 106, 7)
	c.tip(6)

	// Judging a child of 107: the fork's rows count, the main chain's above the fork do not.
	v, ok := c.idx.Snapshot().ViewFrom(blockHash(107))
	require.True(t, ok)
	require.Equal(t, Answer{Mined: true, Via: ViaRow, BlockID: 106, Height: 6}, v.Lookup(Pack(3, 2)))
	require.Equal(t, Answer{}, v.Lookup(Pack(3, 1)))

	// A main-chain block below the tip sees only its own ancestry.
	v, ok = c.idx.Snapshot().ViewFrom(blockHash(5))
	require.True(t, ok)
	require.Equal(t, Answer{}, v.Lookup(Pack(3, 1)))

	_, ok = c.idx.Snapshot().ViewFrom(blockHash(999))
	require.False(t, ok)
}

func TestIndexDeepReorgPastTheAnchorIsRefused(t *testing.T) {
	c := newTestChain(t, 2)

	c.line(1, 5)
	c.tip(5) // blocks 1 to 3 folded, anchor 3

	c.add(103, 2, 3)
	c.add(104, 103, 4)
	c.add(105, 104, 5)
	c.add(106, 105, 6)

	require.ErrorIs(t, c.idx.SetTip(blockHash(106)), ErrDeepReorg)
	require.True(t, c.idx.Snapshot().OnMain(5), "the index is unchanged")
}

func TestIndexForgetsForkRowsThePassesFloor(t *testing.T) {
	c := newTestChain(t, 2)

	c.line(1, 2)
	c.add(102, 1, 2, rowsOf(t, 1, 5))
	c.add(103, 102, 3, rowsOf(t, 1, 6))
	c.add(104, 103, 4, rowsOf(t, 1, 7))
	c.line(3, 5)
	c.tip(5) // anchor 3

	s := c.idx.Snapshot()

	state, _ := s.Block(102)
	require.Equal(t, BlockNotLoaded, state, "a fork block below the anchor is forgotten")

	state, _ = s.Block(103)
	require.Equal(t, BlockNotLoaded, state, "a fork block at the anchor's height is forgotten")

	state, _ = s.Block(104)
	require.Equal(t, BlockHasRows, state, "a fork block above the anchor stays")
	require.Equal(t, 1, s.Stats().Rows)
}

// A chain that leaves the main chain below the anchor cannot use the floors: the floor's claims
// rest on the anchor, which that chain does not hold.
func TestIndexFloorDoesNotHoldOnAForkBelowTheAnchor(t *testing.T) {
	c := newTestChain(t, 2)

	c.add(1, 0, 1, rangeRows(t, 4, 1, 100))
	c.line(2, 5)
	c.tip(5) // anchor 3: block 1 folded, 1 to 100 below the floor

	require.Equal(t, ViaFloor, c.main().Lookup(Pack(4, 50)).Via)

	// Block 102 forks from block 1, below the anchor, and re-takes 50.
	c.add(102, 1, 2, rowsOf(t, 4, 50))
	c.idx.Publish()

	v, ok := c.idx.Snapshot().ViewFrom(blockHash(102))
	require.True(t, ok)
	require.False(t, v.FloorValid())
	require.Equal(t, Answer{Mined: true, Via: ViaRow, BlockID: 102, Height: 2}, v.Lookup(Pack(4, 50)), "only its own row answers")
	require.Equal(t, Answer{}, v.Lookup(Pack(4, 60)), "the floor does not")
	require.False(t, v.Disconnected())
	require.Equal(t, Answer{}, c.main().Lookup(0), "position 0 is no position, even below a floor")

	byRow, byFloor, hasRows, _ := v.TakenBefore(102)
	require.True(t, hasRows)
	require.Equal(t, uint64(0), byRow)
	require.Equal(t, uint64(0), byFloor, "the floor is not counted on this chain")
	require.True(t, c.idx.Snapshot().Folded(1))
	require.False(t, c.idx.Snapshot().Folded(102))

	// After the next tip, the fork's ancestry below the anchor is gone: the chain leaves what the
	// index holds, and the floor still does not hold.
	c.add(103, 102, 3, rowsOf(t, 4, 60))
	c.add(104, 103, 4)
	c.tip(5)

	v, ok = c.idx.Snapshot().ViewFrom(blockHash(104))
	require.True(t, ok)
	require.False(t, v.FloorValid())
	require.True(t, v.Disconnected(), "its ancestry below the anchor is gone")
	require.Equal(t, Answer{}, v.Lookup(Pack(4, 50)))
}

func TestIndexBlockWithoutRows(t *testing.T) {
	c := newTestChain(t, 100)

	c.line(1, 2)
	c.tip(2)

	state, height := c.idx.Snapshot().Block(2)
	require.Equal(t, BlockNoRows, state)
	require.Equal(t, uint32(2), height)

	state, _ = c.idx.Snapshot().Block(77)
	require.Equal(t, BlockNotLoaded, state)
	require.Equal(t, 2, c.idx.Snapshot().MainBlocksWithoutRows())

	// A block of only its coinbase mined before the coinbase lane has no row: its empty rows are
	// complete, and it does not count as a main-chain block without rows.
	require.NoError(t, c.idx.AddBlock(IndexBlock{ID: 3, Height: 3, Hash: blockHash(3), Parent: blockHash(2), TxCount: 1}, nil))
	c.tip(3)

	state, _ = c.idx.Snapshot().Block(3)
	require.Equal(t, BlockHasRows, state)
	require.Equal(t, 2, c.idx.Snapshot().MainBlocksWithoutRows())

	byRow, byFloor, hasRows, _ := c.main().TakenBefore(3)
	require.True(t, hasRows)
	require.Zero(t, byRow+byFloor)

	// One loaded before its mined step finished waits for its coinbase row like any other block.
	require.NoError(t, c.idx.AddBlock(IndexBlock{ID: 4, Height: 4, Hash: blockHash(4), Parent: blockHash(3), TxCount: 1, RowsPending: true}, nil))
	c.tip(4)

	state, _ = c.idx.Snapshot().Block(4)
	require.Equal(t, BlockNoRows, state)
	require.Equal(t, 3, c.idx.Snapshot().MainBlocksWithoutRows())

	got, err := c.idx.FillRows(4, rowsOf(t, CoinbaseLane, 4))
	require.NoError(t, err)
	require.True(t, got)
	c.idx.Publish()

	state, _ = c.idx.Snapshot().Block(4)
	require.Equal(t, BlockHasRows, state)
	require.Equal(t, Answer{Mined: true, Via: ViaRow, BlockID: 4, Height: 4}, c.main().Lookup(CoinbasePosition(4)))
}

func TestIndexTakenBefore(t *testing.T) {
	c := newTestChain(t, 2)

	c.add(1, 0, 1, rangeRows(t, 4, 1, 100))
	c.line(2, 3)
	c.add(4, 3, 4, rowsOf(t, 4, 101, 102))
	c.tip(4) // block 1 folded: 1 to 100 below the floor

	// Judged before they are stored, block 5's rows count the same against its parent's chain.
	parent, ok := c.idx.Snapshot().ViewFrom(blockHash(4))
	require.True(t, ok)

	byRow, byFloor, judged, err := parent.TakenByRows(rowsOf(t, 4, 50, 102, 103))
	require.NoError(t, err)
	require.True(t, judged)
	require.Equal(t, uint64(1), byRow, "102, block 4's")
	require.Equal(t, uint64(1), byFloor, "50, below the floor")

	byRow, byFloor, judged, err = parent.TakenByRows(rowsOf(t, 4, 103, 104))
	require.NoError(t, err)
	require.True(t, judged)
	require.Zero(t, byRow+byFloor, "positions no ancestor took")

	_, _, _, err = parent.TakenByRows([]MapRow{{Lane: 4, First: 9, Last: 3}})
	require.Error(t, err, "a row that is not a range")

	// Block 5 takes 50 (below the floor), 102 (block 4's) and 103 (new).
	c.add(5, 4, 5, rowsOf(t, 4, 50, 102, 103))
	c.tip(5)

	byRow, byFloor, hasRows, _ := c.main().TakenBefore(5)
	require.True(t, hasRows)
	require.Equal(t, uint64(1), byRow, "102, block 4's")
	require.Equal(t, uint64(1), byFloor, "50, below the floor")

	// The chain ending at block 4 does not hold block 5's rows.
	byRow, byFloor, _, _ = parent.TakenByRows(rowsOf(t, 4, 103))
	require.Zero(t, byRow+byFloor)

	byRow, byFloor, hasRows, _ = c.main().TakenBefore(4)
	require.True(t, hasRows)
	require.Equal(t, uint64(0), byRow+byFloor)

	c.add(6, 5, 6)
	c.tip(6)

	_, _, hasRows, _ = c.main().TakenBefore(6)
	require.False(t, hasRows)
}

func TestIndexTakenOffMain(t *testing.T) {
	c := newTestChain(t, 100)

	c.line(1, 1)
	c.add(2, 1, 2, rowsOf(t, 3, 7))
	c.add(102, 1, 2, rowsOf(t, 3, 8))
	c.tip(2)

	s := c.idx.Snapshot()
	offMain := func(pos uint64, height uint32) bool {
		taken, judged := s.TakenOffMain(pos, height)
		require.True(t, judged)

		return taken
	}

	require.True(t, offMain(Pack(3, 8), 2), "the fork block at height 2 took 8")
	require.False(t, offMain(Pack(3, 7), 2), "the main block took 7")
	require.False(t, offMain(Pack(3, 8), 3), "another height")
	require.False(t, offMain(Pack(5, 8), 2), "another lane")
}

func TestIndexIntervalTreeFindsEveryCoveringRow(t *testing.T) {
	// Many overlapping rows in one lane: every lookup must find the row that took the position,
	// whatever the tree's shape.
	c := newTestChain(t, 1_000)

	var parent uint32

	for id := uint32(1); id <= 60; id++ {
		// Row id takes every position p in 1..2,000 with p % 60 == id-1: wide, fully overlapping.
		var positions []uint64

		for p := uint64(1); p <= 2_000; p++ {
			if p%60 == uint64(id-1) {
				positions = append(positions, p)
			}
		}

		c.add(id, parent, id, rowsOf(t, 9, positions...))
		parent = id
	}

	c.tip(60)

	v := c.main()

	for p := uint64(1); p <= 2_000; p++ {
		want := uint32(p%60) + 1
		require.Equal(t, Answer{Mined: true, Via: ViaRow, BlockID: want, Height: want}, v.Lookup(Pack(9, p)), "position %d", p)
	}
}

// A view given as a set of block IDs judges on exactly those blocks, fork blocks included, and
// the floors hold only if the set holds the anchor.
func TestIndexViewOfIDs(t *testing.T) {
	c := newTestChain(t, 2)

	c.add(1, 0, 1, rangeRows(t, 4, 1, 100))
	c.line(2, 5)
	c.add(106, 5, 6, rowsOf(t, 4, 200))
	c.add(6, 5, 6)
	c.tip(6) // anchor 4

	s := c.idx.Snapshot()

	v := s.ViewOfIDs(map[uint32]bool{1: true, 2: true, 3: true, 4: true, 5: true, 106: true})
	require.True(t, v.FloorValid())
	require.Equal(t, Answer{Mined: true, Via: ViaRow, BlockID: 106, Height: 6}, v.Lookup(Pack(4, 200)), "the fork block in the set")
	require.Equal(t, Answer{Mined: true, Via: ViaFloor}, v.Lookup(Pack(4, 50)))

	v = s.ViewOfIDs(map[uint32]bool{5: true, 106: true})
	require.False(t, v.FloorValid(), "the set does not hold the anchor")
	require.Equal(t, Answer{}, v.Lookup(Pack(4, 50)))

	require.Equal(t, Answer{}, s.ViewOfIDs(map[uint32]bool{6: true}).Lookup(Pack(4, 200)), "the fork block is not in the set")
	require.False(t, s.ViewOfIDs(map[uint32]bool{1: true, 106: true}).HasBlocksWithoutRows())
	require.True(t, s.ViewOfIDs(map[uint32]bool{5: true, 106: true}).HasBlocksWithoutRows(), "block 5 was loaded with no rows")

	// A block of the set whose rows have not come is one a position no row takes may be in.
	require.NoError(t, c.idx.AddBlock(IndexBlock{ID: 207, Height: 7, Hash: blockHash(207), Parent: blockHash(106), TxCount: 1, RowsPending: true}, nil))
	c.tip(6)
	require.True(t, c.idx.Snapshot().ViewOfIDs(map[uint32]bool{106: true, 207: true}).HasBlocksWithoutRows())
	require.False(t, c.idx.Snapshot().ViewOfIDs(map[uint32]bool{106: true, 207: false}).HasBlocksWithoutRows(), "a block the set leaves out")
}

// Genesis is block ID 0: an index whose tip is genesis still publishes the blocks added after it.
func TestIndexPublishesWithGenesisAsTheTip(t *testing.T) {
	c := newTestChain(t, 100)

	// Genesis's parent is the all-zero hash, which names no block.
	require.NoError(t, c.idx.AddBlock(IndexBlock{ID: 0, Height: 0, Hash: blockHash(0)}, nil))
	c.tip(0)

	c.add(1, 0, 1, rowsOf(t, 3, 7))
	c.idx.Publish()

	v, ok := c.idx.Snapshot().ViewFrom(blockHash(1))
	require.True(t, ok)
	require.Equal(t, Answer{Mined: true, Via: ViaRow, BlockID: 1, Height: 1}, v.Lookup(Pack(3, 7)))
}

// A block that names itself as its parent ends the walk along the chain instead of looping.
func TestIndexStopsAtABlockNamingItselfAsParent(t *testing.T) {
	c := newTestChain(t, 100)

	c.add(5, 5, 5)
	c.tip(5)

	require.True(t, c.idx.Snapshot().OnMain(5))

	v, ok := c.idx.Snapshot().ViewFrom(blockHash(5))
	require.True(t, ok)
	require.Equal(t, Answer{}, v.Lookup(Pack(1, 1)))
}

// Loading a block twice changes nothing: its rows are not added to the lanes again.
func TestIndexAddBlockTwiceAddsItsRowsOnce(t *testing.T) {
	c := newTestChain(t, 100)

	c.add(1, 0, 1, rowsOf(t, 3, 7))
	c.add(1, 0, 1, rowsOf(t, 3, 8))
	c.tip(1)

	require.Equal(t, 1, c.idx.Snapshot().Stats().Rows)
	require.Equal(t, Answer{}, c.main().Lookup(Pack(3, 8)), "the second load's rows are ignored")
}

// FillRows gives a loaded block that has no rows the rows inserted after it was loaded, folding them
// into the floors for a folded block, and does nothing for one with rows, one of only its coinbase,
// one not loaded, or no rows. Rows that do not parse are refused.
func TestIndexFillRowsGivesRowsOnlyToARowlessBlock(t *testing.T) {
	c := newTestChain(t, 2)

	c.add(1, 0, 1)
	c.add(2, 1, 2, rowsOf(t, 3, 5))
	require.NoError(t, c.idx.AddBlock(IndexBlock{ID: 3, Height: 3, Hash: blockHash(3), Parent: blockHash(2), TxCount: 1}, nil))
	c.add(4, 3, 4)
	c.add(5, 4, 5)
	c.tip(5) // blocks 1 to 3 fold

	require.Error(t, c.idx.FoldSettled([]IndexBlock{{ID: 9, Height: 1}}, nil, 0), "rows for every block")

	for _, tc := range []struct {
		name string
		id   uint32
		rows []MapRow
	}{
		{"has rows", 2, rowsOf(t, 3, 6)},
		{"coinbase only", 3, rowsOf(t, 3, 7)},
		{"not loaded", 9, rowsOf(t, 3, 8)},
		{"no rows", 4, nil},
	} {
		got, err := c.idx.FillRows(tc.id, tc.rows)
		require.NoError(t, err, tc.name)
		require.False(t, got, tc.name)
	}

	_, err := c.idx.FillRows(5, []MapRow{{Lane: 3, First: 0, Last: 1}})
	require.Error(t, err, "a row that is not a range")

	got, err := c.idx.FillRows(4, rowsOf(t, 3, 9))
	require.NoError(t, err)
	require.True(t, got)

	got, err = c.idx.FillRows(4, rowsOf(t, 3, 10))
	require.NoError(t, err)
	require.False(t, got, "rows already held are never replaced")

	c.idx.Publish()

	a := c.main().Lookup(Pack(3, 9))
	require.True(t, a.Mined)
	require.Equal(t, uint32(4), a.BlockID)

	for _, p := range []uint64{6, 7, 8, 10} {
		require.False(t, c.main().Lookup(Pack(3, p)).Mined, "refused rows did not go in: %d", p)
	}

	// The filled rows fold like any others once the block is the settle depth deep.
	c.add(6, 5, 6)
	c.tip(6)

	a = c.main().Lookup(Pack(3, 9))
	require.True(t, a.Mined)
	require.Equal(t, ViaFloor, a.Via, "folded into the floor")

	// Block 1 folded with no rows, so the floor lists position 1, below block 2's row; its late row
	// folds straight into the floor, once.
	require.Equal(t, Answer{}, c.main().Lookup(Pack(3, 1)))

	got, err = c.idx.FillRows(1, rowsOf(t, 3, 1))
	require.NoError(t, err)
	require.True(t, got, "a folded block's late rows")

	got, err = c.idx.FillRows(1, rowsOf(t, 3, 2))
	require.NoError(t, err)
	require.False(t, got, "rows already given are never replaced")

	c.idx.Publish()
	require.Equal(t, Answer{Mined: true, Via: ViaFloor}, c.main().Lookup(Pack(3, 1)))
	require.Equal(t, Answer{}, c.main().Lookup(Pack(3, 2)))
	require.Equal(t, 0, c.idx.Snapshot().Stats().Rows, "the folded block's rows are not held")
}

func TestIndexRetainsAnUnfinishedFoldedBlockPastTheMetadataWindow(t *testing.T) {
	idx := NewIndex(2)
	const tipHeight = KeepFoldedBlocks + 3
	keepFrom := uint32(tipHeight - KeepFoldedBlocks)

	pending := IndexBlock{ID: 17, Height: 1, Hash: blockHash(1), TxCount: 2, RowsPending: true}
	anchor := IndexBlock{ID: 2, Height: keepFrom, Hash: blockHash(2), Parent: blockHash(99), TxCount: 1}
	require.NoError(t, idx.FoldSettled([]IndexBlock{pending, anchor}, [][]MapRow{nil, nil}, keepFrom))
	require.NoError(t, idx.AddBlock(IndexBlock{ID: 3, Height: tipHeight, Hash: blockHash(3), Parent: anchor.Hash, TxCount: 2}, rowsOf(t, 3, 3)))
	idx.FromGenesis()
	require.NoError(t, idx.SetTip(blockHash(3)))

	state, _ := idx.Snapshot().Block(pending.ID)
	require.Equal(t, BlockNoRows, state)
	require.Equal(t, 1, idx.Snapshot().MainBlocksWithoutRows())
	require.Equal(t, 1, idx.Snapshot().Main().BlocksWithoutRows())
	require.Equal(t, uint64(1), idx.Snapshot().Main().RowsPendingBelow(2))
	require.Zero(t, idx.Snapshot().Main().RowsPendingBelow(pending.Height), "only blocks below the height count")
	require.Zero(t, idx.Snapshot().ViewOfIDs(map[uint32]bool{2: true, 3: true}).RowsPendingBelow(2), "a block off the chain does not count")

	got, err := idx.FillRows(pending.ID, rowsOf(t, 4, 1))
	require.NoError(t, err)
	require.True(t, got)
	idx.Publish()
	require.Zero(t, idx.Snapshot().Main().RowsPendingBelow(2))
	require.Equal(t, Answer{Mined: true, Via: ViaFloor}, idx.Snapshot().Main().Lookup(Pack(4, 1)))

	require.NoError(t, idx.SetTip(blockHash(3)))
	state, _ = idx.Snapshot().Block(pending.ID)
	require.Equal(t, BlockNotLoaded, state, "completed old blocks can leave the metadata window")
}

// A row whose hole data does not parse is refused.
func TestIndexRefusesHoleDataThatDoesNotParse(t *testing.T) {
	idx := NewIndex(100)

	err := idx.AddBlock(IndexBlock{ID: 1, Height: 1, Hash: blockHash(1)}, []MapRow{{Lane: 3, First: 5, Last: 9, FirstHole: 6, Tag: RowTagRoaring64, HoleData: []byte{1, 2, 3}}})
	require.Error(t, err)
	require.False(t, idx.Has(blockHash(1)), "a refused block is not loaded")
}

// A row that is not a range, has an unknown tag, or whose bitmap is empty or does not span its
// range is refused, and its block is not loaded.
func TestIndexRefusesMalformedRows(t *testing.T) {
	portable := func(positions ...uint64) []byte {
		bm := roaring64.New()
		bm.AddMany(positions)

		data, err := bm.ToBytes()
		require.NoError(t, err)

		return data
	}

	for name, row := range map[string]MapRow{
		"first is zero":            {Lane: 3, First: 0, Last: 9, Tag: RowTagRange},
		"first above last":         {Lane: 3, First: 10, Last: 9, Tag: RowTagRange},
		"last past the maximum":    {Lane: 3, First: 5, Last: MaxPosition + 1, Tag: RowTagRange},
		"unknown tag":              {Lane: 3, First: 5, Last: 9, FirstHole: 6, Tag: 7, HoleData: portable(5, 9)},
		"empty bitmap":             {Lane: 3, First: 5, Last: 9, Tag: RowTagRoaring64, HoleData: portable()},
		"bitmap below the range":   {Lane: 3, First: 6, Last: 9, FirstHole: 7, Tag: RowTagRoaring64, HoleData: portable(5, 9)},
		"bitmap short of the last": {Lane: 3, First: 5, Last: 10, FirstHole: 6, Tag: RowTagRoaring64, HoleData: portable(5, 9)},
	} {
		t.Run(name, func(t *testing.T) {
			idx := NewIndex(100)

			err := idx.AddBlock(IndexBlock{ID: 1, Height: 1, Hash: blockHash(1)}, []MapRow{row})
			require.Error(t, err)
			require.False(t, idx.Has(blockHash(1)), "a refused block is not loaded")
		})
	}
}

// A refused deep reorg leaves the writer's state as it was: the next publish still has the old
// main chain.
func TestIndexRefusedDeepReorgLeavesTheWriterUnchanged(t *testing.T) {
	c := newTestChain(t, 2)

	c.line(1, 5)
	c.tip(5)

	c.add(103, 2, 3)
	c.add(104, 103, 4)
	c.add(105, 104, 5)
	c.add(106, 105, 6)
	require.ErrorIs(t, c.idx.SetTip(blockHash(106)), ErrDeepReorg)

	c.idx.Publish()

	s := c.idx.Snapshot()
	require.True(t, s.OnMain(5))
	require.False(t, s.OnMain(106))
	require.Equal(t, uint32(5), s.TipHeight())
}

// A main-chain block below the anchor does not hold the anchor, so the floors do not hold on the
// chain ending at it.
func TestIndexFloorDoesNotHoldOnAMainBlockBelowTheAnchor(t *testing.T) {
	c := newTestChain(t, 2)

	c.add(1, 0, 1, rangeRows(t, 4, 1, 100))
	c.line(2, 5)
	c.tip(5) // anchor 3

	v, ok := c.idx.Snapshot().ViewFrom(blockHash(2))
	require.True(t, ok)
	require.False(t, v.FloorValid())
	require.Equal(t, Answer{}, v.Lookup(Pack(4, 50)))

	v, ok = c.idx.Snapshot().ViewFrom(blockHash(3))
	require.True(t, ok)
	require.True(t, v.FloorValid())
}

// Many goroutines loading, moving the tip and publishing at once, with lookups running, share no
// state unsafely (run with -race).
func TestIndexConcurrentWritersAndReaders(t *testing.T) {
	c := newTestChain(t, 5)
	c.add(1, 0, 1, rowsOf(t, 2, 1))
	c.tip(1)

	var wg sync.WaitGroup

	for w := uint32(0); w < 4; w++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for i := uint32(0); i < 50; i++ {
				id := 1_000*(w+1) + i
				_ = c.idx.AddBlock(IndexBlock{ID: id, Height: 2, Hash: blockHash(id), Parent: blockHash(1)}, rowsOf(t, uint8(w), uint64(i)+1)) //nolint:gosec // w is small
				c.idx.Publish()
				_ = c.idx.Has(blockHash(id))
			}
		}()
	}

	wg.Add(1)

	go func() {
		defer wg.Done()

		for i := 0; i < 200; i++ {
			if s := c.idx.Snapshot(); s != nil {
				_ = s.Main().Lookup(Pack(2, 1))
			}
		}
	}()

	wg.Wait()
	c.tip(1)
}

// A lane whose positions are already high when the index starts holds nothing for its history: the
// floor's memory follows the rows folded, not how high their positions are.
func TestIndexFloorHoldsNothingForALanesHistory(t *testing.T) {
	c := newTestChain(t, 2)

	const start = uint64(53_000_000_000) // a thousand design-rate blocks into the lane

	c.add(1, 0, 1, rangeRows(t, 4, start, start+1_000))
	c.line(2, 3)
	c.tip(3)

	s := c.idx.Snapshot()
	require.Equal(t, ViaFloor, s.Main().Lookup(Pack(4, start+10)).Via)
	require.Equal(t, uint64(0), s.Stats().Listed)
	require.Less(t, s.Stats().Bytes, uint64(64<<10), "no memory for the positions below the first row")
}

// A block taking a position below the first row the lane folded settles it once that block folds.
func TestIndexLateBlockSettlesAPositionBelowTheLanesFirstRow(t *testing.T) {
	c := newTestChain(t, 2)

	c.add(1, 0, 1, rangeRows(t, 4, 1_000, 2_000))
	c.line(2, 3)
	c.tip(3) // block 1 folded: the lane's floor starts at 1,000

	c.add(4, 3, 4, rowsOf(t, 4, 600))
	c.line(5, 6)
	c.tip(6) // block 4 folded

	v := c.main()
	require.Equal(t, Answer{Mined: true, Via: ViaFloor}, v.Lookup(Pack(4, 600)))
	require.Equal(t, Answer{}, v.Lookup(Pack(4, 601)))

	// Block 7 re-takes 600: the duplicate count finds it below the lane's first row.
	c.add(7, 6, 7, rowsOf(t, 4, 600))
	c.tip(7)

	_, byFloor, hasRows, _ := c.main().TakenBefore(7)
	require.True(t, hasRows)
	require.Equal(t, uint64(1), byFloor)
}

// A fold never changes a snapshot already published: its floor bitmaps are copied, not shared.
func TestIndexFoldLeavesPublishedSnapshotsUnchanged(t *testing.T) {
	c := newTestChain(t, 2)

	took := roaring64.New()
	took.AddRange(1, 101)
	took.Remove(50)
	rows1, err := BuildMapRows(4, took)
	require.NoError(t, err)

	c.add(1, 0, 1, rows1)
	c.line(2, 3)
	c.tip(3) // block 1 folded: 50 listed

	before := c.idx.Snapshot()
	require.Equal(t, Answer{}, before.Main().Lookup(Pack(4, 50)))

	c.add(4, 3, 4, rowsOf(t, 4, 50))
	c.line(5, 6)
	c.tip(6) // block 4 folded: 50 settled

	require.Equal(t, ViaFloor, c.main().Lookup(Pack(4, 50)).Via)
	require.Equal(t, Answer{}, before.Main().Lookup(Pack(4, 50)), "the earlier snapshot still lists 50")
}

// Below the lane's first folded row, the duplicate count counts only positions a folded block
// took, and the below-history set holds only positions below that row.
func TestIndexBelowTheFirstRowCountsOnlyWhatFolded(t *testing.T) {
	c := newTestChain(t, 2)

	c.add(1, 0, 1, rangeRows(t, 4, 1_000, 2_000))
	c.line(2, 3)
	c.tip(3) // floor from 1,000

	bytes := c.idx.Snapshot().Stats().Bytes

	// Block 4 takes 600, below the first row, and a scatter above it, 1,000 positions up to
	// 10,000 apart.
	positions := []uint64{600}
	for p := uint64(2_001); p < 12_000; p += 10 {
		positions = append(positions, p)
	}

	c.add(4, 3, 4, rowsOf(t, 4, positions...))
	c.line(5, 6)
	c.tip(6) // block 4 folded

	// The scatter above the first row adds to the list of holes, the 9,000 positions between its
	// members, about 4.4 KB. Copied into the below-history set as well, it would add its own
	// thousand positions again, about 2 KB more.
	grew := c.idx.Snapshot().Stats().Bytes - bytes
	require.Less(t, grew, uint64(5_500))

	// Block 7 takes 600 again and 700, below the first row and never taken: only 600 counts.
	c.add(7, 6, 7, rowsOf(t, 4, 600, 700))
	c.tip(7)

	_, byFloor, hasRows, _ := c.main().TakenBefore(7)
	require.True(t, hasRows)
	require.Equal(t, uint64(1), byFloor)
}

// Readers of a retained snapshot share nothing a later fold writes (run with -race): each fold
// copies the floor's bitmaps rather than sharing their containers.
func TestIndexFoldsDoNotWriteARetainedSnapshotsFloor(t *testing.T) {
	c := newTestChain(t, 2)

	c.add(1, 0, 1, rangeRows(t, 4, 1_000, 2_000))
	c.line(2, 3)
	c.tip(3)
	c.add(4, 3, 4, rowsOf(t, 4, 600))
	c.line(5, 6)
	c.tip(6) // 600 settled below the lane's first row

	retained := c.idx.Snapshot().Main()

	var wg sync.WaitGroup

	wg.Add(1)

	go func() {
		defer wg.Done()

		for i := 0; i < 2_000; i++ {
			_ = retained.Lookup(Pack(4, 600))
			_ = retained.Lookup(Pack(4, 1_500))
		}
	}()

	for h := uint32(7); h <= 30; h++ {
		c.add(h, h-1, h, rowsOf(t, 4, 2_000+uint64(h), 3_000+uint64(h)))
		c.tip(h)
	}

	wg.Wait()

	require.Equal(t, ViaFloor, retained.Lookup(Pack(4, 600)).Via)
}

// A wide sparse row, too costly as a plain bitset, keeps its Roaring bitmap: its holes stay
// unmined before and after it folds, and the duplicate count sees only what it took.
func TestIndexWideSparseRowKeepsItsHoles(t *testing.T) {
	c := newTestChain(t, 2)

	c.add(1, 0, 1, rowsOf(t, 5, 1, 1_000_000))
	c.tip(1)

	row := c.idx.Snapshot().lanes[5].rows[0]
	require.Nil(t, row.bits, "the span is too wide for a plain bitset")
	require.NotNil(t, row.taken)

	v := c.main()
	require.Equal(t, Answer{Mined: true, Via: ViaRow, BlockID: 1, Height: 1}, v.Lookup(Pack(5, 1_000_000)))
	require.Equal(t, Answer{}, v.Lookup(Pack(5, 2)))

	c.add(2, 1, 2, rowsOf(t, 5, 1_000_000, 500_000))
	c.tip(2)

	byRow, _, hasRows, _ := c.main().TakenBefore(2)
	require.True(t, hasRows)
	require.Equal(t, uint64(1), byRow, "only 1,000,000 was taken before")

	c.line(3, 4)
	c.tip(4) // block 1 folded

	v = c.main()
	require.Equal(t, Answer{Mined: true, Via: ViaFloor}, v.Lookup(Pack(5, 1)))
	require.Equal(t, Answer{}, v.Lookup(Pack(5, 2)), "a hole of the folded row stays unmined")
	require.Equal(t, Answer{}, v.Lookup(Pack(5, 999_999)))
}

// Folded blocks' metadata is kept for KeepFoldedBlocks below the tip, then dropped, while the
// floor still answers for the positions they took.
func TestIndexForgetsFoldedBlocksPastTheRetention(t *testing.T) {
	c := newTestChain(t, 2)

	c.add(1, 0, 1, rowsOf(t, 6, 9))

	const top = KeepFoldedBlocks + 10

	for h := uint32(2); h <= top; h++ {
		c.add(h, h-1, h)
	}

	c.tip(top)

	s := c.idx.Snapshot()

	state, _ := s.Block(1)
	require.Equal(t, BlockNotLoaded, state, "past the retention")
	require.False(t, c.idx.Has(blockHash(1)))
	require.False(t, s.OnMain(1))

	boundary := uint32(top - KeepFoldedBlocks)
	state, _ = s.Block(boundary)
	require.NotEqual(t, BlockNotLoaded, state, "at the boundary the block is kept")
	require.True(t, s.OnMain(boundary))

	state, _ = s.Block(boundary - 1)
	require.Equal(t, BlockNotLoaded, state)

	require.Equal(t, Answer{Mined: true, Via: ViaFloor}, s.Main().Lookup(Pack(6, 9)), "the floor still answers")
	require.Less(t, s.Stats().Blocks, KeepFoldedBlocks+20)
}

// TestIndexOffMainTakerBeforeStartAndBlocksWithoutRows covers the three lookups the pruner's lane
// rule uses to say why no main-chain row takes a position.
func TestIndexOffMainTakerBeforeStartAndBlocksWithoutRows(t *testing.T) {
	c := newTestChain(t, 100)

	// Main chain 1 to 5; block 3 has no rows. Fork block 40 at height 4 takes lane 7 position 90.
	c.add(1, 0, 1, rowsOf(t, 7, 50, 51))
	c.add(2, 1, 2, rowsOf(t, 7, 52))
	c.add(3, 2, 3)
	c.add(4, 3, 4, rowsOf(t, 7, 53))
	c.add(5, 4, 5, rowsOf(t, 7, 54))
	c.add(40, 3, 4, rowsOf(t, 7, 90, 92))
	c.tip(5)

	s := c.idx.Snapshot()

	id, height, ok, _ := s.OffMainTaker(Pack(7, 90))
	require.True(t, ok)
	require.Equal(t, uint32(40), id)
	require.Equal(t, uint32(4), height)

	_, _, ok, _ = s.OffMainTaker(Pack(7, 52))
	require.False(t, ok, "a main-chain row is not an off-main taker")

	_, _, ok, _ = s.OffMainTaker(Pack(7, 91))
	require.False(t, ok, "inside the fork row's range, but a hole in it")

	_, _, ok, _ = s.OffMainTaker(Pack(7, 93))
	require.False(t, ok, "no row takes it")

	_, _, ok, _ = s.OffMainTaker(Pack(8, 50))
	require.False(t, ok, "a lane the index holds nothing of")

	require.True(t, s.BeforeStart(Pack(7, 49)), "below the lowest row of the lane")
	require.False(t, s.BeforeStart(Pack(7, 50)))
	require.False(t, s.BeforeStart(Pack(7, 1000)), "above every row: unmined, not unseen")
	require.True(t, s.BeforeStart(Pack(8, 50)), "a lane the index holds nothing of")

	require.Equal(t, 1, s.MainBlocksWithoutRows())

	// The same per chain: block 3 is on the main chain and under fork block 40.
	fork, ok := s.ViewFrom(blockHash(40))
	require.True(t, ok)
	require.Equal(t, 1, s.Main().BlocksWithoutRows())
	require.Equal(t, 1, fork.BlocksWithoutRows())
	require.True(t, s.Main().HasBlocksWithoutRows())
	require.True(t, fork.HasBlocksWithoutRows())

	// A taker off a chain: main block 5 is off the fork, fork block 40 is off the main chain.
	id, ok, judged := fork.OffChainTaker(Pack(7, 54))
	require.True(t, judged)
	require.True(t, ok)
	require.Equal(t, uint32(5), id)

	id, ok, _ = s.Main().OffChainTaker(Pack(7, 90))
	require.True(t, ok)
	require.Equal(t, uint32(40), id)

	_, ok, judged = fork.OffChainTaker(Pack(7, 90))
	require.True(t, judged)
	require.False(t, ok, "the fork's own row is on its chain")

	_, ok, _ = fork.OffChainTaker(Pack(7, 52))
	require.False(t, ok, "block 2 is on both chains")

	_, ok, _ = s.Main().OffChainTaker(Pack(7, 93))
	require.False(t, ok, "no row takes it")
}

// TestIndexBeforeStartAfterAFold: once rows fold, the floor's first folded row bounds what the index
// saw, and a late block that settles a position below it makes that position seen.
func TestIndexBeforeStartAfterAFold(t *testing.T) {
	c := newTestChain(t, 2)

	c.add(1, 0, 1, rowsOf(t, 7, 50, 51))
	c.add(2, 1, 2, rowsOf(t, 7, 10))
	c.line(3, 5)
	c.tip(5)

	s := c.idx.Snapshot()
	require.Equal(t, 0, s.Stats().Rows, "both rows folded")
	require.False(t, s.BeforeStart(Pack(7, 10)), "settled below the first folded row by a later block")
	require.True(t, s.BeforeStart(Pack(7, 11)))
	require.False(t, s.BeforeStart(Pack(7, 50)))
}

// Coinbase-lane rows: each block's coinbase takes its block's ID, and IDs need not rise with height.
// Rival blocks at one height list different positions, and the floor settles only the coinbases of
// folded main-chain blocks, so a fork block's coinbase stays listed however far the floor passes it.
func TestIndexCoinbaseLaneWithForksAndOutOfOrderIDs(t *testing.T) {
	c := newTestChain(t, 3)
	coinbase := func(id uint32) []MapRow { return rowsOf(t, CoinbaseLane, uint64(id)) }

	// Main chain by height: IDs 10, 12, 11, 13, 15, 17; block 14 is a rival of 15 at height 5.
	c.add(10, 0, 1, coinbase(10))
	c.add(12, 10, 2, coinbase(12))
	c.add(11, 12, 3, coinbase(11))
	c.add(13, 11, 4, coinbase(13))
	c.add(15, 13, 5, coinbase(15))
	c.add(14, 13, 5, coinbase(14))
	c.add(17, 15, 6, coinbase(17))
	c.tip(17) // heights 1 to 3 are 3 deep: folded

	v := c.main()
	for _, id := range []uint32{10, 11, 12} {
		require.Equal(t, Answer{Mined: true, Via: ViaFloor}, v.Lookup(CoinbasePosition(id)), "block %d's coinbase", id)
	}

	require.Equal(t, Answer{Mined: true, Via: ViaRow, BlockID: 13, Height: 4}, v.Lookup(CoinbasePosition(13)))
	require.Equal(t, Answer{Mined: true, Via: ViaRow, BlockID: 15, Height: 5}, v.Lookup(CoinbasePosition(15)))
	require.Equal(t, Answer{}, v.Lookup(CoinbasePosition(14)), "the rival block's coinbase is not on the main chain")

	fork, ok := c.idx.Snapshot().ViewFrom(blockHash(14))
	require.True(t, ok)
	require.Equal(t, Answer{Mined: true, Via: ViaRow, BlockID: 14, Height: 5}, fork.Lookup(CoinbasePosition(14)))
	require.Equal(t, Answer{}, fork.Lookup(CoinbasePosition(15)), "the main block's coinbase is not on the fork")

	c.add(18, 17, 7, coinbase(18))
	c.add(19, 18, 8, coinbase(19))
	c.tip(19) // heights 4 and 5 fold, and the floor passes ID 14

	v = c.main()
	require.Equal(t, Answer{Mined: true, Via: ViaFloor}, v.Lookup(CoinbasePosition(15)))
	require.Equal(t, Answer{}, v.Lookup(CoinbasePosition(14)), "below the floor, the rival block's coinbase stays listed")
}

// TestIndexSpilledAnswersAsHeld checks that an index that spills past its budget never answers other
// than one that holds every row: under a cache too small for the rows a question needs it cannot
// judge, and once the cache holds them it answers the same, before and after the spilled rows fold.
func TestIndexSpilledAnswersAsHeld(t *testing.T) {
	sizing := newTestChain(t, 3)
	overflowChain(t, sizing.add)

	all := sizing.idx.heldHoleBytes

	for _, tc := range []struct {
		name   string
		budget uint64
		exact  bool
	}{
		{"zero", 0, false},
		{"the cache holds the spilled rows", all * 19 / 20, true},
		{"everything", 1 << 30, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ref := newTestChain(t, 3)
			c := newSpillChain(t, 3, tc.budget)

			overflowChain(t, ref.add)
			overflowChain(t, c.add)

			// ask answers again after each background read it queued, up to five times, under a cache
			// that can hold what the question needs.
			ask := func(answered func() bool) bool {
				ok := answered()

				for i := 0; tc.exact && i < 5 && !ok; i++ {
					waitIdle(t, c.over)
					ok = answered()
				}

				if tc.exact {
					require.True(t, ok, "answered once its reads landed")
				}

				return ok
			}

			compare := func(tip uint32) {
				ref.tip(tip)
				c.tip(tip)

				refSnap, snap := ref.idx.Snapshot(), c.idx.Snapshot()
				require.LessOrEqual(t, snap.Stats().HoleBytes, tc.budget)
				require.Equal(t, ref.idx.recountHoleBytes(), ref.idx.heldHoleBytes)
				require.Equal(t, c.idx.recountHoleBytes(), c.idx.heldHoleBytes)

				// The fork block is forgotten once the floors pass its height; the main chain then
				// stands in for it.
				refFork, refOK := refSnap.ViewFrom(blockHash(103))
				fork, ok := snap.ViewFrom(blockHash(103))
				require.Equal(t, refOK, ok)

				if !ok {
					refFork, fork = refSnap.Main(), snap.Main()
				}

				for _, l := range []uint8{3, 4, 5} {
					for p := uint64(1); p <= 2200; p++ {
						pos := Pack(l, p)

						for _, views := range [][2]*ChainView{{refSnap.Main(), snap.Main()}, {refFork, fork}} {
							var a Answer
							if ask(func() bool { a = views[1].Lookup(pos); return a.Via != ViaUnread }) {
								require.Equal(t, views[0].Lookup(pos), a, "lane %d position %d", l, p)
							}
						}

						refTaken, _ := refSnap.TakenOffMain(pos, 3)

						var taken, judged bool
						if ask(func() bool { taken, judged = snap.TakenOffMain(pos, 3); return judged }) {
							require.Equal(t, refTaken, taken)
						}

						refID, refHeight, refOK, _ := refSnap.OffMainTaker(pos)

						var (
							id, height uint32
							found      bool
						)

						if ask(func() bool { id, height, found, judged = snap.OffMainTaker(pos); return judged }) {
							require.Equal(t, []any{refID, refHeight, refOK}, []any{id, height, found})
						}
					}
				}

				for _, id := range []uint32{2, 3, 5, 6, 103} {
					refRow, refFloor, refHas, _ := refFork.TakenBefore(id)

					var (
						byRow, byFloor uint64
						has, judged    bool
					)

					if ask(func() bool { byRow, byFloor, has, judged = fork.TakenBefore(id); return judged }) {
						require.Equal(t, []any{refRow, refFloor, refHas}, []any{byRow, byFloor, has}, "block %d", id)
					}
				}
			}

			compare(3)

			if tc.budget < 1<<30 {
				require.Positive(t, c.idx.Snapshot().Stats().Spilled)
			} else {
				require.Zero(t, c.idx.Snapshot().Stats().Spilled)
				require.Zero(t, c.over.Stats().Loads, "nothing spilled, nothing read")
			}

			// Blocks 1 to 3 fold, spilled rows included, so the fold must read them back.
			compare(6)
			require.Equal(t, uint32(3), c.idx.Snapshot().AnchorHeight())
		})
	}
}

// TestIndexSpillKeepsTheNewestRows checks that the index spills its oldest rows first, so the newest
// block's rows stay in memory and answer without a read; that rows filled late spill too; and that a
// published snapshot keeps the rows it held.
func TestIndexSpillKeepsTheNewestRows(t *testing.T) {
	newest := holed(t, 3, 2_001, 3_000)

	ir, err := loadRow(3, newest[0])
	require.NoError(t, err)

	oneBlock := ir.holeBytes()

	c := newSpillChain(t, 100, oneBlock)
	c.add(1, 0, 1, holed(t, 3, 1, 1_000))
	c.add(2, 1, 2, holed(t, 3, 1_001, 2_000))
	c.tip(2)

	held := c.idx.Snapshot()

	c.add(3, 2, 3, newest)
	c.tip(3)

	snap := c.idx.Snapshot()
	require.Equal(t, 2, snap.Stats().Spilled)
	require.Equal(t, oneBlock, snap.Stats().HoleBytes)

	require.False(t, c.main().Lookup(Pack(3, 2_016)).Mined)
	require.Zero(t, c.store.readsOf(3), "the newest block's row is held")

	require.False(t, settled(t, c.over, c.main(), Pack(3, 16)).Mined)
	require.Equal(t, 1, c.store.readsOf(1), "the oldest block's row was spilled")

	_, _, _, judged := held.Main().TakenBefore(2)
	require.True(t, judged)
	require.Zero(t, c.store.readsOf(2), "the snapshot published before block 2 spilled still holds its row")

	c.add(4, 3, 4)
	got, err := c.idx.FillRows(4, holed(t, 3, 3_001, 4_000))
	require.NoError(t, err)
	require.True(t, got)
	c.idx.Publish()
	require.Equal(t, 3, c.idx.Snapshot().Stats().Spilled, "rows filled late push block 3's out")
	require.Equal(t, c.idx.recountHoleBytes(), c.idx.heldHoleBytes)
}

// TestIndexSpilledReadFailsOffTheMainChain checks the fork-side questions when a fork block's spilled
// row cannot be read back.
func TestIndexSpilledReadFailsOffTheMainChain(t *testing.T) {
	c := newSpillChain(t, 100, 0)
	c.add(1, 0, 1)
	c.add(2, 1, 2, holed(t, 3, 1, 100))
	c.add(102, 1, 2, holed(t, 3, 1, 100))
	c.tip(2)

	c.store.fail.Store(true)

	taken, judged := c.idx.Snapshot().TakenOffMain(Pack(3, 30), 2)
	require.False(t, taken)
	require.False(t, judged)

	_, _, ok, judged := c.idx.Snapshot().OffMainTaker(Pack(3, 30))
	require.False(t, ok)
	require.False(t, judged)

	_, _, ok, judged = c.idx.Snapshot().OffMainTaker(Pack(3, 5))
	require.True(t, ok, "below the first hole the entry answers")
	require.True(t, judged)
}

// TestIndexSpilledSplitBacklogRows checks a backlog block whose lane splits into several rows, as one past
// MaxRowHoleDataBytes does, under a budget smaller than any of them: each row reads back by its own
// first position and answers as the held block does.
func TestIndexSpilledSplitBacklogRows(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 8))
	taken := roaring64.New()

	for p := uint64(1); p <= 400_000; p++ {
		if rng.IntN(2) == 0 {
			taken.Add(p)
		}
	}

	// A split limit of 16 KB, one Roaring container a row, gives the several rows a 64 MB limit gives
	// a design-rate backlog block.
	rows, err := buildMapRows(3, taken, 16<<10)
	require.NoError(t, err)
	require.Greater(t, len(rows), 4)

	ref := newTestChain(t, 100)
	c := newSpillChain(t, 100, 1<<10)

	for _, add := range []func(id, parent, height uint32, rows ...[]MapRow){ref.add, c.add} {
		add(1, 0, 1, rows)
	}

	ref.tip(1)
	c.tip(1)
	require.Equal(t, len(rows), c.idx.Snapshot().Stats().Spilled)

	// Parents in rising order: each row is read once, then serves every parent in it.
	for p := uint64(1); p <= 400_010; p += 1 + uint64(rng.IntN(40)) {
		require.Equal(t, ref.main().Lookup(Pack(3, p)), settled(t, c.over, c.main(), Pack(3, p)), "position %d", p)
	}

	require.Equal(t, len(rows), c.store.readsOf(1), "one read per row, under a cache that holds one")
	require.Equal(t, uint64(0), c.over.Stats().Failures)

	// Folding the block reads it once for all its spilled rows, past the lookups' cache.
	f := newSpillChain(t, 1, 1<<10)
	f.add(1, 0, 1, rows)
	f.tip(1)
	f.add(2, 1, 2)
	f.tip(2)
	require.Equal(t, uint32(1), f.idx.Snapshot().AnchorHeight())
	require.Equal(t, 1, f.store.readsOf(1))
	require.Equal(t, OverflowStats{}, f.over.Stats())
}

// TestIndexFoldReadsBesideLookups checks that a fold reads its spilled rows under its own permit, so
// lookups that queued many slow reads first do not hold the tip back.
func TestIndexFoldReadsBesideLookups(t *testing.T) {
	store := &rowStore{rows: map[uint32][]MapRow{}, reads: map[uint32]int{}}
	over := NewOverflow(0, store.read, 300*time.Millisecond)
	c := &spillChain{testChain: &testChain{t: t, idx: NewIndexWithOverflow(10, over)}, store: store, over: over}

	for h := uint32(1); h <= 30; h++ {
		c.add(h, h-1, h, holed(t, 3, uint64(h-1)*200+1, uint64(h)*200))
	}

	c.tip(29)
	store.delay.Store(int64(200 * time.Millisecond))

	v := c.main()
	for h := uint64(21); h <= 29; h++ {
		require.Equal(t, Answer{Via: ViaUnread}, v.Lookup(Pack(3, (h-1)*200+15)), "queued, not waited for")
	}

	start := time.Now()
	c.tip(30)
	require.Less(t, time.Since(start), time.Second, "the fold read block 20 beside the queued reads")
	require.Equal(t, uint32(20), c.idx.Snapshot().AnchorHeight())
}

// TestIndexSpilledLookupsBesideWriters runs lookups of spilled rows beside a writer adding blocks
// and moving the tip, for the race detector.
func TestIndexSpilledLookupsBesideWriters(t *testing.T) {
	c := newSpillChain(t, 5, 0)
	c.add(1, 0, 1, holed(t, 3, 1, 1_000))
	c.tip(1)

	var (
		wg   sync.WaitGroup
		stop atomic.Bool
	)

	for g := 0; g < 8; g++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for p := uint64(1); !stop.Load(); p = p%30_000 + 1 {
				c.idx.Snapshot().Main().Lookup(Pack(3, p))
			}
		}()
	}

	for h := uint32(2); h <= 30; h++ {
		c.add(h, h-1, h, holed(t, 3, uint64(h-1)*1_000+1, uint64(h)*1_000))
		c.tip(h)
	}

	stop.Store(true)
	wg.Wait()

	require.Equal(t, uint32(25), c.idx.Snapshot().AnchorHeight())
	require.Equal(t, Answer{}, c.main().Lookup(Pack(3, 11)), "a hole of a folded spilled row")
}

// LookupWait answers a spilled row's position once the read it queued lands, where Lookup answers
// ViaUnread at once; on a store that fails every read it gives up after its bounded waits.
func TestChainViewLookupWaitReadsASpilledRow(t *testing.T) {
	c := newSpillChain(t, 100, 0)
	c.add(1, 0, 1, holed(t, 3, 1, 100))
	c.add(7, 1, 2, rowsOf(t, 3, 11))
	c.tip(7)

	main := c.idx.Snapshot().Main()

	plain := newTestChain(t, 100)
	plain.add(7, 1, 2, rowsOf(t, 3, 11))
	plain.tip(7)
	require.Equal(t, Answer{Mined: true, Via: ViaRow, BlockID: 7, Height: 2}, plain.idx.Snapshot().Main().LookupWait(t.Context(), Pack(3, 11)), "an index with no overflow answers at once")

	require.Equal(t, Answer{Via: ViaUnread}, main.Lookup(Pack(3, 16)), "a cold cache cannot answer at once")
	require.Equal(t, Answer{}, main.LookupWait(t.Context(), Pack(3, 16)), "a hole of the spilled row, read back")
	require.Equal(t, Answer{Mined: true, Via: ViaRow, BlockID: 7, Height: 2}, main.LookupWait(t.Context(), Pack(3, 11)), "a held row answers without a read")

	failing := newSpillChain(t, 100, 0)
	failing.store.fail.Store(true)
	failing.add(1, 0, 1, holed(t, 3, 1, 100))
	failing.tip(1)

	start := time.Now()
	require.Equal(t, Answer{Via: ViaUnread}, failing.idx.Snapshot().Main().LookupWait(t.Context(), Pack(3, 21)))
	require.Less(t, time.Since(start), 5*time.Second, "the waits are bounded")

	slow := newSpillChain(t, 100, 0)
	slow.store.delay.Store(int64(200 * time.Millisecond))
	slow.add(1, 0, 1, holed(t, 3, 1, 100))
	slow.tip(1)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.Equal(t, Answer{Via: ViaUnread}, slow.idx.Snapshot().Main().LookupWait(ctx, Pack(3, 16)), "an ended context stops the wait")
	waitIdle(t, slow.over)

	// Block 2's read holds the overflow's queue, so it never goes idle while the row is wanted.
	was := lookupWaitBound
	lookupWaitBound = 300 * time.Millisecond

	t.Cleanup(func() { lookupWaitBound = was })

	release, never := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() { close(never) })

	blocked := newSpillChain(t, 100, 0)
	blocked.over = NewOverflow(0, func(ctx context.Context, id uint32) ([]MapRow, error) {
		switch id {
		case 2:
			<-release
		case 3:
			<-never
		}

		return blocked.store.read(ctx, id)
	}, time.Minute)
	blocked.idx = NewIndexWithOverflow(100, blocked.over)
	blocked.add(1, 0, 1, holed(t, 3, 1, 100))
	blocked.add(2, 1, 2, holed(t, 4, 1, 100))
	blocked.add(3, 2, 3, holed(t, 5, 1, 100))
	blocked.tip(3)

	busy := blocked.idx.Snapshot().Main()
	require.Equal(t, Answer{Via: ViaUnread}, busy.Lookup(Pack(4, 16)))

	start = time.Now()
	require.Equal(t, Answer{Via: ViaUnread}, busy.LookupWait(t.Context(), Pack(3, 16)), "a queue that never idles bounds the wait")
	require.Less(t, time.Since(start), 2*time.Second)

	// Block 3 queues behind block 1 and is never read, so the queue never empties: the wait answers
	// once block 1, its own, is read.
	lookupWaitBound = time.Minute
	require.Equal(t, Answer{Via: ViaUnread}, busy.Lookup(Pack(5, 16)))
	time.AfterFunc(100*time.Millisecond, func() { close(release) })

	start = time.Now()
	require.Equal(t, Answer{}, busy.LookupWait(t.Context(), Pack(3, 16)), "read back while the queue stays busy")
	require.Less(t, time.Since(start), 10*time.Second)
}

// OffChainHeight is the highest block off the view's chain that took a position, and judges nothing
// while such a block's row is unread, even with another found. OffChainHeightWait reads it back.
func TestChainViewOffChainHeight(t *testing.T) {
	c := newSpillChain(t, 100, 0)
	c.add(1, 0, 1)
	c.add(2, 1, 2, holed(t, 3, 1, 100))
	c.add(3, 2, 3)
	c.add(12, 1, 2, holed(t, 3, 101, 200), rowsOf(t, 3, 300))
	c.add(13, 12, 3, rowsOf(t, 3, 111), rowsOf(t, 3, 301))
	c.add(22, 1, 2, rowsOf(t, 3, 301))
	c.tip(3)

	main := c.idx.Snapshot().Main()
	answer := func(height uint32, ok, judged bool) [3]any { return [3]any{height, ok, judged} }

	// 111 is a hole of block 12's row, which only its hole data says
	require.Equal(t, answer(3, true, false), answer(main.OffChainHeight(Pack(3, 111))), "found, but a higher block may be unread")
	require.Equal(t, answer(3, true, true), answer(main.OffChainHeightWait(t.Context(), Pack(3, 111))))
	require.Equal(t, answer(3, true, true), answer(main.OffChainHeight(Pack(3, 301))), "the higher of two fork blocks")
	require.Equal(t, answer(2, true, true), answer(main.OffChainHeight(Pack(3, 300))))
	require.Equal(t, answer(0, false, true), answer(main.OffChainHeight(Pack(3, 50))), "only a block of the chain covers it")
	require.Equal(t, 0, c.store.readsOf(2), "a row of the chain's own block is not read")
	require.Equal(t, answer(0, false, true), answer(main.OffChainHeight(None)))

	cold := newSpillChain(t, 100, 0)
	cold.add(1, 0, 1)
	cold.add(2, 1, 2)
	cold.add(12, 1, 2, holed(t, 3, 101, 200))
	cold.tip(2)

	view := cold.idx.Snapshot().Main()
	require.Equal(t, answer(0, false, false), answer(view.OffChainHeight(Pack(3, 150))), "a cold cache cannot answer at once")
	require.Equal(t, answer(2, true, true), answer(view.OffChainHeightWait(t.Context(), Pack(3, 150))))

	failing := newSpillChain(t, 100, 0)
	failing.store.fail.Store(true)
	failing.add(1, 0, 1)
	failing.add(2, 1, 2)
	failing.add(12, 1, 2, holed(t, 3, 101, 200))
	failing.tip(2)
	require.Equal(t, answer(0, false, false), answer(failing.idx.Snapshot().Main().OffChainHeightWait(t.Context(), Pack(3, 150))), "the waits end")

	plain := newTestChain(t, 100)
	plain.add(1, 0, 1)
	plain.add(2, 1, 2)
	plain.add(12, 1, 2, holed(t, 3, 101, 200))
	plain.tip(2)
	require.Equal(t, answer(2, true, true), answer(plain.idx.Snapshot().Main().OffChainHeightWait(t.Context(), Pack(3, 150))), "an index with no overflow answers at once")
}
