package audit

import (
	"context"
	"fmt"
	"net/url"
	"testing"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/model"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// fakeHeaders is a chain of headers linked by parent hash, block ID height+10, returning at most
// perCall headers a read so a walk needs several reads.
type fakeHeaders struct {
	headers []*model.BlockHeader // by height
	perCall int
	broken  int  // height whose parent link is replaced, or -1
	missing int  // heights below this are not stored
	short   bool // each read returns one meta fewer than headers
}

func newFakeHeaders(n int) *fakeHeaders {
	f := &fakeHeaders{perCall: 3, broken: -1}
	prev := &chainhash.Hash{}

	for h := 0; h < n; h++ {
		header := &model.BlockHeader{Version: 1, HashPrevBlock: prev, HashMerkleRoot: &chainhash.Hash{byte(h)}, Nonce: uint32(h)} //nolint:gosec // small
		f.headers = append(f.headers, header)
		prev = header.Hash()
	}

	return f
}

func (f *fakeHeaders) meta(h int) *model.BlockHeaderMeta {
	return &model.BlockHeaderMeta{ID: uint32(h + 10), Height: uint32(h), MinedSet: h%2 == 0} //nolint:gosec // small
}

func (f *fakeHeaders) GetBestBlockHeaderUncached(context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	top := len(f.headers) - 1
	return f.headers[top], f.meta(top), nil
}

func (f *fakeHeaders) GetBlockHeadersByParentLinks(_ context.Context, hash *chainhash.Hash, n uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	var (
		hs []*model.BlockHeader
		ms []*model.BlockHeaderMeta
	)

	for h := len(f.headers) - 1; h >= 0; h-- {
		if *f.headers[h].Hash() != *hash {
			continue
		}

		for ; h >= f.missing && len(hs) < f.perCall && uint64(len(hs)) < n; h-- {
			header := f.headers[h]
			if h == f.broken {
				header = &model.BlockHeader{Version: 2, HashPrevBlock: header.HashPrevBlock, HashMerkleRoot: header.HashMerkleRoot}
			}

			hs = append(hs, header)
			ms = append(ms, f.meta(h))
		}

		break
	}

	if f.short && len(ms) > 0 {
		ms = ms[:len(ms)-1]
	}

	return hs, ms, nil
}

func TestWalkMainChainReadsDownToFromHeightInRisingOrder(t *testing.T) {
	src := newFakeHeaders(8)

	chain, tip, err := WalkMainChain(context.Background(), src, 0)
	require.NoError(t, err)
	require.Equal(t, uint32(7), tip.Height)
	require.Equal(t, *src.headers[7].Hash(), tip.Hash)
	require.Len(t, chain.Blocks, 8)

	for h, b := range chain.Blocks {
		require.Equal(t, Block{ID: uint32(h + 10), Height: uint32(h), Hash: *src.headers[h].Hash(), MinedSet: h%2 == 0}, b) //nolint:gosec // small
		require.True(t, chain.OnMain(b.ID))

		// The numbering's lookups: a block's height by ID, and the block at a height.
		height, ok := chain.MainHeight(b.ID)
		require.True(t, ok)
		require.Equal(t, b.Height, height)

		id, hash, ok := chain.MainBlock(b.Height)
		require.True(t, ok)
		require.Equal(t, b.ID, id)
		require.Equal(t, b.Hash, hash)
	}

	_, ok := chain.MainHeight(9)
	require.False(t, ok, "not a main-chain block")

	_, _, ok = chain.MainBlock(8)
	require.False(t, ok, "above the tip")

	// A walk from the tip's own height holds the tip.
	chain, _, err = WalkMainChain(context.Background(), src, 7)
	require.NoError(t, err)
	require.Equal(t, []Block{{ID: 17, Height: 7, Hash: *src.headers[7].Hash()}}, chain.Blocks)

	chain, _, err = WalkMainChain(context.Background(), src, 5)
	require.NoError(t, err)
	require.Equal(t, []Block{{ID: 15, Height: 5, Hash: *src.headers[5].Hash()}, {ID: 16, Height: 6, Hash: *src.headers[6].Hash(), MinedSet: true}, {ID: 17, Height: 7, Hash: *src.headers[7].Hash()}}, chain.Blocks)
	require.False(t, chain.OnMain(14))
}

func TestWalkMainChainRefuses(t *testing.T) {
	src := newFakeHeaders(8)

	_, _, err := WalkMainChain(context.Background(), src, 8)
	require.ErrorContains(t, err, "above the best block")

	src.broken = 4
	_, _, err = WalkMainChain(context.Background(), src, 0)
	require.ErrorContains(t, err, "is not the parent")

	src = newFakeHeaders(8)
	src.missing = 3
	_, _, err = WalkMainChain(context.Background(), src, 0)
	require.ErrorContains(t, err, "ends before height 0")

	src = newFakeHeaders(8)
	src.short = true
	_, _, err = WalkMainChain(context.Background(), src, 0)
	require.ErrorContains(t, err, "ends before height 0")
}

// rowStore is a sqlitememory blockchain store holding the given map rows for each block ID.
func rowStore(t *testing.T, rows map[uint32][]lane.MapRow) *blockchainsql.SQL {
	t.Helper()

	store, err := blockchainsql.New(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory", Path: "/lane-audit"}, test.CreateBaseTestSettings(t))
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close(context.Background()) })

	for id, blockRows := range rows {
		require.NoError(t, store.InsertLaneMapRows(context.Background(), id, blockRows))
	}

	return store
}

// storeBadRow writes a lane 3 row running from 9 down to 1 for blockID, which the store refuses
// on reading, with every other row of the block.
func storeBadRow(t *testing.T, store *blockchainsql.SQL, blockID uint32) {
	t.Helper()

	_, err := store.GetDB().ExecContext(context.Background(),
		fmt.Sprintf("INSERT INTO lane_map (block_id, lane, first, last, first_hole, tag, hole_data) VALUES (%d, 3, 9, 1, 0, 0, NULL)", blockID))
	require.NoError(t, err)
}

// fakeRows is a row source other than the SQL store, which refuses a block whose rows fail
// their check; this one hands them over, so one lane's bad row is judged on its own.
type fakeRows map[uint32][]lane.MapRow

func (f fakeRows) LaneMapRows(_ context.Context, blockID uint32) ([]lane.MapRow, error) {
	return f[blockID], nil
}

func mustRows(t *testing.T, l uint8, positions ...uint64) []lane.MapRow {
	t.Helper()

	rows, err := lane.BuildMapRows(l, roaring64.BitmapOf(positions...))
	require.NoError(t, err)

	return rows
}

// Block 100 has no rows and comes before any block with rows; 101 has rows; 102 has none though
// mined_set, a gap. Lane 3 of block 101 takes 5, 6 and 8 (a hole at 7).
func TestCompareChecksQueuedPositionsAgainstEachBlocksRows(t *testing.T) {
	tally := NewTally(testChain(0))

	for _, r := range []Record{
		{Own: lane.Pack(3, 1), BlockIDs: []uint32{10}},
		{Own: lane.Pack(3, 5), BlockIDs: []uint32{11}},
		{Own: lane.Pack(3, 8), BlockIDs: []uint32{11}},
		{Own: lane.Pack(3, 7), BlockIDs: []uint32{11}},
		{Own: lane.Pack(4, 5), BlockIDs: []uint32{11}},
		{Own: lane.Pack(3, 2), BlockIDs: []uint32{12}},
	} {
		r.Parents = ParentsPresent
		tally.Add(r)
	}

	samples, err := Compare(context.Background(), rowStore(t, map[uint32][]lane.MapRow{11: mustRows(t, 3, 5, 6, 8)}), tally, 10)
	require.NoError(t, err)

	require.Equal(t, int64(2), tally.Counts[CoverCovered])
	require.Equal(t, int64(2), tally.Counts[CoverMissed])
	require.Equal(t, int64(2), tally.Counts[CoverNoRows])
	require.Equal(t, int64(1), tally.Counts[BlocksWithRows])
	require.Equal(t, int64(1), tally.Counts[BlocksBefore])
	require.Equal(t, int64(1), tally.Counts[BlocksGap])
	require.Equal(t, int64(1), tally.Counts[BlocksGapMined])
	require.Empty(t, tally.want, "positions are released block by block")

	require.ElementsMatch(t, []Sample{
		{Height: 101, BlockID: 11, Lane: 3, Position: 7, What: CoverMissed},
		{Height: 101, BlockID: 11, Lane: 4, Position: 5, What: CoverMissed},
		{Height: 102, BlockID: 12, What: BlocksGapMined},
	}, samples)
	require.Equal(t, int64(3), tally.Faults())
}

// A row source that hands over a lane's row failing its check (First above Last) gets that lane's
// queued positions counted as a fault, and the block's other lanes are still checked.
func TestCompareCountsALanesBadRowAndChecksTheOthers(t *testing.T) {
	tally := NewTally(NewChain([]Block{{ID: 11, Height: 101, MinedSet: true}}, 0))
	tally.Add(Record{Own: lane.Pack(3, 5), BlockIDs: []uint32{11}, Parents: ParentsPresent})
	tally.Add(Record{Own: lane.Pack(5, 1), BlockIDs: []uint32{11}, Parents: ParentsPresent})
	tally.Add(Record{Own: lane.Pack(5, 2), BlockIDs: []uint32{11}, Parents: ParentsPresent})

	src := fakeRows{11: append(mustRows(t, 3, 5), lane.MapRow{Lane: 5, First: 9, Last: 1, Tag: lane.RowTagRange})}

	samples, err := Compare(context.Background(), src, tally, 10)
	require.NoError(t, err)
	require.Equal(t, int64(2), tally.Counts[CoverBadRow])
	require.Equal(t, int64(1), tally.Counts[CoverCovered])
	require.Equal(t, []Sample{{Height: 101, BlockID: 11, Lane: 5, What: CoverBadRow}}, samples)
}

// A store that refuses a block's rows as failing their check is a fault the audit counts and goes
// past; a store that cannot read them stops the audit.
func TestCompareCountsRefusedRowsAndStopsOnAFailedRead(t *testing.T) {
	newTally := func() *Tally {
		tally := NewTally(testChain(0))
		tally.Add(Record{Own: lane.Pack(3, 5), BlockIDs: []uint32{11}, Parents: ParentsPresent})
		tally.Add(Record{Own: lane.Pack(4, 6), BlockIDs: []uint32{11}, Parents: ParentsPresent})
		tally.Add(Record{Own: lane.Pack(3, 2), BlockIDs: []uint32{12}, Parents: ParentsPresent})

		return tally
	}

	// Block 12 has no rows; after a block whose rows were refused, that is a gap.
	tally := newTally()
	src := rowStore(t, nil)
	storeBadRow(t, src, 11)

	samples, err := Compare(context.Background(), src, tally, 10)
	require.NoError(t, err)
	require.Equal(t, int64(1), tally.Counts[BlocksBadRows])
	require.Equal(t, int64(2), tally.Counts[CoverBadRow])
	require.Equal(t, int64(1), tally.Counts[CoverNoRows], "block 12 is still read")
	require.Equal(t, int64(1), tally.Counts[BlocksBefore])
	require.Equal(t, int64(1), tally.Counts[BlocksGap], "a block with refused rows has rows")
	require.Len(t, samples, 2)
	require.Contains(t, samples[0].Detail, "stored lane map row of block 11", "the store's reason")
	samples[0].Detail = ""
	require.Equal(t, []Sample{
		{Height: 101, BlockID: 11, What: BlocksBadRows},
		{Height: 102, BlockID: 12, What: BlocksGapMined},
	}, samples)
	require.Equal(t, int64(4), tally.Faults())

	// A store that cannot read at all stops the audit at the first block it reads.
	require.NoError(t, src.GetDB().Close())
	_, err = Compare(context.Background(), src, newTally(), 10)
	require.ErrorContains(t, err, "could not read the map rows of block ID 10")
}

func TestCompareKeepsAtMostMaxSamples(t *testing.T) {
	tally := NewTally(testChain(0))
	for p := uint64(1); p <= 5; p++ {
		tally.Add(Record{Own: lane.Pack(3, p), BlockIDs: []uint32{11}, Parents: ParentsPresent})
	}

	samples, err := Compare(context.Background(), rowStore(t, map[uint32][]lane.MapRow{11: mustRows(t, 4, 1)}), tally, 2)
	require.NoError(t, err)
	require.Len(t, samples, 2)
	require.Equal(t, int64(5), tally.Counts[CoverMissed])
}

// A genesis holding only the conversion's placeholder row does not start the blocks with rows, so a
// mined block without rows above it counts as from before shadow, not as a gap.
func TestCompareCountsAGenesisWithOnlyThePlaceholderRowAsWithoutRows(t *testing.T) {
	placeholder := mustRows(t, lane.BackfillLane, lane.BackfillSlotSentinel)
	chain := NewChain([]Block{{ID: 1, Height: 0}, {ID: 2, Height: 1, MinedSet: true}, {ID: 3, Height: 2, MinedSet: true}}, 0)

	tally := NewTally(chain)
	_, err := Compare(context.Background(), fakeRows{1: placeholder, 3: mustRows(t, 3, 1)}, tally, 10)
	require.NoError(t, err)
	require.Equal(t, map[Count]int64{BlocksBefore: 2, BlocksWithRows: 1}, tally.Counts)
	require.Zero(t, tally.Faults())

	gaps, err := tally.EmptySegmentGaps()
	require.NoError(t, err)
	require.Equal(t, []Gap{{What: BlocksBefore, N: 2}}, gaps)

	// Genesis with any other row starts them: block 1 is then a gap.
	tally = NewTally(chain)
	_, err = Compare(context.Background(), fakeRows{1: mustRows(t, lane.BackfillLane, lane.BackfillSlotSentinel, 2), 3: mustRows(t, 3, 1)}, tally, 10)
	require.NoError(t, err)
	require.Equal(t, int64(1), tally.Counts[BlocksGapMined])
}

// On a store whose conversion writes rows, a block holding only lane 254 or 255 rows below the first
// with lane 0 to 253 rows is from before shadow, so blocks without rows around it are too; on any
// other store it starts the blocks with rows, and a block without rows above it is a gap.
func TestCompareCountsBlocksHoldingOnlyConversionRowsAsBeforeShadow(t *testing.T) {
	chain := NewChain([]Block{
		{ID: 1, Height: 0}, {ID: 2, Height: 1, MinedSet: true}, {ID: 3, Height: 2, MinedSet: true},
		{ID: 4, Height: 3, MinedSet: true}, {ID: 5, Height: 4, MinedSet: true}, {ID: 6, Height: 5, MinedSet: true},
	}, 0)
	rows := fakeRows{
		2: mustRows(t, lane.BackfillLane, 2, 3),
		4: mustRows(t, lane.CoinbaseLane, 4),
		5: append(mustRows(t, lane.CoinbaseLane, 5), mustRows(t, 3, 1)...),
	}

	for _, tc := range []struct {
		writes bool
		want   map[Count]int64
	}{
		{true, map[Count]int64{BlocksBefore: 2, BlocksReservedOnly: 2, BlocksWithRows: 1, BlocksGapNothingQueued: 1}},
		{false, map[Count]int64{BlocksBefore: 1, BlocksWithRows: 3, BlocksGap: 2, BlocksGapMined: 2}},
	} {
		tally := NewTally(chain)
		tally.ConversionWrites = tc.writes

		_, err := Compare(context.Background(), rows, tally, 10)
		require.NoError(t, err)
		require.Equal(t, tc.want, tally.Counts, "conversion writes %v", tc.writes)
	}
}

// On a store whose conversion writes positions, a mined block without rows above the first with rows
// that nothing is queued against (mainnet's coinbase-only blocks from before lane 254) is numbered
// like one below; a queued position or an unfinished mined step keeps it a gap, as on other stores.
func TestCompareCountsAMinedBlockNothingIsQueuedAgainst(t *testing.T) {
	chain := NewChain([]Block{{ID: 21, Height: 0}, {ID: 22, Height: 1, MinedSet: true}, {ID: 23, Height: 2, MinedSet: true}, {ID: 24, Height: 3}}, 0)

	for _, tc := range []struct {
		name   string
		writes bool
		queued bool
		want   map[Count]int64
		faults int64
	}{
		{"conversion writes", true, false, map[Count]int64{BlocksGapNothingQueued: 1, BlocksGap: 1}, 0},
		{"conversion writes, a position queued", true, true, map[Count]int64{BlocksGap: 2, BlocksGapMined: 1, CoverNoRows: 1}, 1},
		{"conversion writes nothing", false, false, map[Count]int64{BlocksGap: 2, BlocksGapMined: 1}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tally := NewTally(chain)
			tally.ConversionWrites = tc.writes

			if tc.queued {
				tally.Add(Record{Own: lane.Pack(5, 9), BlockIDs: []uint32{23}, Parents: ParentsPresent})
			}

			_, err := Compare(context.Background(), fakeRows{22: mustRows(t, 3, 1)}, tally, 10)
			require.NoError(t, err)

			for _, c := range []Count{BlocksGapNothingQueued, BlocksGap, BlocksGapMined, CoverNoRows} {
				require.Equal(t, tc.want[c], tally.Counts[c], string(c))
			}

			require.Equal(t, tc.faults, tally.Faults())
		})
	}
}

// With --from-height set, a block below the walk may have rows, so blocks without rows before the
// first walked block with rows are not called "before the first with rows".
func TestCompareDoesNotJudgeBlocksBeforeRowsWhenTheWalkIsCut(t *testing.T) {
	cut, whole := NewTally(testChain(100)), NewTally(testChain(0))

	src := rowStore(t, nil)

	_, err := Compare(context.Background(), src, cut, 0)
	require.NoError(t, err)
	_, err = Compare(context.Background(), src, whole, 0)
	require.NoError(t, err)

	require.Equal(t, map[Count]int64{BlocksBeforeWalk: 3}, cut.Counts)
	require.Equal(t, map[Count]int64{BlocksBefore: 3}, whole.Counts)
}
