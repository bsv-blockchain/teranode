package audit

import (
	"bytes"
	"cmp"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lane/backfill"
	"github.com/stretchr/testify/require"
)

// testChain is main-chain blocks with IDs 10, 11 and 12 at heights 100 to 102, those at or above
// fromHeight, as a walk from there holds them.
func testChain(fromHeight uint32) *Chain {
	blocks := []Block{{ID: 10, Height: 100, MinedSet: true}, {ID: 11, Height: 101, MinedSet: true}, {ID: 12, Height: 102, MinedSet: true}}
	blocks = slices.DeleteFunc(blocks, func(b Block) bool { return b.Height < fromHeight })

	return NewChain(blocks, fromHeight)
}

// Each record lands in one own-position count and one rows-check count; only a record that can be
// checked is queued against a block.
func TestTallyClassifiesARecord(t *testing.T) {
	cases := []struct {
		name   string
		record Record
		own    Count
		cover  Count
	}{
		{"no position", Record{Own: lane.None, BlockIDs: []uint32{11}}, OwnNone, CoverNoOwn},
		{"zero position part", Record{Own: lane.Pack(3, 0), BlockIDs: []uint32{11}}, OwnInvalid, CoverNoOwn},
		{"mined on the main chain", Record{Own: lane.Pack(3, 7), BlockIDs: []uint32{11}}, OwnLane, CoverQueued},
		{"unmined", Record{Own: lane.Pack(3, 7)}, OwnLane, CoverUnmined},
		{"mined off the main chain", Record{Own: lane.Pack(3, 7), BlockIDs: []uint32{99}}, OwnLane, CoverOffMain},
		{"seeded at block ID 0", Record{Own: lane.Pack(3, 7), BlockIDs: []uint32{0}}, OwnLane, CoverBlockZero},
		{"seeded and mined in a walked block", Record{Own: lane.Pack(3, 7), BlockIDs: []uint32{0, 11}}, OwnLane, CoverQueued},
		{"conversion lane", Record{Own: lane.Pack(lane.BackfillLane, 2), BlockIDs: []uint32{11}}, OwnConversionLane, CoverQueued},
		{"coinbase at its block", Record{Coinbase: true, Own: lane.CoinbasePosition(11), BlockIDs: []uint32{11}}, OwnCoinbaseLane, CoverQueued},
		{"coinbase naming another block", Record{Coinbase: true, Own: lane.CoinbasePosition(11), BlockIDs: []uint32{12}}, OwnCoinbaseLaneWrong, CoverNoOwn},
		{"coinbase lane on a non-coinbase", Record{Own: lane.CoinbasePosition(11), BlockIDs: []uint32{11}}, OwnCoinbaseLaneNotCB, CoverNoOwn},
		{"coinbase in another lane", Record{Coinbase: true, Own: lane.Pack(3, 7), BlockIDs: []uint32{11}}, OwnCoinbaseElsewhere, CoverCoinbase},
		{"coinbase in another lane, checked where the conversion repairs rows", Record{Coinbase: true, Own: lane.Pack(3, 7), BlockIDs: []uint32{11}}, OwnCoinbaseElsewhere, CoverQueued},
		// A seeded row names block ID 0 and its height; the conversion numbers it in that height's block.
		{"seeded coinbase in lane 254 at its height's block", Record{Coinbase: true, Own: lane.CoinbasePosition(11), BlockIDs: []uint32{0}, Height: 101}, OwnCoinbaseLane, CoverQueued},
		{"seeded coinbase in lane 254 at its height's block, checked where the conversion repairs rows", Record{Coinbase: true, Own: lane.CoinbasePosition(11), BlockIDs: []uint32{0}, Height: 101}, OwnCoinbaseLane, CoverQueued},
		{"seeded coinbase in lane 254 naming another height's block", Record{Coinbase: true, Own: lane.CoinbasePosition(12), BlockIDs: []uint32{0}, Height: 101}, OwnCoinbaseLaneWrong, CoverNoOwn},
		{"seeded coinbase in lane 254 naming another height's block, checked where the conversion repairs rows", Record{Coinbase: true, Own: lane.CoinbasePosition(12), BlockIDs: []uint32{0}, Height: 101}, OwnCoinbaseLaneWrong, CoverNoOwn},
		{"seeded coinbase in lane 254 below the walk", Record{Coinbase: true, Own: lane.CoinbasePosition(11), BlockIDs: []uint32{0}, Height: 101}, OwnCoinbaseLane, CoverBelowWalk},
		{"seeded coinbase in lane 254 below the walk, checked where the conversion repairs rows", Record{Coinbase: true, Own: lane.CoinbasePosition(11), BlockIDs: []uint32{0}, Height: 101}, OwnCoinbaseLane, CoverBelowWalk},
		{"seeded coinbase in lane 254 past the tip", Record{Coinbase: true, Own: lane.CoinbasePosition(11), BlockIDs: []uint32{0}, Height: 200}, OwnCoinbaseLaneWrong, CoverNoOwn},
		{"seeded coinbase in lane 254 below the walk, past any block ID", Record{Coinbase: true, Own: lane.Pack(lane.CoinbaseLane, 1<<40), BlockIDs: []uint32{0}, Height: 101}, OwnCoinbaseLaneWrong, CoverNoOwn},
		{"seeded coinbase in lane 254 below the walk, naming a walked block", Record{Coinbase: true, Own: lane.CoinbasePosition(12), BlockIDs: []uint32{0}, Height: 101}, OwnCoinbaseLaneWrong, CoverNoOwn},
		{"seeded in lane 255", Record{Own: lane.Pack(lane.BackfillLane, 2), BlockIDs: []uint32{0}, Height: 101}, OwnConversionLane, CoverBlockZero},
		{"seeded in lane 255, checked where the conversion repairs rows", Record{Own: lane.Pack(lane.BackfillLane, 2), BlockIDs: []uint32{0}, Height: 101}, OwnConversionLane, CoverQueued},
		{"seeded in lane 3, where the conversion repairs rows", Record{Own: lane.Pack(3, 7), BlockIDs: []uint32{0}, Height: 101}, OwnLane, CoverBlockZero},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// A walk from height 0 holds genesis, whose block ID is 0 too.
			chain := NewChain(append([]Block{{ID: 0, Height: 0}}, testChain(0).Blocks...), 0)
			if strings.Contains(tc.name, "below the walk") {
				chain = testChain(102)
			}

			tally := NewTally(chain)
			tally.ConversionWrites = strings.Contains(tc.name, "where the conversion repairs rows")
			tc.record.Kind = "test"
			tc.record.Parents = ParentsPresent
			tally.Add(tc.record)

			require.Equal(t, map[Count]int64{tc.own: 1, tc.cover: 1, ParentsPresent: 1}, tally.Counts)
			require.Equal(t, map[string]int64{"test": 1}, tally.Kinds)
			require.Equal(t, tc.cover == CoverQueued, len(tally.want) == 1)
			if tc.cover == CoverQueued && tc.record.Height > 0 {
				require.Contains(t, tally.want, uint32(11), "a seeded row is checked against its height's block")
			}
		})
	}
}

// With the recorded segments given, lane 255 may hold only their positions, a spent slot never
// lane 254, and the 2010 coinbases' lane 254 positions stay accepted. Without them nothing changes.
func TestTallyChecksTheReservedLanesAgainstTheSegments(t *testing.T) {
	inSegment, outside := lane.Pack(lane.BackfillLane, 5), lane.Pack(lane.BackfillLane, 11)

	checked := testChain(0)
	checked.Namespace = &Namespace{Segments: []lane.ConversionSegment{{ID: 1, First: 2, PrefixLast: 8, Last: 10}}}

	for name, chain := range map[string]*Chain{"checked": checked, "unchecked": testChain(0)} {
		t.Run(name, func(t *testing.T) {
			on := chain.Namespace != nil
			want := func(fault, ok Count) Count {
				if on {
					return fault
				}

				return ok
			}

			tally := NewTally(chain)
			tally.Add(Record{Kind: "test", Own: inSegment, BlockIDs: []uint32{11}, Parents: ParentsPresent})
			tally.Add(Record{Kind: "test", Own: outside, BlockIDs: []uint32{11}, Parents: ParentsPresent})
			tally.Add(Record{Kind: "test", Coinbase: true, Own: lane.CoinbasePosition(10), BlockIDs: []uint32{10, 11}, Parents: ParentsNotApplicable})
			tally.AddCoin(11, 101, true, false, outside)

			require.Equal(t, int64(1)+map[bool]int64{true: 0, false: 1}[on], tally.Counts[OwnConversionLane])
			require.Equal(t, map[bool]int64{true: 1, false: 0}[on], tally.Counts[OwnConversionUnknown])
			require.Equal(t, int64(1), tally.Counts[OwnCoinbaseLane], "a duplicated coinbase naming its first block")
			require.Equal(t, map[bool]int64{true: 1, false: 0}[on], tally.Counts[CoinConversionOut])

			coinbase := NewTally(chain)
			coinbase.Add(Record{Kind: "test", Coinbase: true, Own: outside, BlockIDs: []uint32{11}, Parents: ParentsNotApplicable})
			require.Equal(t, int64(1), coinbase.Counts[want(OwnConversionUnknown, OwnCoinbaseElsewhere)], "a coinbase in lane 255 outside every segment")

			require.Equal(t, SlotPosition, tally.SpenderCount(lane.Pack(3, 7)))
			require.Equal(t, SlotPosition, tally.SpenderCount(inSegment))
			require.Equal(t, SlotPosition, tally.SpenderCount(lane.Pack(lane.BackfillLane, 2)), "the segment's first position")
			require.Equal(t, SlotPosition, tally.SpenderCount(lane.Pack(lane.BackfillLane, 10)), "the segment's last position")
			require.Equal(t, want(SlotConversionOut, SlotPosition), tally.SpenderCount(outside))
			require.Equal(t, want(SlotCoinbaseLane, SlotPosition), tally.SpenderCount(lane.CoinbasePosition(10)))

			require.Equal(t, ParentsPresent, tally.ParentCopyCount([]uint64{lane.Pack(3, 7), lane.CoinbasePosition(10), inSegment}))
			require.Equal(t, want(ParentsConversionOut, ParentsPresent), tally.ParentCopyCount([]uint64{lane.Pack(3, 7), outside}))

			// The conversion marker the fill writes for a parent pruned before the conversion is in no
			// segment, and is counted so the conversion checks the genesis row that covers it.
			marker := lane.Pack(lane.BackfillLane, lane.BackfillSlotSentinel)
			require.Zero(t, tally.Counts[ParentsConversionMarker])
			require.Equal(t, ParentsPresent, tally.ParentCopyCount([]uint64{lane.Pack(3, 7), marker, marker}))
			require.Equal(t, int64(1), tally.Counts[ParentsConversionMarker], "once per copy")
			require.Equal(t, want(ParentsConversionOut, ParentsPresent), tally.ParentCopyCount([]uint64{marker, outside}))
		})
	}
}

// Every numbering outcome but a kept position has a count, and only the store faults are faults.
func TestTallyCountsNumberingOutcomes(t *testing.T) {
	tally := NewTally(testChain(0))
	tally.ConversionWrites = true

	for o := backfill.Positioned; o <= backfill.CoinbaseOffMain; o++ {
		tally.CountNumbering(o, 1)
	}

	require.Len(t, tally.Counts, 8, "every outcome but Positioned")

	for o, c := range numberingCounts {
		require.Equal(t, int64(1), tally.Counts[c])
		require.Equal(t, o.Fault(), IsFault(c), "%s", c)
	}

	require.True(t, IsFault(NumberBinsUnreadable))

	// A store whose conversion writes no coinbase position (Aerospike) counts an unplaced coinbase as
	// it always did.
	readOnly := NewTally(testChain(0))
	readOnly.CountNumbering(backfill.CoinbaseOffMain, 1)
	require.Equal(t, map[Count]int64{NumberCoinbase: 1}, readOnly.Counts)
}

// A coin is queued against the block it names, or for a coinbase in lane 254 the block its position
// names; a coin naming no walked main-chain block, or a coinbase outside lane 254, is not checked.
func TestTallyQueuesACoinAtTheBlockItsRowsMustListItIn(t *testing.T) {
	cases := []struct {
		name     string
		blockID  uint32
		mined    bool
		coinbase bool
		own      uint64
		queuedAt uint32 // 0 when not queued
		skipped  Count  // the count a coin that is not queued lands in
		from     uint32 // --from-height of the walk
	}{
		{"mined on the main chain", 11, true, false, lane.Pack(3, 7), 11, "", 0},
		{"names no block yet", 11, false, false, lane.Pack(3, 7), 0, "", 0},
		{"block ID 0", 0, true, false, lane.Pack(3, 7), 0, "", 0},
		{"off the main chain", 99, true, false, lane.Pack(3, 7), 0, "", 0},
		{"conversion lane", 11, true, false, lane.Pack(lane.BackfillLane, 2), 11, "", 0},
		{"no position", 11, true, false, lane.None, 0, "none", 0},
		{"zero position part", 11, true, false, lane.Pack(3, 0), 0, "none", 0},
		{"coinbase naming its block", 11, true, true, lane.CoinbasePosition(11), 11, "", 0},
		{"duplicate coinbase naming the other block", 12, true, true, lane.CoinbasePosition(10), 10, "", 0},
		{"coinbase naming a block off the main chain", 11, true, true, lane.CoinbasePosition(99), 0, CoverCoinCoinbaseWrong, 0},
		{"coinbase naming a later block", 10, true, true, lane.CoinbasePosition(11), 0, CoverCoinCoinbaseWrong, 0},
		{"coinbase off the main chain naming a main-chain block", 99, true, true, lane.CoinbasePosition(11), 11, "", 0},
		{"coinbase in another lane", 11, true, true, lane.Pack(3, 7), 0, "", 0},
		{"coinbase lane past any block ID", 11, true, true, lane.Pack(lane.CoinbaseLane, 1<<40), 0, CoverCoinCoinbaseWrong, 0},
		{"coinbase lane on a non-coinbase", 11, true, false, lane.CoinbasePosition(11), 0, CoverCoinNotCB, 0},
		{"coinbase naming a block below a cut walk", 12, true, true, lane.CoinbasePosition(5), 0, "", 101},
		// A seeded coin names block ID 0 and height 101, block 11's.
		{"seeded coinbase naming its height's block", 0, true, true, lane.CoinbasePosition(11), 11, "", 0},
		{"seeded coinbase naming another height's block", 0, true, true, lane.CoinbasePosition(12), 0, CoverCoinCoinbaseWrong, 0},
		{"seeded coinbase naming its height's block, below the walk", 0, true, true, lane.CoinbasePosition(11), 0, "", 102},
		{"seeded coinbase naming its height's block, below the walk, where the conversion writes", 0, true, true, lane.CoinbasePosition(11), 0, "", 102},
		{"seeded coinbase naming an earlier block", 0, true, true, lane.CoinbasePosition(10), 0, CoverCoinCoinbaseWrong, 0},
		{"seeded coinbase past any block ID, below the walk", 0, true, true, lane.Pack(lane.CoinbaseLane, 1<<40), 0, CoverCoinCoinbaseWrong, 102},
		{"seeded coinbase naming a walked block, below the walk", 0, true, true, lane.CoinbasePosition(12), 0, CoverCoinCoinbaseWrong, 102},
		{"seeded coinbase naming a walked block, past the tip", 0, true, true, lane.CoinbasePosition(12), 0, CoverCoinCoinbaseWrong, 102},
		{"seeded in lane 255", 0, true, false, lane.Pack(lane.BackfillLane, 2), 0, "", 0},
		{"seeded coinbase naming its height's block, where the conversion writes", 0, true, true, lane.CoinbasePosition(11), 11, "", 0},
		{"seeded coinbase naming a later block, where the conversion writes", 0, true, true, lane.CoinbasePosition(12), 0, CoverCoinCoinbaseWrong, 0},
		{"seeded in lane 255, where the conversion writes", 0, true, false, lane.Pack(lane.BackfillLane, 2), 11, "", 0},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			chain := NewChain(append([]Block{{ID: 0, Height: 0}}, testChain(0).Blocks...), 0)
			if tc.from > 0 {
				// A walk cut by --from-height cannot judge a named block it did not reach.
				chain = testChain(tc.from)
			}

			tally := NewTally(chain)
			tally.ConversionWrites = strings.Contains(tc.name, "where the conversion writes")

			height := uint32(0)
			if tc.mined {
				height = 101
			}

			if strings.Contains(tc.name, "past the tip") {
				height = 200
			}

			tally.AddCoin(tc.blockID, height, tc.mined, tc.coinbase, tc.own)

			if tc.skipped == "none" {
				require.Empty(t, tally.Counts)
				require.Empty(t, tally.want)

				return
			}

			if tc.queuedAt == 0 {
				skipped := cmp.Or(tc.skipped, CoverCoinSkipped)
				require.Equal(t, map[Count]int64{skipped: 1}, tally.Counts)
				require.Equal(t, IsFault(skipped), tally.Faults() == 1)
				require.Empty(t, tally.want)

				return
			}

			l, position := lane.Unpack(tc.own)

			require.Equal(t, map[Count]int64{CoverCoinQueued: 1}, tally.Counts)
			require.Len(t, tally.want, 1)
			require.True(t, tally.want[tc.queuedAt][l].Contains(position))
		})
	}
}

// A block the walk did not reach may be a main-chain block below --from-height, so a record mined
// there is not called off the main chain.
func TestTallyDoesNotJudgeBlocksBelowTheWalk(t *testing.T) {
	tally := NewTally(testChain(101))
	tally.Add(Record{Own: lane.Pack(3, 7), BlockIDs: []uint32{5}, Parents: ParentsMissing})

	require.Equal(t, int64(1), tally.Counts[CoverBelowWalk])
	require.Zero(t, tally.Counts[CoverOffMain])
}

// A duplicate coinbase (BIP30) sits in two main-chain blocks, but only the block its position names
// lists it.
func TestTallyQueuesADuplicateCoinbaseAtItsOwnBlockOnly(t *testing.T) {
	tally := NewTally(testChain(0))
	tally.Add(Record{Coinbase: true, Own: lane.CoinbasePosition(10), BlockIDs: []uint32{10, 12}, Parents: ParentsNotApplicable})

	require.Len(t, tally.want, 1)
	require.True(t, tally.want[10][lane.CoinbaseLane].Contains(10))
}

func TestMergeAddsCountsKindsLanesAndPositions(t *testing.T) {
	a, b := NewTally(testChain(0)), NewTally(testChain(0))
	a.Add(Record{Kind: "x", Own: lane.Pack(3, 7), BlockIDs: []uint32{11}, Parents: ParentsPresent})
	b.Add(Record{Kind: "x", Own: lane.Pack(3, 8), BlockIDs: []uint32{11}, Parents: ParentsPresent})
	b.Add(Record{Kind: "y", Own: lane.Pack(4, 1), BlockIDs: []uint32{12}, Parents: ParentsMissing})
	b.Inc(SlotEmpty, 2)
	b.Scope = []string{"b"}

	a.Merge(b)

	require.Equal(t, map[string]int64{"x": 2, "y": 1}, a.Kinds)
	require.Equal(t, map[uint8]int64{3: 2, 4: 1}, a.Lanes)
	require.Equal(t, int64(2), a.Counts[SlotEmpty])
	require.Equal(t, int64(3), a.Counts[CoverQueued])
	require.ElementsMatch(t, []uint64{7, 8}, a.want[11][3].ToArray())
	require.ElementsMatch(t, []uint64{1}, a.want[12][4].ToArray())
	require.Equal(t, []string{"b"}, a.Scope)
}

// The report prints every count it has, the faults total, and the samples.
func TestReportListsCountsFaultsAndSamples(t *testing.T) {
	tally := NewTally(testChain(0))
	tally.Scope = []string{"aerospike partitions 0-4095"}
	tally.Add(Record{Kind: "master", Own: lane.Pack(3, 0), Parents: ParentsMalformed})
	tally.Inc(SlotCheckpoint, 4)
	tally.AddCoin(11, 101, true, true, lane.Pack(lane.CoinbaseLane, 1<<40)) // a position past any block ID

	// Two failed reads: the report counts both and names one, which a merge keeps.
	failed := NewTally(testChain(0))
	failed.ReadFailed(PageMasterUnread, errors.NewStorageError("first\ntimeout"))
	failed.ReadFailed(ParentsSampleUnread, errors.NewStorageError("second timeout"))
	tally.Merge(failed)

	var out bytes.Buffer
	require.NoError(t, tally.Report(&out, []Sample{
		{Height: 101, BlockID: 11, Lane: 3, Position: 9, What: CoverMissed},
		{Height: 101, BlockID: 11, Lane: 5, What: CoverBadRow},
		{Height: 102, BlockID: 12, What: BlocksGapMined},
		{Height: 103, BlockID: 13, What: BlocksBadRows, Detail: "lane 3 map row\nruns backwards"},
	}))

	text := out.String()
	require.Contains(t, text, "scope: aerospike partitions 0-4095")
	require.Contains(t, text, string(SlotCheckpoint))
	require.Contains(t, text, "height 101 (block ID 11) lane 3 position 9")
	require.Contains(t, text, "height 101 (block ID 11) lane 5: "+string(CoverBadRow))
	require.Contains(t, text, "height 102 (block ID 12): "+string(BlocksGapMined))
	require.Contains(t, text, "height 103 (block ID 13): "+string(BlocksBadRows)+": lane 3 map row runs backwards\n", "the store's reason is one line")
	require.Contains(t, text, "coinbase coin whose lane 254 position names no block ID")
	require.Contains(t, text, "faults: 3")
	require.Equal(t, int64(3), tally.Faults())
	require.Regexp(t, "incomplete: 2 reads failed, one of them: [^\n]*first timeout", text)
	require.Equal(t, int64(2), tally.Incomplete())
	require.True(t, IsReadFailure(PageMasterUnread))
	require.True(t, IsReadFailure(ParentsSampleUnread))
	require.False(t, IsReadFailure(OwnNone))

	// The report prints only the counts reportOrder lists, so it lists every Count this package declares.
	listed := map[Count]bool{}
	for _, c := range reportOrder {
		listed[c] = true
	}

	for _, c := range declaredCounts(t) {
		require.True(t, listed[c], "reportOrder misses %q", c)
	}
}

// declaredCounts reads every constant of type Count from this package's source.
func declaredCounts(t *testing.T) []Count {
	files, err := filepath.Glob("*.go")
	require.NoError(t, err)

	var counts []Count

	fset := token.NewFileSet()

	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}

		f, err := parser.ParseFile(fset, name, nil, 0)
		require.NoError(t, err)

		for _, decl := range f.Decls {
			gen, ok := decl.(*ast.GenDecl)
			if !ok || gen.Tok != token.CONST {
				continue
			}

			for _, spec := range gen.Specs {
				vs := spec.(*ast.ValueSpec)
				if typ, ok := vs.Type.(*ast.Ident); !ok || typ.Name != "Count" {
					continue
				}

				for _, v := range vs.Values {
					lit, ok := v.(*ast.BasicLit)
					require.True(t, ok, "a Count constant is a string literal")

					s, err := strconv.Unquote(lit.Value)
					require.NoError(t, err)

					counts = append(counts, Count(s))
				}
			}
		}
	}

	require.NotEmpty(t, counts)

	return counts
}

// A chain's blocks are in rising height whatever order they are given in.
func TestNewChainOrdersBlocksByHeight(t *testing.T) {
	blocks := testChain(0).Blocks
	reversed := []Block{blocks[2], blocks[1], blocks[0]}

	require.Equal(t, blocks, NewChain(reversed, 0).Blocks)
	require.Equal(t, blocks[2], reversed[0], "the caller's slice is left as it was")
}

// A sampled copy is wrong on the first entry its parent does not hold, unchecked when a parent has
// no position left, and a failed read stops the judgement. Only a sampler's turns are sampled.
func TestJudgeParentSample(t *testing.T) {
	held := map[int][]uint64{0: {lane.Pack(3, 5), lane.Pack(3, 6)}, 1: nil, 2: {lane.Pack(3, 9)}}
	positions := func(i int) ([]uint64, error) { return held[i], nil }

	for _, c := range []struct {
		entries []uint64
		want    Count
	}{
		{[]uint64{lane.Pack(3, 6)}, ParentsSampleMatch},
		{[]uint64{lane.Pack(3, 6), lane.Pack(1, 1)}, ParentsSampleUnchecked},
		{[]uint64{lane.Pack(3, 7), lane.Pack(1, 1)}, ParentsSampleWrong},
		{[]uint64{lane.Pack(3, 6), lane.Pack(1, 1), lane.Pack(3, 8)}, ParentsSampleWrong}, // an unchecked parent before a wrong entry
		// The conversion marker for a pruned parent, which has no record: unchecked, and a wrong
		// entry beside it is still found.
		{[]uint64{lane.Pack(3, 6), lane.Pack(lane.BackfillLane, lane.BackfillSlotSentinel)}, ParentsSampleUnchecked},
		{[]uint64{lane.Pack(3, 7), lane.Pack(lane.BackfillLane, lane.BackfillSlotSentinel)}, ParentsSampleWrong},
	} {
		got, err := JudgeParentSample(NewTally(testChain(0)), c.entries, positions)
		require.NoError(t, err)
		require.Equal(t, c.want, got, "%v", c.entries)
	}

	_, err := JudgeParentSample(NewTally(testChain(0)), []uint64{lane.Pack(3, 6)}, func(int) ([]uint64, error) { return nil, errors.NewStorageError("gone") })
	require.ErrorContains(t, err, "gone")

	// A read that fails ends the sample unread and keeps its error, so no later parent is read,
	// unless an entry before it was already wrong.
	for _, c := range []struct {
		entries []uint64
		want    Count
		reads   int
	}{
		{[]uint64{lane.Pack(3, 6), lane.Pack(1, 1), lane.Pack(3, 9)}, ParentsSampleUnread, 2},
		{[]uint64{lane.Pack(3, 7), lane.Pack(1, 1)}, ParentsSampleWrong, 1},
	} {
		reads := 0
		failing := func(i int) ([]uint64, error) {
			reads++
			if i == 1 {
				return nil, &ReadError{Err: errors.NewStorageError("timed out")}
			}

			return held[i], nil
		}

		tally := NewTally(testChain(0))
		got, err := JudgeParentSample(tally, c.entries, failing)
		require.NoError(t, err)
		require.Equal(t, c.want, got, "%v", c.entries)
		require.Equal(t, c.reads, reads, "%v", c.entries)
		require.Equal(t, c.want == ParentsSampleUnread, strings.Contains(tally.ReadFailure, "timed out"), "%v", c.entries)
		require.Empty(t, tally.Counts, "the caller counts the sample")
	}

	require.Equal(t, ParentsUncounted, ParentCopy(1, 2, false))
	require.Equal(t, ParentsMalformed, ParentCopy(1, 2, true))
	require.Equal(t, ParentsPresent, ParentCopy(2, 2, true))

	sampler := NewSampler(2)
	require.Equal(t, []bool{true, true, false}, []bool{sampler.Take(), sampler.Take(), sampler.Take()})
	require.False(t, NewSampler(-1).Take())
	require.False(t, (*Sampler)(nil).Take())

	stopped := NewSampler(2)
	stopped.Stop()
	require.False(t, stopped.Take())
}
