package audit

import (
	"bytes"
	"cmp"
	"testing"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lane/backfill"
	"github.com/stretchr/testify/require"
)

// testChain is main-chain blocks with IDs 10, 11 and 12 at heights 100 to 102.
func testChain(fromHeight uint32) *Chain {
	return NewChain([]Block{{ID: 10, Height: 100, MinedSet: true}, {ID: 11, Height: 101, MinedSet: true}, {ID: 12, Height: 102, MinedSet: true}}, fromHeight)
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
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// A walk from height 0 holds genesis, whose block ID is 0 too.
			tally := NewTally(NewChain(append([]Block{{ID: 0, Height: 0}}, testChain(0).Blocks...), 0))
			tc.record.Kind = "test"
			tc.record.Parents = ParentsPresent
			tally.Add(tc.record)

			require.Equal(t, map[Count]int64{tc.own: 1, tc.cover: 1, ParentsPresent: 1}, tally.Counts)
			require.Equal(t, map[string]int64{"test": 1}, tally.Kinds)
			require.Equal(t, tc.cover == CoverQueued, len(tally.want) == 1)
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
			tally.AddCoin(11, true, false, outside)

			require.Equal(t, int64(1)+map[bool]int64{true: 0, false: 1}[on], tally.Counts[OwnConversionLane])
			require.Equal(t, map[bool]int64{true: 1, false: 0}[on], tally.Counts[OwnConversionUnknown])
			require.Equal(t, int64(1), tally.Counts[OwnCoinbaseLane], "a duplicated coinbase naming its first block")
			require.Equal(t, map[bool]int64{true: 1, false: 0}[on], tally.Counts[CoinConversionOut])

			require.Equal(t, SlotPosition, tally.SpenderCount(lane.Pack(3, 7)))
			require.Equal(t, SlotPosition, tally.SpenderCount(inSegment))
			require.Equal(t, want(SlotConversionOut, SlotPosition), tally.SpenderCount(outside))
			require.Equal(t, want(SlotCoinbaseLane, SlotPosition), tally.SpenderCount(lane.CoinbasePosition(10)))

			require.Equal(t, ParentsPresent, tally.ParentCopyCount([]uint64{lane.Pack(3, 7), lane.CoinbasePosition(10), inSegment}))
			require.Equal(t, want(ParentsConversionOut, ParentsPresent), tally.ParentCopyCount([]uint64{lane.Pack(3, 7), outside}))
		})
	}
}

// Every numbering outcome but a kept position has a count, and only the store faults are faults.
func TestTallyCountsNumberingOutcomes(t *testing.T) {
	tally := NewTally(testChain(0))

	for o := backfill.Positioned; o <= backfill.SeededPastTip; o++ {
		tally.CountNumbering(o)
	}

	require.Len(t, tally.Counts, 7, "every outcome but Positioned")

	for o, c := range numberingCounts {
		require.Equal(t, int64(1), tally.Counts[c])
		require.Equal(t, o.Fault(), IsFault(c), "%s", c)
	}

	require.True(t, IsFault(NumberBinsUnreadable))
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
	}{
		{"mined on the main chain", 11, true, false, lane.Pack(3, 7), 11, ""},
		{"names no block yet", 11, false, false, lane.Pack(3, 7), 0, ""},
		{"block ID 0", 0, true, false, lane.Pack(3, 7), 0, ""},
		{"off the main chain", 99, true, false, lane.Pack(3, 7), 0, ""},
		{"conversion lane", 11, true, false, lane.Pack(lane.BackfillLane, 2), 11, ""},
		{"no position", 11, true, false, lane.None, 0, "none"},
		{"zero position part", 11, true, false, lane.Pack(3, 0), 0, "none"},
		{"coinbase naming its block", 11, true, true, lane.CoinbasePosition(11), 11, ""},
		{"duplicate coinbase naming the other block", 12, true, true, lane.CoinbasePosition(10), 10, ""},
		{"coinbase naming a block off the main chain", 11, true, true, lane.CoinbasePosition(99), 0, CoverCoinCoinbaseWrong},
		{"coinbase naming a later block", 10, true, true, lane.CoinbasePosition(11), 0, CoverCoinCoinbaseWrong},
		{"coinbase off the main chain naming a main-chain block", 99, true, true, lane.CoinbasePosition(11), 11, ""},
		{"coinbase in another lane", 11, true, true, lane.Pack(3, 7), 0, ""},
		{"coinbase lane past any block ID", 11, true, true, lane.Pack(lane.CoinbaseLane, 1<<40), 0, CoverCoinCoinbaseWrong},
		{"coinbase lane on a non-coinbase", 11, true, false, lane.CoinbasePosition(11), 0, CoverCoinNotCB},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tally := NewTally(NewChain(append([]Block{{ID: 0, Height: 0}}, testChain(0).Blocks...), 0))
			tally.AddCoin(tc.blockID, tc.mined, tc.coinbase, tc.own)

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

// A coinbase coin naming a block the walk did not reach is not judged on a walk cut by
// --from-height, since that block may be below the walk.
func TestTallyDoesNotJudgeACoinbaseCoinNamingABlockBelowTheWalk(t *testing.T) {
	tally := NewTally(testChain(101))
	tally.AddCoin(12, true, true, lane.CoinbasePosition(5))

	require.Equal(t, map[Count]int64{CoverCoinSkipped: 1}, tally.Counts)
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
	tally.AddCoin(11, true, true, lane.Pack(lane.CoinbaseLane, 1<<40)) // a position past any block ID

	var out bytes.Buffer
	require.NoError(t, tally.Report(&out, []Sample{
		{Height: 101, BlockID: 11, Lane: 3, Position: 9, What: CoverMissed},
		{Height: 101, BlockID: 11, Lane: 5, What: CoverBadRow},
		{Height: 102, BlockID: 12, What: BlocksGapMined},
	}))

	text := out.String()
	require.Contains(t, text, "scope: aerospike partitions 0-4095")
	require.Contains(t, text, string(SlotCheckpoint))
	require.Contains(t, text, "height 101 (block ID 11) lane 3 position 9")
	require.Contains(t, text, "height 101 (block ID 11) lane 5: "+string(CoverBadRow))
	require.Contains(t, text, "height 102 (block ID 12): "+string(BlocksGapMined))
	require.Contains(t, text, "coinbase coin whose lane 254 position names no block ID")
	require.Contains(t, text, "faults: 3")
	require.Equal(t, int64(3), tally.Faults())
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
	held := map[int][]uint64{0: {lane.Pack(3, 5), lane.Pack(3, 6)}, 1: nil}
	positions := func(i int) ([]uint64, error) { return held[i], nil }

	for _, c := range []struct {
		entries []uint64
		want    Count
	}{
		{[]uint64{lane.Pack(3, 6)}, ParentsSampleMatch},
		{[]uint64{lane.Pack(3, 6), lane.Pack(1, 1)}, ParentsSampleUnchecked},
		{[]uint64{lane.Pack(3, 7), lane.Pack(1, 1)}, ParentsSampleWrong},
	} {
		got, err := JudgeParentSample(c.entries, positions)
		require.NoError(t, err)
		require.Equal(t, c.want, got, "%v", c.entries)
	}

	_, err := JudgeParentSample([]uint64{lane.Pack(3, 6)}, func(int) ([]uint64, error) { return nil, errors.NewStorageError("gone") })
	require.ErrorContains(t, err, "gone")

	require.Equal(t, ParentsUncounted, ParentCopy(1, 2, false))
	require.Equal(t, ParentsMalformed, ParentCopy(1, 2, true))
	require.Equal(t, ParentsPresent, ParentCopy(2, 2, true))

	sampler := NewSampler(2)
	require.Equal(t, []bool{true, true, false}, []bool{sampler.Take(), sampler.Take(), sampler.Take()})
	require.False(t, NewSampler(-1).Take())
	require.False(t, (*Sampler)(nil).Take())
}
