package audit

import (
	"maps"
	"slices"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/stretchr/testify/require"
)

// coveredTally is a store synced at shadow with nothing to fill: every count it holds is one an
// empty segment accepts, and genesis is the one block below the first with rows.
func coveredTally(fromHeight uint32) *Tally {
	t := NewTally(NewChain([]Block{{ID: 1, Height: 0}, {ID: 2, Height: 1, MinedSet: true}}, fromHeight))
	for c := range emptySegmentAccepts {
		t.Counts[c] = 3
	}

	t.Counts[BlocksBefore] = 1

	return t
}

// Completion accepts only the listed counts; any other count, a second block without rows below
// the first with rows, or a transaction record whose own position is in lane 255 blocks it.
func TestEmptySegmentGaps(t *testing.T) {
	accepted := []Count{
		OwnLane, OwnCoinbaseLane, ParentsNotApplicable, ParentsPresent, ParentsUncounted,
		ParentsSampleMatch, ParentsSampleUnchecked, SlotPosition, SlotCheckpoint, SlotFrozen,
		PageWithOwn, PageWithoutOwn, PageNoMaster, CoinWithPosition, JournalWithPosition,
		CoverUnmined, CoverOffMain, CoverQueued, CoverCovered, CoverCoinQueued, CoverCoinSkipped,
		BlocksWithRows, SlotConversionMarker, ParentsConversionMarker, ParentsNotNeededBodyless,
	}
	require.ElementsMatch(t, accepted, slices.Collect(maps.Keys(emptySegmentAccepts)), "the accepted set is pinned")

	gaps, err := coveredTally(0).EmptySegmentGaps()
	require.NoError(t, err)
	require.Empty(t, gaps)

	refused := []Count{
		OwnNone, OwnInvalid, OwnCoinbaseLaneWrong, OwnCoinbaseLaneNotCB, OwnCoinbaseElsewhere,
		OwnConversionLane, ParentsMissing, ParentsMalformed, ParentsSampleWrong,
		SlotEmpty, SlotInvalid, SlotUnreadable, PageOwnWrong, PageInvalidOwn, OwedMoves, Unrecognised,
		CoverCoinNotCB, CoverCoinCoinbaseWrong, CoverBadRow, BlocksBadRows,
		ParentsSampleUnread, PageMasterUnread, BlockIDsUnreadable,
		CoinWithoutPosition, CoinInvalid, JournalWithoutPosition, JournalInvalid,
		CoverNoOwn, CoverBlockZero, CoverCoinbase, CoverBelowWalk, CoverNoRows, CoverMissed,
		BlocksBeforeWalk, BlocksGap, BlocksGapMined,
	}

	for _, c := range refused {
		tally := coveredTally(0)
		tally.Counts[c] = 2

		gaps, err := tally.EmptySegmentGaps()
		require.NoError(t, err)
		require.Equal(t, []Gap{{What: c, N: 2}}, gaps, string(c))
	}

	tally := coveredTally(0)
	tally.Counts[BlocksBefore] = 2
	gaps, err = tally.EmptySegmentGaps()
	require.NoError(t, err)
	require.Equal(t, []Gap{{What: BlocksBefore, N: 2}}, gaps, "a block other than genesis without rows")

	tally = coveredTally(0)
	tally.Counts[OwnNone] = 0
	gaps, err = tally.EmptySegmentGaps()
	require.NoError(t, err)
	require.Empty(t, gaps, "a refused count at zero is no gap")

	_, err = coveredTally(1).EmptySegmentGaps()
	require.Error(t, err, "a walk that skipped blocks checked nothing below them")

	// A store whose conversion writes positions also accepts what that conversion leaves; a lane 255
	// position only when the chain carries the recorded segments.
	require.ElementsMatch(t, []Count{OwnConversionLane, OwnCoinbaseElsewhere, ParentsNoInputs, BlocksBefore, BlocksReservedOnly, BlocksGapNothingQueued},
		slices.Collect(maps.Keys(conversionWritesAccepts)), "the accepted set is pinned")

	for _, c := range slices.Collect(maps.Keys(conversionWritesAccepts)) {
		for _, writes := range []bool{false, true} {
			for _, namespace := range []bool{false, true} {
				tally := coveredTally(0)
				tally.ConversionWrites = writes
				tally.Counts[c] = 2

				if namespace {
					tally.chain.Namespace = &Namespace{}
				}

				gaps, err := tally.EmptySegmentGaps()
				require.NoError(t, err)

				if writes && (c != OwnConversionLane || namespace) {
					require.Empty(t, gaps, "%s, namespace %v", c, namespace)
				} else {
					require.Equal(t, []Gap{{What: c, N: 2}}, gaps, "%s, writes %v, namespace %v", c, writes, namespace)
				}
			}
		}
	}

	tally = coveredTally(0)
	tally.ConversionWrites = true
	tally.Counts[ParentsMissing] = 1
	gaps, err = tally.EmptySegmentGaps()
	require.NoError(t, err)
	require.Equal(t, []Gap{{What: ParentsMissing, N: 1}}, gaps, "a copy that could be built still blocks completion")
}

// The digest covers the segment and every count but the parent-copy sample's, kind, lane and scope
// line, in a fixed order, so the same frozen store gives the same digest however its workers' tallies merged.
func TestTallyDigest(t *testing.T) {
	seg := lane.ConversionSegment{ID: 1, First: 2, PrefixLast: 1, Last: 1, SourceTipBlockID: 7, SourceTipHash: chainhash.Hash{7}, ManifestDigest: chainhash.Hash{9}}

	build := func(scope ...string) *Tally {
		tally := coveredTally(0)
		tally.Kinds["aerospike master record"] = 5
		tally.Kinds["aerospike page record"] = 2
		tally.Lanes[3] = 4
		tally.Lanes[lane.CoinbaseLane] = 1
		tally.Scope = scope

		return tally
	}

	base := build("partitions 0 to 2047", "partitions 2048 to 4095").Digest(seg)
	require.Equal(t, base, build("partitions 2048 to 4095", "partitions 0 to 2047").Digest(seg), "scope order does not matter")

	zero := build("partitions 0 to 2047", "partitions 2048 to 4095")
	zero.Counts[OwnNone] = 0
	require.Equal(t, base, zero.Digest(seg), "a zero count is no count")

	sampled := build("partitions 0 to 2047", "partitions 2048 to 4095")
	sampled.Counts[ParentsSampleMatch] = 3
	sampled.Counts[ParentsSampleUnchecked] = 2
	sampled.Counts[ParentsSampleWrong] = 1
	require.Equal(t, base, sampled.Digest(seg), "which records the parent sample reached does not matter")

	changes := map[string]func(*Tally, *lane.ConversionSegment){
		"count":    func(t *Tally, _ *lane.ConversionSegment) { t.Counts[OwnLane]++ },
		"kind":     func(t *Tally, _ *lane.ConversionSegment) { t.Kinds["aerospike page record"]++ },
		"lane":     func(t *Tally, _ *lane.ConversionSegment) { t.Lanes[3]++ },
		"scope":    func(t *Tally, _ *lane.ConversionSegment) { t.Scope[0] = "partitions 0 to 1" },
		"segment":  func(_ *Tally, s *lane.ConversionSegment) { s.ID++ },
		"tip":      func(_ *Tally, s *lane.ConversionSegment) { s.SourceTipHash[0]++ },
		"manifest": func(_ *Tally, s *lane.ConversionSegment) { s.ManifestDigest[0]++ },
	}

	for name, change := range changes {
		tally, s := build("partitions 0 to 2047", "partitions 2048 to 4095"), seg
		change(tally, &s)
		require.NotEqual(t, base, tally.Digest(s), name)
	}

	// Every process that records a fresh start records the same digest, which no audit gives.
	fresh := FreshStartDigest(seg)
	require.Equal(t, fresh, FreshStartDigest(seg))
	require.NotEqual(t, fresh, NewTally(nil).Digest(seg))
	require.NotEqual(t, fresh, FreshStartDigest(lane.ConversionSegment{ID: 2, First: 2, PrefixLast: 1, Last: 1}))
}
