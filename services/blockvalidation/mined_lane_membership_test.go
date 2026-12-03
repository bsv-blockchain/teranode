package blockvalidation

import (
	"context"
	"fmt"
	"testing"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/stretchr/testify/require"
)

// answersOf is one route's answers: positions by lane, each answered once, plus none and unanswered.
func answersOf(byLane map[uint8][]uint64, noPosition, unanswered uint64) utxo.MinedLaneAnswers {
	a := utxo.MinedLaneAnswers{Lanes: map[uint8]*roaring64.Bitmap{}, LaneCounts: map[uint8]uint64{}, NoPosition: noPosition, Unanswered: unanswered}

	for l, ps := range byLane {
		a.Lanes[l] = roaring64.BitmapOf(ps...)
		a.LaneCounts[l] = uint64(len(ps))
		a.Positions += uint64(len(ps))
	}

	return a
}

func takenOf(byLane map[uint8][]uint64) map[uint8]*roaring64.Bitmap {
	out := map[uint8]*roaring64.Bitmap{}
	for l, ps := range byLane {
		out[l] = roaring64.BitmapOf(ps...)
	}

	return out
}

// Each disagreement between a block's rows and its members' positions is counted by kind, lane and
// route, and each expected exception under its own reason, never as a mismatch: a record without a
// position, a member with no record, a route that cannot say, the block's own coinbase row and the
// duplicate coinbase blocks' rows.
func TestCompareLaneMembership(t *testing.T) {
	const blockID = 7

	lua := utxo.MinedLaneRouteLua

	cases := []struct {
		name              string
		duplicateCoinbase bool
		members           uint64
		taken             map[uint8][]uint64
		answers           map[string]utxo.MinedLaneAnswers
		outcome           string
		mismatches        []membershipMismatch
		exceptions        []membershipException
	}{
		{
			name: "match", members: 3,
			taken:   map[uint8][]uint64{3: {10, 11, 12}},
			answers: map[string]utxo.MinedLaneAnswers{lua: answersOf(map[uint8][]uint64{3: {10, 11, 12}}, 0, 0)},
			outcome: lane.MembershipMatch,
		},
		{
			name: "under-claim", members: 4,
			taken:      map[uint8][]uint64{3: {10, 11, 12}},
			answers:    map[string]utxo.MinedLaneAnswers{lua: answersOf(map[uint8][]uint64{3: {10, 11, 12, 13}}, 0, 0)},
			outcome:    lane.MembershipMismatch,
			mismatches: []membershipMismatch{{kind: lane.MembershipUnder, lane: 3, route: lua, count: 1, positions: []uint64{13}}},
		},
		{
			name: "under-claim in a lane with no row", members: 1,
			taken:      map[uint8][]uint64{},
			answers:    map[string]utxo.MinedLaneAnswers{lua: answersOf(map[uint8][]uint64{9: {5}}, 0, 0)},
			outcome:    lane.MembershipMismatch,
			mismatches: []membershipMismatch{{kind: lane.MembershipUnder, lane: 9, route: lua, count: 1, positions: []uint64{5}}},
		},
		{
			name: "over-claim", members: 2,
			taken:      map[uint8][]uint64{3: {10, 11, 14}},
			answers:    map[string]utxo.MinedLaneAnswers{lua: answersOf(map[uint8][]uint64{3: {10, 11}}, 0, 0)},
			outcome:    lane.MembershipMismatch,
			mismatches: []membershipMismatch{{kind: lane.MembershipOver, lane: 3, route: lua, count: 1, positions: []uint64{14}}},
		},
		{
			name: "a position two members returned", members: 3,
			taken: map[uint8][]uint64{3: {10, 11}},
			answers: map[string]utxo.MinedLaneAnswers{lua: func() utxo.MinedLaneAnswers {
				a := answersOf(map[uint8][]uint64{3: {10, 11}}, 0, 0)
				a.LaneCounts[3], a.Positions = 3, 3

				return a
			}()},
			outcome:    lane.MembershipMismatch,
			mismatches: []membershipMismatch{{kind: lane.MembershipShared, lane: 3, route: lua, count: 1}},
		},
		{
			name: "a position two routes returned", members: 2,
			taken: map[uint8][]uint64{3: {10}},
			answers: map[string]utxo.MinedLaneAnswers{
				lua:                       answersOf(map[uint8][]uint64{3: {10}}, 0, 0),
				utxo.MinedLaneRouteNative: answersOf(map[uint8][]uint64{3: {10}}, 0, 0),
			},
			outcome:    lane.MembershipMismatch,
			mismatches: []membershipMismatch{{kind: lane.MembershipShared, lane: 3, route: "mixed", count: 1}},
		},
		{
			name: "the block's own coinbase row", members: 1,
			taken:      map[uint8][]uint64{3: {10}, lane.CoinbaseLane: {blockID}},
			answers:    map[string]utxo.MinedLaneAnswers{lua: answersOf(map[uint8][]uint64{3: {10}}, 0, 0)},
			outcome:    lane.MembershipMatch,
			exceptions: []membershipException{{reason: lane.MembershipCoinbase, route: lua, n: 1}},
		},
		{
			name: "a duplicate coinbase block's row", duplicateCoinbase: true, members: 1,
			taken:      map[uint8][]uint64{3: {10}, lane.CoinbaseLane: {blockID}},
			answers:    map[string]utxo.MinedLaneAnswers{lua: answersOf(map[uint8][]uint64{3: {10}}, 0, 0)},
			outcome:    lane.MembershipMatch,
			exceptions: []membershipException{{reason: lane.MembershipDuplicateCoinbase, route: lua, n: 1}},
		},
		{
			name: "a coinbase lane position of another block", members: 1,
			taken:      map[uint8][]uint64{3: {10}, lane.CoinbaseLane: {blockID + 1}},
			answers:    map[string]utxo.MinedLaneAnswers{lua: answersOf(map[uint8][]uint64{3: {10}}, 0, 0)},
			outcome:    lane.MembershipMismatch,
			mismatches: []membershipMismatch{{kind: lane.MembershipOver, lane: lane.CoinbaseLane, route: lua, count: 1, positions: []uint64{blockID + 1}}},
		},
		{
			name: "a record without a position", members: 3,
			taken:      map[uint8][]uint64{3: {10, 11}},
			answers:    map[string]utxo.MinedLaneAnswers{lua: answersOf(map[uint8][]uint64{3: {10, 11}}, 1, 0)},
			outcome:    lane.MembershipMatch,
			exceptions: []membershipException{{reason: lane.MembershipNoPosition, route: lua, n: 1}},
		},
		{
			name: "members with no record", members: 4,
			taken:      map[uint8][]uint64{3: {10, 11}},
			answers:    map[string]utxo.MinedLaneAnswers{lua: answersOf(map[uint8][]uint64{3: {10, 11}}, 0, 0)},
			outcome:    lane.MembershipMatch,
			exceptions: []membershipException{{reason: lane.MembershipNoRecord, route: lua, n: 2}},
		},
		{
			name: "a route that cannot say excuses over-claims but not under-claims", members: 3,
			taken:      map[uint8][]uint64{3: {10, 11, 14}},
			answers:    map[string]utxo.MinedLaneAnswers{lua: answersOf(map[uint8][]uint64{3: {10, 15}}, 0, 1)},
			outcome:    lane.MembershipMismatch,
			mismatches: []membershipMismatch{{kind: lane.MembershipUnder, lane: 3, route: lua, count: 1, positions: []uint64{15}}},
			exceptions: []membershipException{
				{reason: lane.MembershipUnanswered, route: lua, n: 1},
				{reason: lane.MembershipUnanswered, route: lua, n: 2},
			},
		},
		{
			name: "a route that cannot say leaves the block partial", members: 2,
			taken:      map[uint8][]uint64{3: {10, 11}},
			answers:    map[string]utxo.MinedLaneAnswers{utxo.MinedLaneRouteNative: answersOf(map[uint8][]uint64{3: {10}}, 0, 1)},
			outcome:    lane.MembershipPartial,
			exceptions: []membershipException{{reason: lane.MembershipUnanswered, route: utxo.MinedLaneRouteNative, n: 1}, {reason: lane.MembershipUnanswered, route: utxo.MinedLaneRouteNative, n: 1}},
		},
		{
			name: "over-claims of a block answered by two routes", members: 2,
			taken: map[uint8][]uint64{3: {10, 11, 12}},
			answers: map[string]utxo.MinedLaneAnswers{
				lua:                       answersOf(map[uint8][]uint64{3: {10}}, 0, 0),
				utxo.MinedLaneRouteNative: answersOf(map[uint8][]uint64{3: {11}}, 0, 0),
			},
			outcome:    lane.MembershipMismatch,
			mismatches: []membershipMismatch{{kind: lane.MembershipOver, lane: 3, route: "mixed", count: 1, positions: []uint64{12}}},
		},
		{
			name: "no member answered", members: 1,
			taken:      map[uint8][]uint64{3: {10}},
			answers:    map[string]utxo.MinedLaneAnswers{},
			outcome:    lane.MembershipMismatch,
			mismatches: []membershipMismatch{{kind: lane.MembershipOver, lane: 3, route: "none", count: 1, positions: []uint64{10}}},
			exceptions: []membershipException{{reason: lane.MembershipNoRecord, route: "none", n: 1}},
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			res := compareLaneMembership(blockID, c.duplicateCoinbase, c.members, takenOf(c.taken), c.answers)

			require.Equal(t, c.outcome, res.outcome())
			require.ElementsMatch(t, c.mismatches, res.mismatches)
			require.ElementsMatch(t, c.exceptions, res.exceptions)
		})
	}
}

// A mismatch log names at most membershipLogPositions positions, and counts them all.
func TestCompareLaneMembershipCapsTheLoggedPositions(t *testing.T) {
	answered := make([]uint64, 0, 100)
	for p := uint64(1); p <= 100; p++ {
		answered = append(answered, p)
	}

	res := compareLaneMembership(7, false, 100, takenOf(map[uint8][]uint64{}), map[string]utxo.MinedLaneAnswers{
		utxo.MinedLaneRouteLua: answersOf(map[uint8][]uint64{3: answered}, 0, 0),
	})

	require.Len(t, res.mismatches, 1)
	require.Equal(t, uint64(100), res.mismatches[0].count)
	require.Len(t, res.mismatches[0].positions, membershipLogPositions)
}

// checkLaneMembership reports nothing for a run that made no mined write, checks a block of only its
// coinbase, whose rows may list the coinbase, and gives a duplicate coinbase block's row its own
// reason.
func TestCheckLaneMembership(t *testing.T) {
	const blockID = 12

	var results []membershipResult

	u := &BlockValidation{logger: ulogger.TestLogger{}, laneMembershipChecked: func(_ *model.Block, res membershipResult) { results = append(results, res) }}
	block := &model.Block{Header: &model.BlockHeader{Version: 1, HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}, Bits: model.NBit{}, Nonce: 91_842}, TransactionCount: 1, Height: 91_842}
	coinbaseRow := map[uint8]*roaring64.Bitmap{lane.CoinbaseLane: roaring64.BitmapOf(blockID)}

	u.checkLaneMembership(block, blockID, coinbaseRow, nil)
	require.Empty(t, results, "no mined write, no check")

	u.checkLaneMembership(block, blockID, coinbaseRow, utxo.NewMinedLanePositions())
	require.Len(t, results, 1)
	require.Equal(t, lane.MembershipMatch, results[0].outcome())
	require.Equal(t, []membershipException{{reason: lane.MembershipCoinbase, route: "none", n: 1}}, results[0].exceptions)

	duplicateCoinbaseBlocks[*block.Hash()] = struct{}{}
	t.Cleanup(func() { delete(duplicateCoinbaseBlocks, *block.Hash()) })

	u.checkLaneMembership(block, blockID, coinbaseRow, utxo.NewMinedLanePositions())
	require.Len(t, results, 2)
	require.Equal(t, []membershipException{{reason: lane.MembershipDuplicateCoinbase, route: "none", n: 1}}, results[1].exceptions)
}

// The setMined worker collects positions only at shadow, for a valid block it marks.
func TestMinedLanePositionsOnlyAtShadow(t *testing.T) {
	shadow := quickTestSettings(t, true)
	shadow.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	off := quickTestSettings(t, true)
	off.UtxoStore.LaneMigration = settings.LaneMigrationOff

	require.NotNil(t, (&BlockValidation{settings: shadow}).minedLanePositions(&model.BlockHeaderMeta{}, false))
	require.Nil(t, (&BlockValidation{settings: off}).minedLanePositions(&model.BlockHeaderMeta{}, false), "off")
	require.Nil(t, (&BlockValidation{settings: shadow}).minedLanePositions(&model.BlockHeaderMeta{}, true), "unmarking")
	require.Nil(t, (&BlockValidation{settings: shadow}).minedLanePositions(&model.BlockHeaderMeta{Invalid: true}, false), "an invalid block")
}

// On real stores, a full mined step compares the positions its mined write returned with the rows
// it stored: a block whose lane bitmaps files match its records matches, and one whose file lost a
// member's position and gained one no member holds counts an under-claim and an over-claim, and is
// still marked mined, since the check decides nothing.
func TestMinedStepChecksLaneMembership(t *testing.T) {
	for _, kind := range quickLaneStores()[:2] {
		for _, tampered := range []bool{false, true} {
			t.Run(kind.name+map[bool]string{false: "/files match", true: "/file tampered"}[tampered], func(t *testing.T) {
				f := newQuickLaneCommitFixtureOn(t, kind, "MEMBERSHIP_"+kind.name+map[bool]string{false: "_match", true: "_tampered"}[tampered])
				withSubtreeFiles(t, f)

				ctx := context.Background()
				attempt := quickValidateAttempt(t, f.bv, f.block, f.layout, f.kind, 0, len(f.layout))
				bitmaps := quickLanePositionsFrom(attempt).subtreeBitmaps(len(f.block.Subtrees))

				var moved, bogus uint64

				if tampered {
					for l, bm := range bitmaps[0] {
						moved = bm.Minimum()
						bm.Remove(moved)
						bm.Add(1 << 40)
						bogus = 1 << 40

						t.Logf("lane %d: moved %d out, %d in", l, moved, bogus)

						break
					}
				}

				require.NoError(t, f.bv.storeQuickLaneBitmaps(ctx, f.block, bitmaps))
				// Under the id the records carry, so no heal of records naming an unstored block
				// deletes the files before the mined step reads them.
				storeUnderReservedID(t, f)

				var results []membershipResult

				next := restartedBlockValidation(t, f, f.bv.utxoStore, f.bv.subtreeStore, f.bv.blockchainClient)
				next.laneMembershipChecked = func(_ *model.Block, res membershipResult) { results = append(results, res) }

				require.NoError(t, next.setTxMinedStatus(ctx, f.block.Hash()))
				require.True(t, blockMined(t, f))
				require.Len(t, results, 1)

				res := results[0]
				if !tampered {
					require.Equal(t, lane.MembershipMatch, res.outcome(), "%+v", res)
					require.Empty(t, res.exceptions)

					return
				}

				require.Equal(t, lane.MembershipMismatch, res.outcome(), "%+v", res)
				require.Len(t, res.mismatches, 2, "%+v", res.mismatches)

				kinds := map[string][]uint64{}
				for _, m := range res.mismatches {
					kinds[m.kind] = m.positions
				}

				require.Equal(t, []uint64{moved}, kinds[lane.MembershipUnder])
				require.Equal(t, []uint64{bogus}, kinds[lane.MembershipOver])
			})
		}
	}
}

// BenchmarkLaneMembership measures, per block, what the check adds to the mined step: collecting
// each member's returned position in batches of the mined write's size (collect), and comparing the
// collection with the rows (compare). Members take consecutive positions in four lanes, as a block
// whose transactions came from four allocators would.
func BenchmarkLaneMembership(b *testing.B) {
	const lanes, batch = 4, 1024

	for _, members := range []int{100_000, 1_000_000, 10_000_000} {
		taken := map[uint8]*roaring64.Bitmap{}
		positions := make([]uint64, members)

		for i := range positions {
			l, within := uint8(i%lanes), uint64(1_000+i/lanes)
			positions[i] = lane.Pack(l, within)

			if taken[l] == nil {
				taken[l] = roaring64.New()
			}

			taken[l].Add(within)
		}

		collect := func() *utxo.MinedLanePositions {
			collected := utxo.NewMinedLanePositions()

			for start := 0; start < members; start += batch {
				lb := collected.Batch(utxo.MinedLaneRouteLua)
				for _, p := range positions[start:min(start+batch, members)] {
					lb.Position(p)
				}

				lb.Flush()
			}

			return collected
		}

		b.Run(fmt.Sprintf("collect/%d", members), func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				collect()
			}

			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(members), "ns/member")
		})

		answers := collect().Routes()

		b.Run(fmt.Sprintf("compare/%d", members), func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				if res := compareLaneMembership(7, false, uint64(members), taken, answers); res.outcome() != lane.MembershipMatch {
					b.Fatalf("%+v", res)
				}
			}

			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(members), "ns/member")
		})
	}
}
