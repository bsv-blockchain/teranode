package blockvalidation

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/prometheus/client_golang/prometheus"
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

// Each disagreement between rows and members' positions is counted by kind, lane and route, and
// each expected exception under its own reason, never as a mismatch.
func TestCompareLaneMembership(t *testing.T) {
	const blockID = 7

	lua := utxo.MinedLaneRouteLua

	hundred := make([]uint64, 0, 100)
	for p := uint64(1); p <= 100; p++ {
		hundred = append(hundred, p)
	}

	cases := []struct {
		name              string
		duplicateCoinbase bool
		sampled           bool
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
			name: "a log line names the first 16 of 100 under-claims", members: 100,
			taken:      map[uint8][]uint64{},
			answers:    map[string]utxo.MinedLaneAnswers{lua: answersOf(map[uint8][]uint64{3: hundred}, 0, 0)},
			outcome:    lane.MembershipMismatch,
			mismatches: []membershipMismatch{{kind: lane.MembershipUnder, lane: 3, route: lua, count: 100, positions: hundred[:16]}},
		},
		{
			name: "under-claim in a lane with no row", members: 1,
			taken:      map[uint8][]uint64{},
			answers:    map[string]utxo.MinedLaneAnswers{lua: answersOf(map[uint8][]uint64{9: {5}}, 0, 0)},
			outcome:    lane.MembershipMismatch,
			mismatches: []membershipMismatch{{kind: lane.MembershipUnder, lane: 9, route: lua, count: 1, positions: []uint64{5}}},
		},
		{
			name: "a sample finds an under-claim", members: 2, sampled: true,
			taken:      map[uint8][]uint64{3: {10, 11, 12}},
			answers:    map[string]utxo.MinedLaneAnswers{lua: answersOf(map[uint8][]uint64{3: {10, 13}}, 0, 0)},
			outcome:    lane.MembershipMismatch,
			mismatches: []membershipMismatch{{kind: lane.MembershipUnder, lane: 3, route: lua, count: 1, positions: []uint64{13}}},
		},
		{
			name: "a sample does not judge row positions outside it", members: 2, sampled: true,
			taken:   map[uint8][]uint64{3: {10, 11, 14}, lane.CoinbaseLane: {blockID}},
			answers: map[string]utxo.MinedLaneAnswers{lua: answersOf(map[uint8][]uint64{3: {10, 11}}, 0, 0)},
			outcome: lane.MembershipMatch,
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
				a.Shared = map[uint8]*roaring64.Bitmap{3: roaring64.BitmapOf(11)}

				return a
			}()},
			outcome:    lane.MembershipMismatch,
			mismatches: []membershipMismatch{{kind: lane.MembershipShared, lane: 3, route: lua, count: 1, positions: []uint64{11}}},
		},
		{
			name: "a position three members returned counts two extra answers", members: 3,
			taken: map[uint8][]uint64{3: {10}},
			answers: map[string]utxo.MinedLaneAnswers{lua: func() utxo.MinedLaneAnswers {
				a := answersOf(map[uint8][]uint64{3: {10}}, 0, 0)
				a.LaneCounts[3], a.Positions = 3, 3
				a.Shared = map[uint8]*roaring64.Bitmap{3: roaring64.BitmapOf(10)}

				return a
			}()},
			outcome:    lane.MembershipMismatch,
			mismatches: []membershipMismatch{{kind: lane.MembershipShared, lane: 3, route: lua, count: 2, positions: []uint64{10}}},
		},
		{
			name: "a position two routes returned", members: 2,
			taken: map[uint8][]uint64{3: {10}},
			answers: map[string]utxo.MinedLaneAnswers{
				lua:                       answersOf(map[uint8][]uint64{3: {10}}, 0, 0),
				utxo.MinedLaneRouteNative: answersOf(map[uint8][]uint64{3: {10}}, 0, 0),
			},
			outcome:    lane.MembershipMismatch,
			mismatches: []membershipMismatch{{kind: lane.MembershipShared, lane: 3, route: "mixed", count: 1, positions: []uint64{10}}},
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
			name: "a store that reports no positions leaves the block partial", members: 1,
			taken:   map[uint8][]uint64{3: {10}},
			answers: map[string]utxo.MinedLaneAnswers{},
			outcome: lane.MembershipPartial,
			exceptions: []membershipException{
				{reason: lane.MembershipUnanswered, route: "none", n: 1},
				{reason: lane.MembershipUnanswered, route: "none", n: 1},
			},
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			res := compareLaneMembership(blockID, c.duplicateCoinbase, c.members, takenOf(c.taken), c.answers, c.sampled)

			require.Equal(t, c.outcome, res.outcome())
			require.ElementsMatch(t, c.mismatches, res.mismatches)
			require.ElementsMatch(t, c.exceptions, res.exceptions)
		})
	}
}

// checkLaneMembership reports nothing for a run with no mined write. A mismatch reaches the counters
// and the error log, naming block, lane and positions; the coinbase row counts under its own reason.
func TestCheckLaneMembership(t *testing.T) {
	const blockID = 12

	var results []membershipResult

	logger := &errorCaptureLogger{Logger: ulogger.TestLogger{}}
	u := &BlockValidation{logger: logger, laneMembershipChecked: func(_ *model.Block, res membershipResult) { results = append(results, res) }}
	block := &model.Block{Header: &model.BlockHeader{Version: 1, HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}, Bits: model.NBit{}, Nonce: 91_842},
		TransactionCount: 2, Height: 91_842}
	taken := map[uint8]*roaring64.Bitmap{3: roaring64.BitmapOf(10), lane.CoinbaseLane: roaring64.BitmapOf(blockID)}

	answering := func(positions ...uint64) *utxo.MinedLanePositions {
		collected := utxo.NewMinedLanePositions()
		b := collected.Batch(utxo.MinedLaneRouteLua)

		for _, p := range positions {
			b.Position(lane.Pack(3, p))
		}

		b.Flush()

		return collected
	}

	u.checkLaneMembership(block, blockID, taken, nil)
	require.Empty(t, results, "no mined write, no check")

	matches := membershipMetric(t, "teranode_lane_membership_blocks_total", map[string]string{"outcome": lane.MembershipMatch})
	coinbase := membershipMetric(t, "teranode_lane_membership_exceptions_total", map[string]string{"reason": lane.MembershipCoinbase, "route": utxo.MinedLaneRouteLua})

	u.checkLaneMembership(block, blockID, taken, answering(10))
	require.Len(t, results, 1)
	require.Equal(t, lane.MembershipMatch, results[0].outcome())
	require.Equal(t, matches+1, membershipMetric(t, "teranode_lane_membership_blocks_total", map[string]string{"outcome": lane.MembershipMatch}))
	require.Equal(t, coinbase+1, membershipMetric(t, "teranode_lane_membership_exceptions_total", map[string]string{"reason": lane.MembershipCoinbase, "route": utxo.MinedLaneRouteLua}))
	require.Empty(t, logger.errors())

	under := membershipMetric(t, "teranode_lane_membership_mismatches_total", map[string]string{"kind": lane.MembershipUnder, "lane": "3", "route": utxo.MinedLaneRouteLua})
	over := membershipMetric(t, "teranode_lane_membership_mismatches_total", map[string]string{"kind": lane.MembershipOver, "lane": "3", "route": utxo.MinedLaneRouteLua})
	mismatches := membershipMetric(t, "teranode_lane_membership_blocks_total", map[string]string{"outcome": lane.MembershipMismatch})

	u.checkLaneMembership(block, blockID, taken, answering(11))
	require.Equal(t, under+1, membershipMetric(t, "teranode_lane_membership_mismatches_total", map[string]string{"kind": lane.MembershipUnder, "lane": "3", "route": utxo.MinedLaneRouteLua}))
	require.Equal(t, over+1, membershipMetric(t, "teranode_lane_membership_mismatches_total", map[string]string{"kind": lane.MembershipOver, "lane": "3", "route": utxo.MinedLaneRouteLua}))
	require.Equal(t, mismatches+1, membershipMetric(t, "teranode_lane_membership_blocks_total", map[string]string{"outcome": lane.MembershipMismatch}))

	logged := logger.errors()
	require.Len(t, logged, 2)
	require.Contains(t, logged[0], "lane_membership_mismatch: block "+block.Hash().String()+" height 91842 id 12 has 1 under-claimed positions in lane 3, route lua, first positions [11]")
	require.Contains(t, logged[1], "has 1 over-claimed positions in lane 3, route lua, first positions [10]")

	sharedBlock := &model.Block{Header: block.Header, TransactionCount: 3, Height: block.Height}
	u.checkLaneMembership(sharedBlock, blockID, taken, answering(10, 10))
	require.Contains(t, logger.errors()[2], "has 1 extra answers for positions more than one member returned in lane 3, route lua, first positions [10]")

	duplicateCoinbaseBlocks[*block.Hash()] = struct{}{}
	t.Cleanup(func() { delete(duplicateCoinbaseBlocks, *block.Hash()) })

	u.checkLaneMembership(block, blockID, taken, answering(10))
	require.Equal(t, []membershipException{{reason: lane.MembershipDuplicateCoinbase, route: utxo.MinedLaneRouteLua, n: 1}}, results[len(results)-1].exceptions)
}

// membershipMetric sums the samples of a lanes membership counter whose labels include every pair.
func membershipMetric(t *testing.T, metric string, labels map[string]string) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	var sum float64

	for _, f := range families {
		if f.GetName() != metric {
			continue
		}

		for _, m := range f.GetMetric() {
			matched := 0

			for _, l := range m.GetLabel() {
				if v, ok := labels[l.GetName()]; ok && v == l.GetValue() {
					matched++
				}
			}

			if matched == len(labels) {
				sum += m.GetCounter().GetValue()
			}
		}
	}

	return sum
}

// errorCaptureLogger records Errorf messages, delegating every other method to a real test logger.
type errorCaptureLogger struct {
	ulogger.Logger

	mu     sync.Mutex
	logged []string
}

func (l *errorCaptureLogger) Errorf(format string, args ...interface{}) {
	l.mu.Lock()
	l.logged = append(l.logged, fmt.Sprintf(format, args...))
	l.mu.Unlock()
}

func (l *errorCaptureLogger) errors() []string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return append([]string(nil), l.logged...)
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

// A full mined step on real stores: matching bitmaps files match; a file that lost a member's position
// and gained a stray one counts an under- and an over-claim, and the block is still marked mined.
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

				underBefore := membershipMetric(t, "teranode_lane_membership_mismatches_total", map[string]string{"kind": lane.MembershipUnder})
				overBefore := membershipMetric(t, "teranode_lane_membership_mismatches_total", map[string]string{"kind": lane.MembershipOver})
				next := restartedBlockValidation(t, f, f.bv.utxoStore, f.bv.subtreeStore, f.bv.blockchainClient)
				next.laneMembershipChecked = func(_ *model.Block, res membershipResult) { results = append(results, res) }

				require.NoError(t, next.setTxMinedStatus(ctx, f.block.Hash()))
				require.True(t, blockMined(t, f))
				require.Len(t, results, 1)

				res := results[0]
				if !tampered {
					require.Equal(t, lane.MembershipMatch, res.outcome(), "%+v", res)
					require.Len(t, res.exceptions, 1, "only the coinbase's row position is outside the comparison")
					require.Equal(t, lane.MembershipCoinbase, res.exceptions[0].reason)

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
				require.Equal(t, underBefore+1, membershipMetric(t, "teranode_lane_membership_mismatches_total", map[string]string{"kind": lane.MembershipUnder}))
				require.Equal(t, overBefore+1, membershipMetric(t, "teranode_lane_membership_mismatches_total", map[string]string{"kind": lane.MembershipOver}))
			})
		}
	}
}

// BenchmarkLaneMembership: per block, collecting the returned positions in mined-write batches
// (collect) and comparing them with the rows (compare), members in four lanes of consecutive positions.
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
				if res := compareLaneMembership(7, false, uint64(members), taken, answers, false); res.outcome() != lane.MembershipMatch {
					b.Fatalf("%+v", res)
				}
			}

			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(members), "ns/member")
		})
	}
}
