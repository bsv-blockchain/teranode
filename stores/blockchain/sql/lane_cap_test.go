package sql

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	modeltime "github.com/bsv-blockchain/teranode/model/time"
	"github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/usql"
	"github.com/stretchr/testify/require"
)

// capBase is the time the cap tests set their rows' times from, minutes apart, so neither engine's
// clock nor SQLite's whole seconds decide an order.
var capBase = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func capAt(minutes int) time.Time { return capBase.Add(time.Duration(minutes) * time.Minute) }

// recordTestGrant writes one hand-out row the way a grant is recorded, at height.
func recordTestGrant(t *testing.T, s *SQL, l uint8, first, last uint64, height uint32) {
	t.Helper()

	recordTestGrantBy(t, s, l, first, last, height, "test")
}

// recordTestGrantBy is recordTestGrant for a holder.
func recordTestGrantBy(t *testing.T, s *SQL, l uint8, first, last uint64, height uint32, holder string) {
	t.Helper()

	ctx := context.Background()

	tx, err := s.db.BeginTx(ctx, nil)
	require.NoError(t, err)

	_, err = s.laneExec(ctx, tx, recordGrantSQL, int(l), lane.ToSigned(first), lane.ToSigned(last), holder, int64(height), nil)
	require.NoError(t, err)
	require.NoError(t, tx.Commit())
}

// recordTestGrantAt is recordTestGrant handed out at a set time.
func recordTestGrantAt(t *testing.T, s *SQL, l uint8, first, last uint64, height uint32, at time.Time) {
	t.Helper()

	recordTestGrant(t, s, l, first, last, height)
	setHandedAt(t, s, l, first, at)
}

// setHandedAt sets when a hand-out row was recorded, as the engine stores it.
func setHandedAt(t *testing.T, s *SQL, l uint8, first uint64, at time.Time) {
	t.Helper()

	var v any = at.UTC()
	if s.engine != util.Postgres {
		v = at.UTC().Format("2006-01-02 15:04:05.000")
	}

	_, err := s.db.ExecContext(context.Background(), `UPDATE lane_handout SET handed_at = $1 WHERE lane = $2 AND first = $3`, v, int(l), lane.ToSigned(first))
	require.NoError(t, err)
}

// setStoredAt sets when a block was stored, as the engine stores it.
func setStoredAt(t *testing.T, s *SQL, hash *chainhash.Hash, at time.Time) {
	t.Helper()

	var v any = at.UTC()
	if s.engine != util.Postgres {
		v = at.UTC().Format(modeltime.SQLiteTimestampFormat)
	}

	res, err := s.db.ExecContext(context.Background(), `UPDATE blocks SET inserted_at = $1 WHERE hash = $2`, v, hash[:])
	require.NoError(t, err)

	n, err := res.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(1), n)
}

// setClosedAt sets when a lease's close was recorded, as the engine stores it.
func setClosedAt(t *testing.T, s *SQL, id lane.LeaseID, at time.Time) {
	t.Helper()

	var v any = at.UTC()
	if s.engine != util.Postgres {
		v = at.UTC().Format("2006-01-02 15:04:05.000")
	}

	res, err := s.db.ExecContext(context.Background(), `UPDATE lane_close SET closed_at = $1 WHERE lease_id = $2`, v, s.leaseParam(id))
	require.NoError(t, err)

	n, err := res.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(1), n)
}

// recordTestLeaseRows writes n hand-out rows of 10 positions from first for lease id, or for no
// lease when id is nil, handed out at at.
func recordTestLeaseRows(t *testing.T, s *SQL, l uint8, first uint64, n int, id *lane.LeaseID, at time.Time) {
	t.Helper()

	ctx := context.Background()

	var lease any
	if id != nil {
		lease = s.leaseParam(*id)
	}

	tx, err := s.db.BeginTx(ctx, nil)
	require.NoError(t, err)

	for i := range n {
		from := first + uint64(i)*10 //nolint:gosec // a test index
		_, err = s.laneExec(ctx, tx, recordGrantSQL, int(l), lane.ToSigned(from), lane.ToSigned(min(from+9, lane.MaxPosition)), "test", int64(90), lease)
		require.NoError(t, err)
	}

	require.NoError(t, tx.Commit())

	for i := range n {
		setHandedAt(t, s, l, first+uint64(i)*10, at.Add(time.Duration(i)*time.Second)) //nolint:gosec // a test index
	}
}

// openTestLease opens a lease for holder with the chain tip at height.
func openTestLease(t *testing.T, s *SQL, holder string, height uint32) (lane.LeaseID, lane.Grant) {
	t.Helper()

	req := leaseOpen(holder)
	req.Height = height

	id, g, _, err := s.OpenLaneLease(context.Background(), req)
	require.NoError(t, err)

	return id, g
}

// nextTestGrant takes lease id's grant after cur with the chain tip at height.
func nextTestGrant(t *testing.T, s *SQL, id lane.LeaseID, cur lane.Grant, height uint32) lane.Grant {
	t.Helper()

	req := leaseRenew(id, cur)
	req.WantGrant, req.CurrentLast, req.Height = true, cur.Last, height

	g, granted, _, _, err := s.RenewLaneLease(context.Background(), req)
	require.NoError(t, err)
	require.True(t, granted)

	return g
}

// storeCapBranch stores n blocks on parent, the first at height from, and returns them. branch
// sets their timestamps, so blocks of two branches at one height differ.
func storeCapBranch(t *testing.T, s *SQL, parent *chainhash.Hash, from uint32, n int, branch uint32) []*model.Block {
	t.Helper()

	out := make([]*model.Block, 0, n)

	for i := 0; i < n; i++ {
		h := from + uint32(i) //nolint:gosec // a test height
		b := makeMTPTestBlock(t, h, parent, 1_700_000_000+branch*100_000+h)
		storeOn(t, s, b, "test")
		out = append(out, b)
		parent = b.Hash()
	}

	return out
}

// storeCapChain stores blocks 1 to n on genesis and returns them by height, genesis at 0.
func storeCapChain(t *testing.T, s *SQL, n int) []*model.Block {
	t.Helper()

	genesis := s.chainParams.GenesisHash

	return append([]*model.Block{{Header: &model.BlockHeader{}}}, storeCapBranch(t, s, genesis, 1, n, 0)...)
}

// A lane's cap grant is the grant two before its first grant handed out at or after the cap time,
// the first time a block at or above the cap height was stored, found by walking the lane's grants
// down its primary key, across pages. With no lease closed, its height and time are the lowest read.
func TestLaneCap(t *testing.T) {
	runLaneHandoutTests(t, "two grants before the first at or after the cap time", func(t *testing.T, s *SQL) {
		const capHeight = 3

		chain := storeCapChain(t, s, 5)
		for h, at := range map[int]int{1: -300, 2: -200, 3: 0, 4: 60, 5: 120} {
			setStoredAt(t, s, chain[h].Hash(), capAt(at))
		}

		// each lane's grants oldest first, as the minutes from the cap time each was handed out at
		// and the tip height recorded on it, and the index of the cap grant, -1 when the lane caps
		// nothing
		type grantRow struct {
			at     int
			height uint32
		}

		lanes := map[uint8]struct {
			rows   []grantRow
			capIdx int
			why    string
		}{
			1: {[]grantRow{{-40, 1}, {-30, 2}, {-20, 2}, {10, 3}, {20, 4}}, 1, "rising: the third is the first at or after the cap time"},
			2: {[]grantRow{{-30, 1}, {-20, 1}, {-10, 2}}, 1, "every grant before the cap time: the second newest caps"},
			3: {[]grantRow{{10, 3}}, -1, "one grant after the cap time"},
			4: {[]grantRow{{-10, 2}}, -1, "one grant before the cap time"},
			5: {[]grantRow{{-10, 2}, {10, 3}}, -1, "two grants, the first before: nothing two before the second"},
			6: {[]grantRow{{10, 3}, {20, 4}}, -1, "two grants after the cap time"},
			// The tip reached the cap height after G0, the tip fell, then G2 was recorded below it.
			// By height G2 is the first below and G1 the cap grant, yet G0's positions were taken
			// with the tip at 4. By time G1 is the first at or after the cap time, and nothing caps.
			7: {[]grantRow{{-10, 2}, {10, 4}, {20, 2}}, -1, "the tip fell after the cap time: heights do not decide"},
			// Two grants recorded below the cap height after a fall still come after the cap time.
			8:   {[]grantRow{{-50, 1}, {-40, 1}, {5, 4}, {10, 1}, {20, 2}}, 0, "the tip fell for two grants"},
			11:  {[]grantRow{{0, 3}, {5, 2}, {10, 3}}, -1, "a grant at the cap time itself is at or after it"},
			255: {[]grantRow{{10, 5}}, -1, "the last lane"},
		}

		// lane 9: more grants than one page of the walk. Grant i is handed out i-45 minutes from the
		// cap time, so the 255 newest are at or after it, the first before it is the last of the
		// first page, and the cap grant, 43, is the first of the second.
		const longLane = 9

		long := make([]grantRow, 300)
		for i := range long {
			long[i] = grantRow{at: i - 45, height: uint32(i%5) + 1} //nolint:gosec // a test height
		}

		lanes[longLane] = struct {
			rows   []grantRow
			capIdx int
			why    string
		}{long, 43, "the cap grant is on the second page"}

		firstOf := func(i int) uint64 { return uint64(i)*1_000 + 1 } //nolint:gosec // a test index

		for l, c := range lanes {
			for i, r := range c.rows {
				recordTestGrantAt(t, s, l, firstOf(i), uint64(i+1)*1_000, r.height, capAt(r.at)) //nolint:gosec // a test index
			}
		}

		// lane 10 has no hand-out at all

		// A seed's grant, at height 0 under the seeder's holder, is left out: lane 12 holds only
		// one, and in lane 14 only the later grant is read. Lane 13's height-0 grant, a
		// genesis-started node's, is read. In lane 15 the cap passes the seed's positions.
		seedHolder := lane.SeedHolderPrefix + "host"
		recordTestGrantBy(t, s, 12, 1, 1_000, 0, seedHolder)
		recordTestGrantBy(t, s, 13, 1, 1_000, 0, "teranode@host")
		recordTestGrantBy(t, s, 14, 1, 1_000, 0, seedHolder)
		recordTestGrantBy(t, s, 14, 1_001, 2_000, 4, "teranode@host")
		recordTestGrantBy(t, s, 15, 1, 1_000, 0, seedHolder)
		recordTestGrantAt(t, s, 15, 1_001, 2_000, 4, capAt(-20))
		recordTestGrantAt(t, s, 15, 2_001, 3_000, 4, capAt(-10))
		recordTestGrantAt(t, s, 15, 3_001, 4_000, 4, capAt(5))

		notSeeds := map[uint8]lane.CapGrant{
			13: {Lane: 13, First: lane.FirstPosition, Height: 0},
			14: {Lane: 14, First: lane.FirstPosition, Height: 4},
			15: {Lane: 15, First: 1_001, Height: 4},
		}

		got, err := s.LaneCap(context.Background(), chain[5].Hash(), capHeight)
		require.NoError(t, err)
		require.Equal(t, uint32(capHeight), got.Height)
		require.True(t, capAt(0).Equal(got.Time), "the cap time is when block 3 was stored, not block 4 or 5: %s", got.Time)
		require.Equal(t, uint32(capHeight), got.ScanHeight, "no block off the target's chain")
		require.Empty(t, got.Unknown)
		require.Len(t, got.Grants, len(lanes)+len(notSeeds), "a lane with no hand-out, or only a seed's, is absent")

		for _, g := range got.Grants {
			if want, isNotSeed := notSeeds[g.Lane]; isNotSeed {
				require.Equal(t, want.First, g.First, "lane %d", g.Lane)
				require.Equal(t, want.Height, g.Height, "lane %d", g.Lane)
				require.Equal(t, g.Lane == 15, g.Below(1_000), "lane %d: only lane 15's cap is above the seed's last position", g.Lane)

				continue
			}

			c, ok := lanes[g.Lane]
			require.True(t, ok, "lane %d", g.Lane)

			wantFirst, from := lane.FirstPosition, 0
			if c.capIdx >= 0 {
				wantFirst, from = firstOf(c.capIdx), c.capIdx
			}

			wantHeight := uint32(math.MaxUint32)
			for _, r := range c.rows[from:] {
				wantHeight = min(wantHeight, r.height)
			}

			require.Equal(t, wantFirst, g.First, c.why)
			require.Equal(t, wantHeight, g.Height, c.why)
			require.True(t, capAt(c.rows[from].at).Equal(g.HandedAt), "%s: the time is the oldest grant read, got %s", c.why, g.HandedAt)
		}

		require.True(t, got.Grants[0].Below(lane.Pack(1, 1_000)))
		require.False(t, got.Grants[0].Below(lane.Pack(1, 1_001)))
		require.False(t, got.Grants[2].Below(lane.Pack(3, 1)), "a lane with no cap grant caps nothing")
		require.Equal(t, uint8(255), got.Grants[len(got.Grants)-1].Lane)

		// One row answers whether any grant is at or above a height, in any lane.
		one, ok, err := s.LaneGrantAtOrAbove(context.Background(), 5)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, uint32(5), one.Height)

		_, ok, err = s.LaneGrantAtOrAbove(context.Background(), 6)
		require.NoError(t, err)
		require.False(t, ok)

		// Without a target, from an older client, the scan starts at the cap height.
		noTarget, err := s.LaneCap(context.Background(), nil, capHeight)
		require.NoError(t, err)
		require.Equal(t, uint32(capHeight), noTarget.ScanHeight)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		_, err = s.LaneCap(ctx, chain[5].Hash(), capHeight)
		require.Error(t, err, "a read that cannot run")

		_, _, err = s.LaneGrantAtOrAbove(ctx, 100)
		require.Error(t, err, "a read that cannot run")

		_, err = s.LaneCap(context.Background(), chain[5].Hash(), 6)
		require.ErrorContains(t, err, "no block is stored at or above the cap height 6")
		require.ErrorIs(t, err, errors.ErrNotFound, "a height nothing was stored at is told apart from a failed read")

		_, err = s.LaneCap(context.Background(), &chainhash.Hash{0xAB}, capHeight)
		require.ErrorContains(t, err, "is not stored")

		_, err = s.LaneCap(context.Background(), chain[2].Hash(), capHeight)
		require.ErrorContains(t, err, "below the cap height")
	})

	// A handover: P releases at 15,000 inside its second grant and C continues at 15,001. Whatever
	// the cap time, a position taken at or after it is never below the cap.
	runLaneHandoutTests(t, "a handover's rows", func(t *testing.T, s *SQL) {
		ctx := context.Background()

		chain := storeCapChain(t, s, 1)

		p, g1 := openTestLease(t, s, "pod", 80)
		g2 := nextTestGrant(t, s, p, g1, 90)
		nextTestGrant(t, s, p, g2, 95)
		require.False(t, releaseWith(t, s, p, 0, 15_000, true))

		c, h1 := openTestLease(t, s, "pod", 100)
		require.Equal(t, uint64(15_001), h1.First)
		nextTestGrant(t, s, c, h1, 105)
		require.Equal(t, [][2]uint64{{1, 10_000}, {10_001, 20_000}, {15_001, 25_000}, {25_001, 35_000}}, laneRanges(t, s, 0))

		for first, at := range map[uint64]int{1: 10, 10_001: 20, 15_001: 40, 25_001: 50} {
			setHandedAt(t, s, 0, first, capAt(at))
		}

		// takes are the positions given out, by range, and the latest each can be taken at under the
		// rules: P's before C opened at minute 40, and C's at any time.
		takes := []struct {
			first uint64
			by    int
		}{{1, 40}, {10_001, 40}, {15_001, math.MaxInt32}, {25_001, math.MaxInt32}}

		for capTime, want := range map[int]lane.CapGrant{
			5:  {Lane: 0, First: lane.FirstPosition, Height: 80},
			15: {Lane: 0, First: lane.FirstPosition, Height: 80},
			25: {Lane: 0, First: 1, Height: 80},
			45: {Lane: 0, First: 10_001, Height: 90},
			55: {Lane: 0, First: 15_001, Height: 100},
		} {
			setStoredAt(t, s, chain[1].Hash(), capAt(capTime))

			got, err := s.LaneCap(ctx, chain[1].Hash(), 1)
			require.NoError(t, err)
			require.Len(t, got.Grants, 1)

			g := got.Grants[0]
			g.HandedAt = time.Time{}
			require.Equal(t, want, g, "cap time %d", capTime)

			for _, tk := range takes {
				if tk.by >= capTime {
					require.False(t, g.Below(lane.Pack(0, tk.first)), "cap time %d: a position taken up to %d is capped", capTime, tk.by)
				}
			}
		}
	})

	// A lease that closed before the cap time took everything below the cap height, so its lane's cap
	// ends where the lane's next lease starts, or above all it gave out when it has none.
	runLaneHandoutTests(t, "leases closed before the cap time", func(t *testing.T, s *SQL) {
		ctx := context.Background()

		chain := storeCapChain(t, s, 1)
		setStoredAt(t, s, chain[1].Hash(), capAt(100))

		// three opens a lease and takes two more grants, handed out at minutes 1 to 3.
		three := func(holder string) (lane.LeaseID, uint8) {
			t.Helper()

			id, g1 := openTestLease(t, s, holder, 80)
			g3 := nextTestGrant(t, s, id, nextTestGrant(t, s, id, g1, 90), 95)
			require.Equal(t, uint64(30_000), g3.Last)

			for first, at := range map[uint64]int{1: 1, 10_001: 2, 20_001: 3} {
				setHandedAt(t, s, g1.Lane, first, capAt(at))
			}

			return id, g1.Lane
		}

		release := func(id lane.LeaseID, l uint8, taken uint64, handover bool, at time.Time) {
			t.Helper()

			require.False(t, releaseWith(t, s, id, l, taken, handover))
			setClosedAt(t, s, id, at)
		}

		lapse := func(id lane.LeaseID, at time.Time) {
			t.Helper()

			ageLeases(t, s, 10*time.Minute)

			n, err := s.CloseStaleLaneLeases(ctx, 3*time.Minute)
			require.NoError(t, err)
			require.Equal(t, 1, n)

			setClosedAt(t, s, id, at)
		}

		// The lapsed cases come first: ageLeases ages every open lease.
		lapsedID, lapsedLane := three("lapsed")
		lapse(lapsedID, capAt(30))

		// Only a clean release reports what it took, so a lapse's last is not read.
		_, err := s.db.ExecContext(ctx, `UPDATE lane_close SET last = 15000 WHERE lease_id = $1`, s.leaseParam(lapsedID))
		require.NoError(t, err)

		topID, top := openTestLease(t, s, "top", 80)
		recordTestLeaseRows(t, s, top.Lane, lane.MaxPosition-9, 1, &topID, capAt(1))
		lapse(topID, capAt(80))
		_, err = s.db.ExecContext(ctx, `UPDATE lane_close SET last = 0 WHERE lease_id = $1`, s.leaseParam(topID))
		require.NoError(t, err)

		nearID, near := openTestLease(t, s, "stopped short of the top", 80)
		recordTestLeaseRows(t, s, near.Lane, lane.MaxPosition-9, 1, &nearID, capAt(1))
		release(nearID, near.Lane, lane.MaxPosition-4, true, capAt(50))

		handoverID, handover := three("handover")
		release(handoverID, handover, 15_000, true, capAt(50))

		firstID, first := openTestLease(t, s, "took nothing", 80)
		release(firstID, first.Lane, 5_000, true, capAt(10))
		emptyID, empty := openTestLease(t, s, "took nothing", 85)
		require.Equal(t, uint64(5_001), empty.First)
		release(emptyID, empty.Lane, 0, true, capAt(20))

		atID, atLane := three("closed at the cap time")
		release(atID, atLane, 30_000, false, capAt(100))

		laterID, laterLane := three("closed after it")
		release(laterID, laterLane, 30_000, false, capAt(101))

		justID, justLane := three("closed just before it")
		release(justID, justLane, 29_999, false, capAt(100).Add(-time.Millisecond))

		highID, highLane := three("reported above its grants")
		release(highID, highLane, 40_000, true, capAt(50))

		negativeID, negativeLane := three("reported below zero")
		release(negativeID, negativeLane, lane.FromSigned(-1), true, capAt(50))

		olderID, older := openTestLease(t, s, "a newer lease", 80)
		release(olderID, older.Lane, 100, true, capAt(40))
		_, newer := openTestLease(t, s, "a newer lease", 85)
		require.Equal(t, uint64(101), newer.First)
		setHandedAt(t, s, newer.Lane, newer.First, capAt(150))

		// More rows above the closed lease's than one page of the walk, all after the cap time.
		pageID, page := openTestLease(t, s, "page boundary", 80)
		release(pageID, page.Lane, 10_000, false, capAt(60))
		recordTestLeaseRows(t, s, page.Lane, 10_001, capGrantPage, nil, capAt(110))

		// A lease that took nothing, with more rows than one page of the walk.
		beforeID, before := openTestLease(t, s, "took nothing across pages", 80)
		release(beforeID, before.Lane, 100, true, capAt(41))
		longID, long := openTestLease(t, s, "took nothing across pages", 85)
		require.Equal(t, uint64(101), long.First)
		recordTestLeaseRows(t, s, long.Lane, long.Last+1, capGrantPage+40, &longID, capAt(42))
		release(longID, long.Lane, 0, false, capAt(70))

		cases := map[uint8]struct {
			why      string
			first    uint64
			height   uint32
			handedAt time.Time // zero when the lane is capped whole
		}{
			lapsedLane:   {why: "lapsed: above its newest grant", first: 30_001, height: 95},
			top.Lane:     {why: "no higher than the lane's last position, which is kept", first: lane.MaxPosition, height: 90, handedAt: capAt(1)},
			near.Lane:    {why: "stopped short of the lane's last position: capped whole", first: lane.MaxPosition - 3, height: 90},
			handover:     {why: "a handover: above the last position taken, inside its grant", first: 15_001, height: 95},
			empty.Lane:   {why: "took nothing: its own first position", first: 5_001, height: 85},
			atLane:       {why: "closed at the cap time", first: 10_001, height: 90, handedAt: capAt(2)},
			laterLane:    {why: "closed after the cap time", first: 10_001, height: 90, handedAt: capAt(2)},
			justLane:     {why: "closed a millisecond before the cap time, one short of its grant", first: 30_000, height: 95},
			highLane:     {why: "reported above its grants: as if lapsed", first: 30_001, height: 95},
			negativeLane: {why: "reported below zero: as if lapsed", first: 30_001, height: 95},
			older.Lane:   {why: "the newer lease's first and hand-out", first: 101, height: 85, handedAt: capAt(150)},
			page.Lane:    {why: "the closed lease's row is on the second page", first: 10_001, height: 90, handedAt: capAt(110)},
			long.Lane:    {why: "the first row of the lease is on the second page", first: 101, height: 90},
		}

		read := func() map[uint8]lane.CapGrant {
			t.Helper()

			got, err := s.LaneCap(ctx, chain[1].Hash(), 1)
			require.NoError(t, err)
			require.Empty(t, got.Unknown)

			grants := map[uint8]lane.CapGrant{}
			for _, g := range got.Grants {
				grants[g.Lane] = g
			}

			return grants
		}

		grants := read()
		require.Len(t, grants, len(cases), "a lane capped whole is still listed")

		for l, c := range cases {
			g := grants[l]
			require.Equal(t, c.first, g.First, c.why)
			require.Equal(t, c.height, g.Height, c.why)
			require.True(t, c.handedAt.Equal(g.HandedAt), "%s: handed at %s, want %s", c.why, g.HandedAt, c.handedAt)
		}

		// The lane's next lease, by handover, takes nothing below a cap read before it opened.
		for holder, want := range map[string]uint64{"handover": 15_001, "took nothing": 5_001} {
			_, g := openTestLease(t, s, holder, 120)
			require.Equal(t, want, g.First, holder)
			require.False(t, grants[g.Lane].Below(lane.Pack(g.Lane, g.First)), holder)

			// Read again, the cap starts at the new lease's first position and hand-out.
			setHandedAt(t, s, g.Lane, g.First, capAt(200))

			again := read()[g.Lane]
			require.Equal(t, want, again.First, holder)
			require.True(t, capAt(200).Equal(again.HandedAt), "%s: %s", holder, again.HandedAt)
		}
	})

	// A chain started at genesis gives its first lease a grant at height 0. Once that lease closes, the
	// lane is still returned and caps nothing, so its records are read rather than capped.
	runLaneHandoutTests(t, "a closed lease's grant at height 0", func(t *testing.T, s *SQL) {
		open := leaseOpen("validator")
		open.Height = 0

		id, g, _, err := s.OpenLaneLease(context.Background(), open)
		require.NoError(t, err)

		_, err = s.ReleaseLaneLease(context.Background(), options.LaneLeaseRelease{Lease: id, Lane: g.Lane, LastTaken: g.First + 10})
		require.NoError(t, err)

		got, err := s.LaneCap(context.Background(), s.chainParams.GenesisHash, 0)
		require.NoError(t, err)
		require.Len(t, got.Grants, 1)
		require.Equal(t, g.Lane, got.Grants[0].Lane)
		require.Equal(t, lane.FirstPosition, got.Grants[0].First, "one grant caps nothing")
		require.Zero(t, got.Grants[0].Height)
		require.Zero(t, got.ScanHeight)
	})

	// A hand-out row whose values do not fit makes its lane unknown, and only that lane: the others
	// are still read. LaneGrantAtOrAbove, which answers for every lane at once, refuses it.
	for name, row := range map[string]struct {
		first  int64
		height int64
		// last, when set, is the row's last position.
		last int64
	}{
		"no first position":    {first: 0, height: 200},
		"first above the lane": {first: int64(lane.MaxPosition) + 1, height: 200},
		"height above 32 bits": {first: 1, height: int64(1) << 33},
		"last above the lane":  {first: 1, height: 200, last: int64(lane.MaxPosition) + 1},
		"last below the lane":  {first: 1, height: 200, last: -1},
	} {
		runLaneHandoutTests(t, "an unknown lane: "+name, func(t *testing.T, s *SQL) {
			ctx := context.Background()

			chain := storeCapChain(t, s, 1)
			setStoredAt(t, s, chain[1].Hash(), capAt(0))

			for i, at := range []int{-30, -20, -10} {
				recordTestGrantAt(t, s, 5, uint64(i)*1_000+1, uint64(i+1)*1_000, 1, capAt(at)) //nolint:gosec // a test index
			}

			tx, err := s.db.BeginTx(ctx, nil)
			require.NoError(t, err)

			last := row.last
			if last == 0 {
				last = row.first + 10
			}

			_, err = s.laneExec(ctx, tx, recordGrantSQL, 6, row.first, last, "test", row.height, nil)
			require.NoError(t, err)

			require.NoError(t, tx.Commit())

			got, err := s.LaneCap(ctx, chain[1].Hash(), 1)
			require.NoError(t, err)
			require.Equal(t, []uint8{6}, got.Unknown)
			require.Equal(t, []lane.CapGrant{{Lane: 5, First: 1_001, Height: 1, HandedAt: got.Grants[0].HandedAt}}, got.Grants, "lane 5 is read as before")

			// LaneGrantAtOrAbove reads no last position.
			if row.last == 0 {
				_, _, err = s.LaneGrantAtOrAbove(ctx, 100)
				require.Error(t, err)
			}
		})
	}
}

// utxoset's scan starts at the lower of the cap height and one above the lowest fork point between
// the target's chain and any stored block at or above the cap height off it, invalid ones
// included; a block above the target on its own chain forks at the target.
func TestLaneCapScanHeight(t *testing.T) {
	runLaneHandoutTests(t, "fork points", func(t *testing.T, s *SQL) {
		ctx := context.Background()
		chain := storeCapChain(t, s, 10)

		scan := func(target *model.Block, capHeight uint32) uint32 {
			t.Helper()

			got, err := s.LaneCap(ctx, target.Hash(), capHeight)
			require.NoError(t, err)

			return got.ScanHeight
		}

		require.Equal(t, uint32(6), scan(chain[8], 6), "blocks 9 and 10 descend from the target")

		// A branch of blocks 7 and 8 on block 6: the tip fell from it to 6, and a record created
		// then has created_height 7.
		storeCapBranch(t, s, chain[6].Hash(), 7, 2, 1)
		require.Equal(t, uint32(6), scan(chain[8], 6), "a fork at 6 changes nothing")
		require.Equal(t, uint32(7), scan(chain[8], 7), "a fork one below the cap height costs nothing")
		require.Equal(t, uint32(7), scan(chain[8], 8), "a fork at 6 steps the scan from 8 to 7")

		// a branch on block 3 reaching height 6, then invalidated
		branch := storeCapBranch(t, s, chain[3].Hash(), 4, 3, 2)
		_, err := s.InvalidateBlock(ctx, branch[0].Hash())
		require.NoError(t, err)
		require.Equal(t, uint32(4), scan(chain[8], 6), "an invalidated branch above the cap counts")

		// a branch on block 1 that stays below the cap height does not count
		storeCapBranch(t, s, chain[1].Hash(), 2, 4, 3)
		require.Equal(t, uint32(4), scan(chain[8], 6))

		// The other way round: the target is on the branch on block 3, and the main chain above it
		// is off the target's chain, as after a reorg to a shorter, heavier chain.
		require.Equal(t, uint32(4), scan(branch[2], 6), "the main chain forks from the branch at 3")
		require.Equal(t, uint32(2), scan(branch[2], 5), "at cap height 5 the branch on block 1 counts too")
	})

	runLaneHandoutTests(t, "a fork below the first read", func(t *testing.T, s *SQL) {
		prev := laneCapForkStep
		laneCapForkStep = 2

		t.Cleanup(func() { laneCapForkStep = prev })

		ctx := context.Background()
		chain := storeCapChain(t, s, 12)

		// a branch on block 2 reaching height 11: three steps down from the cap height 10, 2, 4 and
		// 8 heights, before it meets the main chain
		storeCapBranch(t, s, chain[2].Hash(), 3, 9, 1)

		got, err := s.LaneCap(ctx, chain[12].Hash(), 10)
		require.NoError(t, err)
		require.Equal(t, uint32(3), got.ScanHeight)

		// a branch on genesis itself
		storeCapBranch(t, s, s.chainParams.GenesisHash, 1, 11, 2)

		got, err = s.LaneCap(ctx, chain[12].Hash(), 10)
		require.NoError(t, err)
		require.Equal(t, uint32(1), got.ScanHeight)
	})

	// The cap time counts blocks on any chain, invalid ones included.
	runLaneHandoutTests(t, "the cap time from any chain", func(t *testing.T, s *SQL) {
		ctx := context.Background()
		chain := storeCapChain(t, s, 4)
		orphan := storeCapBranch(t, s, chain[2].Hash(), 3, 1, 1)

		_, err := s.InvalidateBlock(ctx, orphan[0].Hash())
		require.NoError(t, err)

		setStoredAt(t, s, chain[3].Hash(), capAt(10))
		setStoredAt(t, s, chain[4].Hash(), capAt(20))
		setStoredAt(t, s, orphan[0].Hash(), capAt(5))

		got, err := s.LaneCap(ctx, chain[4].Hash(), 3)
		require.NoError(t, err)
		require.True(t, capAt(5).Equal(got.Time), "the invalidated orphan was stored first: %s", got.Time)
		require.Equal(t, uint32(3), got.ScanHeight)
	})
}

// A failed read of the cap time, the target or the blocks fails the call. A failed read of one
// lane's hand-outs, a query error or a row that does not scan, makes only that lane unknown.
func TestLaneCapReadErrors(t *testing.T) {
	const (
		capTimeQ = `SELECT inserted_at FROM blocks`
		targetQ  = `SELECT id, height FROM blocks WHERE hash`
		blocksQ  = `SELECT id, parent_id, height FROM blocks`
		grantsQ  = `FROM lane_handout h LEFT JOIN lane_close`
	)

	target := &chainhash.Hash{0x42}
	capRow := func() *sqlmock.Rows { return sqlmock.NewRows([]string{"inserted_at"}).AddRow(capBase) }
	grantRows := func() *sqlmock.Rows {
		return sqlmock.NewRows([]string{"first", "last", "height", "handed_at", "lease_id", "kind", "last", "closed_at"})
	}
	noGrants := func(mock sqlmock.Sqlmock, from int) {
		for l := from; l <= lane.MaxLane; l++ {
			mock.ExpectQuery(grantsQ).WillReturnRows(grantRows())
		}
	}

	for _, tc := range []struct {
		name    string
		target  *chainhash.Hash
		expect  func(mock sqlmock.Sqlmock)
		cancel  bool
		wantErr string
		unknown []uint8
	}{
		{
			name: "the cap time",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(capTimeQ).WillReturnError(errors.NewStorageError("connection reset"))
			},
			wantErr: "read when the first block at or above height 3 was stored",
		},
		{
			name:   "the target",
			target: target,
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(capTimeQ).WillReturnRows(capRow())
				mock.ExpectQuery(targetQ).WillReturnError(errors.NewStorageError("connection reset"))
			},
			wantErr: "read the restart target",
		},
		{
			name:   "the blocks",
			target: target,
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(capTimeQ).WillReturnRows(capRow())
				mock.ExpectQuery(targetQ).WillReturnRows(sqlmock.NewRows([]string{"id", "height"}).AddRow(5, 5))
				mock.ExpectQuery(blocksQ).WillReturnError(errors.NewStorageError("connection reset"))
			},
			wantErr: "read the blocks from height 3",
		},
		{
			name:   "a block that does not scan",
			target: target,
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(capTimeQ).WillReturnRows(capRow())
				mock.ExpectQuery(targetQ).WillReturnRows(sqlmock.NewRows([]string{"id", "height"}).AddRow(5, 5))
				mock.ExpectQuery(blocksQ).WillReturnRows(sqlmock.NewRows([]string{"id", "parent_id", "height"}).AddRow("x", 4, 5))
			},
			wantErr: "scan the blocks from height 3",
		},
		{
			name:   "a block at a height out of range",
			target: target,
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(capTimeQ).WillReturnRows(capRow())
				mock.ExpectQuery(targetQ).WillReturnRows(sqlmock.NewRows([]string{"id", "height"}).AddRow(5, 5))
				mock.ExpectQuery(blocksQ).WillReturnRows(sqlmock.NewRows([]string{"id", "parent_id", "height"}).AddRow(5, 4, -1))
			},
			wantErr: "out-of-range height",
		},
		{
			name:   "a lane walk cut short by a cancelled context",
			cancel: true,
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(capTimeQ).WillReturnRows(capRow())
				mock.ExpectQuery(grantsQ).WillDelayFor(time.Minute).WillReturnRows(grantRows())
			},
			wantErr: "canceling query due to user request",
		},
		{
			name: "one lane's query and another's row",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(capTimeQ).WillReturnRows(capRow())
				mock.ExpectQuery(grantsQ).WillReturnError(errors.NewStorageError("statement timeout"))
				mock.ExpectPing()
				mock.ExpectQuery(grantsQ).WillReturnRows(grantRows().AddRow(1, 2, 3, "not a time", nil, nil, nil, nil))
				mock.ExpectPing()
				noGrants(mock, 2)
			},
			unknown: []uint8{0, 1},
		},
		{
			// A database restart partway through the lanes fails the call, not every lane after it.
			name: "a lane's query while the database does not answer",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(capTimeQ).WillReturnRows(capRow())
				mock.ExpectQuery(grantsQ).WillReturnError(errors.NewStorageError("connection reset"))
				mock.ExpectPing().WillReturnError(errors.NewStorageError("connection refused"))
			},
			wantErr: "read lane 0 hand-outs",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
			require.NoError(t, err)

			s := &SQL{db: &usql.DB{DB: db}, logger: ulogger.TestLogger{}}

			tc.expect(mock)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			if tc.cancel {
				time.AfterFunc(100*time.Millisecond, cancel)
			}

			got, err := s.LaneCap(ctx, tc.target, 3)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.Nil(t, got)

				return
			}

			require.NoError(t, err)
			require.Equal(t, tc.unknown, got.Unknown)
			require.Empty(t, got.Grants)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
