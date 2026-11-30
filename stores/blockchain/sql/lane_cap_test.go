package sql

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/stretchr/testify/require"
)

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

// A lane's cap grant is the grant two before its first grant at or above the height, found by
// walking the lane's grants down its primary key, across pages. Its height and time are the lowest
// of every grant read, and a lane with no hand-out has none.
func TestLaneCapGrants(t *testing.T) {
	runLaneHandoutTests(t, "two grants before the first at or above the height", func(t *testing.T, s *SQL) {
		const capHeight = 100

		// heights of each lane's grants, oldest first, and the index of the grant that is the cap
		// grant, -1 when the lane has no grant two before the first at or above the height and so caps nothing
		lanes := map[uint8]struct {
			heights    []uint32
			capIdx     int
			wantHeight uint32
			why        string
		}{
			1: {[]uint32{80, 90, 95, 100, 105}, 1, 90, "rising heights: 95 is the first below, 90 the grant before it"},
			2: {[]uint32{80, 85, 90}, 1, 85, "the newest is below the height: the second newest caps"},
			3: {[]uint32{200}, -1, 200, "one grant above the height"},
			4: {[]uint32{50}, -1, 50, "one grant below the height"},
			5: {[]uint32{90, 105}, -1, 90, "two grants, the first below: nothing before it"},
			6: {[]uint32{105, 110}, -1, 105, "two grants above the height"},
			7: {[]uint32{130, 60, 140, 150}, 0, 60, "the tip fell: the lowest height read is the grant below, not the cap grant's"},
			8: {[]uint32{100, 105, 110}, -1, 100, "every grant at or above the height"},
			// A known limit: grant 0's positions were taken at height 150, yet lie below the cap grant.
			11:  {[]uint32{150, 40, 50, 160, 170}, 1, 40, "the tip fell for two grants: the walk stops past the newer low one"},
			255: {[]uint32{150}, -1, 150, "the last lane"},
		}

		// lane 9: more grants than one page of the walk. Heights are 55 to 354, so the 255 newest
		// are at or above the height, the first below is the last of the first page, and the cap
		// grant, height 98, is the first of the second.
		const longLane = 9

		long := make([]uint32, 300)
		for i := range long {
			long[i] = uint32(i + 55)
		}

		lanes[longLane] = struct {
			heights    []uint32
			capIdx     int
			wantHeight uint32
			why        string
		}{long, 43, 98, "the cap grant is on the second page"}

		firstOf := func(i int) uint64 { return uint64(i)*1_000 + 1 }

		for l, c := range lanes {
			for i, h := range c.heights {
				recordTestGrant(t, s, l, firstOf(i), uint64(i+1)*1_000, h)
			}
		}

		// lane 10 has no hand-out at all

		// A seed's grant, at height 0 under the seeder's holder, is left out: lane 12 holds only
		// one, and in lane 14 only the later grant is read. Lane 13's height-0 grant, a
		// genesis-started node's, is read.
		seedHolder := lane.SeedHolderPrefix + "host"
		recordTestGrantBy(t, s, 12, 1, 1_000, 0, seedHolder)
		recordTestGrantBy(t, s, 13, 1, 1_000, 0, "teranode@host")
		recordTestGrantBy(t, s, 14, 1, 1_000, 0, seedHolder)
		recordTestGrantBy(t, s, 14, 1_001, 2_000, 150, "teranode@host")

		notSeeds := map[uint8]lane.CapGrant{13: {Lane: 13, First: lane.FirstPosition, Height: 0}, 14: {Lane: 14, First: lane.FirstPosition, Height: 150}}

		got, err := s.LaneCapGrants(context.Background(), capHeight)
		require.NoError(t, err)
		require.Len(t, got, len(lanes)+len(notSeeds), "a lane with no hand-out, or only a seed's, is absent")

		for _, g := range got {
			if want, isNotSeed := notSeeds[g.Lane]; isNotSeed {
				require.Equal(t, want.First, g.First, "lane %d", g.Lane)
				require.Equal(t, want.Height, g.Height, "lane %d", g.Lane)

				continue
			}

			c, ok := lanes[g.Lane]
			require.True(t, ok, "lane %d", g.Lane)

			wantFirst, handedIdx := lane.FirstPosition, 0
			if c.capIdx >= 0 {
				wantFirst, handedIdx = firstOf(c.capIdx), c.capIdx
			}

			var handedAt time.Time

			require.NoError(t, s.db.QueryRowContext(context.Background(),
				`SELECT handed_at FROM lane_handout WHERE lane = $1 AND first = $2`, int(g.Lane), lane.ToSigned(firstOf(handedIdx))).Scan(&handedAt))

			require.Equal(t, wantFirst, g.First, c.why)
			require.Equal(t, c.wantHeight, g.Height, c.why)
			require.True(t, handedAt.Equal(g.HandedAt), "%s: the time is the oldest grant read", c.why)
		}

		require.True(t, got[0].Below(lane.Pack(1, 1_000)))
		require.False(t, got[0].Below(lane.Pack(1, 1_001)))
		require.False(t, got[2].Below(lane.Pack(3, 1)), "a lane with no cap grant caps nothing")
		require.Equal(t, uint8(255), got[len(got)-1].Lane)

		// One row answers whether any grant is at or above a height, in any lane.
		one, ok, err := s.LaneGrantAtOrAbove(context.Background(), 354)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, uint8(longLane), one.Lane, "only the long lane's newest grant reaches height 354")
		require.Equal(t, firstOf(299), one.First)
		require.Equal(t, uint32(354), one.Height)

		_, ok, err = s.LaneGrantAtOrAbove(context.Background(), 355)
		require.NoError(t, err)
		require.False(t, ok)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		_, err = s.LaneCapGrants(ctx, capHeight)
		require.Error(t, err, "a read that cannot run")

		_, _, err = s.LaneGrantAtOrAbove(ctx, 100)
		require.Error(t, err, "a read that cannot run")
	})

	// A handover: P releases at 15,000 inside its second grant and C continues at 15,001. Whatever
	// the height, a position taken at or above it is never below the cap.
	runLaneHandoutTests(t, "a handover's rows", func(t *testing.T, s *SQL) {
		ctx := context.Background()

		open := func(height uint32) (lane.LeaseID, lane.Grant) {
			req := leaseOpen("pod")
			req.Height = height

			id, g, _, err := s.OpenLaneLease(ctx, req)
			require.NoError(t, err)

			return id, g
		}

		after := func(id lane.LeaseID, cur lane.Grant, height uint32) lane.Grant {
			req := leaseRenew(id, cur)
			req.WantGrant, req.CurrentLast, req.Height = true, cur.Last, height

			g, granted, _, _, err := s.RenewLaneLease(ctx, req)
			require.NoError(t, err)
			require.True(t, granted)

			return g
		}

		p, g1 := open(80)
		g2 := after(p, g1, 90)
		after(p, g2, 95)
		require.False(t, releaseWith(t, s, p, 0, 15_000, true))

		c, h1 := open(100)
		require.Equal(t, uint64(15_001), h1.First)
		after(c, h1, 105)
		require.Equal(t, [][2]uint64{{1, 10_000}, {10_001, 20_000}, {15_001, 25_000}, {25_001, 35_000}}, laneRanges(t, s, 0))

		// takes are the positions given out, by range, and the highest tip each can be taken at under
		// the rules: P's first grant before its spare was recorded at 95, the rest of P's before C
		// opened at 100, and C's at any height.
		takes := []struct {
			first  uint64
			height uint32
		}{{1, 95}, {10_001, 100}, {15_001, math.MaxUint32}, {25_001, math.MaxUint32}}

		for height, want := range map[uint32]lane.CapGrant{
			90:  {Lane: 0, First: lane.FirstPosition, Height: 80},
			100: {Lane: 0, First: 1, Height: 80},
			101: {Lane: 0, First: 10_001, Height: 90},
			105: {Lane: 0, First: 10_001, Height: 90},
			106: {Lane: 0, First: 15_001, Height: 100},
		} {
			got, err := s.LaneCapGrants(ctx, height)
			require.NoError(t, err)
			require.Len(t, got, 1)

			got[0].HandedAt = time.Time{}
			require.Equal(t, want, got[0], "cap height %d", height)

			for _, tk := range takes {
				if tk.height >= height {
					require.False(t, got[0].Below(lane.Pack(0, tk.first)), "cap height %d: a position taken at %d is capped", height, tk.height)
				}
			}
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

		got, err := s.LaneCapGrants(context.Background(), 100)
		require.NoError(t, err)
		require.Len(t, got, 1)
		require.Equal(t, g.Lane, got[0].Lane)
		require.Equal(t, lane.FirstPosition, got[0].First, "one grant caps nothing")
		require.Zero(t, got[0].Height)
	})

	// A hand-out row whose values do not fit is refused, not passed on.
	for name, row := range map[string]struct {
		first  int64
		height int64
	}{
		"no first position":    {0, 200},
		"first above the lane": {int64(lane.MaxPosition) + 1, 200},
		"height above 32 bits": {1, int64(1) << 33},
	} {
		runLaneHandoutTests(t, "refuses "+name, func(t *testing.T, s *SQL) {
			ctx := context.Background()

			tx, err := s.db.BeginTx(ctx, nil)
			require.NoError(t, err)

			_, err = s.laneExec(ctx, tx, recordGrantSQL, 6, row.first, row.first+10, "test", row.height, nil)
			require.NoError(t, err)
			require.NoError(t, tx.Commit())

			_, err = s.LaneCapGrants(ctx, 100)
			require.Error(t, err)

			_, _, err = s.LaneGrantAtOrAbove(ctx, 100)
			require.Error(t, err)
		})
	}
}
