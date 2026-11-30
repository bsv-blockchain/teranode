package sql

import (
	"context"
	"testing"
	"time"

	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/stretchr/testify/require"
)

// recordTestGrant writes one hand-out row the way a grant is recorded, at height.
func recordTestGrant(t *testing.T, s *SQL, l uint8, first, last uint64, height uint32) {
	t.Helper()

	ctx := context.Background()

	tx, err := s.db.BeginTx(ctx, nil)
	require.NoError(t, err)

	_, err = s.laneExec(ctx, tx, recordGrantSQL, int(l), lane.ToSigned(first), lane.ToSigned(last), "test", int64(height), nil)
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

		got, err := s.LaneCapGrants(context.Background(), capHeight)
		require.NoError(t, err)
		require.Len(t, got, len(lanes), "a lane with no hand-out is absent")

		for _, g := range got {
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

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		_, err = s.LaneCapGrants(ctx, capHeight)
		require.Error(t, err, "a read that cannot run")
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
		})
	}
}
