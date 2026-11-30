package sql

import (
	"context"
	"database/sql"
	"math"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// capGrantPage is how many hand-out rows one step of a lane's walk reads.
const capGrantPage = 256

// laneCapGrantSQL reads a lane's hand-out rows below a position, newest first, through the
// primary key (lane, first). lane_handout has no index on height, so the walk goes down the key
// and stops at the first row below the height: it reads the grants newer than that row, and at
// most one page of capGrantPage rows past them. A grant older than that row with a height at or
// above the height, recorded before the tip fell, is not found.
const laneCapGrantSQL = `SELECT first, height, handed_at FROM lane_handout WHERE lane = $1 AND first < $2 ORDER BY first DESC LIMIT $3`

// laneGrantAtOrAboveSQL finds any one hand-out row at or above a height.
const laneGrantAtOrAboveSQL = `SELECT lane, first, height FROM lane_handout WHERE height >= $1 LIMIT 1`

// LaneGrantAtOrAbove returns one grant handed out at or above height, in any lane, or false when
// there is none. It reads at most one row, so it answers whether any exists without walking them.
func (s *SQL) LaneGrantAtOrAbove(ctx context.Context, height uint32) (lane.CapGrant, bool, error) {
	var l, first, h int64

	err := s.db.QueryRowContext(ctx, laneGrantAtOrAboveSQL, int64(height)).Scan(&l, &first, &h)
	if errors.Is(err, sql.ErrNoRows) {
		return lane.CapGrant{}, false, nil
	}

	if err != nil {
		return lane.CapGrant{}, false, errors.NewStorageError("read a lane hand-out at or above height %d", height, err)
	}

	if l < 0 || l > lane.MaxLane || first <= 0 || first > int64(lane.MaxPosition) || h > math.MaxUint32 {
		return lane.CapGrant{}, false, errors.NewProcessingError("lane %d hand-out at %d holds out-of-range values", l, first)
	}

	return lane.CapGrant{Lane: uint8(l), First: uint64(first), Height: uint32(h)}, true, nil
}

// LaneCapGrants returns, for each lane with one, the first grant handed out at or above height,
// by lane.
func (s *SQL) LaneCapGrants(ctx context.Context, height uint32) ([]lane.CapGrant, error) {
	var out []lane.CapGrant

	for l := 0; l <= lane.MaxLane; l++ {
		g, ok, err := s.laneCapGrant(ctx, uint8(l), height)
		if err != nil {
			return nil, err
		}

		if ok {
			out = append(out, g)
		}
	}

	return out, nil
}

// laneCapGrant walks lane l's grants from the newest down and returns the oldest one at or above
// height, or false when the newest is below it or the lane has none.
func (s *SQL) laneCapGrant(ctx context.Context, l uint8, height uint32) (lane.CapGrant, bool, error) {
	var (
		g     lane.CapGrant
		found bool
	)

	before := int64(math.MaxInt64)

	for {
		rows, err := s.db.QueryContext(ctx, laneCapGrantSQL, int(l), before, capGrantPage)
		if err != nil {
			return g, false, errors.NewStorageError("read lane %d hand-outs", l, err)
		}

		n, stop := 0, false

		for rows.Next() {
			var (
				first, h int64
				handedAt time.Time
			)

			if err = rows.Scan(&first, &h, &handedAt); err != nil {
				_ = rows.Close()

				return g, false, errors.NewStorageError("scan lane %d hand-out", l, err)
			}

			n++
			before = first

			if h < int64(height) {
				stop = true

				break
			}

			if first <= 0 || first > int64(lane.MaxPosition) || h > math.MaxUint32 {
				_ = rows.Close()

				return g, false, errors.NewProcessingError("lane %d hand-out at %d holds out-of-range values", l, first)
			}

			g, found = lane.CapGrant{Lane: l, First: uint64(first), Height: uint32(h), HandedAt: handedAt}, true
		}

		closeErr := rows.Close()

		if err = rows.Err(); err != nil {
			return g, false, errors.NewStorageError("read lane %d hand-outs", l, err)
		}

		if closeErr != nil {
			return g, false, errors.NewStorageError("read lane %d hand-outs", l, closeErr)
		}

		if stop || n < capGrantPage {
			return g, found, nil
		}
	}
}
