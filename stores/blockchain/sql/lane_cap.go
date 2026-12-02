package sql

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// capGrantPage is how many hand-out rows one step of a lane's walk reads.
const capGrantPage = 256

// laneCapGrantSQL reads a lane's hand-out rows below a position, newest first, through the
// primary key (lane, first). lane_handout has no index on height, so the walk goes down the key
// and stops one row past the first row below the height: it reads the grants newer than that row,
// and at most one page of capGrantPage rows past them. A grant older than that row with a height at
// or above the height, recorded before the tip fell, is not found. It skips a seed's grant: a row at
// height 0 whose holder starts with lane.SeedHolderPrefix, compared case for case on both engines.
var laneCapGrantSQL = fmt.Sprintf(`SELECT first, height, handed_at FROM lane_handout WHERE lane = $1 AND first < $2 AND NOT (height = 0 AND substr(holder, 1, %d) = $4) ORDER BY first DESC LIMIT $3`, len(lane.SeedHolderPrefix))

// laneGrantAtOrAboveSQL finds any one hand-out row at or above a height.
const laneGrantAtOrAboveSQL = `SELECT lane, first, height FROM lane_handout WHERE height >= $1 LIMIT 1`

// LaneGrantAtOrAbove returns one grant handed out at or above height, in any lane, or false when
// there is none. It returns at most one row, but lane_handout has no index on height, so when no
// hand-out matches the database reads all of them; the seeder calls it on a database that should
// hold few or none.
func (s *SQL) LaneGrantAtOrAbove(ctx context.Context, height uint32) (lane.CapGrant, bool, error) {
	var l, first, h int64

	err := s.db.QueryRowContext(ctx, laneGrantAtOrAboveSQL, int64(height)).Scan(&l, &first, &h)
	if errors.Is(err, sql.ErrNoRows) {
		return lane.CapGrant{}, false, nil
	}

	if err != nil {
		return lane.CapGrant{}, false, errors.NewStorageError("read a lane hand-out at or above height %d", height, err)
	}

	if l < 0 || l > lane.MaxLane || first <= 0 || first > int64(lane.MaxPosition) || h < 0 || h > math.MaxUint32 {
		return lane.CapGrant{}, false, errors.NewProcessingError("lane %d hand-out at height %d holds out-of-range values (first position %d)", l, h, first)
	}

	return lane.CapGrant{Lane: uint8(l), First: uint64(first), Height: uint32(h)}, true, nil
}

// LaneCapGrants returns, for each lane with a hand-out other than a seed's grant, the grant below whose first position the
// lane's positions are older than height while the chain tip does not fall, by lane (laneCapGrant).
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

// laneCapGrant walks lane l's grants from the newest down. Call G_j the oldest grant at or above
// height, or the slot after the newest grant when the newest is below it. Every position of a row's
// effective range, its first to one below the next row's first, is taken before the row two after it
// is recorded (lane.CapGrant), a handover's rows included, and G_{j-1} was handed out below height,
// so while the chain tip does not fall, every position below G_{j-2} was taken below height. After the tip falls, a position below G_{j-2} can have been taken at or above height: in an
// older grant recorded at or above it, which the walk does not read (laneCapGrantSQL), or while the
// tip stood above it and then fell back, which no row records. The cap grant is G_{j-2}; a lane with no
// G_{j-2} gets First lane.FirstPosition, which caps nothing. Its Height and HandedAt are the
// lowest of every row the walk read, from G_{j-2}, or the lane's first grant when there is none, up
// to the newest, so a window from them holds every position at or above First. The walk never reads
// a seed's grant (laneCapGrantSQL), so it returns false for a lane with no other hand-out.
func (s *SQL) laneCapGrant(ctx context.Context, l uint8, height uint32) (lane.CapGrant, bool, error) {
	var (
		g = lane.CapGrant{Lane: l, First: lane.FirstPosition, Height: math.MaxUint32}
		// belowRead and cutRead are set once the walk has read G_{j-1} and G_{j-2}.
		belowRead, cutRead bool
		read               int
	)

	before := int64(math.MaxInt64)

	for !cutRead {
		rows, err := s.db.QueryContext(ctx, laneCapGrantSQL, int(l), before, capGrantPage, lane.SeedHolderPrefix)
		if err != nil {
			return g, false, errors.NewStorageError("read lane %d hand-outs", l, err)
		}

		n := 0

		for rows.Next() {
			var (
				first, h int64
				handedAt time.Time
			)

			if err = rows.Scan(&first, &h, &handedAt); err != nil {
				_ = rows.Close()

				return g, false, errors.NewStorageError("scan lane %d hand-out", l, err)
			}

			if first <= 0 || first > int64(lane.MaxPosition) || h < 0 || h > math.MaxUint32 {
				_ = rows.Close()

				return g, false, errors.NewProcessingError("lane %d hand-out at height %d holds out-of-range values (first position %d)", l, h, first)
			}

			n++
			read++
			before = first
			g.Height = min(g.Height, uint32(h))

			if g.HandedAt.IsZero() || handedAt.Before(g.HandedAt) {
				g.HandedAt = handedAt
			}

			switch {
			case !belowRead && h >= int64(height):
			case !belowRead:
				belowRead = true
			default:
				g.First, cutRead = uint64(first), true
			}

			if cutRead {
				break
			}
		}

		closeErr := rows.Close()

		if err = rows.Err(); err != nil {
			return g, false, errors.NewStorageError("read lane %d hand-outs", l, err)
		}

		if closeErr != nil {
			return g, false, errors.NewStorageError("read lane %d hand-outs", l, closeErr)
		}

		if n < capGrantPage {
			break
		}
	}

	if read == 0 {
		return lane.CapGrant{}, false, nil
	}

	return g, true, nil
}
