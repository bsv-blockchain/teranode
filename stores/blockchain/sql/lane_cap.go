package sql

import (
	"bytes"
	"context"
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
// or above the height, recorded before the tip fell, is not found.
const laneCapGrantSQL = `SELECT first, height, handed_at, lease_id FROM lane_handout WHERE lane = $1 AND first < $2 ORDER BY first DESC LIMIT $3`

// laneOpenLeasesSQL reads the lease each lane is open under.
const laneOpenLeasesSQL = `SELECT lane, lease_id FROM lane_lease WHERE closed_at IS NULL`

// LaneCapGrants returns, for each lane with a hand-out, the grant below whose first position the
// lane's positions are older than height while the chain tip does not fall, by lane (laneCapGrant).
func (s *SQL) LaneCapGrants(ctx context.Context, height uint32) ([]lane.CapGrant, error) {
	open, err := s.laneOpenLeases(ctx)
	if err != nil {
		return nil, err
	}

	var out []lane.CapGrant

	for l := 0; l <= lane.MaxLane; l++ {
		g, ok, err := s.laneCapGrant(ctx, uint8(l), height, open[uint8(l)])
		if err != nil {
			return nil, err
		}

		if ok {
			out = append(out, g)
		}
	}

	return out, nil
}

// laneOpenLeases returns the lease each lane with an open lease is held under.
func (s *SQL) laneOpenLeases(ctx context.Context) (map[uint8][]byte, error) {
	rows, err := s.db.QueryContext(ctx, laneOpenLeasesSQL)
	if err != nil {
		return nil, errors.NewStorageError("read the open lane leases", err)
	}

	defer func() { _ = rows.Close() }()

	open := map[uint8][]byte{}

	for rows.Next() {
		var (
			l       int64
			leaseID []byte
		)

		if err = rows.Scan(&l, &leaseID); err != nil {
			return nil, errors.NewStorageError("scan an open lane lease", err)
		}

		if l >= 0 && l <= lane.MaxLane {
			open[uint8(l)] = leaseID
		}
	}

	if err = rows.Err(); err != nil {
		return nil, errors.NewStorageError("read the open lane leases", err)
	}

	return open, nil
}

// laneCapGrant walks lane l's grants from the newest down. Call G_j the oldest grant at or above
// height, or the slot after the newest grant when the newest is below it. Every position of a row's
// effective range, its first to one below the next row's first, is taken before the row two after it
// is recorded (lane.CapGrant), a handover's rows included, and G_{j-1} was handed out below height,
// so while the chain tip does not fall, every position below G_{j-2} was taken below height. After
// the tip falls, a position below G_{j-2} can have been taken at or above height: in an older grant
// recorded at or above it, which the walk does not read (laneCapGrantSQL), or while the tip stood
// above it and then fell back, which no row records. The cap grant is G_{j-2}; a lane with no G_{j-2}
// gets First lane.FirstPosition, which caps nothing. Its Height and HandedAt are the lowest of every
// row the walk read, from G_{j-2}, or the lane's first grant when there is none, up to the newest, so
// a window from them holds every position at or above First. A row at height 0 below a height above
// 0 whose lease is closed is left out of them: it is a seed's grant, whose positions are all mined
// below the snapshot's tip and whose records are written after the seeder released it. It returns false for a lane with no hand-out, and for one
// whose rows read are all seed rows, so its positioned records count as capped.
func (s *SQL) laneCapGrant(ctx context.Context, l uint8, height uint32, openLease []byte) (lane.CapGrant, bool, error) {
	var (
		g = lane.CapGrant{Lane: l, First: lane.FirstPosition, Height: math.MaxUint32}
		// belowRead and cutRead are set once the walk has read G_{j-1} and G_{j-2}.
		belowRead, cutRead bool
		// read counts the rows the walk read, and dated those that date the window (not a seed's).
		read, dated int
	)

	before := int64(math.MaxInt64)

	for !cutRead {
		rows, err := s.db.QueryContext(ctx, laneCapGrantSQL, int(l), before, capGrantPage)
		if err != nil {
			return g, false, errors.NewStorageError("read lane %d hand-outs", l, err)
		}

		n := 0

		for rows.Next() {
			var (
				first, h int64
				handedAt time.Time
				leaseID  []byte
			)

			if err = rows.Scan(&first, &h, &handedAt, &leaseID); err != nil {
				_ = rows.Close()

				return g, false, errors.NewStorageError("scan lane %d hand-out", l, err)
			}

			if first <= 0 || first > int64(lane.MaxPosition) || h < 0 || h > math.MaxUint32 {
				_ = rows.Close()

				return g, false, errors.NewProcessingError("lane %d hand-out at %d holds out-of-range values", l, first)
			}

			n++
			read++
			before = first

			if h > 0 || height == 0 || (openLease != nil && bytes.Equal(leaseID, openLease)) {
				dated++
				g.Height = min(g.Height, uint32(h))

				if g.HandedAt.IsZero() || handedAt.Before(g.HandedAt) {
					g.HandedAt = handedAt
				}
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

	if read == 0 || dated == 0 {
		return lane.CapGrant{}, false, nil
	}

	return g, true, nil
}
