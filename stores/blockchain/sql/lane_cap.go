package sql

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"math"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	modeltime "github.com/bsv-blockchain/teranode/model/time"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// capGrantPage is how many hand-out rows one step of a lane's walk reads.
const capGrantPage = 256

// laneCapGrantSQL reads a lane's hand-out rows below a position, newest first, through the
// primary key (lane, first), each with the close of its lease when it has one. lane_handout has no
// index on time, so the walk goes down the key and stops where laneCapGrant finds the cap, reading
// at most one page of capGrantPage rows past that row. It skips a seed's grant: a row at height 0
// whose holder starts with lane.SeedHolderPrefix, compared case for case on both engines.
var laneCapGrantSQL = fmt.Sprintf(`SELECT h.first, h.last, h.height, h.handed_at, h.lease_id, c.kind, c.last, c.closed_at FROM lane_handout h LEFT JOIN lane_close c ON c.lease_id = h.lease_id WHERE h.lane = $1 AND h.first < $2 AND NOT (h.height = 0 AND substr(h.holder, 1, %d) = $4) ORDER BY h.first DESC LIMIT $3`, len(lane.SeedHolderPrefix))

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

// laneCapTimeSQL reads when the blockchain database first stored a block at or above a height, on
// any chain, invalid blocks included, through idx_height. inserted_at is CURRENT_TIMESTAMP: the
// transaction's start on Postgres and whole seconds on SQLite, both no later than the insert.
const laneCapTimeSQL = `SELECT inserted_at FROM blocks WHERE height >= $1 ORDER BY inserted_at LIMIT 1`

// laneCapBlocksSQL reads every stored block in a height range, on any chain, invalid blocks
// included, through idx_height.
const laneCapBlocksSQL = `SELECT id, parent_id, height FROM blocks WHERE height >= $1 AND height < $2`

// laneCapForkStep is how many heights below the cap height the scan bound first reads when an
// off-chain block above the cap forks below it; each further step doubles. A variable so a test can
// make a short fork take several steps.
var laneCapForkStep = 288

// LaneCap returns where block assembly's restart window starts for a reload against target with the
// cap at height (lane.Cap): the cap time, each lane's cap grant chosen by that time, the lanes whose
// hand-outs could not be read, and the height utxoset's scan starts from. A nil target, from an
// older client, leaves the scan height at the cap height. A lane whose walk fails, by a query error
// or a row out of range, while the database still answers a ping, is unknown and caps nothing; a
// failed cap time or scan height read, a walk that fails while the database does not answer, or a
// cancelled context, fails the call, so a database restart partway through the lanes fails the run
// rather than making every lane after it unknown.
func (s *SQL) LaneCap(ctx context.Context, target *chainhash.Hash, height uint32) (*lane.Cap, error) {
	capTime, err := s.laneCapTime(ctx, height)
	if err != nil {
		return nil, err
	}

	c := &lane.Cap{Height: height, Time: capTime, ScanHeight: height}

	if target != nil {
		if c.ScanHeight, err = s.laneCapScanHeight(ctx, target, height); err != nil {
			return nil, err
		}
	}

	for l := 0; l <= lane.MaxLane; l++ {
		g, ok, err := s.laneCapGrant(ctx, uint8(l), capTime)

		switch {
		case err != nil && ctx.Err() != nil:
			return nil, err
		case err != nil && s.db.PingContext(ctx) != nil:
			return nil, err
		case err != nil:
			s.logger.Warnf("[LaneCap] lane %d is unknown and caps nothing: %v", l, err)
			c.Unknown = append(c.Unknown, uint8(l))
		case ok:
			c.Grants = append(c.Grants, g)
		}
	}

	return c, nil
}

// laneCapTime returns when the blockchain database first stored a block at or above height, or a
// not found error when it never stored one.
func (s *SQL) laneCapTime(ctx context.Context, height uint32) (time.Time, error) {
	var at modeltime.CustomTime

	err := s.db.QueryRowContext(ctx, laneCapTimeSQL, int64(height)).Scan(&at)
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, errors.NewNotFoundError("no block is stored at or above the cap height %d", height)
	}

	if err != nil {
		return time.Time{}, errors.NewStorageError("read when the first block at or above height %d was stored", height, err)
	}

	return at.Time, nil
}

// laneCapBlock is one stored block of the scan bound's walk.
type laneCapBlock struct {
	parent int64
	height uint32
}

// laneCapScanHeight returns the lower of height and one above the lowest fork point between
// target's chain and any stored block at or above height that is not one of target's ancestors.
// A fall of the tip below height usually leaves such a block, the losing branch or the invalidated
// block, and a record the validator creates after the fall, on target's chain or a branch of it that
// forks at or above the fork point, has a created_height of the tip plus one, at least the fork
// point plus one. A block that descends from target forks at target. Limits: a fall that ends back
// on the same chain, a block invalidated and then revalidated, leaves no such block; and a fall onto
// a branch that forks lower and lies wholly below height is not among the blocks read, so its fork
// point is not counted. A record created during such a dip below the fork point counted is outside
// utxoset's scan. Blocks are
// read by height and walked by parent_id, so a branch that forks below height costs one more read
// of the heights below it, doubling, until every branch meets target's chain.
func (s *SQL) laneCapScanHeight(ctx context.Context, target *chainhash.Hash, height uint32) (uint32, error) {
	var targetID, targetHeight int64

	err := s.db.QueryRowContext(ctx, `SELECT id, height FROM blocks WHERE hash = $1`, target[:]).Scan(&targetID, &targetHeight)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, errors.NewProcessingError("the restart target %s is not stored", target.String())
	}

	if err != nil {
		return 0, errors.NewStorageError("read the restart target %s", target.String(), err)
	}

	if targetHeight < int64(height) {
		return 0, errors.NewProcessingError("the restart target %s at %d is below the cap height %d", target.String(), targetHeight, height)
	}

	blocks := map[int64]laneCapBlock{}

	if err = s.readLaneCapBlocks(ctx, blocks, int64(height), math.MaxInt64); err != nil {
		return 0, err
	}

	// onChain is target and its ancestors read so far; bottom is the parent of the lowest of them.
	onChain := map[int64]bool{}
	bottom := targetID

	extendChain := func() {
		for {
			b, ok := blocks[bottom]
			if !ok || onChain[bottom] {
				return
			}

			onChain[bottom] = true

			if b.parent == bottom {
				return
			}

			bottom = b.parent
		}
	}

	extendChain()

	// meet walks a block's parents to target's chain. It returns the fork point's height, or the
	// first parent not read yet. Results are kept for every block passed, so each is walked once.
	type meeting struct {
		height  uint32
		pending int64
		met     bool
	}

	memo := map[int64]meeting{}

	meet := func(id int64) (meeting, error) {
		var (
			path []int64
			m    meeting
		)

		for cur := id; ; {
			if onChain[cur] {
				m = meeting{height: blocks[cur].height, met: true}

				break
			}

			if known, ok := memo[cur]; ok {
				m = known

				break
			}

			b, ok := blocks[cur]
			if !ok {
				m = meeting{pending: cur}

				break
			}

			if b.parent == cur {
				return m, errors.NewProcessingError("block %d at height %d has no ancestor on the chain of the restart target %s", cur, b.height, target.String())
			}

			path = append(path, cur)
			cur = b.parent
		}

		for _, p := range path {
			memo[p] = m
		}

		return m, nil
	}

	scan := height
	pending := map[int64]bool{}

	note := func(m meeting) {
		if m.met {
			scan = min(scan, m.height+1)
		} else {
			pending[m.pending] = true
		}
	}

	for id := range blocks {
		if onChain[id] {
			continue
		}

		m, err := meet(id)
		if err != nil {
			return 0, err
		}

		note(m)
	}

	// Every pending parent is at one height below the lowest read, where target's chain has one
	// block: bottom. Read further down until every branch meets the chain.
	for lo, step := int64(height), int64(laneCapForkStep); len(pending) > 0; step *= 2 {
		if lo == 0 {
			return 0, errors.NewProcessingError("a block above the cap height %d has no ancestor on the chain of the restart target %s", height, target.String())
		}

		next := max(0, lo-step)
		if err = s.readLaneCapBlocks(ctx, blocks, next, lo); err != nil {
			return 0, err
		}

		extendChain()

		waiting := pending
		pending = map[int64]bool{}

		for id := range waiting {
			m, err := meet(id)
			if err != nil {
				return 0, err
			}

			note(m)
		}

		lo = next
	}

	return scan, nil
}

// readLaneCapBlocks adds every stored block with a height from lo to one below hi to blocks.
func (s *SQL) readLaneCapBlocks(ctx context.Context, blocks map[int64]laneCapBlock, lo, hi int64) error {
	rows, err := s.db.QueryContext(ctx, laneCapBlocksSQL, lo, hi)
	if err != nil {
		return errors.NewStorageError("read the blocks from height %d", lo, err)
	}

	defer func() { _ = rows.Close() }()

	for rows.Next() {
		var id, parent, h int64

		if err = rows.Scan(&id, &parent, &h); err != nil {
			return errors.NewStorageError("scan the blocks from height %d", lo, err)
		}

		if h < 0 || h > math.MaxUint32 {
			return errors.NewProcessingError("block %d holds an out-of-range height %d", id, h)
		}

		blocks[id] = laneCapBlock{parent: parent, height: uint32(h)}
	}

	if err = rows.Err(); err != nil {
		return errors.NewStorageError("read the blocks from height %d", lo, err)
	}

	return nil
}

// laneCapGrant walks lane l's grants from the newest down. Call G_j the lane's first grant handed
// out at or after capTime, the first block at or above the cap height (laneCapTime), or the slot
// after the newest grant when the newest was handed out before it. Every position of a row's
// effective range, its first to one below the next row's first, is taken before the row two after
// it is recorded (lane.CapGrant), a handover's rows included, and G_{j-1} was recorded before
// capTime, when no block at or above the cap height was stored, so the tip was below it. So every
// position below G_{j-2} was taken below the cap height, whatever the tip did after. The cap grant
// is G_{j-2}; a lane with no G_{j-2} gets First lane.FirstPosition, which caps nothing. Rows are
// recorded by rising first, so the walk stops at the second row handed out before capTime.
//
// It stops sooner at a row whose lease closed before capTime. A process stops taking a lease's
// positions before the lease closes, and a lane's leases never overlap, so everything taken under
// that row or an older one was taken below the cap height. The cap then starts at the first of the
// row above, the oldest of a newer lease. When the lease is the lane's newest, the lane is capped
// whole: First is one above the last position the lease can have given out, which is its newest row's
// last when it lapsed or reported a position not in 1 to that last, its reported last taken position
// when it released, and one below its oldest row's first when it released having taken none; never
// above lane.MaxPosition. A lane that gave out lane.MaxPosition keeps that one position, so it is not
// capped whole. The lane's next lease starts at or above First (handoverFrom).
//
// Height and HandedAt are the lowest of the rows the cap starts in and above: those read, less the
// closed lease's row the walk stopped at and any below it. When the lane's newest lease closed before
// capTime there is no such row: Height is the newest row's, and HandedAt is zero, or the newest row's
// when the lane gave out lane.MaxPosition. The walk never reads a seed's grant
// (laneCapGrantSQL), so it returns false for a lane with no other hand-out.
func (s *SQL) laneCapGrant(ctx context.Context, l uint8, capTime time.Time) (lane.CapGrant, bool, error) {
	var (
		g = lane.CapGrant{Lane: l, First: lane.FirstPosition, Height: math.MaxUint32}
		// belowRead is set once the walk has read G_{j-1}, and done once it has the cap.
		belowRead, done bool
		// emptyLease is set while the walk goes down the rows of the lane's newest lease, which closed
		// before capTime having taken nothing, to its oldest.
		emptyLease []byte
		read       int
	)

	before := int64(math.MaxInt64)

	for !done {
		rows, err := s.db.QueryContext(ctx, laneCapGrantSQL, int(l), before, capGrantPage, lane.SeedHolderPrefix)
		if err != nil {
			return g, false, errors.NewStorageError("read lane %d hand-outs", l, err)
		}

		n := 0

		for !done && rows.Next() {
			var (
				first, last, h int64
				handedAt       time.Time
				leaseID        []byte
				kind           sql.NullString
				closeLast      sql.NullInt64
				closedAt       sql.NullTime
			)

			if err = rows.Scan(&first, &last, &h, &handedAt, &leaseID, &kind, &closeLast, &closedAt); err != nil {
				_ = rows.Close()

				return g, false, errors.NewStorageError("scan lane %d hand-out", l, err)
			}

			if first <= 0 || first > int64(lane.MaxPosition) || last <= 0 || last > int64(lane.MaxPosition) || h < 0 || h > math.MaxUint32 {
				_ = rows.Close()

				return g, false, errors.NewProcessingError("lane %d hand-out at height %d holds out-of-range values (first position %d, last %d)", l, h, first, last)
			}

			n++

			switch {
			case emptyLease != nil:
				if done = !bytes.Equal(leaseID, emptyLease); !done {
					g.First = uint64(first)
				}
			case closedAt.Valid && closedAt.Time.Before(capTime):
				switch {
				case read > 0:
					// the rows read are newer leases': the cap starts at the oldest of them
					g.First, done = uint64(before), true
				case kind.String == closeClean && closeLast.Int64 == 0:
					g.First, g.Height, emptyLease = uint64(first), uint32(h), leaseID
				default:
					// a lapsed lease, or a release reporting a position its newest grant does not reach, can
					// have given out every position of that grant
					taken := last
					if kind.String == closeClean && closeLast.Int64 > 0 && closeLast.Int64 < last {
						taken = closeLast.Int64
					}

					g.First, g.Height, done = uint64(min(taken+1, int64(lane.MaxPosition))), uint32(h), true

					if taken == int64(lane.MaxPosition) {
						// no First is above the lane's last position, so the cap keeps it and the window must read it
						g.HandedAt = handedAt
					}
				}
			default:
				g.Height = min(g.Height, uint32(h))

				if g.HandedAt.IsZero() || handedAt.Before(g.HandedAt) {
					g.HandedAt = handedAt
				}

				switch {
				case !belowRead && !handedAt.Before(capTime):
				case !belowRead:
					belowRead = true
				default:
					g.First, done = uint64(first), true
				}
			}

			read++
			before = first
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
