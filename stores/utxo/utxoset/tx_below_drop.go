package utxoset

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo/pruner"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// LaneFloorSource reads the stored lane floors. blockchain.ClientI satisfies it.
type LaneFloorSource = pruner.LaneFloorSource

// SetLaneFloorSource gives the pruner pass the lane floors it drops tx_below partitions by. At lanes
// a pass without one reports an error and drops none. Call it before the pruner runs.
func (s *Store) SetLaneFloorSource(source LaneFloorSource) { s.laneFloors = source }

// belowLockTimeout is how long closing or reopening a partition waits for each lock. Every statement
// on the parent that reaches the partition queues behind the request while it waits.
const belowLockTimeout = "500ms"

// belowReopenTimeout bounds how long reopening a partition tries for its locks, and
// belowReopenPause is between tries. A variable so a test can shorten the bound.
var belowReopenTimeout = 10 * time.Second

const belowReopenPause = 100 * time.Millisecond

// The session lock a pass holds, "utxs" "belo", beside the fixed keys of stamp.go, and the pause
// between tries for it.
const (
	belowPassLockKey1, belowPassLockKey2 = 0x75747873, 0x62656c6f
	belowPassPause                       = 100 * time.Millisecond
)

// belowPassReleaseTimeout bounds the unlock of a pass's lock and the close of its connection, so a
// connection that stops answering does not hang the pass.
const belowPassReleaseTimeout = 5 * time.Second

// belowDropFault is a test hook called before the highest position of a partition the floor rests
// inside is first read ("scan"), before a partition is closed ("close"), before the closed partition
// is judged again ("recheck") and before it is detached ("detach"). An error from it stops the drop
// there, as a crash would. nil in production.
var belowDropFault func(step, partition string) error

func (s *Store) belowFault(step string, p belowPartition, stats *belowDropStats) error {
	if belowDropFault == nil {
		return nil
	}

	err := belowDropFault(step, p.name())
	stats.crashed = stats.crashed || err != nil

	return err
}

// belowDropWait is the blocks a partition waits from the first pass that found the floor at the
// position it is judged at.
func (s *Store) belowDropWait() uint32 {
	if belowDropWaitOverride != nil {
		return *belowDropWaitOverride
	}

	return s.stampMargin() + s.undoMaxLife()
}

// belowPartitionsSQL lists the tx_below partitions in whichever state they are in: attached,
// pending detach or standalone, and closed or not.
const belowPartitionsSQL = `
SELECT c.relname,
       c.relispartition,
       COALESCE(i.inhdetachpending, false),
       EXISTS (SELECT 1 FROM pg_constraint k WHERE k.conrelid = c.oid AND k.conname = c.relname || '_closed')
  FROM pg_class c
  LEFT JOIN pg_inherits i
         ON i.inhrelid = c.oid AND i.inhparent = 'tx_below'::regclass
 WHERE c.relnamespace = (SELECT relnamespace FROM pg_class WHERE oid = 'tx_below'::regclass)
   AND c.relkind = 'r'
   AND c.relname ~ '^tx_below_l[0-9]+_p[0-9]+$'`

// belowLockParentSQL holds off a detach of a partition of tx_below until the transaction ends. Reads
// and writes go on beside it.
const belowLockParentSQL = `LOCK TABLE ONLY tx_below IN SHARE UPDATE EXCLUSIVE MODE`

// belowSettleSQL records the floor position a partition is judged at, and the height its wait runs
// from.
const belowSettleSQL = `
INSERT INTO tx_below_partition (lane, part, floor_position, settled_at) VALUES ($1, $2, $3, $4)
ON CONFLICT (lane, part) DO UPDATE SET floor_position = excluded.floor_position, settled_at = excluded.settled_at`

// belowSettledSQL and belowDroppedMarksSQL read every partition's record and every lane's dropped
// mark, once a pass.
const (
	belowSettledSQL      = `SELECT lane, part, floor_position, settled_at FROM tx_below_partition`
	belowDroppedMarksSQL = `SELECT lane, dropped FROM tx_below_lane`
)

// belowHighestSQL is the highest position any row of the named partition holds. It reads the whole
// partition by design.
const belowHighestSQL = `SELECT max(lane_position) FROM %s`

// belowListedSQL reports whether any row of the named partition holds a position in one of the
// ranges, given as their first and last positions. It reads the whole partition by design.
const belowListedSQL = `
SELECT EXISTS (SELECT 1 FROM %s
 WHERE lane_position <@ (SELECT range_agg(int8range(r.lo, r.hi, '[]'))
                           FROM unnest($1::bigint[], $2::bigint[]) AS r(lo, hi)))`

// belowRefuseSQL raises the refused height, which a drop does before it detaches. The others are the
// drop's records, written with the DROP TABLE in one transaction. The marks of refused blocks, the
// applied_block rows with an attempt token, go with it: such a block is never written again. A row
// with no token stays.
const (
	belowForgetPartitionSQL = `DELETE FROM tx_below_partition WHERE lane = $1 AND part = $2`
	belowRaiseDroppedSQL    = `INSERT INTO tx_below_lane (lane, dropped) VALUES ($1, $2)
ON CONFLICT (lane) DO UPDATE SET dropped = GREATEST(tx_below_lane.dropped, excluded.dropped)`
	belowRefuseSQL      = `UPDATE tx_below_state SET refused_height = GREATEST(refused_height, $1) WHERE id = 0`
	belowForgetMarksSQL = `DELETE FROM applied_block
 WHERE height <= (SELECT refused_height FROM tx_below_state WHERE id = 0) AND attempt IS NOT NULL`
)

// belowTable is one tx_below partition's table and the state it is in.
type belowTable struct {
	belowPartition
	attached      bool
	detachPending bool
	closed        bool
}

// belowSettled is a partition's row of tx_below_partition: the in-lane floor position it was last
// judged at, and the height of the first pass that found it there.
type belowSettled struct {
	floor uint64
	at    int32
}

// belowRecorded is what a pass knows from tx_below_partition and tx_below_lane.
type belowRecorded struct {
	settled map[belowPartition]belowSettled
	// dropped is, per lane, the in-lane position every position below which is gone.
	dropped map[uint8]uint64
}

// from is the lowest position the partition takes: its start, or the lane's dropped mark when that
// is inside it.
func (r belowRecorded) from(p belowPartition, width uint64) uint64 {
	return max(p.part*width, r.dropped[p.lane])
}

// belowJudgedAt is the floor position a partition that takes positions from from is judged at: the
// floor's, no further than the partition's end. partly says the floor rests inside the partition. ok
// is false when the floor is not past from, so nothing is judged.
func belowJudgedAt(p belowPartition, floor lane.StoredFloor, from, width uint64) (at uint64, partly, ok bool) {
	if end := p.end(width); floor.Position >= end {
		return end, false, true
	}

	if floor.Position > from {
		return floor.Position, true, true
	}

	return 0, false, false
}

// belowDropStats is what one partition's drop did, for its log line. crashed says the test hook
// stopped it, which leaves the partition as a crash would. closed says the partition may be closed
// and still attached.
type belowDropStats struct {
	check, closing, recheck, detach, drop time.Duration
	scanned, crashed, closed              bool
	positions, ranges                     int
}

// dropBelowPartitions drops each tx_below partition the rules allow at height, oldest first in its
// lane, and returns how many. It does nothing below utxostore_laneMigration lanes or under the
// retain-indefinitely setting, and with no floor source it reports that nothing can drop.
//
// A lane's floor counts only when its anchor is the pass's block or an ancestor of it, by
// blockHashStr; a lane whose newest floor is not has none. A partition is judged at its lane's floor
// position, or at its end when the floor has passed that; one the floor has not passed the first
// position of is not judged. It goes when (1) belowDropWait blocks have passed since the first pass
// that found that position, (2) when the floor rests inside it, every row of it is below the floor,
// and (3) no row of it holds a position the floor lists. A row in the way restarts the wait, so a
// partition held back is read once a wait. The partition is then closed to new rows, and the
// position, (2) and (3) are judged again on floors read after the close. If any fails it is kept,
// and otherwise blocks up to that floor's anchor are refused from then on, and it is detached and
// dropped.
//
// A closed partition refuses writes and the next pass waits for a new block. So a pass that leaves
// one attached, on an error, a keep or an unfinished detach, reopens it, and a failing pass reopens
// the closed ones it did not reach. One pending detach stays closed: nothing judges its rows again.
//
// One pass at a time runs on a database, and a second waits for it: it could otherwise reopen a
// partition the first is about to detach.
func (s *Store) dropBelowPartitions(ctx context.Context, height uint32, blockHashStr string) (int, error) {
	if !s.stopsMinedWrites() || s.retainIndefinitely {
		return 0, nil
	}

	if s.laneFloors == nil {
		return 0, errors.NewConfigurationError("[utxoset] no lane floor source: tx_below partitions cannot drop")
	}

	// Taken before anything is read, so the pass judges what no other pass is changing.
	release, err := s.lockBelowPass(ctx)
	if err != nil {
		return 0, err
	}

	defer release()

	tables, err := s.listBelowPartitions(ctx)
	if err != nil || len(tables) == 0 {
		return 0, err
	}

	blockHash, floors, recorded, err := s.readBelowPass(ctx, height, blockHashStr)
	if err != nil {
		return 0, s.reopenClosed(ctx, tables, err)
	}

	dropped := 0

	for i, table := range tables {
		var stats belowDropStats

		gone, err := s.dropBelowPartition(ctx, table, floors[table.lane], recorded, height, blockHash, &stats)
		if err != nil {
			if !stats.crashed {
				err = s.reopenClosed(ctx, tables[i+1:], err)
			}

			return dropped, err
		}

		if gone {
			dropped++
		}
	}

	return dropped, nil
}

// lockBelowPass takes the session lock a pass holds, on a connection of its own, and returns its
// release. It tries until the lock is free or ctx ends: a session waiting in pg_advisory_lock holds
// a snapshot, which the holder's detach would wait for.
func (s *Store) lockBelowPass(ctx context.Context) (func(), error) {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return nil, errors.NewStorageError("[utxoset] acquire the connection of the tx_below pass lock", err)
	}

	for {
		var locked bool
		if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1, $2)`, int32(belowPassLockKey1), int32(belowPassLockKey2)).Scan(&locked); err != nil {
			// The lock may have been granted, and closing the connection releases it.
			closeBelowPassConn(conn)

			return nil, errors.NewStorageError("[utxoset] take the tx_below pass lock", err)
		}

		if locked {
			break
		}

		select {
		case <-ctx.Done():
			conn.Release()

			return nil, errors.NewStorageError("[utxoset] wait for the tx_below pass lock", ctx.Err())
		case <-time.After(belowPassPause):
		}
	}

	// The connection is closed rather than returned when the unlock does not answer true, because a
	// pooled connection still holding the lock would stop every later pass.
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), belowPassReleaseTimeout)
		defer cancel()

		var released bool

		err := conn.QueryRow(ctx, `SELECT pg_advisory_unlock($1, $2)`,
			int32(belowPassLockKey1), int32(belowPassLockKey2)).Scan(&released)
		if err != nil || !released {
			closeBelowPassConn(conn)

			s.logger.Warnf("[utxoset] tx_below pass lock not released, its connection is closed instead: released %t, error %v", released, err)

			return
		}

		conn.Release()
	}, nil
}

// closeBelowPassConn closes a pass lock's connection instead of returning it to the pool.
func closeBelowPassConn(conn *pgxpool.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), belowPassReleaseTimeout)
	defer cancel()

	_ = conn.Hijack().Close(ctx)
}

// readBelowPass reads what a pass judges every partition by: the pass's block, the floors on its
// chain and what earlier passes recorded.
func (s *Store) readBelowPass(ctx context.Context, height uint32, blockHashStr string) (*chainhash.Hash,
	map[uint8]lane.StoredFloor, belowRecorded, error) {
	blockHash, err := passBlockHash(blockHashStr)
	if err != nil {
		return nil, nil, belowRecorded{}, err
	}

	floors, err := s.belowFloors(ctx, height, blockHash)
	if err != nil {
		return nil, nil, belowRecorded{}, err
	}

	recorded, err := s.readBelowRecorded(ctx)

	return blockHash, floors, recorded, err
}

// passBlockHash is the hash of the block a pass runs for. chainhash reads an empty string as the zero
// hash, so it is refused here.
func passBlockHash(blockHashStr string) (*chainhash.Hash, error) {
	if blockHashStr == "" {
		return nil, errors.NewProcessingError("[utxoset] the pass names no block: tx_below partitions cannot drop")
	}

	blockHash, err := chainhash.NewHashFromStr(blockHashStr)
	if err != nil {
		return nil, errors.NewProcessingError("[utxoset] the pass's block hash %q is not a hash: tx_below partitions cannot drop", blockHashStr, err)
	}

	return blockHash, nil
}

// belowFloors is the newest floor of each lane whose anchor is blockHash or an ancestor of it, keyed
// by lane. A lane with none reads as a floor at position 0, which has passed nothing.
func (s *Store) belowFloors(ctx context.Context, height uint32, blockHash *chainhash.Hash) (map[uint8]lane.StoredFloor, error) {
	stored, err := s.laneFloors.NewestLaneFloors(ctx, height+1)
	if err != nil {
		return nil, errors.NewStorageError("[utxoset] read the lane floors for the tx_below drop", err)
	}

	floors := make(map[uint8]lane.StoredFloor, len(stored))
	onChain := map[uint32]bool{}

	for _, floor := range stored {
		on, asked := onChain[floor.AnchorBlockID]
		if !asked {
			on, err = s.laneFloors.CheckBlockIsAncestorOfBlock(ctx, []uint32{floor.AnchorBlockID}, blockHash)
			if err != nil {
				return nil, errors.NewStorageError("[utxoset] check the anchor of lane %d's floor for the tx_below drop", floor.Lane, err)
			}

			onChain[floor.AnchorBlockID] = on
		}

		if on {
			floors[floor.Lane] = floor
		}
	}

	return floors, nil
}

// readBelowRecorded reads the partitions' records and the lanes' dropped marks.
func (s *Store) readBelowRecorded(ctx context.Context) (belowRecorded, error) {
	recorded := belowRecorded{settled: map[belowPartition]belowSettled{}, dropped: map[uint8]uint64{}}

	rows, err := s.pool.Query(ctx, belowSettledSQL)
	if err != nil {
		return recorded, errors.NewStorageError("[utxoset] read the tx_below partition records", err)
	}

	var (
		laneID  int16
		part    int64
		at      int64
		settled int32
	)

	if _, err := pgx.ForEachRow(rows, []any{&laneID, &part, &at, &settled}, func() error {
		p := belowPartition{lane: uint8(laneID), part: uint64(part)}       //nolint:gosec // as written from a partition
		recorded.settled[p] = belowSettled{floor: uint64(at), at: settled} //nolint:gosec // an in-lane position

		return nil
	}); err != nil {
		return recorded, errors.NewStorageError("[utxoset] read the tx_below partition records", err)
	}

	rows, err = s.pool.Query(ctx, belowDroppedMarksSQL)
	if err != nil {
		return recorded, errors.NewStorageError("[utxoset] read the lanes' dropped marks", err)
	}

	if _, err := pgx.ForEachRow(rows, []any{&laneID, &at}, func() error {
		recorded.dropped[uint8(laneID)] = uint64(at) //nolint:gosec // a lane and an in-lane position

		return nil
	}); err != nil {
		return recorded, errors.NewStorageError("[utxoset] read the lanes' dropped marks", err)
	}

	return recorded, nil
}

func (s *Store) listBelowPartitions(ctx context.Context) ([]belowTable, error) {
	rows, err := s.pool.Query(ctx, belowPartitionsSQL)
	if err != nil {
		return nil, errors.NewStorageError("[utxoset] list tx_below partitions", err)
	}

	defer rows.Close()

	var tables []belowTable

	for rows.Next() {
		var (
			name  string
			table belowTable
		)

		if err := rows.Scan(&name, &table.attached, &table.detachPending, &table.closed); err != nil {
			return nil, errors.NewStorageError("[utxoset] scan tx_below partition", err)
		}

		if _, err := fmt.Sscanf(name, "tx_below_l%d_p%d", &table.lane, &table.part); err != nil {
			return nil, errors.NewProcessingError("[utxoset] tx_below partition %s has no lane and number", name, err)
		}

		tables = append(tables, table)
	}

	if err := rows.Err(); err != nil {
		return nil, errors.NewStorageError("[utxoset] list tx_below partitions", err)
	}

	sort.Slice(tables, func(i, j int) bool {
		if tables[i].lane != tables[j].lane {
			return tables[i].lane < tables[j].lane
		}

		return tables[i].part < tables[j].part
	})

	return tables, nil
}

// dropBelowPartition runs dropBelowSteps and reopens the partition if they may have left it closed
// and attached, however they ended short of a crash. An error of theirs is returned before one of the
// reopen, which is then logged.
func (s *Store) dropBelowPartition(ctx context.Context, table belowTable, floor lane.StoredFloor,
	recorded belowRecorded, height uint32, blockHash *chainhash.Hash, stats *belowDropStats) (bool, error) {
	gone, err := s.dropBelowSteps(ctx, table, floor, recorded, height, blockHash, stats)

	switch {
	case !stats.closed || stats.crashed:
		return gone, err
	case err != nil:
		return gone, s.reopenAfter(ctx, table.belowPartition, err)
	default:
		return gone, s.reopenBelow(ctx, table.belowPartition)
	}
}

// dropBelowSteps drops one partition if the rules allow, and reports whether it did. Before the
// detach it raises the refused height to the anchor of the floor the recheck used: each block up to
// there is stored, and from the detach on no reader finds the partition's rows. A partition already
// detached, or pending detach, passed the rules and raised the height in a pass that did not finish,
// and is finished without judging it again, with a floor or without one. A pass stopped between the
// raise and the detach leaves the height raised and the partition attached, to be judged again.
//
// It keeps stats.closed true while the partition may be closed and attached.
func (s *Store) dropBelowSteps(ctx context.Context, table belowTable, floor lane.StoredFloor,
	recorded belowRecorded, height uint32, blockHash *chainhash.Hash, stats *belowDropStats) (bool, error) {
	p := table.belowPartition

	if table.attached && !table.detachPending {
		started := time.Now()
		stats.closed = table.closed

		keep, err := s.belowKeptForNow(ctx, p, floor, recorded, height, stats)
		if err != nil {
			return false, err
		}

		stats.check = time.Since(started)

		if keep {
			return false, nil
		}

		if !stats.closed {
			if err := s.belowFault("close", p, stats); err != nil {
				return false, err
			}

			started = time.Now()

			closed, err := s.closeBelow(ctx, p)
			// An error does not say the close did not commit: its answer may be lost.
			stats.closed = closed || err != nil

			if err != nil || !closed {
				return false, err
			}

			stats.closing = time.Since(started)
		}

		if err := s.belowFault("recheck", p, stats); err != nil {
			return false, err
		}

		started = time.Now()

		// Nothing lands in the partition from here, so a second look holds until it is gone.
		floors, err := s.belowFloors(ctx, height, blockHash)
		if err != nil {
			return false, err
		}

		floor = floors[p.lane]

		// The position the wait ran at, or the partition is judged from the start.
		at, partly, ok := belowJudgedAt(p, floor, recorded.from(p, s.belowWidth), s.belowWidth)
		if keep = !ok || at != recorded.settled[p].floor; !keep {
			if keep, err = s.belowHolds(ctx, p, floor, partly, stats); err != nil {
				return false, err
			}
		}

		stats.recheck = time.Since(started)

		if keep {
			return false, s.forgetBelowSettled(ctx, p, recorded)
		}

		// On its own and before the detach, so a detach or a drop left unfinished refuses them too.
		if _, err := s.pool.Exec(ctx, belowRefuseSQL, int32(floor.AnchorHeight)); err != nil { //nolint:gosec // a block height
			return false, errors.NewStorageError("[utxoset] refuse the blocks up to the anchor of the drop of partition %s", p.name(), err)
		}

		if err := s.belowFault("detach", p, stats); err != nil {
			return false, err
		}
	}

	started := time.Now()

	detached, err := s.detachBelow(ctx, table)
	if err != nil || !detached {
		return false, err
	}

	stats.closed = false
	stats.detach = time.Since(started)

	if s.dropHook != nil {
		s.dropHook(p.name())
	}

	started = time.Now()

	// Read before the drop's transaction, which has a short deadline. Nothing is written to a
	// detached table.
	mark, err := s.belowDropLeaves(ctx, p, recorded)
	if err != nil {
		return false, err
	}

	gone, err := s.dropDetachedBelow(ctx, p, mark)
	if err != nil || !gone {
		return false, err
	}

	stats.drop = time.Since(started)

	partitionsDropped.WithLabelValues("tx_below").Inc()

	// A list at a position of it must read the dropped mark again.
	s.belowPartitions.Delete(p)
	recorded.dropped[p.lane] = max(recorded.dropped[p.lane], mark)

	s.logger.Infof("[utxoset] dropped partition %s at height %d, leaving positions below %d gone: check %s, close %s, recheck %s, detach %s, drop %s, scanned %t, %d listed positions in %d ranges",
		p.name(), height, mark, stats.check.Round(time.Microsecond), stats.closing.Round(time.Microsecond),
		stats.recheck.Round(time.Microsecond), stats.detach.Round(time.Microsecond), stats.drop.Round(time.Microsecond),
		stats.scanned, stats.positions, stats.ranges)

	return true, nil
}

// belowKeptForNow records the floor position the partition is judged at, restarting the wait when it
// changes, and then judges rules 1 to 3 in turn. Nothing of the partition is read until it has
// waited.
func (s *Store) belowKeptForNow(ctx context.Context, p belowPartition, floor lane.StoredFloor, recorded belowRecorded,
	height uint32, stats *belowDropStats) (bool, error) {
	at, partly, ok := belowJudgedAt(p, floor, recorded.from(p, s.belowWidth), s.belowWidth)
	if !ok {
		return true, s.forgetBelowSettled(ctx, p, recorded)
	}

	settled, found := recorded.settled[p]
	if !found || settled.floor != at {
		settled = belowSettled{floor: at, at: int32(height)} //nolint:gosec // a block height

		if err := s.settleBelow(ctx, p, settled, recorded); err != nil {
			return false, err
		}
	}

	if int64(height) < int64(settled.at)+int64(s.belowDropWait()) {
		return true, nil
	}

	if partly {
		if err := s.belowFault("scan", p, stats); err != nil {
			return false, err
		}
	}

	held, err := s.belowHolds(ctx, p, floor, partly, stats)
	if err != nil || !held {
		return held, err
	}

	// The wait runs again, so the next read of the partition is a wait away.
	settled.at = int32(height) //nolint:gosec // a block height

	return true, s.settleBelow(ctx, p, settled, recorded)
}

func (s *Store) settleBelow(ctx context.Context, p belowPartition, settled belowSettled, recorded belowRecorded) error {
	if _, err := s.pool.Exec(ctx, belowSettleSQL, int16(p.lane), int64(p.part), int64(settled.floor), settled.at); err != nil { //nolint:gosec // a partition number and an in-lane position
		return errors.NewStorageError("[utxoset] record the floor partition %s is judged at", p.name(), err)
	}

	recorded.settled[p] = settled

	return nil
}

// forgetBelowSettled removes the partition's record, if it has one, so its wait starts again.
func (s *Store) forgetBelowSettled(ctx context.Context, p belowPartition, recorded belowRecorded) error {
	if _, found := recorded.settled[p]; !found {
		return nil
	}

	if _, err := s.pool.Exec(ctx, belowForgetPartitionSQL, int16(p.lane), int64(p.part)); err != nil { //nolint:gosec // a partition number
		return errors.NewStorageError("[utxoset] remove the record of partition %s", p.name(), err)
	}

	delete(recorded.settled, p)

	return nil
}

// belowHolds reports whether a row of the partition is in the way of its drop: when the floor rests
// inside it, one at or above the floor, and one at a position the floor lists.
func (s *Store) belowHolds(ctx context.Context, p belowPartition, floor lane.StoredFloor, partly bool,
	stats *belowDropStats) (bool, error) {
	if partly {
		highest, found, err := s.belowHighest(ctx, p)
		if err != nil {
			return false, err
		}

		stats.scanned = true

		if found && highest >= floor.Position {
			return true, nil
		}
	}

	return s.belowHoldsListed(ctx, p, floor, stats)
}

// belowHighest is the highest in-lane position a row of the partition holds; found is false for an
// empty one.
func (s *Store) belowHighest(ctx context.Context, p belowPartition) (highest uint64, found bool, err error) {
	dbTx, err := scanByDesign(ctx, s.pool)
	if err != nil {
		return 0, false, errors.NewStorageError("[utxoset] read the highest position of %s", p.name(), err)
	}

	defer rollbackScanTx(dbTx)

	var signed *int64
	if err := dbTx.QueryRow(ctx, fmt.Sprintf(belowHighestSQL, p.name())).Scan(&signed); err != nil {
		return 0, false, errors.NewStorageError("[utxoset] read the highest position of %s", p.name(), err)
	}

	if signed == nil {
		return 0, false, nil
	}

	_, highest = lane.Unpack(lane.FromSigned(*signed))

	return highest, true, nil
}

// belowDropLeaves is the mark the drop of the partition's detached table leaves: every position below
// it is gone. That is the partition's end when the floor had passed it, and otherwise one past its
// highest row, or its lowest position when it has none.
func (s *Store) belowDropLeaves(ctx context.Context, p belowPartition, recorded belowRecorded) (uint64, error) {
	end := p.end(s.belowWidth)
	if settled, found := recorded.settled[p]; !found || settled.floor >= end {
		return end, nil
	}

	highest, found, err := s.belowHighest(ctx, p)
	if err != nil {
		return 0, err
	}

	if !found {
		return recorded.from(p, s.belowWidth), nil
	}

	return highest + 1, nil
}

// belowHoldsListed reports whether a row of the partition holds a position the floor lists.
func (s *Store) belowHoldsListed(ctx context.Context, p belowPartition, floor lane.StoredFloor,
	stats *belowDropStats) (bool, error) {
	firsts, lasts, positions, err := belowListedRanges(floor.Listed, p, s.belowWidth)
	if err != nil {
		return false, err
	}

	stats.positions, stats.ranges = positions, len(firsts)

	if positions == 0 {
		return false, nil
	}

	stats.scanned = true

	dbTx, err := scanByDesign(ctx, s.pool)
	if err != nil {
		return false, errors.NewStorageError("[utxoset] check the listed positions of %s", p.name(), err)
	}

	defer rollbackScanTx(dbTx)

	var held bool
	if err := dbTx.QueryRow(ctx, fmt.Sprintf(belowListedSQL, p.name()), firsts, lasts).Scan(&held); err != nil {
		return false, errors.NewStorageError("[utxoset] check the listed positions of %s", p.name(), err)
	}

	return held, nil
}

// belowListedRanges is the runs of consecutive listed positions that fall in the partition, as the
// signed first and last position of each, and how many positions they hold.
func belowListedRanges(listed []byte, p belowPartition, width uint64) (firsts, lasts []int64, positions int, err error) {
	if len(listed) == 0 {
		return nil, nil, 0, nil
	}

	bitmap, err := lane.DecodeHoleData(listed)
	if err != nil {
		return nil, nil, 0, err
	}

	end := p.end(width)
	it := bitmap.Iterator()
	it.AdvanceIfNeeded(p.part * width)

	for it.HasNext() {
		at := it.Next()
		if at >= end {
			break
		}

		position := lane.ToSigned(lane.Pack(p.lane, at))

		if n := len(lasts); n > 0 && lasts[n-1]+1 == position {
			lasts[n-1] = position
		} else {
			firsts, lasts = append(firsts, position), append(lasts, position)
		}

		positions++
	}

	return firsts, lasts, positions, nil
}

// closeBelow adds a constraint no new row satisfies, so nothing lands in the partition while it is
// judged and dropped. The ALTER takes ACCESS EXCLUSIVE, so it waits for every transaction that has
// written to the partition: what they commit, the recheck sees. It reports false when the lock was
// not granted in time.
func (s *Store) closeBelow(ctx context.Context, p belowPartition) (bool, error) {
	return s.alterBelow(ctx, p, fmt.Sprintf("ALTER TABLE %[1]s ADD CONSTRAINT %[1]s_closed CHECK (false) NOT VALID", p.name()))
}

// reopenBelow takes the constraint off a partition that is still attached, trying while a lock is
// not granted, for at most belowReopenTimeout. The cancellation of ctx does not reach it.
func (s *Store) reopenBelow(ctx context.Context, p belowPartition) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), belowReopenTimeout)
	defer cancel()

	for {
		done, err := s.tryReopenBelow(ctx, p)
		if err != nil || done {
			return err
		}

		select {
		case <-ctx.Done():
			return errors.NewStorageError("[utxoset] reopen partition %s: its lock was not granted in time, so it still refuses writes", p.name(), ctx.Err())
		case <-time.After(belowReopenPause):
		}
	}
}

// tryReopenBelow reports false when a lock was not granted in time. The lock on tx_below holds off a
// detach while the partition's state is read and acted on. One pending detach or detached keeps its
// constraint, since nothing judges its rows again. It locks the parent first, as a detach does.
func (s *Store) tryReopenBelow(ctx context.Context, p belowPartition) (bool, error) {
	failed := func(err error) (bool, error) {
		if isLockTimeout(err) {
			return false, nil
		}

		return false, errors.NewStorageError("[utxoset] reopen partition %s", p.name(), err)
	}

	dbTx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return failed(err)
	}

	defer func() { _ = dbTx.Rollback(ctx) }()

	if _, err := dbTx.Exec(ctx, "SET LOCAL lock_timeout = '"+belowLockTimeout+"'; "+belowLockParentSQL); err != nil {
		return failed(err)
	}

	var attached, detachPending bool

	err = dbTx.QueryRow(ctx, partitionStateSQL, "tx_below", p.name()).Scan(&attached, &detachPending)
	if errors.Is(err, pgx.ErrNoRows) {
		return true, nil // dropped
	}

	if err != nil {
		return failed(err)
	}

	if !attached || detachPending {
		return true, nil
	}

	if _, err := dbTx.Exec(ctx, fmt.Sprintf("ALTER TABLE %[1]s DROP CONSTRAINT IF EXISTS %[1]s_closed", p.name())); err != nil {
		return failed(err)
	}

	if err := dbTx.Commit(ctx); err != nil {
		return failed(err)
	}

	return true, nil
}

// reopenClosed reopens the partitions of tables listed closed and still attached, for a pass that is
// failing with cause, and returns cause.
func (s *Store) reopenClosed(ctx context.Context, tables []belowTable, cause error) error {
	for _, table := range tables {
		if table.closed && table.attached && !table.detachPending {
			cause = s.reopenAfter(ctx, table.belowPartition, cause)
		}
	}

	return cause
}

// reopenAfter reopens a closed partition for a pass that is failing with cause, and returns cause.
func (s *Store) reopenAfter(ctx context.Context, p belowPartition, cause error) error {
	if err := s.reopenBelow(ctx, p); err != nil {
		s.logger.Warnf("[utxoset] partition %s stays closed after a failed pass: %v", p.name(), err)
	}

	return cause
}

func (s *Store) alterBelow(ctx context.Context, p belowPartition, ddl string) (bool, error) {
	// One simple-protocol message is one transaction, which SET LOCAL lasts for.
	_, err := s.pool.Exec(ctx, "SET LOCAL lock_timeout = '"+belowLockTimeout+"'; "+ddl)
	if isLockTimeout(err) {
		return false, nil
	}

	if err != nil {
		return false, errors.NewStorageError("[utxoset] alter partition %s", p.name(), err)
	}

	return true, nil
}

// detachBelow detaches the partition, or finishes a detach left pending. It reports false when the
// detach did not finish within detachTimeout.
func (s *Store) detachBelow(ctx context.Context, table belowTable) (bool, error) {
	mode := "CONCURRENTLY"

	switch {
	case table.detachPending:
		mode = "FINALIZE"
	case !table.attached:
		return true, nil
	}

	// With its own deadline, because CONCURRENTLY waits for every open transaction on the parent, and
	// FINALIZE for every older snapshot while it holds a lock on the parent that an attach waits for.
	dctx, cancel := context.WithTimeout(ctx, detachTimeout)
	defer cancel()

	if _, err := s.pool.Exec(dctx, fmt.Sprintf("ALTER TABLE tx_below DETACH PARTITION %s %s", table.name(), mode)); err != nil {
		if errors.Is(dctx.Err(), context.DeadlineExceeded) {
			s.logger.Warnf("[utxoset] detach of partition %s did not finish within %s; it is retried next block", table.name(), detachTimeout)

			return false, nil
		}

		return false, errors.NewStorageError("[utxoset] detach partition %s %s", table.name(), mode, err)
	}

	return true, nil
}

// dropDetachedBelow drops the detached table and records the drop, in one transaction under the
// lock a create of the partition takes, so a create either sees the table or the record of its
// drop. The attempt marks of the blocks up to the refused height, raised before the detach, go with
// it. It reports false when the lock is busy.
func (s *Store) dropDetachedBelow(ctx context.Context, p belowPartition, mark uint64) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, minedDropTimeout)
	defer cancel()

	dbTx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return false, errors.NewStorageError("[utxoset] begin the drop of partition %s", p.name(), err)
	}

	defer func() { _ = dbTx.Rollback(ctx) }()

	var locked bool
	if err := dbTx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock($1, $2)`, int32(partitionLockKey1), partitionLockKey2(p.name())).Scan(&locked); err != nil {
		return false, errors.NewStorageError("[utxoset] lock the drop of partition %s", p.name(), err)
	}

	if !locked {
		return false, nil
	}

	batch := &pgx.Batch{}
	batch.Queue("DROP TABLE " + p.name())
	batch.Queue(belowForgetPartitionSQL, int16(p.lane), int64(p.part)) //nolint:gosec // a partition number is at most MaxPosition
	batch.Queue(belowRaiseDroppedSQL, int16(p.lane), int64(mark))      //nolint:gosec // an in-lane position
	batch.Queue(belowForgetMarksSQL)

	if err := dbTx.SendBatch(ctx, batch).Close(); err != nil {
		return false, errors.NewStorageError("[utxoset] drop partition %s and record it", p.name(), err)
	}

	if err := dbTx.Commit(ctx); err != nil {
		return false, errors.NewStorageError("[utxoset] commit the drop of partition %s", p.name(), err)
	}

	return true, nil
}
