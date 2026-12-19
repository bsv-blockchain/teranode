package sql

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/usql"
)

// The map and its neighbours, in the blockchain database.
//
// lane_map holds the map rows: per block, one row per lane the block took positions from, split
// over whole chunks when a row's hole data would pass 64 MB. On Postgres startup asks for
// hole_data STORAGE EXTERNAL, so hole data large enough to leave the row is stored out of line
// without a compression attempt; small hole data stays inline. See setLaneMapHoleDataStorage. Positions are the seven-byte position
// within the lane. Rows are insert-only and kept for ever, including after the block is
// invalidated; nothing references blocks by foreign key, so creating these tables takes no lock on
// blocks. The index on (lane, last) serves the reader query for rows ending above a lane floor. It
// is an index of the blockchain database, not of a UTXO store.
//
// lane_floor holds the per-lane floors: below floor every position was mined in the anchor block or
// an ancestor, except the listed positions, a portable 64-bit Roaring bitmap (NULL when none).
// InsertLaneFloors writes them and deletes its lanes' floors more than laneFloorKeep blocks below
// the new one (deleteOldLaneFloors); a late row insert deletes the floors above its block
// (markLateRows). Nothing else changes a floor. LaneFloorAnchors lists them without their lists, and
// LaneFloor reads one with its list.
// lane_gap holds the stretches a restore procedure jumps over, insert-only too. Its writer comes
// later; this build installs it so the schema exists before any historical numbering.
//
// lane_conversion_segment, lane_conversion_block and lane_conversion_complete record the
// historical conversion: each segment's bounds and frozen source, its main-chain prefix block by
// block with original heights, and its completion once every audit passed. All insert-only.
//
// The tables are created with the lane lease tables, behind the same catalog check, so a node role
// without CREATE starts on a schema its owner installed. Creating a new table takes no lock on an
// existing one.

var laneMapPostgresTables = []struct{ name, ddl string }{
	{"lane_map", `
		CREATE TABLE IF NOT EXISTS lane_map (
			block_id   BIGINT   NOT NULL,
			lane       SMALLINT NOT NULL,
			first      BIGINT   NOT NULL,
			last       BIGINT   NOT NULL,
			first_hole BIGINT   NOT NULL,
			tag        SMALLINT NOT NULL,
			hole_data  BYTEA,
			PRIMARY KEY (block_id, lane, first)
		);`},
	{"lane_map_lane_last", `CREATE INDEX IF NOT EXISTS lane_map_lane_last ON lane_map (lane, last);`},
	{"lane_floor", `
		CREATE TABLE IF NOT EXISTS lane_floor (
			lane            SMALLINT    NOT NULL,
			anchor_block_id BIGINT      NOT NULL,
			floor           BIGINT      NOT NULL,
			listed          BYTEA,
			written_at      TIMESTAMPTZ NOT NULL,
			PRIMARY KEY (lane, anchor_block_id)
		);`},
	{"lane_floor_anchor", `CREATE INDEX IF NOT EXISTS lane_floor_anchor ON lane_floor (anchor_block_id);`},
	{"lane_gap", `
		CREATE TABLE IF NOT EXISTS lane_gap (
			lane        SMALLINT    NOT NULL,
			first       BIGINT      NOT NULL,
			last        BIGINT      NOT NULL,
			backup_time TIMESTAMPTZ NOT NULL,
			recorded_at TIMESTAMPTZ NOT NULL,
			PRIMARY KEY (lane, first)
		);`},
	{"lane_conversion_segment", `
		CREATE TABLE IF NOT EXISTS lane_conversion_segment (
			segment             BIGINT      PRIMARY KEY,
			first               BIGINT      NOT NULL,
			prefix_last         BIGINT      NOT NULL,
			last                BIGINT      NOT NULL,
			source_tip_block_id BIGINT      NOT NULL,
			source_tip_hash     BYTEA       NOT NULL,
			manifest_digest     BYTEA       NOT NULL,
			created_at          TIMESTAMPTZ NOT NULL
		);`},
	{"lane_conversion_block", `
		CREATE TABLE IF NOT EXISTS lane_conversion_block (
			segment  BIGINT NOT NULL,
			seq      BIGINT NOT NULL,
			block_id BIGINT NOT NULL,
			height   BIGINT NOT NULL,
			first    BIGINT NOT NULL,
			count    BIGINT NOT NULL,
			PRIMARY KEY (segment, seq)
		);`},
	{"lane_conversion_complete", `
		CREATE TABLE IF NOT EXISTS lane_conversion_complete (
			segment      BIGINT      PRIMARY KEY,
			audit_digest BYTEA       NOT NULL,
			completed_at TIMESTAMPTZ NOT NULL
		);`},
}

// Advisory lock classes that serialise lane map and conversion writes on Postgres, in the
// two-key form pg_advisory_xact_lock(class, key), so they cannot collide with the single-key
// hand-out lock. A retry racing the first insert then waits for it and finds its rows.
const (
	laneMapLockClass     int32 = 726_573
	laneSegmentLockClass int32 = 726_574
	laneFloorLockClass   int32 = 726_575
)

// laneFloorsKey is laneFloorLockClass's one key. A floor insert and a late row insert each hold it,
// so a floor insert never interleaves with a late row insert (markLateRows).
const laneFloorsKey uint32 = 0

// laneLateRowsKey is the state key of the late-rows count (LaneLateRows), eight bytes big-endian.
const laneLateRowsKey = "LaneLateRows"

// laneWriteMu does the same on SQLite, where one process owns the file.
var laneWriteMu sync.Mutex

// lockLaneProcess holds laneWriteMu on SQLite and returns its release; on Postgres the advisory
// lock does the job, per block, and this does nothing.
func (s *SQL) lockLaneProcess() func() {
	if s.engine == util.Postgres {
		return func() {}
	}

	laneWriteMu.Lock()

	return laneWriteMu.Unlock
}

// laneWriteLockPoll is how often lockLaneProcessUntil tries laneWriteMu again.
const laneWriteLockPoll = time.Millisecond

// lockLaneProcessUntil is lockLaneProcess for a caller that can give up: on SQLite it tries
// laneWriteMu every laneWriteLockPoll, and returns an error holding nothing as soon as ctx has
// ended before a try, a free lock included.
func (s *SQL) lockLaneProcessUntil(ctx context.Context) (func(), error) {
	if s.engine == util.Postgres {
		return func() {
			// Nothing to release: on Postgres the lock is taken per block, inside the transaction.
		}, nil
	}

	ticker := time.NewTicker(laneWriteLockPoll)
	defer ticker.Stop()

	for {
		if err := ctx.Err(); err != nil {
			return nil, errors.NewStorageError("wait for the lane write lock", err)
		}

		if laneWriteMu.TryLock() {
			return laneWriteMu.Unlock, nil
		}

		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}
}

// lockLaneWrite takes the lock for one block's rows or for the segment tables, for the rest of tx
// on Postgres. On SQLite the caller holds laneWriteMu instead.
func (s *SQL) lockLaneWrite(ctx context.Context, tx *sql.Tx, class int32, key uint32) error {
	if s.engine != util.Postgres {
		return nil
	}

	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1, $2)`, class, int32(key)); err != nil { //nolint:gosec // the key is a block ID, bit for bit
		return storageTxError(err, "take the lane write lock")
	}

	return nil
}

// laneSegmentLockWait bounds how long a conversion segment write waits for the segment lock. A
// var so a test can shorten it.
var laneSegmentLockWait = 30 * time.Second

// lockLaneSegmentProcess takes laneWriteMu for a conversion segment write on SQLite, before its
// transaction begins, waiting at most laneSegmentLockWait; on Postgres it does nothing, and
// lockLaneSegmentTx takes the lock inside the transaction.
func (s *SQL) lockLaneSegmentProcess(ctx context.Context) (func(), error) {
	if s.engine == util.Postgres {
		return func() {
			// Nothing to release: on Postgres lockLaneSegmentTx takes the lock inside the transaction.
		}, nil
	}

	waitCtx, cancel := context.WithTimeout(ctx, laneSegmentLockWait)
	defer cancel()

	release, err := s.lockLaneProcessUntil(waitCtx)
	if err != nil {
		return nil, laneSegmentLockError(ctx, "another lane write in this process", err)
	}

	return release, nil
}

// lockLaneSegmentTx takes the conversion segment advisory lock for the rest of tx on Postgres, waiting
// at most laneSegmentLockWait, and reports whether that wait ran out. On SQLite the caller holds
// laneWriteMu instead (lockLaneSegmentProcess).
func (s *SQL) lockLaneSegmentTx(ctx context.Context, tx *sql.Tx) (bool, error) {
	if s.engine != util.Postgres {
		return false, nil
	}

	// A store opened with a shorter lock_timeout (convert-lane-history sets 10 seconds) would end the
	// wait early, without the holder lookup; for this transaction the deadline below ends it instead.
	if _, err := tx.ExecContext(ctx, fmt.Sprintf("SET LOCAL lock_timeout = '%dms'", (laneSegmentLockWait+time.Second).Milliseconds())); err != nil {
		return false, storageTxError(err, "set the lane conversion lock timeout")
	}

	waitCtx, cancel := context.WithTimeout(ctx, laneSegmentLockWait)
	defer cancel()

	if _, err := tx.ExecContext(waitCtx, `SELECT pg_advisory_xact_lock($1, $2)`, laneSegmentLockClass, int32(0)); err != nil {
		if ctx.Err() == nil && waitCtx.Err() != nil {
			return true, waitCtx.Err()
		}

		return false, storageTxError(err, "take the lane conversion lock")
	}

	return false, nil
}

// laneSegmentLockError is the error of a segment write that gave up waiting for the lock. A caller
// whose own context ended gets that error instead.
func laneSegmentLockError(ctx context.Context, holder string, err error) error {
	if ctx.Err() != nil {
		return errors.NewStorageError("wait for the lane conversion lock", ctx.Err())
	}

	return errors.NewStorageError("the lane conversion lock is held by %s; gave up after %s. Stop that holder or let it finish, then run the command again: a run resumes from what it recorded", holder, laneSegmentLockWait, err)
}

// laneSegmentLockHolder describes the Postgres session holding the segment advisory lock, from
// pg_locks and pg_stat_activity on a connection of its own, within 5 seconds. It never fails: a
// holder it cannot read in that time, an exhausted pool included, is named as unidentified.
func (s *SQL) laneSegmentLockHolder(ctx context.Context) string {
	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	var (
		pid                    int64
		app, addr, state, from string
	)

	err := s.db.QueryRowContext(readCtx, `
		SELECT a.pid, coalesce(a.application_name, ''), coalesce(host(a.client_addr), 'local'), coalesce(a.state, ''), coalesce(to_char(a.xact_start, 'YYYY-MM-DD HH24:MI:SS TZ'), '')
		FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
		WHERE l.locktype = 'advisory' AND l.granted AND l.classid = $1 AND l.objid = $2 AND l.objsubid = 2
		LIMIT 1`, laneSegmentLockClass, 0).Scan(&pid, &app, &addr, &state, &from)
	if err != nil {
		return "a Postgres session that could not be identified (" + err.Error() + ")"
	}

	return fmt.Sprintf("Postgres backend pid %d (application %q, client %s, state %q, transaction started %s)", pid, app, addr, state, from)
}

// laneMapSqliteDDL is the same schema for SQLite.
const laneMapSqliteDDL = `
	CREATE TABLE IF NOT EXISTS lane_map (
		block_id   INTEGER NOT NULL,
		lane       INTEGER NOT NULL,
		first      INTEGER NOT NULL,
		last       INTEGER NOT NULL,
		first_hole INTEGER NOT NULL,
		tag        INTEGER NOT NULL,
		hole_data  BLOB,
		PRIMARY KEY (block_id, lane, first)
	);
	CREATE INDEX IF NOT EXISTS lane_map_lane_last ON lane_map (lane, last);
	CREATE TABLE IF NOT EXISTS lane_floor (
		lane            INTEGER   NOT NULL,
		anchor_block_id INTEGER   NOT NULL,
		floor           INTEGER   NOT NULL,
		listed          BLOB,
		written_at      TIMESTAMP NOT NULL,
		PRIMARY KEY (lane, anchor_block_id)
	);
	CREATE INDEX IF NOT EXISTS lane_floor_anchor ON lane_floor (anchor_block_id);
	CREATE TABLE IF NOT EXISTS lane_gap (
		lane        INTEGER   NOT NULL,
		first       INTEGER   NOT NULL,
		last        INTEGER   NOT NULL,
		backup_time TIMESTAMP NOT NULL,
		recorded_at TIMESTAMP NOT NULL,
		PRIMARY KEY (lane, first)
	);
	CREATE TABLE IF NOT EXISTS lane_conversion_segment (
		segment             INTEGER   PRIMARY KEY,
		first               INTEGER   NOT NULL,
		prefix_last         INTEGER   NOT NULL,
		last                INTEGER   NOT NULL,
		source_tip_block_id INTEGER   NOT NULL,
		source_tip_hash     BLOB      NOT NULL,
		manifest_digest     BLOB      NOT NULL,
		created_at          TIMESTAMP NOT NULL
	);
	CREATE TABLE IF NOT EXISTS lane_conversion_block (
		segment  INTEGER NOT NULL,
		seq      INTEGER NOT NULL,
		block_id INTEGER NOT NULL,
		height   INTEGER NOT NULL,
		first    INTEGER NOT NULL,
		count    INTEGER NOT NULL,
		PRIMARY KEY (segment, seq)
	);
	CREATE TABLE IF NOT EXISTS lane_conversion_complete (
		segment      INTEGER   PRIMARY KEY,
		audit_digest BLOB      NOT NULL,
		completed_at TIMESTAMP NOT NULL
	);
`

// The two timestamped inserts are written out whole, once per engine, and each call site passes
// the constant itself, so no query text is built or chosen through a helper at run time: each
// reads the database clock in the form that engine stores.
const (
	insertConversionSegmentPostgres = `INSERT INTO lane_conversion_segment (segment, first, prefix_last, last, source_tip_block_id, source_tip_hash, manifest_digest, created_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, clock_timestamp())`
	insertConversionSegmentSQLite = `INSERT INTO lane_conversion_segment (segment, first, prefix_last, last, source_tip_block_id, source_tip_hash, manifest_digest, created_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, strftime('%Y-%m-%d %H:%M:%f', 'now'))`

	insertConversionCompletePostgres = `INSERT INTO lane_conversion_complete (segment, audit_digest, completed_at) VALUES ($1, $2, clock_timestamp())`
	insertConversionCompleteSQLite   = `INSERT INTO lane_conversion_complete (segment, audit_digest, completed_at) VALUES ($1, $2, strftime('%Y-%m-%d %H:%M:%f', 'now'))`

	insertLaneFloorSQLite = `INSERT INTO lane_floor (lane, anchor_block_id, floor, listed, written_at) VALUES ($1, $2, $3, $4, strftime('%Y-%m-%d %H:%M:%f', 'now'))`
)

// InsertLaneMapRows records the map rows of one block. Rows are insert-only: the first call for a
// block inserts all of them in one transaction; a retry with rows that say the same thing, by
// lane.SameRow, succeeds and writes nothing; a call whose rows differ from what is stored, by one
// row or by the set of rows, fails and writes nothing. The rows are checked with
// lane.CheckMapRows first. A block with no rows records nothing, so a later call with rows for it
// is a first insert. Rows are kept for ever: DeleteBlock, which the rewind tool uses, removes the
// block and leaves its rows. Block IDs come from a sequence that never hands one out again
// (BIGSERIAL, SQLite AUTOINCREMENT), so such rows name a block ID no block has, and a reader
// resolves rows through their blocks.
func (s *SQL) InsertLaneMapRows(ctx context.Context, blockID uint32, rows []lane.MapRow) error {
	if err := lane.CheckMapRows(rows); err != nil {
		return errors.NewProcessingError("block %d", blockID, err)
	}

	unlock, err := s.lockLaneProcessUntil(ctx)
	if err != nil {
		return errors.NewStorageError("lane map insert for block %d", blockID, err)
	}

	defer unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return errors.NewStorageError("begin lane map insert for block %d", blockID, err)
	}

	defer func() { _ = tx.Rollback() }()

	if err = s.insertLaneMapRowsTx(ctx, tx, blockID, rows); err != nil {
		return asStorageError(err, "lane map insert for block %d", blockID)
	}

	if err = tx.Commit(); err != nil {
		return errors.NewStorageError("commit lane map rows of block %d", blockID, err)
	}

	return nil
}

// insertLaneMapRowsTx is InsertLaneMapRows' write inside its transaction. On Postgres it takes the
// block's lane write lock first, held to the end of tx, so two writers of one block never both see
// no rows and insert different ones. On SQLite the lock is laneWriteMu, which only the caller can
// hold for the whole transaction: InsertLaneMapRows takes it (lockLaneProcessUntil) before it
// begins tx and releases it after the commit.
func (s *SQL) insertLaneMapRowsTx(ctx context.Context, tx *sql.Tx, blockID uint32, rows []lane.MapRow) error {
	if err := s.lockLaneWrite(ctx, tx, laneMapLockClass, blockID); err != nil {
		return err
	}

	existing, err := queryLaneMapRows(ctx, tx, `SELECT block_id, lane, first, last, first_hole, tag, hole_data FROM lane_map WHERE block_id = $1 ORDER BY lane, first`, int64(blockID))
	if err != nil {
		return err
	}

	if len(existing) > 0 {
		return sameRows(blockID, existing, rows)
	}

	for _, r := range rows {
		var holeData any
		if r.HoleData != nil {
			holeData = r.HoleData
		}

		if _, err = tx.ExecContext(ctx,
			`INSERT INTO lane_map (block_id, lane, first, last, first_hole, tag, hole_data) VALUES ($1, $2, $3, $4, $5, $6, $7)`,
			int64(blockID), int(r.Lane), positionArg(r.First), positionArg(r.Last), positionArg(r.FirstHole), int(r.Tag), holeData,
		); err != nil {
			return errors.NewStorageError("insert lane %d map row %d to %d of block %d", r.Lane, r.First, r.Last, blockID, err)
		}
	}

	return s.markLateRows(ctx, tx, blockID, rows)
}

// markLateRows handles a row insert for a block at least lane.DefaultSettleDepth (100) below the
// highest stored block, in the insert's transaction. Take a floor anchored at block 1,000 that lists
// block 900's coinbase position, and a mined step run again on block 900 that inserts its row now. A
// later floor reads only rows ending above the floor before it, so the position would stay listed
// for good. So the insert deletes every floor of its rows' lanes anchored at or above the block's
// height, and the next calculation starts from an older floor, or from position 1, and folds the
// row. It also adds one to the late-rows count, so a floor computed before it, which may have read
// the deleted floor or folded the block with no rows, is refused (InsertLaneFloors). Every anchor is
// at least 100 below a stored block, so no other insert can be late for a floor. An insert found
// shallow that turns deep before it commits is safe too: the mined step sets the block's mined_set
// only after its rows commit, and the calculator refuses a block without it. In normal running a
// block's rows go in near the tip, and this is one query that finds the block shallow.
func (s *SQL) markLateRows(ctx context.Context, tx *sql.Tx, blockID uint32, rows []lane.MapRow) error {
	if len(rows) == 0 {
		// No row went in, so no floor can miss one.
		return nil
	}

	var height, highest int64

	err := tx.QueryRowContext(ctx, `SELECT height, (SELECT MAX(height) FROM blocks) FROM blocks WHERE id = $1`, int64(blockID)).Scan(&height, &highest)
	if errors.Is(err, sql.ErrNoRows) {
		// No stored block, so no floor's walk can have read it.
		return nil
	}

	if err != nil {
		return errors.NewStorageError("read the height of block %d", blockID, err)
	}

	if highest-height < int64(lane.DefaultSettleDepth) {
		return nil
	}

	if err = s.lockLaneWrite(ctx, tx, laneFloorLockClass, laneFloorsKey); err != nil {
		return err
	}

	var lanes [lane.MaxLane + 1]bool

	for _, r := range rows {
		if lanes[r.Lane] {
			continue
		}

		lanes[r.Lane] = true

		if _, err = tx.ExecContext(ctx,
			`DELETE FROM lane_floor WHERE lane = $1 AND EXISTS (SELECT 1 FROM blocks b WHERE b.id = lane_floor.anchor_block_id AND b.height >= $2)`,
			int(r.Lane), height,
		); err != nil {
			return floorDeleteError(err, "delete lane %d floors at or above block %d", r.Lane, blockID)
		}
	}

	count, err := laneLateRows(ctx, tx)
	if err != nil {
		return err
	}

	var data [8]byte
	binary.BigEndian.PutUint64(data[:], count+1)

	if _, err = tx.ExecContext(ctx,
		`INSERT INTO state (key, data) VALUES ($1, $2) ON CONFLICT (key) DO UPDATE SET data = EXCLUDED.data, updated_at = CURRENT_TIMESTAMP`,
		laneLateRowsKey, data[:],
	); err != nil {
		return errors.NewStorageError("count block %d's late lane map rows", blockID, err)
	}

	return nil
}

// AddLaneMapPositions adds positions to one block's map rows of one lane, for the historical
// conversion, which runs with every process stopped. The block's rows of that lane become the rows
// of the union of the positions they list and the given ones, in one transaction under the block's
// lane write lock; its rows of other lanes are kept. It returns how many positions the lane's rows
// listed before and after. When the union adds nothing it writes nothing, so a run repeated after a
// kill finds its earlier additions in place. A row added for a block at least 100 below the highest
// stored block deletes that lane's floors at or above it, as a late insert does (markLateRows).
func (s *SQL) AddLaneMapPositions(ctx context.Context, blockID uint32, laneNum uint8, positions *roaring64.Bitmap) (before, after uint64, err error) {
	if positions == nil || positions.IsEmpty() {
		return 0, 0, errors.NewProcessingError("block %d lane %d: no positions to add", blockID, laneNum)
	}

	unlock, err := s.lockLaneProcessUntil(ctx)
	if err != nil {
		return 0, 0, errors.NewStorageError("lane map addition for block %d", blockID, err)
	}

	defer unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, 0, errors.NewStorageError("begin lane map addition for block %d", blockID, err)
	}

	defer func() { _ = tx.Rollback() }()

	if err = s.lockLaneWrite(ctx, tx, laneMapLockClass, blockID); err != nil {
		return 0, 0, asStorageError(err, "lane map addition for block %d", blockID)
	}

	existing, err := queryLaneMapRows(ctx, tx, `SELECT block_id, lane, first, last, first_hole, tag, hole_data FROM lane_map WHERE block_id = $1 AND lane = $2 ORDER BY first`, int64(blockID), int(laneNum))
	if err != nil {
		return 0, 0, err
	}

	union := roaring64.New()

	for _, r := range existing {
		taken, pErr := r.Positions()
		if pErr != nil {
			return 0, 0, errors.NewProcessingError("block %d lane %d map row starting %d", blockID, laneNum, r.First, pErr)
		}

		union.Or(taken)
	}

	before = union.GetCardinality()
	union.Or(positions)
	after = union.GetCardinality()

	if after == before {
		return before, after, nil
	}

	rows, err := lane.BuildMapRows(laneNum, union)
	if err != nil {
		return 0, 0, errors.NewProcessingError("block %d", blockID, err)
	}

	if _, err = tx.ExecContext(ctx, `DELETE FROM lane_map WHERE block_id = $1 AND lane = $2`, int64(blockID), int(laneNum)); err != nil {
		return 0, 0, errors.NewStorageError("delete lane %d map rows of block %d", laneNum, blockID, err)
	}

	for _, r := range rows {
		var holeData any
		if r.HoleData != nil {
			holeData = r.HoleData
		}

		if _, err = tx.ExecContext(ctx,
			`INSERT INTO lane_map (block_id, lane, first, last, first_hole, tag, hole_data) VALUES ($1, $2, $3, $4, $5, $6, $7)`,
			int64(blockID), int(r.Lane), positionArg(r.First), positionArg(r.Last), positionArg(r.FirstHole), int(r.Tag), holeData,
		); err != nil {
			return 0, 0, errors.NewStorageError("insert lane %d map row %d to %d of block %d", r.Lane, r.First, r.Last, blockID, err)
		}
	}

	if err = s.markLateRows(ctx, tx, blockID, rows); err != nil {
		return 0, 0, asStorageError(err, "lane map addition for block %d", blockID)
	}

	if err = tx.Commit(); err != nil {
		return 0, 0, errors.NewStorageError("commit lane map addition for block %d", blockID, err)
	}

	return before, after, nil
}

// floorDeleteError wraps a failed lane_floor delete, naming the missing grant when PostgreSQL refused
// it for privilege (42501).
func floorDeleteError(err error, format string, args ...any) error {
	if isInsufficientPrivilege(err) {
		return errors.NewStorageError(format+": the database role needs DELETE on lane_floor", append(args, err)...)
	}

	return storageTxError(err, format, args...)
}

// storageTxError wraps a driver error in a storage error, unless RetryTx would retry it: that one goes
// back as it is, since RetryTx reads the driver's error code and the wrap keeps only the text.
func storageTxError(err error, format string, args ...any) error {
	if usql.IsRetriable(err) {
		return err
	}

	return errors.NewStorageError(format, append(args, err)...)
}

// asStorageError wraps in a storage error a driver error that storageTxError returned as it is,
// once the transaction is over; a teranode error, and nil, pass through.
func asStorageError(err error, format string, args ...any) error {
	var typed *errors.Error
	if err == nil || errors.As(err, &typed) {
		return err
	}

	return errors.NewStorageError(format, append(args, err)...)
}

// laneLateRows reads the late-rows count, 0 before the first late insert.
func laneLateRows(ctx context.Context, q queryer) (uint64, error) {
	res, err := q.QueryContext(ctx, `SELECT data FROM state WHERE key = $1`, laneLateRowsKey)
	if err != nil {
		return 0, storageTxError(err, "query the late lane map rows count")
	}

	defer func() { _ = res.Close() }()

	if !res.Next() {
		if err = res.Err(); err != nil {
			return 0, storageTxError(err, "read the late lane map rows count")
		}

		return 0, nil
	}

	var data []byte
	if err = res.Scan(&data); err != nil {
		return 0, storageTxError(err, "scan the late lane map rows count")
	}

	if len(data) != 8 {
		return 0, errors.NewProcessingError("the stored late lane map rows count is %d bytes, not 8", len(data))
	}

	return binary.BigEndian.Uint64(data), nil
}

// LaneLateRows returns how many row inserts so far were late (markLateRows). A floor writer reads it
// before it computes and passes it to InsertLaneFloors.
func (s *SQL) LaneLateRows(ctx context.Context) (uint64, error) {
	count, err := laneLateRows(ctx, s.db)

	return count, asStorageError(err, "read the late lane map rows count")
}

// sameRows compares a retry with the rows already stored for a block.
func sameRows(blockID uint32, stored []lane.BlockMapRow, rows []lane.MapRow) error {
	sorted := append([]lane.MapRow(nil), rows...)
	sortRows(sorted)

	if len(stored) != len(sorted) {
		return errors.NewProcessingError("block %d already has %d lane map rows, not the %d given", blockID, len(stored), len(sorted))
	}

	for i := range sorted {
		same, err := lane.SameRow(stored[i].MapRow, sorted[i])
		if err != nil {
			return errors.NewProcessingError("block %d lane map row %d", blockID, i, err)
		}

		if !same {
			return errors.NewProcessingError("block %d already has a different lane %d map row starting %d", blockID, stored[i].Lane, stored[i].First)
		}
	}

	return nil
}

func sortRows(rows []lane.MapRow) {
	for i := 1; i < len(rows); i++ {
		for j := i; j > 0 && (rows[j].Lane < rows[j-1].Lane || rows[j].Lane == rows[j-1].Lane && rows[j].First < rows[j-1].First); j-- {
			rows[j], rows[j-1] = rows[j-1], rows[j]
		}
	}
}

// LaneMapRows returns one block's map rows by lane and first position, each checked.
func (s *SQL) LaneMapRows(ctx context.Context, blockID uint32) ([]lane.MapRow, error) {
	got, err := queryLaneMapRows(ctx, s.db, `SELECT block_id, lane, first, last, first_hole, tag, hole_data FROM lane_map WHERE block_id = $1 ORDER BY lane, first`, int64(blockID))
	if err != nil {
		return nil, err
	}

	rows := make([]lane.MapRow, len(got))
	for i := range got {
		rows[i] = got[i].MapRow
	}

	return rows, nil
}

// LaneMapRowsEndingAbove returns every map row of a lane whose last position is above the position
// above, from every stored block at maxHeight or below, by block and first position, each checked.
// A reader passes a floor's position minus one, so the rows covering the floor itself come back.
// above is at most MaxPosition+1, which no row ends above; a larger one is refused. Rows of a block
// that is not stored are not returned.
func (s *SQL) LaneMapRowsEndingAbove(ctx context.Context, laneNum uint8, above uint64, maxHeight uint32) ([]lane.BlockMapRow, error) {
	if above > lane.MaxPosition+1 {
		return nil, errors.NewProcessingError("position %d is past the largest floor, %d", above, uint64(lane.MaxPosition)+1)
	}

	return queryLaneMapRows(ctx, s.db, `SELECT m.block_id, m.lane, m.first, m.last, m.first_hole, m.tag, m.hole_data FROM lane_map m JOIN blocks b ON b.id = m.block_id WHERE m.lane = $1 AND m.last > $2 AND b.height <= $3 ORDER BY m.block_id, m.first`, int(laneNum), positionArg(above), int64(maxHeight))
}

// LaneMapRowsEndingAboveFloors returns, for each of several lanes, what LaneMapRowsEndingAbove
// returns for it, in one query on Postgres: by lane, then block and first position, each checked.
// A lane asked for twice is refused.
func (s *SQL) LaneMapRowsEndingAboveFloors(ctx context.Context, bounds []lane.RowsAbove) ([]lane.BlockMapRow, error) {
	if len(bounds) == 0 {
		return nil, nil
	}

	bounds = slices.Clone(bounds)
	slices.SortFunc(bounds, func(a, b lane.RowsAbove) int { return int(a.Lane) - int(b.Lane) })

	lanes := make([]int32, len(bounds))
	above := make([]int64, len(bounds))
	maxHeights := make([]int64, len(bounds))

	for i, b := range bounds {
		if i > 0 && bounds[i-1].Lane == b.Lane {
			return nil, errors.NewProcessingError("lane %d is asked for twice", b.Lane)
		}

		if b.Above > lane.MaxPosition+1 {
			return nil, errors.NewProcessingError("position %d is past the largest floor, %d", b.Above, uint64(lane.MaxPosition)+1)
		}

		lanes[i], above[i], maxHeights[i] = int32(b.Lane), int64(b.Above), int64(b.MaxHeight) //nolint:gosec // above is at most 2^56
	}

	if s.engine != util.Postgres {
		var out []lane.BlockMapRow

		for _, b := range bounds {
			rows, err := s.LaneMapRowsEndingAbove(ctx, b.Lane, b.Above, b.MaxHeight)
			if err != nil {
				return nil, err
			}

			out = append(out, rows...)
		}

		return out, nil
	}

	return queryLaneMapRows(ctx, s.db, `SELECT m.block_id, m.lane, m.first, m.last, m.first_hole, m.tag, m.hole_data
		FROM unnest($1::int[], $2::bigint[], $3::bigint[]) AS q(lane, above, max_height)
		JOIN lane_map m ON m.lane = q.lane AND m.last > q.above
		JOIN blocks b ON b.id = m.block_id AND b.height <= q.max_height
		ORDER BY m.lane, m.block_id, m.first`, lanes, above, maxHeights)
}

// NewestLaneFloors returns each lane's newest floor anchored below belowHeight (by height, then by
// block ID), checked, with its anchor. A floor calculation starts from these when each is on its
// anchor's chain. The floor writer stores every lane at every anchor, so the newest anchored height
// below belowHeight normally holds every lane's newest floor. Take belowHeight 5,000 and floors at
// 4,999 for lanes 7 and 9, with lane 12's newest at 4,900 because its floor was refused since: the
// first read finds 4,999 by walking idx_height down, the second reads that height's floors through
// lane_floor_anchor, and only lane 12, missing there, is read on its own. The first read looks only
// laneFloorKeep blocks down, so it stays short when no floor is stored; with none there, every lane
// is read on its own. A floor or late row written meanwhile is in none of the reads. On SQLite a
// block deleted meanwhile by the rewind tool, which takes no lane lock, can be.
func (s *SQL) NewestLaneFloors(ctx context.Context, belowHeight uint32) ([]lane.StoredFloor, error) {
	// The reads see one state. On Postgres they share a snapshot. On SQLite they hold the lane write
	// mutex, which every floor and late row writer takes, rather than a read transaction that would
	// hold the shared cache's table locks against those writers.
	if s.engine != util.Postgres {
		unlock, err := s.lockLaneProcessUntil(ctx)
		if err != nil {
			return nil, errors.NewStorageError("read the newest lane floors below height %d", belowHeight, err)
		}

		defer unlock()

		return s.newestLaneFloors(ctx, s.db, belowHeight)
	}

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, errors.NewStorageError("begin the newest lane floors read below height %d", belowHeight, err)
	}

	defer func() { _ = tx.Rollback() }()

	return s.newestLaneFloors(ctx, tx, belowHeight)
}

// newestLaneFloors is NewestLaneFloors' reads, on q.
func (s *SQL) newestLaneFloors(ctx context.Context, q queryer, belowHeight uint32) ([]lane.StoredFloor, error) {
	lowest := max(int64(belowHeight)-int64(s.laneFloorKeep), 0)

	top, found, err := newestFloorHeight(ctx, q, belowHeight, lowest)
	if err != nil {
		return nil, err
	}

	if s.newestFloorsReadHook != nil {
		s.newestFloorsReadHook()
	}

	var newest []lane.StoredFloor

	if found {
		// Blocks at one height are ordered by ID, newest first, so each lane's first row is its newest.
		newest, err = queryStoredFloors(ctx, q, `SELECT f.lane, f.anchor_block_id, f.floor, f.listed, b.height, b.hash
			FROM blocks b JOIN lane_floor f ON f.anchor_block_id = b.id
			WHERE b.height = $1 ORDER BY f.lane, b.id DESC`, top)
		if err != nil {
			return nil, err
		}
	}

	out := make([]lane.StoredFloor, 0, len(newest))
	have := map[uint8]bool{}

	for _, f := range newest {
		if !have[f.Lane] {
			have[f.Lane] = true
			out = append(out, f)
		}
	}

	lanes, err := storedFloorLanes(ctx, q)
	if err != nil {
		return nil, err
	}

	for _, l := range lanes {
		if have[l] {
			continue
		}

		older, err := queryStoredFloors(ctx, q, `SELECT f.lane, f.anchor_block_id, f.floor, f.listed, b.height, b.hash
			FROM lane_floor f JOIN blocks b ON b.id = f.anchor_block_id
			WHERE f.lane = $1 AND b.height < $2 ORDER BY b.height DESC, f.anchor_block_id DESC LIMIT 1`, int(l), int64(belowHeight))
		if err != nil {
			return nil, err
		}

		out = append(out, older...)
	}

	slices.SortFunc(out, func(a, b lane.StoredFloor) int { return int(a.Lane) - int(b.Lane) })

	return out, nil
}

// newestFloorHeight returns the newest height from lowest to below belowHeight with a block that
// anchors a floor.
func newestFloorHeight(ctx context.Context, q queryer, belowHeight uint32, lowest int64) (int64, bool, error) {
	res, err := q.QueryContext(ctx, `SELECT b.height FROM blocks b
		WHERE b.height < $1 AND b.height >= $2 AND EXISTS (SELECT 1 FROM lane_floor f WHERE f.anchor_block_id = b.id)
		ORDER BY b.height DESC LIMIT 1`, int64(belowHeight), lowest)
	if err != nil {
		return 0, false, errors.NewStorageError("find the newest lane floor anchor below height %d", belowHeight, err)
	}

	defer func() { _ = res.Close() }()

	if !res.Next() {
		if err = res.Err(); err != nil {
			return 0, false, errors.NewStorageError("read the newest lane floor anchor below height %d", belowHeight, err)
		}

		return 0, false, nil
	}

	var top int64

	if err = res.Scan(&top); err != nil {
		return 0, false, errors.NewStorageError("scan the newest lane floor anchor below height %d", belowHeight, err)
	}

	return top, true, nil
}

// storedFloorLanes returns every lane with a stored floor, by lane, with one primary key probe per
// lane rather than a scan of the floors.
func storedFloorLanes(ctx context.Context, q queryer) ([]uint8, error) {
	res, err := q.QueryContext(ctx, `WITH RECURSIVE l(lane) AS (
			SELECT MIN(lane) FROM lane_floor
			UNION ALL
			SELECT (SELECT MIN(f.lane) FROM lane_floor f WHERE f.lane > l.lane) FROM l WHERE l.lane IS NOT NULL
		) SELECT lane FROM l WHERE lane IS NOT NULL`)
	if err != nil {
		return nil, errors.NewStorageError("list the lanes with a stored floor", err)
	}

	defer func() { _ = res.Close() }()

	var out []uint8

	for res.Next() {
		var l int

		if err = res.Scan(&l); err != nil {
			return nil, errors.NewStorageError("scan a lane with a stored floor", err)
		}

		if l < 0 || l > lane.MaxLane {
			return nil, errors.NewProcessingError("a stored lane floor has lane %d", l)
		}

		out = append(out, uint8(l))
	}

	if err = res.Err(); err != nil {
		return nil, errors.NewStorageError("read the lanes with a stored floor", err)
	}

	return out, nil
}

// queryStoredFloors runs a query returning lane, anchor_block_id, floor, listed, height and hash, and
// returns the floors, each checked.
func queryStoredFloors(ctx context.Context, q queryer, query string, args ...any) ([]lane.StoredFloor, error) {
	res, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, errors.NewStorageError("query stored lane floors", err)
	}

	defer func() { _ = res.Close() }()

	var out []lane.StoredFloor

	for res.Next() {
		var (
			laneNum                    int
			anchorID, position, height int64
			listed, hash               []byte
		)

		if err = res.Scan(&laneNum, &anchorID, &position, &listed, &height, &hash); err != nil {
			return nil, errors.NewStorageError("scan a stored lane floor", err)
		}

		f, err := storedFloorOf(laneNum, anchorID, position, listed, height, hash)
		if err != nil {
			return nil, err
		}

		out = append(out, *f)
	}

	if err = res.Err(); err != nil {
		return nil, errors.NewStorageError("read stored lane floors", err)
	}

	return out, nil
}

// LaneHasRowsAtOrBelow reports whether a lane has any map row of a stored block at maxHeight or
// below. The query stops at the first such row; answering false can examine many.
func (s *SQL) LaneHasRowsAtOrBelow(ctx context.Context, laneNum uint8, maxHeight uint32) (bool, error) {
	var one int

	err := s.db.QueryRowContext(ctx, `SELECT 1 FROM lane_map m JOIN blocks b ON b.id = m.block_id WHERE m.lane = $1 AND b.height <= $2 LIMIT 1`, int(laneNum), int64(maxHeight)).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}

	if err != nil {
		return false, errors.NewStorageError("read whether lane %d has rows at height %d or below", laneNum, maxHeight, err)
	}

	return true, nil
}

// InsertLaneFloors records the floors computed at one anchor block, one per lane that has one.
// Floors are insert-only, each by lane and anchor: a floor already stored that says the same thing,
// by lane.SameFloor, is written again as nothing; one that differs fails the call, which then writes
// nothing. A lane with no floor stored at the anchor gets the one given, so a retry that adds a lane
// adds only that lane. The floors are checked with lane.CheckFloors first, and no floor makes no
// write. Each lane's floor stands alone: a reader picks a floor per lane, so the floors of one
// anchor need not arrive in one call. lateRows is LaneLateRows as read before the floors were
// computed: if a row insert was late since (markLateRows), the floors may miss its rows, so the call
// is refused and writes nothing, and the writer computes them again.
func (s *SQL) InsertLaneFloors(ctx context.Context, anchorBlockID uint32, lateRows uint64, floors []lane.Floor) error {
	if err := lane.CheckFloors(floors); err != nil {
		return errors.NewProcessingError("floors at anchor block %d", anchorBlockID, err)
	}

	if len(floors) == 0 {
		return nil
	}

	unlock, err := s.lockLaneProcessUntil(ctx)
	if err != nil {
		return errors.NewStorageError("lane floor insert at anchor block %d", anchorBlockID, err)
	}

	defer unlock()

	// RetryTx runs the transaction again after a lock conflict, such as SQLite's shared cache
	// reporting a deadlock against the store's own background work. A second run reads the floors
	// the first may have committed and writes nothing for them, so a retry is safe.
	err = s.db.RetryTx(ctx, nil, func(tx *sql.Tx) error {
		return s.insertLaneFloorsTx(ctx, tx, anchorBlockID, lateRows, floors)
	})

	return asStorageError(err, "lane floor insert at anchor block %d", anchorBlockID)
}

// insertLaneFloorsTx is InsertLaneFloors' transaction.
func (s *SQL) insertLaneFloorsTx(ctx context.Context, tx *sql.Tx, anchorBlockID uint32, lateRows uint64, floors []lane.Floor) error {
	// Two writers take turns, so neither sees no floor while the other inserts one, and a late row
	// insert (markLateRows) comes wholly before or after.
	if err := s.lockLaneWrite(ctx, tx, laneFloorLockClass, laneFloorsKey); err != nil {
		return err
	}

	now, err := laneLateRows(ctx, tx)
	if err != nil {
		return err
	}

	if now != lateRows {
		return errors.NewStateError("lane floors at anchor block %d were computed before late lane map rows went in (late-rows count %d, now %d)", anchorBlockID, lateRows, now)
	}

	stored, err := storedLaneFloorsAt(ctx, tx, anchorBlockID)
	if err != nil {
		return err
	}

	var fresh []lane.Floor

	for _, f := range floors {
		had, found := stored[f.Lane]
		if !found {
			fresh = append(fresh, f)

			continue
		}

		same, err := lane.SameFloor(had, f)
		if err != nil {
			return errors.NewProcessingError("lane %d floor at anchor block %d", f.Lane, anchorBlockID, err)
		}

		if !same {
			return errors.NewProcessingError("lane %d already has a different floor at anchor block %d", f.Lane, anchorBlockID)
		}
	}

	if err = s.insertLaneFloorRows(ctx, tx, anchorBlockID, fresh); err != nil {
		return err
	}

	return s.deleteOldLaneFloors(ctx, tx, anchorBlockID)
}

// laneFloorKeepBlocks is how far below a lane's newest floor its older floors are kept: twice the
// settle depth (200), or the retention height (global_blockHeightRetention) where that is longer.
// A reader judges a block at most 100 below the tip, a fork's depth, against a floor up to 100
// below that, the settle depth, so no reader reaches a floor 200 below the newest one.
func laneFloorKeepBlocks(tSettings *settings.Settings) uint32 {
	return max(2*lane.DefaultSettleDepth, tSettings.GlobalBlockHeightRetention)
}

// deleteOldLaneFloors deletes the floors anchored more than laneFloorKeep blocks below anchorBlockID
// of every lane with a floor at anchorBlockID, in the insert's transaction. Take keep 288 and lane
// 7's new floor at block 5,000: its floors at 4,712 and above stay, those below go. A lane with no
// floor at the new anchor keeps every floor it has, so a lane whose floor could not be made keeps
// its last one. A floor whose anchor block is no longer stored, as the rewind tool's DeleteBlock
// leaves, goes with the old ones: no read returns it, and nothing else would delete it.
func (s *SQL) deleteOldLaneFloors(ctx context.Context, tx *sql.Tx, anchorBlockID uint32) error {
	var height int64

	if err := tx.QueryRowContext(ctx, `SELECT height FROM blocks WHERE id = $1`, int64(anchorBlockID)).Scan(&height); err != nil {
		return storageTxError(err, "read the height of lane floor anchor block %d", anchorBlockID)
	}

	// Below 0 nothing is old enough, but a floor whose anchor block is gone still goes.
	below := max(height-int64(s.laneFloorKeep), 0)

	if _, err := tx.ExecContext(ctx, `DELETE FROM lane_floor
		WHERE lane IN (SELECT lane FROM lane_floor WHERE anchor_block_id = $2)
		AND NOT EXISTS (SELECT 1 FROM blocks b WHERE b.id = lane_floor.anchor_block_id AND b.height >= $1)`, below, int64(anchorBlockID)); err != nil {
		return floorDeleteError(err, "delete lane floors anchored below height %d", below)
	}

	return nil
}

// storedLaneFloorsAt reads every lane's floor stored at an anchor, by lane.
func storedLaneFloorsAt(ctx context.Context, q queryer, anchorBlockID uint32) (map[uint8]lane.Floor, error) {
	res, err := q.QueryContext(ctx, `SELECT lane, floor, listed FROM lane_floor WHERE anchor_block_id = $1`, int64(anchorBlockID))
	if err != nil {
		return nil, storageTxError(err, "query the lane floors at anchor block %d", anchorBlockID)
	}

	defer func() { _ = res.Close() }()

	out := map[uint8]lane.Floor{}

	for res.Next() {
		var (
			laneNum  int
			position int64
			listed   []byte
		)

		if err = res.Scan(&laneNum, &position, &listed); err != nil {
			return nil, storageTxError(err, "scan a lane floor at anchor block %d", anchorBlockID)
		}

		if laneNum < 0 || laneNum > lane.MaxLane || position <= 0 {
			return nil, errors.NewProcessingError("stored lane %d floor at anchor block %d is %d", laneNum, anchorBlockID, position)
		}

		if len(listed) == 0 {
			listed = nil
		}

		out[uint8(laneNum)] = lane.Floor{Lane: uint8(laneNum), Position: uint64(position), Listed: listed}
	}

	if err = res.Err(); err != nil {
		return nil, storageTxError(err, "read the lane floors at anchor block %d", anchorBlockID)
	}

	return out, nil
}

// insertLaneFloorRows inserts floors at an anchor none of whose lanes has one there: in one
// statement on Postgres, one per floor on SQLite, which runs in the process.
func (s *SQL) insertLaneFloorRows(ctx context.Context, tx *sql.Tx, anchorBlockID uint32, floors []lane.Floor) error {
	if len(floors) == 0 {
		return nil
	}

	if s.engine == util.Postgres {
		lanes := make([]int32, len(floors))
		positions := make([]int64, len(floors))
		listed := make([][]byte, len(floors))

		for i, f := range floors {
			lanes[i], positions[i], listed[i] = int32(f.Lane), int64(f.Position), f.Listed //nolint:gosec // CheckFloors bounds the position
		}

		if _, err := tx.ExecContext(ctx, `INSERT INTO lane_floor (lane, anchor_block_id, floor, listed, written_at)
			SELECT q.lane, $1, q.floor, q.listed, clock_timestamp() FROM unnest($2::int[], $3::bigint[], $4::bytea[]) AS q(lane, floor, listed)`,
			int64(anchorBlockID), lanes, positions, listed); err != nil {
			return storageTxError(err, "insert %d lane floors at anchor block %d", len(floors), anchorBlockID)
		}

		return nil
	}

	for _, f := range floors {
		var listed any
		if f.Listed != nil {
			listed = f.Listed
		}

		if _, err := tx.ExecContext(ctx, insertLaneFloorSQLite, int(f.Lane), int64(anchorBlockID), positionArg(f.Position), listed); err != nil {
			return storageTxError(err, "insert lane %d floor at anchor block %d", f.Lane, anchorBlockID)
		}
	}

	return nil
}

// LaneFloorAnchors returns the lane and anchor block of every floor whose anchor block is stored at
// minAnchorHeight or above, without the floors: by lane, then newest anchor first (by height, then
// by block ID). A reader picks each lane's floor from these and reads only that one with LaneFloor,
// so the listed positions of the floors it passes over are never read. A floor whose anchor block
// is no longer stored, which the rewind tool's DeleteBlock leaves behind, is not returned: no chain
// a reader judges can hold its anchor.
func (s *SQL) LaneFloorAnchors(ctx context.Context, minAnchorHeight uint32) ([]lane.FloorAnchor, error) {
	res, err := s.db.QueryContext(ctx,
		`SELECT f.lane, f.anchor_block_id, b.height, b.hash FROM lane_floor f JOIN blocks b ON b.id = f.anchor_block_id
		 WHERE b.height >= $1 ORDER BY f.lane, b.height DESC, f.anchor_block_id DESC`,
		int64(minAnchorHeight))
	if err != nil {
		return nil, errors.NewStorageError("query lane floor anchors", err)
	}

	defer func() { _ = res.Close() }()

	var out []lane.FloorAnchor

	for res.Next() {
		var (
			laneNum          int
			anchorID, height int64
			hash             []byte
		)

		if err = res.Scan(&laneNum, &anchorID, &height, &hash); err != nil {
			return nil, errors.NewStorageError("scan lane floor anchor", err)
		}

		a, err := laneFloorAnchor(laneNum, anchorID, height, hash)
		if err != nil {
			return nil, err
		}

		out = append(out, a)
	}

	if err = res.Err(); err != nil {
		return nil, errors.NewStorageError("read lane floor anchors", err)
	}

	return out, nil
}

// LaneFloor returns the floor of a lane at an anchor block, checked, with its anchor's ID, height
// and hash; nil when none is stored, or when its anchor block is no longer stored.
func (s *SQL) LaneFloor(ctx context.Context, laneNum uint8, anchorBlockID uint32) (*lane.StoredFloor, error) {
	var (
		position, height int64
		listed, hash     []byte
	)

	err := s.db.QueryRowContext(ctx,
		`SELECT f.floor, f.listed, b.height, b.hash FROM lane_floor f JOIN blocks b ON b.id = f.anchor_block_id
		 WHERE f.lane = $1 AND f.anchor_block_id = $2`,
		int(laneNum), int64(anchorBlockID)).Scan(&position, &listed, &height, &hash)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}

	if err != nil {
		return nil, errors.NewStorageError("read lane %d floor at anchor block %d", laneNum, anchorBlockID, err)
	}

	return storedFloorOf(int(laneNum), int64(anchorBlockID), position, listed, height, hash)
}

// storedFloorOf builds a stored floor from a lane_floor row and its anchor block, checked.
func storedFloorOf(laneNum int, anchorID, position int64, listed []byte, height int64, hash []byte) (*lane.StoredFloor, error) {
	a, err := laneFloorAnchor(laneNum, anchorID, height, hash)
	if err != nil {
		return nil, err
	}

	if len(listed) == 0 {
		listed = nil
	}

	f := &lane.StoredFloor{
		Floor:         lane.Floor{Lane: a.Lane, Position: uint64(position), Listed: listed}, //nolint:gosec // Check refuses a floor below 1 or past the lane
		AnchorBlockID: a.AnchorBlockID,
		AnchorHeight:  a.AnchorHeight,
		AnchorHash:    a.AnchorHash,
	}

	if _, err = f.Check(); err != nil {
		return nil, errors.NewProcessingError("stored lane floor at anchor block %d", anchorID, err)
	}

	return f, nil
}

// laneFloorAnchor checks a lane_floor row's lane and its anchor block's ID, height and hash fit.
func laneFloorAnchor(laneNum int, anchorID, height int64, hash []byte) (lane.FloorAnchor, error) {
	if laneNum < 0 || laneNum > lane.MaxLane || anchorID < 0 || anchorID > int64(^uint32(0)) || height < 0 || height > int64(^uint32(0)) || len(hash) != chainhash.HashSize {
		return lane.FloorAnchor{}, errors.NewProcessingError("lane floor of lane %d at anchor block %d holds out-of-range values", laneNum, anchorID)
	}

	a := lane.FloorAnchor{Lane: uint8(laneNum), AnchorBlockID: uint32(anchorID), AnchorHeight: uint32(height)}
	copy(a.AnchorHash[:], hash)

	return a, nil
}

type queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func queryLaneMapRows(ctx context.Context, q queryer, query string, args ...any) ([]lane.BlockMapRow, error) {
	res, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, errors.NewStorageError("query lane map rows", err)
	}

	defer func() { _ = res.Close() }()

	var out []lane.BlockMapRow

	for res.Next() {
		var (
			blockID, first, last, firstHole int64
			laneNum, tag                    int
			holeData                        []byte
		)

		if err = res.Scan(&blockID, &laneNum, &first, &last, &firstHole, &tag, &holeData); err != nil {
			return nil, errors.NewStorageError("scan lane map row", err)
		}

		if blockID < 0 || blockID > int64(^uint32(0)) || laneNum < 0 || laneNum > lane.MaxLane || tag < 0 || tag > 255 || first < 0 || last < 0 || firstHole < 0 {
			return nil, errors.NewProcessingError("lane map row of block %d lane %d holds out-of-range values", blockID, laneNum)
		}

		row := lane.BlockMapRow{
			BlockID: uint32(blockID),
			MapRow: lane.MapRow{
				Lane:      uint8(laneNum),
				First:     uint64(first),
				Last:      uint64(last),
				FirstHole: uint64(firstHole),
				Tag:       lane.RowTag(tag),
				HoleData:  holeData,
			},
		}

		if len(row.HoleData) == 0 {
			row.HoleData = nil
		}

		if _, err = row.Check(); err != nil {
			return nil, errors.NewProcessingError("stored lane map row of block %d", blockID, err)
		}

		out = append(out, row)
	}

	if err = res.Err(); err != nil {
		return nil, errors.NewStorageError("read lane map rows", err)
	}

	return out, nil
}

// positionArg is a seven-byte position as the signed integer the database keeps. It is never
// negative: positions are below 2^56.
func positionArg(p uint64) int64 {
	return int64(p) //nolint:gosec // positions are checked to be below 2^56
}

// inSegmentTx runs fn in a transaction holding the conversion segment lock (lockLaneSegmentProcess
// and lockLaneSegmentTx), and commits it when fn succeeds. what names the write in its errors.
func (s *SQL) inSegmentTx(ctx context.Context, what string, fn func(tx *sql.Tx) error) error {
	release, err := s.lockLaneSegmentProcess(ctx)
	if err != nil {
		return err
	}

	defer release()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return errors.NewStorageError("begin %s", what, err)
	}

	defer func() { _ = tx.Rollback() }()

	timedOut, err := s.lockLaneSegmentTx(ctx, tx)
	if timedOut {
		// Roll back first, so the holder lookup can have this transaction's connection.
		_ = tx.Rollback()

		return laneSegmentLockError(ctx, s.laneSegmentLockHolder(ctx), err)
	}

	if err != nil {
		return err
	}

	if err = fn(tx); err != nil {
		return err
	}

	if err = tx.Commit(); err != nil {
		return errors.NewStorageError("commit %s", what, err)
	}

	return nil
}

// appendSegment checks that seg appends above every recorded segment, in ID and in positions, and
// records it in tx.
func (s *SQL) appendSegment(ctx context.Context, tx *sql.Tx, seg lane.ConversionSegment, segments []lane.ConversionSegment) error {
	for _, other := range segments {
		if seg.ID < other.ID {
			return errors.NewProcessingError("conversion segment %d is below the recorded segment %d; a new segment appends above", seg.ID, other.ID)
		}

		if seg.First <= other.Last {
			return errors.NewProcessingError("conversion segment %d starts at %d, not above segment %d's last position %d", seg.ID, seg.First, other.ID, other.Last)
		}
	}

	args := []any{int64(seg.ID), positionArg(seg.First), positionArg(seg.PrefixLast), positionArg(seg.Last), int64(seg.SourceTipBlockID), seg.SourceTipHash[:], seg.ManifestDigest[:]}

	var err error
	if s.engine == util.Postgres {
		_, err = tx.ExecContext(ctx, insertConversionSegmentPostgres, args...)
	} else {
		_, err = tx.ExecContext(ctx, insertConversionSegmentSQLite, args...)
	}

	if err != nil {
		return errors.NewStorageError("insert conversion segment %d", seg.ID, err)
	}

	return nil
}

// InsertLaneConversionSegment records a conversion segment's bounds and source. It is
// insert-only: recording the same segment again is a no-op, a different segment under an ID
// already used fails, and a new segment must append, with an ID above every recorded segment's and
// a first position above every recorded segment's last.
func (s *SQL) InsertLaneConversionSegment(ctx context.Context, seg lane.ConversionSegment) error {
	if err := seg.Check(); err != nil {
		return err
	}

	return s.inSegmentTx(ctx, fmt.Sprintf("conversion segment %d", seg.ID), func(tx *sql.Tx) error {
		segments, err := querySegments(ctx, tx)
		if err != nil {
			return err
		}

		for _, other := range segments {
			if other.ID == seg.ID {
				if other != seg {
					return errors.NewProcessingError("conversion segment %d is already recorded differently", seg.ID)
				}

				return nil
			}
		}

		return s.appendSegment(ctx, tx, seg, segments)
	})
}

// ReopenLaneConversion records seg, an empty segment, unfinished, directly above the newest
// recorded segment, only if that segment is complete. It reads and writes under the segment lock,
// so a segment recorded after the caller read them, by a conversion run or another reopen, turns
// the reopen into a conflict error, even when it equals seg: an empty segment's manifest depends
// only on its header, so the two cannot be told apart. A reopen run again after a crash reads the
// newest segment as unfinished and stops before this call.
func (s *SQL) ReopenLaneConversion(ctx context.Context, seg lane.ConversionSegment) error {
	if err := seg.Check(); err != nil {
		return err
	}

	if seg.Last+1 != seg.First || seg.PrefixLast != seg.Last {
		return errors.NewProcessingError("conversion segment %d is not empty; a reopen records an empty segment", seg.ID)
	}

	return s.inSegmentTx(ctx, fmt.Sprintf("reopening the conversion with segment %d", seg.ID), func(tx *sql.Tx) error {
		segments, err := querySegments(ctx, tx)
		if err != nil {
			return err
		}

		if len(segments) == 0 {
			return errors.NewProcessingError("conflict: no conversion segment is recorded, so there is nothing to reopen")
		}

		newest := segments[len(segments)-1] // querySegments orders by ID

		_, complete, err := segmentState(ctx, tx, newest.ID)
		if err != nil {
			return err
		}

		switch {
		case newest.ID >= seg.ID:
			return errors.NewProcessingError("conflict: another conversion run or reopen recorded segment %d after this reopen read the segments (complete: %t); run convert-lane-history --reopen again if the conversion must be reopened", newest.ID, complete)
		case newest.ID+1 != seg.ID:
			return errors.NewProcessingError("conversion segment %d does not follow the newest recorded segment %d", seg.ID, newest.ID)
		case !complete:
			return errors.NewProcessingError("conflict: conversion segment %d is not complete, so the conversion is not finished and there is nothing to reopen", newest.ID)
		}

		return s.appendSegment(ctx, tx, seg, segments)
	})
}

// RecordFreshLaneConversion records seg, an empty segment at the genesis block, complete with
// auditDigest, for a node starting from nothing. Under the segment lock and in one transaction, it
// requires that the store holds no block above genesis, that seg's source tip is the stored genesis
// block, and that no segment is recorded other than seg itself. Recording seg again with the same
// digest is a no-op, so two processes starting at once, or a rerun, record the same.
func (s *SQL) RecordFreshLaneConversion(ctx context.Context, seg lane.ConversionSegment, auditDigest chainhash.Hash) error {
	if err := seg.Check(); err != nil {
		return err
	}

	if seg.Last+1 != seg.First || seg.PrefixLast != seg.Last {
		return errors.NewProcessingError("conversion segment %d is not empty; a fresh start records an empty segment", seg.ID)
	}

	return s.inSegmentTx(ctx, fmt.Sprintf("fresh start conversion segment %d", seg.ID), func(tx *sql.Tx) error {
		segments, err := querySegments(ctx, tx)
		if err != nil {
			return err
		}

		// The segments and their completion are read before the blocks: on SQLite's shared cache, the
		// other order made the completion insert fail as a locked table after a read of the record.
		recorded, complete := false, false

		switch {
		case len(segments) == 0:
		case len(segments) == 1 && segments[0] == seg:
			recorded = true

			if _, complete, err = segmentState(ctx, tx, seg.ID); err != nil {
				return err
			}
		default:
			return errors.NewProcessingError("%d conversion segments are recorded, and not only the fresh start's, so the node is not starting from nothing", len(segments))
		}

		if complete {
			if err = freshStartChain(ctx, tx, seg); err != nil {
				return err
			}

			var digest []byte
			if err = tx.QueryRowContext(ctx, `SELECT audit_digest FROM lane_conversion_complete WHERE segment = $1`, int64(seg.ID)).Scan(&digest); err != nil {
				return errors.NewStorageError("read completion of segment %d", seg.ID, err)
			}

			if !bytes.Equal(digest, auditDigest[:]) {
				return errors.NewProcessingError("conversion segment %d is already complete with another audit digest", seg.ID)
			}

			return nil
		}

		// The writes come before the read of the blocks, which a refusal rolls back: SQLite's shared
		// cache allows one writer, so a background writer waiting on this read lock deadlocked them.
		if !recorded {
			if err = s.appendSegment(ctx, tx, seg, segments); err != nil {
				return err
			}
		}

		if s.engine == util.Postgres {
			_, err = tx.ExecContext(ctx, insertConversionCompletePostgres, int64(seg.ID), auditDigest[:])
		} else {
			_, err = tx.ExecContext(ctx, insertConversionCompleteSQLite, int64(seg.ID), auditDigest[:])
		}

		if err != nil {
			return errors.NewStorageError("insert completion of segment %d", seg.ID, err)
		}

		return freshStartChain(ctx, tx, seg)
	})
}

// freshStartChain refuses a fresh start's segment unless the store holds no block above genesis and
// the segment's source tip is the stored genesis block.
func freshStartChain(ctx context.Context, tx *sql.Tx, seg lane.ConversionSegment) error {
	var above uint64

	err := tx.QueryRowContext(ctx, `SELECT id FROM blocks WHERE height > 0 LIMIT 1`).Scan(&above)

	switch {
	case err == nil:
		return errors.NewProcessingError("the blockchain store holds block ID %d above genesis, so the node is not starting from nothing", above)
	case !errors.Is(err, sql.ErrNoRows):
		return errors.NewStorageError("look for a block above genesis", err)
	}

	var (
		genesisID   uint64
		genesisHash []byte
	)

	if err = tx.QueryRowContext(ctx, `SELECT id, hash FROM blocks WHERE height = 0`).Scan(&genesisID, &genesisHash); err != nil {
		return errors.NewStorageError("read the genesis block", err)
	}

	if genesisID != uint64(seg.SourceTipBlockID) || !bytes.Equal(genesisHash, seg.SourceTipHash[:]) {
		return errors.NewProcessingError("conversion segment %d is at block ID %d %s, not the stored genesis block ID %d", seg.ID, seg.SourceTipBlockID, seg.SourceTipHash, genesisID)
	}

	return nil
}

// LaneConversionSegments returns every recorded segment by ID.
func (s *SQL) LaneConversionSegments(ctx context.Context) ([]lane.ConversionSegment, error) {
	return querySegments(ctx, s.db)
}

func querySegments(ctx context.Context, q queryer) ([]lane.ConversionSegment, error) {
	res, err := q.QueryContext(ctx, `SELECT segment, first, prefix_last, last, source_tip_block_id, source_tip_hash, manifest_digest FROM lane_conversion_segment ORDER BY segment`)
	if err != nil {
		return nil, errors.NewStorageError("query conversion segments", err)
	}

	defer func() { _ = res.Close() }()

	var out []lane.ConversionSegment

	for res.Next() {
		var (
			id, first, prefixLast, last, tip int64
			tipHash, digest                  []byte
		)

		if err = res.Scan(&id, &first, &prefixLast, &last, &tip, &tipHash, &digest); err != nil {
			return nil, errors.NewStorageError("scan conversion segment", err)
		}

		if len(tipHash) != chainhash.HashSize || len(digest) != chainhash.HashSize || id <= 0 || id > int64(^uint32(0)) || tip < 0 || tip > int64(^uint32(0)) {
			return nil, errors.NewProcessingError("stored conversion segment %d is malformed", id)
		}

		seg := lane.ConversionSegment{
			ID:               uint32(id),
			First:            uint64(first),      //nolint:gosec // checked by seg.Check
			PrefixLast:       uint64(prefixLast), //nolint:gosec // checked by seg.Check
			Last:             uint64(last),       //nolint:gosec // checked by seg.Check
			SourceTipBlockID: uint32(tip),
		}
		copy(seg.SourceTipHash[:], tipHash)
		copy(seg.ManifestDigest[:], digest)

		if err = seg.Check(); err != nil {
			return nil, errors.NewProcessingError("stored conversion segment", err)
		}

		out = append(out, seg)
	}

	if err = res.Err(); err != nil {
		return nil, errors.NewStorageError("read conversion segments", err)
	}

	return out, nil
}

// InsertLaneConversionBlocks records part of a segment's prefix block list, in order. A resumed
// conversion calls it again from where it stopped: a block already recorded must match exactly,
// and a new block must continue the stored list without a gap: the next sequence number, the next
// position, a height above the block before it and not past the prefix end. It fails for an
// unknown or completed segment. It reads only the last stored block and the stored blocks from the
// lowest to the highest sequence number the call repeats, so recording a long segment a few blocks
// at a time costs what each call holds. Each new block is checked against the block before it;
// that a block ID is not listed twice anywhere else, within a call or across calls, is checked
// once, over the whole list, by CompleteLaneConversionSegment.
func (s *SQL) InsertLaneConversionBlocks(ctx context.Context, segment uint32, blocks []lane.ConversionBlock) error {
	return s.inSegmentTx(ctx, fmt.Sprintf("conversion blocks of segment %d", segment), func(tx *sql.Tx) error {
		seg, complete, err := segmentState(ctx, tx, segment)
		if err != nil {
			return err
		}

		if complete {
			return errors.NewProcessingError("conversion segment %d is complete; its blocks are fixed", segment)
		}

		last, haveLast, err := lastConversionBlock(ctx, tx, segment)
		if err != nil {
			return err
		}

		// stored is how many blocks are recorded: sequence numbers are 0 to stored-1, with no gap.
		stored := uint64(0)
		if haveLast {
			stored = uint64(last.Seq) + 1
		}

		repeatLo, repeatHi, repeats := uint32(0), uint32(0), false

		var fresh []lane.ConversionBlock

		for _, b := range blocks {
			switch {
			case uint64(b.Seq) < stored:
				if !repeats || b.Seq < repeatLo {
					repeatLo = b.Seq
				}

				if !repeats || b.Seq > repeatHi {
					repeatHi = b.Seq
				}

				repeats = true
			case uint64(b.Seq) == stored+uint64(len(fresh)):
				fresh = append(fresh, b)
			default:
				return errors.NewProcessingError("conversion segment %d block %d does not follow block %d", segment, b.Seq, int64(stored)+int64(len(fresh))-1) //nolint:gosec // a segment has far fewer than 2^63 blocks
			}
		}

		if repeats {
			recorded, err := queryConversionBlockRange(ctx, tx, segment, repeatLo, repeatHi)
			if err != nil {
				return err
			}

			for _, b := range blocks {
				if uint64(b.Seq) >= stored {
					continue
				}

				if r, ok := recorded[b.Seq]; !ok || r != b {
					return errors.NewProcessingError("conversion segment %d block %d is already recorded differently", segment, b.Seq)
				}
			}
		}

		var prev *lane.ConversionBlock
		if haveLast {
			prev = &last
		}

		if err = checkBlocksFollow(seg, prev, fresh); err != nil {
			return err
		}

		for _, b := range fresh {
			if _, err = tx.ExecContext(ctx,
				`INSERT INTO lane_conversion_block (segment, seq, block_id, height, first, count) VALUES ($1, $2, $3, $4, $5, $6)`,
				int64(segment), int64(b.Seq), int64(b.BlockID), int64(b.Height), positionArg(b.First), positionArg(b.Count),
			); err != nil {
				return errors.NewStorageError("insert conversion segment %d block %d", segment, b.Seq, err)
			}
		}

		return nil
	})
}

// checkBlocksFollow checks blocks that continue a segment's stored list after prev, the last stored
// block, or from the start when prev is nil: each starts where the one before it ends, rises in
// height, is not the block before it, and none runs past the prefix end. The sequence numbers are
// checked by the caller.
func checkBlocksFollow(seg lane.ConversionSegment, prev *lane.ConversionBlock, blocks []lane.ConversionBlock) error {
	next := seg.First
	if prev != nil {
		next = prev.First + prev.Count
	}

	if next > seg.PrefixLast+1 {
		return errors.NewProcessingError("conversion segment %d: stored blocks end at %d, past the prefix end %d", seg.ID, next-1, seg.PrefixLast)
	}

	for i := range blocks {
		b := blocks[i]

		if prev != nil {
			if b.Height <= prev.Height {
				return errors.NewProcessingError("conversion segment %d: block %d at height %d does not rise above %d", seg.ID, b.Seq, b.Height, prev.Height)
			}

			if b.BlockID == prev.BlockID {
				return errors.NewProcessingError("conversion segment %d: block %d repeats block ID %d", seg.ID, b.Seq, b.BlockID)
			}
		}

		if b.First != next {
			return errors.NewProcessingError("conversion segment %d: block %d starts at %d, want %d", seg.ID, b.Seq, b.First, next)
		}

		if b.Count > seg.PrefixLast+1-next {
			return errors.NewProcessingError("conversion segment %d: block %d's %d positions from %d run past the prefix end %d", seg.ID, b.Seq, b.Count, next, seg.PrefixLast)
		}

		next += b.Count
		prev = &blocks[i]
	}

	return nil
}

// lastConversionBlock returns a segment's last stored block, if it has any.
func lastConversionBlock(ctx context.Context, q queryer, segment uint32) (lane.ConversionBlock, bool, error) {
	res, err := q.QueryContext(ctx, `SELECT seq, block_id, height, first, count FROM lane_conversion_block WHERE segment = $1 ORDER BY seq DESC LIMIT 1`, int64(segment))
	if err != nil {
		return lane.ConversionBlock{}, false, errors.NewStorageError("query the last conversion block of segment %d", segment, err)
	}

	blocks, err := scanConversionBlocks(res, segment)
	if err != nil || len(blocks) == 0 {
		return lane.ConversionBlock{}, false, err
	}

	return blocks[0], true, nil
}

// queryConversionBlockRange returns a segment's stored blocks with sequence numbers lo to hi, by
// sequence number.
func queryConversionBlockRange(ctx context.Context, q queryer, segment, lo, hi uint32) (map[uint32]lane.ConversionBlock, error) {
	res, err := q.QueryContext(ctx, `SELECT seq, block_id, height, first, count FROM lane_conversion_block WHERE segment = $1 AND seq >= $2 AND seq <= $3 ORDER BY seq`, int64(segment), int64(lo), int64(hi))
	if err != nil {
		return nil, errors.NewStorageError("query conversion blocks %d to %d of segment %d", lo, hi, segment, err)
	}

	blocks, err := scanConversionBlocks(res, segment)
	if err != nil {
		return nil, err
	}

	out := make(map[uint32]lane.ConversionBlock, len(blocks))
	for _, b := range blocks {
		out[b.Seq] = b
	}

	return out, nil
}

// LaneConversionBlocks returns a segment's recorded prefix blocks in order.
func (s *SQL) LaneConversionBlocks(ctx context.Context, segment uint32) ([]lane.ConversionBlock, error) {
	return queryConversionBlocks(ctx, s.db, segment)
}

func queryConversionBlocks(ctx context.Context, q queryer, segment uint32) ([]lane.ConversionBlock, error) {
	res, err := q.QueryContext(ctx, `SELECT seq, block_id, height, first, count FROM lane_conversion_block WHERE segment = $1 ORDER BY seq`, int64(segment))
	if err != nil {
		return nil, errors.NewStorageError("query conversion blocks of segment %d", segment, err)
	}

	return scanConversionBlocks(res, segment)
}

// scanConversionBlocks reads conversion block rows and closes res.
func scanConversionBlocks(res *sql.Rows, segment uint32) ([]lane.ConversionBlock, error) {
	defer func() { _ = res.Close() }()

	var out []lane.ConversionBlock

	for res.Next() {
		var seq, blockID, height, first, count int64

		if err := res.Scan(&seq, &blockID, &height, &first, &count); err != nil {
			return nil, errors.NewStorageError("scan conversion block", err)
		}

		if seq < 0 || seq > int64(^uint32(0)) || blockID < 0 || blockID > int64(^uint32(0)) || height < 0 || height > int64(^uint32(0)) || first < 0 || count < 0 {
			return nil, errors.NewProcessingError("stored conversion block %d of segment %d is malformed", seq, segment)
		}

		out = append(out, lane.ConversionBlock{Seq: uint32(seq), BlockID: uint32(blockID), Height: uint32(height), First: uint64(first), Count: uint64(count)})
	}

	if err := res.Err(); err != nil {
		return nil, errors.NewStorageError("read conversion blocks of segment %d", segment, err)
	}

	return out, nil
}

// segmentState returns a segment and whether it is complete.
func segmentState(ctx context.Context, q queryer, segment uint32) (lane.ConversionSegment, bool, error) {
	segments, err := querySegments(ctx, q)
	if err != nil {
		return lane.ConversionSegment{}, false, err
	}

	for _, seg := range segments {
		if seg.ID != segment {
			continue
		}

		res, err := q.QueryContext(ctx, `SELECT 1 FROM lane_conversion_complete WHERE segment = $1`, int64(segment))
		if err != nil {
			return seg, false, errors.NewStorageError("query completion of segment %d", segment, err)
		}

		complete := res.Next()
		err = res.Err()
		_ = res.Close()

		if err != nil {
			return seg, false, errors.NewStorageError("read completion of segment %d", segment, err)
		}

		return seg, complete, nil
	}

	return lane.ConversionSegment{}, false, errors.NewProcessingError("conversion segment %d is not recorded", segment)
}

// CompleteLaneConversionSegment records that a segment passed every audit. It requires the
// segment's complete block list, tiling its prefix exactly; completing it again with the same
// digest is a no-op, with another digest an error. The conversion publishes this last.
func (s *SQL) CompleteLaneConversionSegment(ctx context.Context, segment uint32, auditDigest chainhash.Hash) error {
	return s.inSegmentTx(ctx, fmt.Sprintf("completion of segment %d", segment), func(tx *sql.Tx) error {
		seg, complete, err := segmentState(ctx, tx, segment)
		if err != nil {
			return err
		}

		if complete {
			var digest []byte
			if err = tx.QueryRowContext(ctx, `SELECT audit_digest FROM lane_conversion_complete WHERE segment = $1`, int64(segment)).Scan(&digest); err != nil {
				return errors.NewStorageError("read completion of segment %d", segment, err)
			}

			if !bytes.Equal(digest, auditDigest[:]) {
				return errors.NewProcessingError("conversion segment %d is already complete with another audit digest", segment)
			}

			return nil
		}

		blocks, err := queryConversionBlocks(ctx, tx, segment)
		if err != nil {
			return err
		}

		if err = lane.CheckConversionBlocks(seg, blocks); err != nil {
			return errors.NewProcessingError("conversion segment %d cannot complete", segment, err)
		}

		if s.engine == util.Postgres {
			_, err = tx.ExecContext(ctx, insertConversionCompletePostgres, int64(segment), auditDigest[:])
		} else {
			_, err = tx.ExecContext(ctx, insertConversionCompleteSQLite, int64(segment), auditDigest[:])
		}

		if err != nil {
			return errors.NewStorageError("insert completion of segment %d", segment, err)
		}

		return nil
	})
}

// LaneConversionComplete reports whether a segment is complete.
func (s *SQL) LaneConversionComplete(ctx context.Context, segment uint32) (bool, error) {
	_, complete, err := segmentState(ctx, s.db, segment)

	return complete, err
}
