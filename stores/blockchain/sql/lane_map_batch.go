package sql

import (
	"context"
	"database/sql"
	"slices"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// laneMapInsertChunk is how many rows one INSERT of a batch write carries on Postgres.
const laneMapInsertChunk = 10_000

// WriteLaneMapBatch writes the map rows of many blocks in one transaction: every block's rows go in
// or none do. A block with no rows is skipped, and writes and marks nothing.
//
// In lane.RowsInsert mode a block holding nothing gets its rows as given, tags kept; one holding the
// same rows (sameRows) is left as it is; one holding anything else fails the whole call. In
// lane.RowsUnion mode each lane the block is given rows for is handled alone: with nothing stored in
// the lane the rows go in as given; when the lane already lists every given position nothing is
// written; otherwise the lane's rows are replaced by the rows of the union
// (lane.BuildMapRows), unless a stored or a given row of the lane is a seeded range row, which the
// rebuilt rows would lose the tag of: that fails the call. The block's other lanes are kept.
//
// The call refuses more than lane.MaxRowsBatch blocks, a block listed twice, an unknown mode and
// rows lane.CheckMapRows refuses, before it touches the database. On Postgres it takes each block's
// lane write lock in rising block ID and only then reads the stored rows, in a later statement, so
// it sees what a writer it waited for committed. Late rows are handled as markLateRows does for each
// block with new rows, with one floor lock and one late-rows count increase for the whole call
// (markLateBatch). It returns how many blocks it wrote rows to.
func (s *SQL) WriteLaneMapBatch(ctx context.Context, mode lane.RowsMode, blocks []lane.BlockRowSet) (int, error) {
	work, err := checkRowsBatch(mode, blocks)
	if err != nil {
		return 0, err
	}

	if len(work) == 0 {
		return 0, nil
	}

	unlock, err := s.lockLaneProcessUntil(ctx)
	if err != nil {
		return 0, errors.NewStorageError("lane map batch of %d blocks", len(work), err)
	}

	defer unlock()

	// RetryTx runs the transaction again after a lock conflict. A second run reads the rows the first
	// may have committed and writes nothing for them, so a retry is safe; the count returned is that
	// of the last attempt only.
	var changed int

	err = s.db.RetryTx(ctx, nil, func(tx *sql.Tx) error {
		changed = 0

		var txErr error

		changed, txErr = s.writeLaneMapBatchTx(ctx, tx, mode, work)

		return txErr
	})
	if err != nil {
		return 0, asStorageError(err, "lane map batch of %d blocks", len(work))
	}

	return changed, nil
}

// checkRowsBatch refuses what WriteLaneMapBatch refuses before it opens a transaction, and returns
// the blocks that have rows, by rising block ID, as a copy: the caller's slice is not reordered.
func checkRowsBatch(mode lane.RowsMode, blocks []lane.BlockRowSet) ([]lane.BlockRowSet, error) {
	if len(blocks) > lane.MaxRowsBatch {
		return nil, errors.NewProcessingError("a lane map batch takes at most %d blocks, not %d", lane.MaxRowsBatch, len(blocks))
	}

	if mode != lane.RowsInsert && mode != lane.RowsUnion {
		return nil, errors.NewProcessingError("unknown lane map batch mode %d", mode)
	}

	sorted := slices.Clone(blocks)
	slices.SortFunc(sorted, func(a, b lane.BlockRowSet) int {
		switch {
		case a.BlockID < b.BlockID:
			return -1
		case a.BlockID > b.BlockID:
			return 1
		default:
			return 0
		}
	})

	work := make([]lane.BlockRowSet, 0, len(sorted))

	for i, b := range sorted {
		if i > 0 && b.BlockID == sorted[i-1].BlockID {
			return nil, errors.NewProcessingError("block %d is listed twice in a lane map batch", b.BlockID)
		}

		if err := lane.CheckMapRows(b.Rows); err != nil {
			return nil, errors.NewProcessingError("block %d", b.BlockID, err)
		}

		if len(b.Rows) > 0 {
			work = append(work, b)
		}
	}

	return work, nil
}

// writeLaneMapBatchTx is WriteLaneMapBatch inside its transaction, for blocks sorted by ID with rows.
func (s *SQL) writeLaneMapBatchTx(ctx context.Context, tx *sql.Tx, mode lane.RowsMode, work []lane.BlockRowSet) (int, error) {
	if err := s.lockLaneBlocks(ctx, tx, work); err != nil {
		return 0, err
	}

	// A later statement than the locks: under READ COMMITTED it sees what a writer waited for in
	// them committed.
	stored, err := s.storedBatchRows(ctx, tx, work)
	if err != nil {
		return 0, err
	}

	plan, err := planLaneMapBatch(mode, work, stored)
	if err != nil {
		return 0, err
	}

	if err = s.applyLaneMapBatch(ctx, tx, plan); err != nil {
		return 0, err
	}

	if err = s.markLateBatch(ctx, tx, plan.changed); err != nil {
		return 0, err
	}

	return len(plan.changed), nil
}

// lockLaneBlocks takes the lane write lock of every block of work for the rest of tx on Postgres, in
// rising block ID in one statement. On SQLite the caller holds laneWriteMu.
func (s *SQL) lockLaneBlocks(ctx context.Context, tx *sql.Tx, work []lane.BlockRowSet) error {
	if s.engine != util.Postgres {
		return nil
	}

	keys := make([]int32, len(work))
	for i, b := range work {
		keys[i] = int32(b.BlockID) //nolint:gosec // the key is a block ID, bit for bit
	}

	// The ORDER BY keeps the locks in the array's order: PostgreSQL evaluates the volatile lock call
	// after the sort.
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1, k.key) FROM unnest($2::int[]) WITH ORDINALITY AS k(key, n) ORDER BY k.n`, laneMapLockClass, keys); err != nil {
		return storageTxError(err, "take the lane write locks of %d blocks", len(work))
	}

	return nil
}

// storedBatchRows reads the stored rows of every block of work, by block, each block's by lane and
// first position.
func (s *SQL) storedBatchRows(ctx context.Context, tx *sql.Tx, work []lane.BlockRowSet) (map[uint32][]lane.BlockMapRow, error) {
	const columns = `SELECT block_id, lane, first, last, first_hole, tag, hole_data FROM lane_map WHERE `

	var got []lane.BlockMapRow

	if s.engine == util.Postgres {
		ids := make([]int64, len(work))
		for i, b := range work {
			ids[i] = int64(b.BlockID)
		}

		var err error

		got, err = queryLaneMapRows(ctx, tx, columns+`block_id = ANY($1) ORDER BY block_id, lane, first`, ids)
		if err != nil {
			return nil, err
		}
	} else {
		for _, b := range work {
			rows, err := queryLaneMapRows(ctx, tx, columns+`block_id = $1 ORDER BY lane, first`, int64(b.BlockID))
			if err != nil {
				return nil, err
			}

			got = append(got, rows...)
		}
	}

	stored := make(map[uint32][]lane.BlockMapRow, len(work))
	for _, r := range got {
		stored[r.BlockID] = append(stored[r.BlockID], r)
	}

	return stored, nil
}

// changedBlock is a block a batch wrote rows to, and the lanes it wrote them in, by rising lane.
type changedBlock struct {
	blockID uint32
	lanes   []uint8
}

// laneMapBatchPlan is what a batch writes: the rows of (block, lane) pairs to delete, then the rows
// to insert, and the blocks and lanes that got new rows, by rising block ID.
type laneMapBatchPlan struct {
	deletes []lane.BlockMapRow // only BlockID and Lane are set
	inserts []lane.BlockMapRow
	changed []changedBlock
}

// planLaneMapBatch decides, from the stored rows and in Go for both engines, what each block of a
// batch writes (WriteLaneMapBatch).
func planLaneMapBatch(mode lane.RowsMode, work []lane.BlockRowSet, stored map[uint32][]lane.BlockMapRow) (*laneMapBatchPlan, error) {
	plan := &laneMapBatchPlan{}

	for _, b := range work {
		var (
			lanes []uint8
			err   error
		)

		if mode == lane.RowsInsert {
			lanes, err = planInsertBlock(plan, b, stored[b.BlockID])
		} else {
			lanes, err = planUnionBlock(plan, b, stored[b.BlockID])
		}

		if err != nil {
			return nil, err
		}

		if len(lanes) > 0 {
			plan.changed = append(plan.changed, changedBlock{blockID: b.BlockID, lanes: lanes})
		}
	}

	return plan, nil
}

// planInsertBlock plans one block of RowsInsert mode and returns the lanes it writes rows in.
func planInsertBlock(plan *laneMapBatchPlan, b lane.BlockRowSet, stored []lane.BlockMapRow) ([]uint8, error) {
	if len(stored) > 0 {
		return nil, sameRows(b.BlockID, stored, b.Rows)
	}

	plan.addInserts(b.BlockID, b.Rows)

	return lanesOf(b.Rows), nil
}

// planUnionBlock plans one block of RowsUnion mode, lane by lane in rising lane order, and returns
// the lanes it writes rows in.
func planUnionBlock(plan *laneMapBatchPlan, b lane.BlockRowSet, stored []lane.BlockMapRow) ([]uint8, error) {
	var written []uint8

	for _, laneNum := range lanesOf(b.Rows) {
		var given, held []lane.MapRow

		for _, r := range b.Rows {
			if r.Lane == laneNum {
				given = append(given, r)
			}
		}

		for _, r := range stored {
			if r.Lane == laneNum {
				held = append(held, r.MapRow)
			}
		}

		if len(held) == 0 {
			plan.addInserts(b.BlockID, given)

			written = append(written, laneNum)

			continue
		}

		heldPositions, err := unionOfRows(b.BlockID, laneNum, held)
		if err != nil {
			return nil, err
		}

		givenPositions, err := unionOfRows(b.BlockID, laneNum, given)
		if err != nil {
			return nil, err
		}

		missing := givenPositions.Clone()
		missing.AndNot(heldPositions)

		if missing.IsEmpty() {
			continue
		}

		for _, r := range append(slices.Clone(held), given...) {
			if r.Tag == lane.RowTagSeededRange {
				return nil, errors.NewProcessingError("block %d lane %d holds or is given a seeded range row, and adding positions to the lane would rebuild its rows without the seeded tag", b.BlockID, laneNum)
			}
		}

		heldPositions.Or(givenPositions)

		rebuilt, err := lane.BuildMapRows(laneNum, heldPositions)
		if err != nil {
			return nil, errors.NewProcessingError("block %d", b.BlockID, err)
		}

		plan.deletes = append(plan.deletes, lane.BlockMapRow{BlockID: b.BlockID, MapRow: lane.MapRow{Lane: laneNum}})
		plan.addInserts(b.BlockID, rebuilt)

		written = append(written, laneNum)
	}

	return written, nil
}

// addInserts adds a block's rows to the rows to insert.
func (p *laneMapBatchPlan) addInserts(blockID uint32, rows []lane.MapRow) {
	for _, r := range rows {
		p.inserts = append(p.inserts, lane.BlockMapRow{BlockID: blockID, MapRow: r})
	}
}

// lanesOf returns the lanes of rows, each once, in rising order.
func lanesOf(rows []lane.MapRow) []uint8 {
	var seen [lane.MaxLane + 1]bool

	for _, r := range rows {
		seen[r.Lane] = true
	}

	var lanes []uint8

	for l, ok := range seen {
		if ok {
			lanes = append(lanes, uint8(l)) //nolint:gosec // l indexes a [MaxLane+1] array
		}
	}

	return lanes
}

// unionOfRows is the positions the rows of one lane of a block list.
func unionOfRows(blockID uint32, laneNum uint8, rows []lane.MapRow) (*roaring64.Bitmap, error) {
	union := roaring64.New()

	for _, r := range rows {
		taken, err := r.Positions()
		if err != nil {
			return nil, errors.NewProcessingError("block %d lane %d map row starting %d", blockID, laneNum, r.First, err)
		}

		union.Or(taken)
	}

	return union, nil
}

// applyLaneMapBatch runs the deletes, then the inserts, of a plan.
func (s *SQL) applyLaneMapBatch(ctx context.Context, tx *sql.Tx, plan *laneMapBatchPlan) error {
	if s.engine == util.Postgres {
		return applyLaneMapBatchPostgres(ctx, tx, plan)
	}

	for _, d := range plan.deletes {
		if _, err := tx.ExecContext(ctx, `DELETE FROM lane_map WHERE block_id = $1 AND lane = $2`, int64(d.BlockID), int(d.Lane)); err != nil {
			return storageTxError(err, "delete lane %d map rows of block %d", d.Lane, d.BlockID)
		}
	}

	for _, r := range plan.inserts {
		var holeData any
		if r.HoleData != nil {
			holeData = r.HoleData
		}

		if _, err := tx.ExecContext(ctx,
			`INSERT INTO lane_map (block_id, lane, first, last, first_hole, tag, hole_data) VALUES ($1, $2, $3, $4, $5, $6, $7)`,
			int64(r.BlockID), int(r.Lane), positionArg(r.First), positionArg(r.Last), positionArg(r.FirstHole), int(r.Tag), holeData,
		); err != nil {
			return storageTxError(err, "insert lane %d map row %d to %d of block %d", r.Lane, r.First, r.Last, r.BlockID)
		}
	}

	return nil
}

// applyLaneMapBatchPostgres is applyLaneMapBatch in set statements. A nil hole data is stored as NULL,
// as the single-block insert stores it.
func applyLaneMapBatchPostgres(ctx context.Context, tx *sql.Tx, plan *laneMapBatchPlan) error {
	if len(plan.deletes) > 0 {
		blocks := make([]int64, len(plan.deletes))
		lanes := make([]int32, len(plan.deletes))

		for i, d := range plan.deletes {
			blocks[i], lanes[i] = int64(d.BlockID), int32(d.Lane)
		}

		if _, err := tx.ExecContext(ctx,
			`DELETE FROM lane_map WHERE (block_id, lane) IN (SELECT d.block_id, d.lane FROM unnest($1::bigint[], $2::int[]) AS d(block_id, lane))`,
			blocks, lanes); err != nil {
			return storageTxError(err, "delete the lane map rows of %d block lanes", len(plan.deletes))
		}
	}

	for from := 0; from < len(plan.inserts); from += laneMapInsertChunk {
		chunk := plan.inserts[from:min(from+laneMapInsertChunk, len(plan.inserts))]

		var (
			blocks    = make([]int64, len(chunk))
			lanes     = make([]int32, len(chunk))
			firsts    = make([]int64, len(chunk))
			lasts     = make([]int64, len(chunk))
			firstHole = make([]int64, len(chunk))
			tags      = make([]int32, len(chunk))
			holeData  = make([][]byte, len(chunk))
		)

		for i, r := range chunk {
			blocks[i], lanes[i] = int64(r.BlockID), int32(r.Lane)
			firsts[i], lasts[i], firstHole[i] = positionArg(r.First), positionArg(r.Last), positionArg(r.FirstHole)
			tags[i], holeData[i] = int32(r.Tag), r.HoleData
		}

		if _, err := tx.ExecContext(ctx, `INSERT INTO lane_map (block_id, lane, first, last, first_hole, tag, hole_data)
			SELECT * FROM unnest($1::bigint[], $2::int[], $3::bigint[], $4::bigint[], $5::bigint[], $6::int[], $7::bytea[])`,
			blocks, lanes, firsts, lasts, firstHole, tags, holeData); err != nil {
			return storageTxError(err, "insert %d lane map rows", len(chunk))
		}
	}

	return nil
}

// markLateBatch is markLateRows for the blocks and lanes a batch wrote rows to, with the same result
// as marking each block on its own. A block with no stored block marks nothing; one at least
// lateRowDepth below the highest stored block is late; and a block above that depth is late too when a
// stored floor is anchored on it or on a descendant of it, found for every such block by one walk up
// from the floors' anchors (floorAnchorsUnder). If any block is late it takes the floor lock, deletes,
// in each lane, the floors anchored at or above the lowest late block with new rows in that lane, and
// adds one to the late-rows count.
func (s *SQL) markLateBatch(ctx context.Context, tx *sql.Tx, changed []changedBlock) error {
	if len(changed) == 0 {
		return nil
	}

	heights, highest, err := s.blockHeights(ctx, tx, changed)
	if err != nil {
		return err
	}

	var (
		late      = make(map[uint32]bool, len(changed))
		shallow   []changedBlock
		lowestNot int64
	)

	for _, c := range changed {
		height, stored := heights[c.blockID]

		switch {
		case !stored:
			// No stored block, so no floor's walk can have read it.
		case highest-height >= int64(s.lateRowDepth):
			late[c.blockID] = true
		default:
			if len(shallow) == 0 || height < lowestNot {
				lowestNot = height
			}

			shallow = append(shallow, c)
		}
	}

	if len(shallow) > 0 {
		under, underErr := floorAnchorsUnder(ctx, tx, lowestNot)
		if underErr != nil {
			return underErr
		}

		for _, c := range shallow {
			if under[c.blockID] {
				late[c.blockID] = true
			}
		}
	}

	if len(late) == 0 {
		return nil
	}

	var (
		lowest [lane.MaxLane + 1]int64
		seen   [lane.MaxLane + 1]bool
	)

	for _, c := range changed {
		if !late[c.blockID] {
			continue
		}

		for _, l := range c.lanes {
			if !seen[l] || heights[c.blockID] < lowest[l] {
				lowest[l], seen[l] = heights[c.blockID], true
			}
		}
	}

	if err = s.lockLaneWrite(ctx, tx, laneFloorLockClass, laneFloorsKey); err != nil {
		return err
	}

	for l, ok := range seen {
		if !ok {
			continue
		}

		if err = deleteLaneFloorsFrom(ctx, tx, uint8(l), lowest[l]); err != nil { //nolint:gosec // l indexes a [MaxLane+1] array
			return floorDeleteError(err, "delete lane %d floors at or above the lowest late block of a batch, at height %d", l, lowest[l])
		}
	}

	return addLateRows(ctx, tx, "a batch")
}

// blockHeights reads the height of each block of changed that is stored, and the highest stored
// height: in one statement on Postgres, one for each block on SQLite.
func (s *SQL) blockHeights(ctx context.Context, tx *sql.Tx, changed []changedBlock) (map[uint32]int64, int64, error) {
	heights := make(map[uint32]int64, len(changed))

	var highest int64

	if s.engine == util.Postgres {
		ids := make([]int64, len(changed))
		for i, c := range changed {
			ids[i] = int64(c.blockID)
		}

		res, err := tx.QueryContext(ctx, `SELECT id, height, (SELECT MAX(height) FROM blocks) FROM blocks WHERE id = ANY($1)`, ids)
		if err != nil {
			return nil, 0, storageTxError(err, "read the heights of %d blocks", len(changed))
		}

		defer func() { _ = res.Close() }()

		for res.Next() {
			var id, height int64

			if err = res.Scan(&id, &height, &highest); err != nil {
				return nil, 0, storageTxError(err, "scan the height of a block")
			}

			heights[uint32(id)] = height //nolint:gosec // an ID read for a uint32 one
		}

		if err = res.Err(); err != nil {
			return nil, 0, storageTxError(err, "read the heights of %d blocks", len(changed))
		}

		return heights, highest, res.Close()
	}

	for _, c := range changed {
		var height int64

		err := tx.QueryRowContext(ctx, `SELECT height, (SELECT MAX(height) FROM blocks) FROM blocks WHERE id = $1`, int64(c.blockID)).Scan(&height, &highest)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}

		if err != nil {
			return nil, 0, storageTxError(err, "read the height of block %d", c.blockID)
		}

		heights[c.blockID] = height
	}

	return heights, highest, nil
}

// floorAnchorsUnder returns the IDs of the blocks at height or above that a stored floor is anchored
// on, or that lie below such an anchor on its chain: markLateRows' walk, from every anchor at once.
// A block of at least height is in the result exactly when the walk markLateRows runs for that
// block alone, with its own height, reaches it.
func floorAnchorsUnder(ctx context.Context, tx *sql.Tx, height int64) (map[uint32]bool, error) {
	res, err := tx.QueryContext(ctx, `WITH RECURSIVE up(id, parent_id, height) AS (
			SELECT b.id, b.parent_id, b.height FROM blocks b
			WHERE b.height >= $1 AND b.id IN (SELECT anchor_block_id FROM lane_floor)
			UNION
			SELECT p.id, p.parent_id, p.height FROM blocks p JOIN up ON p.id = up.parent_id WHERE up.height > $1
		)
		SELECT id FROM up`, height)
	if err != nil {
		return nil, storageTxError(err, "look for lane floors anchored at or above height %d", height)
	}

	defer func() { _ = res.Close() }()

	under := map[uint32]bool{}

	for res.Next() {
		var id int64

		if err = res.Scan(&id); err != nil {
			return nil, storageTxError(err, "scan a block ID under a lane floor")
		}

		under[uint32(id)] = true //nolint:gosec // an ID read for a uint32 one
	}

	if err = res.Err(); err != nil {
		return nil, storageTxError(err, "look for lane floors anchored at or above height %d", height)
	}

	return under, res.Close()
}
