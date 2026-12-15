package utxoset

import (
	"context"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/jackc/pgx/v5"
	"golang.org/x/sync/errgroup"
)

// recordMinedSQL records that one block contains each listed transaction: one containment row
// per transaction, inserted and never rewritten.
//
// This is the whole of what "record mined" writes. It does NOT move the identity row, does not
// touch a UTXO, and does not care whether the block is on the longest chain; the caller's flag
// decides only the marker write that follows. Two callers recording the same block in either
// order, or the same caller replaying it, leave identical contents, because the insert does
// nothing where the row exists. Nothing here may rank rows by arrival: the insertion counter
// the table used to carry was read as "the earliest row is the winner" and stamped reorg losers
// onto UTXOs.
//
// The payload -- size, fee, inpoints, locktime, created_at, created_height and flags -- is what
// a lookup needs to answer from the row alone once the identity row is gone, and it is copied
// from the identity row when there is one. Otherwise it is copied from an existing containment
// row of the same transaction at or above the lookup floor ($6), which is the coinbase's case on
// the reorg path and the case of a block re-offered under a fresh id: the row that carries
// tx_inpoints is preferred, then the lowest (mined_height, block_id), so the choice is
// deterministic and a thin block-path row never outranks a full one. A transaction with neither
// has no payload to copy and is not inserted, which is what lets the postcondition still catch a
// transaction the store does not hold. The floor keeps the probe to the same partitions at any
// stamp lag; every existing row this read must find is near the tip (a re-offered block is at
// its first attempt's height, and the two duplicate coinbases are 158 and 30 blocks apart).
//
// THE LEAF IS A SCALAR AND THE TXIDS AN ARRAY, so this runs once per leaf group. See leafGroups
// for the measurements: it is the only one of the three key shapes whose cost is a function of
// the batch rather than of the identity table. The two arms sit inside a LATERAL with an
// OFFSET 0 fence, which is the shape every other by-txid probe of tx_mined in this store takes,
// and for the same reason: written as a join the planner is free to hash the keys against a
// whole partition.
//
// A transaction a block contains must not stay locked, so the row is written without the
// locked bit ($7) at any height, and the mine releases the lock everywhere else next. It returns
// each row it wrote; the release skips a transaction only when it wrote one and the marker
// clear, which re-reads the identity row under its row lock, finds the row unlocked
// (recordMined).
const recordMinedSQL = `
INSERT INTO tx_mined (txid, mined_height, block_id, subtree_idx, created_height,
                      size_in_bytes, fee, tx_inpoints, locktime, created_at, flags)
SELECT k.txid, $3::int, $4::int, $5::int, p.created_height, p.size_in_bytes, p.fee,
       p.tx_inpoints, p.locktime, p.created_at, p.flags & ~$7::smallint
  FROM unnest($2::bytea[]) AS k(txid)
 CROSS JOIN LATERAL (
   (SELECT 1 AS pri, i.created_height, i.size_in_bytes, i.fee, i.tx_inpoints, i.locktime,
           i.created_at, i.flags
      FROM tx_ident i
     WHERE i.leaf = $1::smallint AND i.txid = k.txid)
   UNION ALL
   (SELECT 2, m.created_height, m.size_in_bytes, m.fee, m.tx_inpoints, m.locktime,
           m.created_at, m.flags
      FROM tx_mined m
     WHERE m.txid = k.txid
       AND m.mined_height >= $6::int
     ORDER BY (m.tx_inpoints IS NULL), m.mined_height, m.block_id
     LIMIT 1)
   ORDER BY pri LIMIT 1 OFFSET 0
 ) AS p
ON CONFLICT (txid, mined_height, block_id) DO NOTHING
RETURNING txid`

// recordMinedLaneSQL is recordMinedSQL carrying lane_position, for a database that has the column.
var recordMinedLaneSQL = laneStatement(recordMinedSQL,
	"created_at, flags)\nSELECT k.txid", "created_at, flags, lane_position)\nSELECT k.txid",
	"p.tx_inpoints, p.locktime, p.created_at, p.flags & ~$7::smallint\n", "p.tx_inpoints, p.locktime, p.created_at, p.flags & ~$7::smallint, p.lane_position\n",
	"i.created_at, i.flags\n", "i.created_at, i.flags, i.lane_position\n",
	"m.created_at, m.flags\n", "m.created_at, m.flags, m.lane_position\n",
)

// recordMinedLaneParentSQL is recordMinedLaneSQL also copying parent_lane_positions beside the
// inpoints, for a database with that column (Store.laneParentColumn).
var recordMinedLaneParentSQL = laneStatement(recordMinedLaneSQL,
	"created_at, flags, lane_position)\nSELECT k.txid", "created_at, flags, lane_position, parent_lane_positions)\nSELECT k.txid",
	"p.tx_inpoints, p.locktime, p.created_at, p.flags & ~$7::smallint, p.lane_position\n", "p.tx_inpoints, p.locktime, p.created_at, p.flags & ~$7::smallint, p.lane_position, p.parent_lane_positions\n",
	"i.created_at, i.flags, i.lane_position\n", "i.created_at, i.flags, i.lane_position, i.parent_lane_positions\n",
	"m.created_at, m.flags, m.lane_position\n", "m.created_at, m.flags, m.lane_position, m.parent_lane_positions\n",
)

// recordMinedForm is the recordMined statement for this database's lane columns.
func (s *Store) recordMinedForm() string {
	if s.laneParentColumn {
		return recordMinedLaneParentSQL
	}

	return s.laneForm(recordMinedSQL, recordMinedLaneSQL)
}

// clearMarkerSQL clears the unmined marker of every listed identity row, because the caller
// has said a block on the longest chain contains the transaction. A transaction with no
// identity row has no marker to clear and is untouched. Same key shape as recordMinedSQL.
//
// A row whose marker is already clear is not written, so a second block containing the same
// transactions, a competing block at the same height, locks none of their identity rows.
//
// It returns each row it cleared with whether that row is locked ($3). An update waits for a
// writer still holding a row it matches and then reads the row that writer committed, so a lock
// set while the mine runs is seen here for a row whose marker is still set. A row whose marker
// is already clear is not matched and not waited for, and a fork block's mine runs no marker
// clear; recordMined releases those as main does, and a lock not yet committed can survive it.
const clearMarkerSQL = `
UPDATE tx_ident i
   SET off_chain_since = NULL
 WHERE i.leaf = $1::smallint
   AND i.txid = ANY($2::bytea[])
   AND i.off_chain_since IS NOT NULL
RETURNING i.txid, (i.flags & $3::smallint) <> 0`

// releaseIdentLockSQL clears the locked bit of every listed identity row that still has it, and
// returns the transactions it released. Same key shape as clearMarkerSQL. A row already
// unlocked, which is every row once the two-phase-commit release has run, matches nothing and
// is not written.
const releaseIdentLockSQL = `
UPDATE tx_ident i
   SET flags = i.flags & ~$3::smallint
 WHERE i.leaf = $1::smallint
   AND i.txid = ANY($2::bytea[])
   AND (i.flags & $3::smallint) <> 0
RETURNING i.txid`

// releaseMinedLockSQL does the same for containment rows at or above the lookup floor, for a
// transaction that has no identity row: a block-path create below the checkpoint is written
// with its block and, from quick validation, locked, and a retry of that block reaches it
// through SetMinedMulti. The probe is the txid-leading primary key behind a fenced LATERAL, the
// shape every by-txid probe of tx_mined takes.
const releaseMinedLockSQL = `
WITH hit AS (
    SELECT c.txid, c.mined_height, c.block_id
      FROM unnest($1::bytea[]) AS k(txid)
     CROSS JOIN LATERAL (
       SELECT m.txid, m.mined_height, m.block_id
         FROM tx_mined m
        WHERE m.txid = k.txid
          AND m.mined_height >= $3::int
          AND (m.flags & $2::smallint) <> 0
       OFFSET 0
     ) AS c
)
UPDATE tx_mined m
   SET flags = m.flags & ~$2::smallint
  FROM hit
 WHERE m.txid >= hit.txid AND m.txid <= hit.txid
   AND m.mined_height >= $3::int
   AND m.mined_height = hit.mined_height
   AND m.block_id = hit.block_id
RETURNING m.txid`

// releaseLocksOnMine releases the lock of every listed transaction that a block now contains,
// on its identity row and its containment rows, and returns the transactions it released.
//
// TX_LOCKED has one producer on the spend path, the locked bit on the UTXO row
// (classifyPlanMisses), and the metadata reads take it from the identity row or a containment
// row. The bit is set by a locked create and by SetLocked, and the two-phase-commit release
// clears it. When that release never runs, the transaction used to stay locked through its
// mining, so every child spending it was refused with TX_LOCKED while the mine took the
// transaction out of unmined recovery, the one path left that would have released it. Both
// reference stores release the lock in setMined, on and off the longest chain: the sql store
// sets locked = false, and the aerospike UDF clears the bin. This store does the same, in the
// mine's own transaction, so a reader never sees a transaction contained in a block and still
// locked. The UTXO rows follow in releaseUTXOLocks.
func releaseLocksOnMine(ctx context.Context, q querier, txids [][]byte, floor int32) ([][]byte, error) {
	if len(txids) == 0 {
		return nil, nil
	}

	seen := make(map[chainhash.Hash]struct{})

	var released [][]byte

	add := func(hs []chainhash.Hash) {
		for _, h := range hs {
			if _, dup := seen[h]; dup {
				continue
			}

			seen[h] = struct{}{}
			released = append(released, h[:])
		}
	}

	for _, g := range leafGroups(txids) {
		hs, err := queryTxids(ctx, q, inline(releaseIdentLockSQL, lit{1, int64(g.leaf)}), g.txids, FlagLocked)
		if err != nil {
			return nil, errors.NewStorageError("[utxoset][SetMinedMulti] release identity lock", err)
		}

		add(hs)
	}

	hs, err := queryTxids(ctx, q, inline(releaseMinedLockSQL, lit{3, int64(floor)}), txids, FlagLocked)
	if err != nil {
		return nil, errors.NewStorageError("[utxoset][SetMinedMulti] release containment lock", err)
	}

	add(hs)

	return released, nil
}

// clearedRow is one identity row the marker clear cleared, and whether that row is locked.
type clearedRow struct {
	txid   chainhash.Hash
	locked bool
}

// insertMined runs the insert for one leaf group and returns the txids it wrote a containment
// row for.
func (s *Store) insertMined(ctx context.Context, q querier, g leafBatch, info utxo.MinedBlockInfo, floor int32) ([]chainhash.Hash, error) {
	rows, err := q.Query(ctx, inline(s.recordMinedForm(), lit{1, int64(g.leaf)}, lit{6, int64(floor)}), g.txids,
		int32(info.BlockHeight), int32(info.BlockID), int32(info.SubtreeIdx), FlagLocked) //nolint:gosec // heights and ids fit
	if err != nil {
		return nil, errors.NewStorageError("[utxoset][SetMinedMulti] record mined", err)
	}
	defer rows.Close()

	inserted := make([]chainhash.Hash, 0, len(g.txids))

	for rows.Next() {
		var txid []byte

		if err := rows.Scan(&txid); err != nil {
			return nil, errors.NewStorageError("[utxoset][SetMinedMulti] record mined", err)
		}

		inserted = append(inserted, chainhash.Hash(txid))
	}

	if err := rows.Err(); err != nil {
		return nil, errors.NewStorageError("[utxoset][SetMinedMulti] record mined", err)
	}

	return inserted, nil
}

// clearMarker clears one leaf group's unmined markers and returns each row it cleared with
// whether that row is locked (clearMarkerSQL).
func clearMarker(ctx context.Context, q querier, g leafBatch) ([]clearedRow, error) {
	rows, err := q.Query(ctx, inline(clearMarkerSQL, lit{1, int64(g.leaf)}), g.txids, FlagLocked)
	if err != nil {
		return nil, errors.NewStorageError("[utxoset][SetMinedMulti] clear marker", err)
	}

	return scanLockedRows(rows, len(g.txids), "clear marker")
}

// scanLockedRows reads clearMarker's (txid, locked) rows, and closes them.
func scanLockedRows(rows pgx.Rows, capacity int, what string) ([]clearedRow, error) {
	defer rows.Close()

	out := make([]clearedRow, 0, capacity)

	for rows.Next() {
		var (
			txid   []byte
			locked bool
		)

		if err := rows.Scan(&txid, &locked); err != nil {
			return nil, errors.NewStorageError("[utxoset][SetMinedMulti] %s", what, err)
		}

		out = append(out, clearedRow{txid: chainhash.Hash(txid), locked: locked})
	}

	if err := rows.Err(); err != nil {
		return nil, errors.NewStorageError("[utxoset][SetMinedMulti] %s", what, err)
	}

	return out, nil
}

// releaseUTXOLocks clears the locked bit on the UTXOs of the transactions releaseLocksOnMine
// released, through setLockedSQL, after setLockedMinedSQL, which covers every containment row
// they have at or above the floor, including the one this mine inserted. Nothing is run when
// nothing was locked, so a block whose transactions were all released by the two-phase commit
// pays no UTXO probe.
func releaseUTXOLocks(ctx context.Context, q querier, txids [][]byte, floor int32) error {
	if len(txids) == 0 {
		return nil
	}

	leaves := make([]int16, 0, len(txids))
	los := make([][16]byte, 0, len(txids))
	his := make([][16]byte, 0, len(txids))

	for _, txid := range txids {
		leaves = append(leaves, LeafFor(txid))
		los = append(los, Pack(txid, 0))
		his = append(his, Pack(txid, ^uint32(0)))
	}

	if _, err := q.Exec(ctx, inline(setLockedMinedSQL, lit{4, int64(floor)}), txids, false, FlagLocked); err != nil {
		return errors.NewStorageError("[utxoset][SetMinedMulti] release containment lock", err)
	}

	if _, err := q.Exec(ctx, setLockedSQL, leaves, txids, los, his, false, FlagLocked); err != nil {
		return errors.NewStorageError("[utxoset][SetMinedMulti] release UTXO lock", err)
	}

	return nil
}

// unMineSQL is the un-mine: a POINT DELETE on the full containment key, for the one block the
// caller has stopped believing in. It cannot reach another block's row, so a transaction that
// is also contained in a sibling block keeps that sibling's row, and a transaction the caller
// un-mines from a block it was never in matches nothing.
//
// That reverses the earlier rule that an un-mine deleted EVERY containment row of the
// transaction so that it lived in exactly one table. Containment has one home now and the
// identity row stays put through mining, so there is no move to reverse and no second home
// to keep clear.
//
// It RETURNS the deleted rows' transaction ids and flags, and both feed things the caller
// checks. The ids say whose UTXOs the narrowed reset below may touch. The flags carry the
// coinbase bit, which the guard counter needs: a deleted row whose transaction has no identity
// row has just lost its only payload, and no un-mine should ever reach such a transaction
// unless it is a coinbase (see unMine).
const unMineSQL = `
DELETE FROM tx_mined m
 WHERE m.txid = ANY($1::bytea[])
   AND m.mined_height = $2::int
   AND m.block_id = $3::int
RETURNING m.txid, m.flags`

// setMarkerSQL puts every listed identity row back in the unmined set with a FRESH clock.
//
// The clock is the store's current tip, NOT the transaction's creation height, and that is the
// fact that decides whether these two columns are one concept or two. A transaction created at
// height 100 and un-mined while the tip is 5,000 must wait from 5,000, or the preservation pass
// fires on it immediately. The aerospike and sql stores choose the other way: they backdate the
// clock (utxo.BackdatedUnminedSince, issue 1768) so their preservation pass picks the transaction
// up on its next cycle. It RETURNS the ids it reached,
// which is how the caller tells an un-mined transaction that has an identity row from one that
// has not.
const setMarkerSQL = `
UPDATE tx_ident i
   SET off_chain_since = $3::int
 WHERE i.leaf = $1::smallint
   AND i.txid = ANY($2::bytea[])
RETURNING i.txid`

// SetMinedMulti records the block described by info against the listed transactions, or takes
// it back off them when info.UnsetMined is set.
//
// Recording mined is ONE insert plus, when the caller says the block is on the longest chain,
// one marker write. The insert is identical either way. There is no second code path for a
// fork block, no rule about which call came first, and nothing moves between tables: the
// identity row of a transaction seen before its block stays where it is until the deep stamp
// of build step 5 deletes it. Un-mining wins over the longest-chain flag when a caller sets
// both, as it always has.
//
// The answer is the full block id set per transaction, read back from tx_mined after the
// write commits, in (mined_height, block_id) order. That is how the postcondition the interface
// states is met: every hash asked about appears, or the call fails. A transaction with neither
// an identity row nor an existing containment row has no payload to copy and is not inserted,
// so it is absent from the read-back and reported as not found.
func (s *Store) SetMinedMulti(ctx context.Context, hashes []*chainhash.Hash,
	info utxo.MinedBlockInfo) (map[chainhash.Hash][]uint32, error) {
	if len(hashes) == 0 {
		return map[chainhash.Hash][]uint32{}, nil
	}

	// Built once and used by every statement, so the set a write acted on and the set the
	// postcondition is checked against cannot disagree.
	txids := make([][]byte, 0, len(hashes))

	for _, h := range hashes {
		if h == nil {
			continue
		}

		txids = append(txids, h[:])
	}

	if len(txids) == 0 {
		return map[chainhash.Hash][]uint32{}, nil
	}

	// The read-back's floor is the lower of the lookup floor and the start of the partition
	// holding this block, so the call always sees the row it has just written, or the row a
	// fenced replay found, even when the stamp is more than a partition late.
	floor := s.lookupFloor()
	if w := int32(info.BlockHeight / TxMinedPartitionBlocks * TxMinedPartitionBlocks); w < floor { //nolint:gosec // a height fits int32
		floor = w
	}

	if info.UnsetMined {
		// A deadlock with a concurrent release or mine is run again; see withDeadlockRetry.
		if err := withDeadlockRetry(ctx, "un_mine", func() error { return s.unMine(ctx, txids, info) }); err != nil {
			return nil, err
		}

		// Un-mining is exempt from the postcondition below, because the interface says missing
		// entries are tolerated there: a reorg may un-mine a transaction the store has already
		// discarded. Tolerated means it does not error, NOT that the answer is empty.
		// Transactions that DO still exist must still appear, which the conformance suite
		// checks, and they answer from whatever containment they have left.
		return s.minedIDsByTxid(ctx, txids, floor)
	}

	// At shadow the read-back also reads each record's own lane position, for block validation's
	// lanes membership check.
	wantLanes := info.LanePositions != nil && s.laneColumn

	out, lanes, quiet, err := s.recordMinedByLeaf(ctx, txids, info, floor, wantLanes)
	if err != nil {
		return nil, err
	}

	defer answerMinedLanes(info.LanePositions.Batch(utxo.MinedLaneRouteUtxoset), hashes, lanes)

	var missing []chainhash.Hash

	for _, h := range hashes {
		if h == nil {
			continue
		}

		// A success below the fence that inserted nothing reports the submitted block id for
		// every hash of that leaf, or the caller's coverage check (model/update-tx-mined.go)
		// would count a gap and the retry loop the quiet outcome exists to end would run anyway.
		if _, ok := quiet[*h]; ok {
			if !slices.Contains(out[*h], info.BlockID) {
				out[*h] = append(out[*h], info.BlockID)
			}

			continue
		}

		if _, ok := out[*h]; !ok {
			missing = append(missing, *h)
		}
	}

	if len(missing) > 0 {
		if err := s.answerMinedLongAgo(ctx, missing, info, out); err != nil {
			return nil, err
		}
	}

	return out, nil
}

// answerMinedLanes records into b, at shadow, what the read-back found for each asked transaction's
// own lane position: a position, none (lane.None), or nothing for a transaction the read-back did
// not find, one answerMinedLongAgo or the quiet outcome answers, and for every transaction on a
// database without the lane column (lanes nil).
func answerMinedLanes(b *utxo.MinedLaneBatch, hashes []*chainhash.Hash, lanes map[chainhash.Hash]uint64) {
	if b == nil {
		return
	}

	defer b.Flush()

	for _, h := range hashes {
		if h == nil {
			continue
		}

		position, read := lanes[*h]

		switch {
		case !read:
			b.Unanswered()
		case position == lane.None:
			b.NoPosition()
		default:
			b.Position(position)
		}
	}
}

// answerMinedLongAgo answers for transactions SetMinedMulti found neither an identity row nor a
// recent containment row for, which is a transaction mined long ago: the deep stamp deleted its
// identity row and its containment sits below the lookup floor, so the only record of its block
// is the pair on its UTXOs, or its undo copies once it is fully spent. A block that includes it
// again must be told about that older block, as aerospike's setMined tells it by returning the
// record's whole block list: model/update-tx-mined.go finds the older block on the chain and
// marks the new block invalid. Answering "not found" instead counted as a storage error, which
// outranks that verdict, and left the block with its mined status unset, so block assembly
// waited behind it for good.
//
// The answer is the older blocks plus the asked-for block, and no containment row is written
// for the asked-for block. The older block is at least the stamp depth below the tip, so the
// asked-for block either has it as an ancestor and is invalid, or sits on a fork that leaves the
// chain below it, deeper than any reorg the store recovers from.
//
// It runs only for hashes the store would otherwise have refused, so a normal block never
// reaches it. A hash nothing answers for is still reported as not found.
func (s *Store) answerMinedLongAgo(ctx context.Context, missing []chainhash.Hash, info utxo.MinedBlockInfo,
	out map[chainhash.Hash][]uint32) error {
	res, err := s.lookupMany(ctx, missing, false, true)
	if err != nil {
		return err
	}

	var notFound []chainhash.Hash

	unmarked := 0
	answered := 0

	for _, h := range missing {
		if ferr, failed := res.failed[h]; failed {
			return ferr
		}

		d, ok := res.found[h]
		if !ok || len(d.BlockIDs) == 0 {
			notFound = append(notFound, h)

			if ok {
				unmarked++ // a record the write left without a block id
			}

			continue
		}

		ids := append([]uint32(nil), d.BlockIDs...)
		if !slices.Contains(ids, info.BlockID) {
			ids = append(ids, info.BlockID)
			answered++ // answered with the block's id, which recordMined did not write
		}

		out[h] = ids
	}

	if len(notFound) > 0 {
		err := errors.NewTxNotFoundError("[utxoset][SetMinedMulti] %s (%d not found, %d of them with a record and no block id)", notFound[0].String(), len(notFound), unmarked)
		if unmarked > 0 || answered > 0 {
			return err
		}

		// recordMined wrote and unlocked every other transaction in one database transaction, so
		// the error says only records are missing.
		return utxo.MarkSetMinedOnlyMissing(err)
	}

	return nil
}

// mineNotes collects the skips and refusals of one record-mined call's leaves, so that count
// can report each once per call, as it did before the call was split by leaf.
type mineNotes struct {
	droppedSkip    atomic.Bool
	offChainInsert atomic.Bool
	refused        atomic.Bool
}

// count adds one to each metric whose outcome some leaf of the call met.
func (n *mineNotes) count() {
	if n.droppedSkip.Load() {
		fenceNoops.WithLabelValues("dropped_skip").Inc()
	}

	if n.offChainInsert.Load() {
		fenceNoops.WithLabelValues("off_chain_insert").Inc()
	}

	if n.refused.Load() {
		boundaryRefusals.WithLabelValues("record_mined").Inc()
	}
}

// leafConcurrency is how many of a call's leaf transactions run at once. Each holds one pool
// connection and takes no second one, so, as multiConcurrency does, at most half the pool, and
// at most one per leaf.
func (s *Store) leafConcurrency() int {
	return min(max(int(s.pool.Config().MaxConns)/2, 1), NumLeaves)
}

// recordMinedByLeaf records the block against each leaf group of txids in its own database
// transaction, all of them side by side, and reads each group's block ids back. It returns the
// merged block ids, the merged lane positions (nil unless wantLanes), and the transactions of
// every leaf whose write was the quiet outcome below the fence.
//
// One database transaction per call made the mined step serial. Block validation marks a block
// with one goroutine per subtree, each calling SetMinedMulti in turn, so a subtree of a million
// transactions is about a thousand calls one after another. Under the validator's write load
// each call waits behind the WAL, and a test network's mined step took five to seventeen
// minutes a block against a block every four. Eight transactions side by side wait in parallel.
//
// A reader can now see some leaves of a call recorded before the others, as it already sees
// some calls of a block recorded before the others. For each transaction nothing changes:
//
//   - Nothing in a write spans two leaves. A transaction's identity row, its UTXO rows and the
//     lookups recordMined makes all route by the same leaf, so each leaf's write locks rows of
//     that leaf only and no two of them can deadlock. The ascending leaf order leafGroups gives
//     still orders the locks within each.
//   - The containment row and the cleared marker of one transaction still commit together, in
//     that transaction's leaf.
//   - A call was never all-or-nothing for a block. Every caller splits a large set of
//     transactions into calls of a configured size, each its own transaction: block validation's
//     setTxMined, quick validation and its heal through SetMinedMultiChunked, and repair_unmined.
//     A leaf that commits while another fails leaves the state one call committing while a later
//     one fails already left, which each caller already recovers from, and a retry inserts no
//     containment row twice.
//   - Each leaf takes the fence lock and reads the fence in its own transaction, so no leaf
//     writes under a fence it did not read. The fence can rise between two leaves' commits, as
//     it can between two calls. Block validation is not exposed to that: the stamp does not
//     fence a partition while one of its main-chain blocks has mined_set false. A caller that
//     marks a block whose mined_set is already true, as repair_unmined can, may have a later
//     leaf refused with the boundary error, as a later call can be.
func (s *Store) recordMinedByLeaf(ctx context.Context, txids [][]byte, info utxo.MinedBlockInfo, floor int32,
	wantLanes bool) (map[chainhash.Hash][]uint32, map[chainhash.Hash]uint64, map[chainhash.Hash]struct{}, error) {
	type leafResult struct {
		ids   map[chainhash.Hash][]uint32
		lanes map[chainhash.Hash]uint64
		quiet bool
	}

	groups := leafGroups(txids)
	results := make([]leafResult, len(groups))

	// Each skip or refusal is counted once per call, however many leaves met it.
	notes := &mineNotes{}
	defer notes.count()

	g, gCtx := errgroup.WithContext(ctx)
	g.SetLimit(s.leafConcurrency())

	for i, grp := range groups {
		g.Go(func() error {
			var quiet bool

			// A deadlock with a concurrent release or mine is run again; see withDeadlockRetry.
			if err := withDeadlockRetry(gCtx, "record_mined", func() error {
				var rerr error

				quiet, rerr = s.recordMined(gCtx, grp.txids, info, notes)

				return rerr
			}); err != nil {
				return err
			}

			var lanes map[chainhash.Hash]uint64
			if wantLanes {
				lanes = make(map[chainhash.Hash]uint64, len(grp.txids))
			}

			ids, err := s.readMinedIDs(gCtx, grp.txids, floor, lanes)
			if err != nil {
				return err
			}

			results[i] = leafResult{ids: ids, lanes: lanes, quiet: quiet}

			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return nil, nil, nil, err
	}

	out := make(map[chainhash.Hash][]uint32, len(txids))
	quiet := make(map[chainhash.Hash]struct{})

	var lanes map[chainhash.Hash]uint64
	if wantLanes {
		lanes = make(map[chainhash.Hash]uint64, len(txids))
	}

	for i, r := range results {
		for h, ids := range r.ids {
			out[h] = ids
		}

		for h, position := range r.lanes {
			lanes[h] = position
		}

		if r.quiet {
			for _, txid := range groups[i].txids {
				quiet[chainhash.Hash(txid)] = struct{}{}
			}
		}
	}

	return out, lanes, quiet, nil
}

// recordMined inserts the containment rows and, on the longest chain, clears the markers. It
// reports quiet = true when it wrote no containment row on purpose, below the fence.
//
// ensureTxMinedPartition runs BEFORE the transaction opens, because the DDL needs its own pool
// connection; the same rule the create path follows. It refuses a dropped partition. For a block
// off the longest chain that refusal is the dropped-partition skip below, reached early: the
// floor is read again and, when the block's partition is dropped, the call returns quiet success.
// Without that, the refusal went back to update-tx-mined as a critical error, and a deep fork
// block retried for ever. A block on the longest chain keeps the refusal.
//
// The fence lock is the transaction's first statement, and the fence is read as its second.
// Below the fence the rule is: a block off the longest chain inserts nothing and returns
// success, counted, because a valid fork block deeper than 288 that cannot win is still
// recorded by block validation and must settle; a block on the longest chain whose rows all
// exist is a replay, which skips the insert and still writes the markers; a block on the
// longest chain with any row absent is the boundary error, because the main chain cannot run
// 288 blocks past a block whose containment is unwritten, so that state means a refusal was
// bypassed.
//
// The insert and the marker write are ONE TRANSACTION so a reader never sees a transaction
// whose marker is clear before its containment row exists. The reverse order of exposure --
// containment present, marker still set -- is a state the store already tolerates, because a
// fork block followed by a main-chain block produces it, and block assembly's load fix-up
// repairs it.
//
// The containment rows go in by COPY after a probe for the ones the block still needs
// (copyMined), one WAL record per page instead of a heap insert and a speculative-insert confirm per
// row. The mine takes no per-transaction lock, so a racing mine of the same block, or a create that
// records the same block, can insert a row between the probe and the COPY. The COPY then fails with
// a unique violation, which aborts the database transaction, and the whole call runs again in a
// fresh one on ON CONFLICT DO NOTHING, which absorbs the row. Both attempts write the same rows:
// the conflict target is the containment key, which the table enforces either way.
func (s *Store) recordMined(ctx context.Context, txids [][]byte, info utxo.MinedBlockInfo, notes *mineNotes) (quiet bool, err error) {
	quiet, err = s.recordMinedOnce(ctx, txids, info, notes, true)
	if _, collided := err.(minedCopyCollision); !collided { //nolint:errorlint // returned unwrapped by copyMined
		return quiet, err
	}

	s.minedCopyFallbacks.Add(1)
	copyFallbacks.WithLabelValues("tx_mined").Inc()

	return s.recordMinedOnce(ctx, txids, info, notes, false)
}

// recordMinedOnce is one attempt of recordMined; byCopy writes the containment rows with copyMined
// rather than the ON CONFLICT statement.
func (s *Store) recordMinedOnce(ctx context.Context, txids [][]byte, info utxo.MinedBlockInfo, notes *mineNotes, byCopy bool) (quiet bool, err error) {
	if err := s.ensureTxMinedPartition(ctx, info.BlockHeight); err != nil {
		if info.OnLongestChain {
			return false, err
		}

		// The dropped floor only rises, so a block below it now stays below it.
		floors, ferr := s.Floors(ctx)
		if ferr != nil {
			return false, err
		}

		if !(fenceState{droppedFloor: floors.DroppedFloor}).dropped(info.BlockHeight) {
			return false, err
		}

		notes.droppedSkip.Store(true)

		return true, nil
	}

	dbTx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, errors.NewStorageError("[utxoset][SetMinedMulti] begin", err)
	}

	defer func() { _ = dbTx.Rollback(ctx) }()

	fence, err := s.takeFenceShared(ctx, dbTx)
	if err != nil {
		return false, err
	}

	insert := true

	if fence.dropped(info.BlockHeight) {
		if info.OnLongestChain {
			notes.refused.Store(true)

			return false, newBoundaryError("record_mined", "block %d at height %d is on the longest chain and its partition is dropped; its mined status was never written, so a refusal above was bypassed",
				info.BlockID, info.BlockHeight)
		}

		notes.droppedSkip.Store(true)

		return true, nil
	}

	if fence.fenced(info.BlockHeight) {
		n, err := fencedRowCount(ctx, dbTx, txids, info.BlockHeight, info.BlockID)
		if err != nil {
			return false, err
		}

		switch {
		case n == int64(len(txids)):
			// A replay of a write that already happened. The insert is skipped; the marker
			// write goes ahead as on any replay.
		case info.OnLongestChain:
			notes.refused.Store(true)

			return false, newBoundaryError("record_mined", "block %d at height %d is on the longest chain, below the stamp fence %d, and %d of its %d transactions have no containment row",
				info.BlockID, info.BlockHeight, fence.fence, int64(len(txids))-n, len(txids))
		default:
			notes.offChainInsert.Store(true)
		}

		insert = false
		quiet = true
	}

	floor := s.lookupFloor()

	// skip lists the transactions whose release can be left out: the insert wrote their row,
	// and the marker clear, which waits for any writer holding the identity row and keeps it
	// locked until this transaction commits, found the row unlocked.
	inserted := make(map[chainhash.Hash]struct{}, len(txids))
	skip := make(map[chainhash.Hash]struct{}, len(txids))

	for _, g := range leafGroups(txids) {
		if insert {
			var (
				copied []chainhash.Hash
				err    error
			)

			if byCopy {
				copied, err = s.copyMined(ctx, dbTx, g, info, floor)
			} else {
				copied, err = s.insertMined(ctx, dbTx, g, info, floor)
			}

			if err != nil {
				return false, err
			}

			for _, txid := range copied {
				inserted[txid] = struct{}{}
			}
		}

		if !info.OnLongestChain {
			continue
		}

		cleared, err := clearMarker(ctx, dbTx, g)
		if err != nil {
			return false, err
		}

		for _, row := range cleared {
			if _, ok := inserted[row.txid]; ok && !row.locked {
				skip[row.txid] = struct{}{}
			}
		}
	}

	// The release runs for every other transaction: one whose identity row was locked, one the
	// insert wrote no row for, and one whose marker was already clear or that has no identity
	// row, where nothing here waited for a concurrent lock.
	locked := make([][]byte, 0, len(txids)-len(skip))

	for _, txid := range txids {
		if _, ok := skip[chainhash.Hash(txid)]; !ok {
			locked = append(locked, txid)
		}
	}

	released, err := releaseLocksOnMine(ctx, dbTx, locked, floor)
	if err != nil {
		return false, err
	}

	if err := releaseUTXOLocks(ctx, dbTx, released, floor); err != nil {
		return false, err
	}

	if err := dbTx.Commit(ctx); err != nil {
		return false, errors.NewStorageError("[utxoset][SetMinedMulti] commit record mined", err)
	}

	return quiet, nil
}

// unMine takes one block back off the listed transactions: a point delete of that block's
// containment rows and a fresh unmined clock on every listed identity row. No UTXO is touched.
//
// A block at or below the highest checkpoint is REFUSED. Below the checkpoint every UTXO is
// born from a block-path create with its pair written at birth, and "final at birth" is only
// true if nothing un-mines a checkpoint-certified block. The point delete would remove the
// containment row and leave those UTXOs carrying a pair for a block that is no longer on the
// chain, with no identity row to write a marker on and nothing to correct the pair from. So
// the store refuses, every row unchanged, rather than handling it with a UTXO reset. Above the
// checkpoint the store applies the checkpoint test to creates itself, so no UTXO there has a
// pair a reorg could leave stale: a block-carrying create above the checkpoint writes (0,0)
// and an identity row, and only the deep stamp, 288 blocks down, writes a pair. That is why the
// UTXO reset the un-mine used to run is gone rather than narrowed.
//
// No ensureTxMinedPartition, and that is not an omission. The un-mine only DELETES from
// tx_mined; the partition it deletes from either exists, or the block was never recorded at that
// height and there is nothing to un-mine. Creating a partition here would be actively wrong -- the
// floor exists to stop a retired partition being recreated.
//
// The marker is set on every listed identity row, whether or not this block's row was there to
// delete, as the un-mine has always done: setting it wrongly costs a mined transaction reloaded
// as unmined, which the consistency scan repairs, while leaving it wrongly NULL would lose the
// transaction from block assembly for good. The known cost is that un-mining a FORK block sets
// the marker of a transaction that is still on the main chain; whether that stays is an open
// decision of the design, and until it is answered this is the recommended form.
//
// A deleted row whose transaction has NO identity row, and whose coinbase bit is clear, is
// counted. Such a transaction is one of four things -- created through the block path at or
// below the checkpoint, a coinbase, seeded, or stamped -- and no un-mine should ever reach any
// of them. The delete has destroyed that transaction's only payload, which is why the counter
// must stay at zero and why it is an abort criterion of the soak.
func (s *Store) unMine(ctx context.Context, txids [][]byte, info utxo.MinedBlockInfo) error {
	if model.BelowCheckpoint(s.checkpoints, info.BlockHeight) {
		return errors.NewProcessingError("[utxoset][SetMinedMulti] refusing to un-mine block %d at height %d: the height is at or below the highest checkpoint %d, where every UTXO carries its block from birth and nothing could correct it; an invalidation there needs a resync, not an un-mine",
			info.BlockID, info.BlockHeight, model.HighestCheckpointHeight(s.checkpoints))
	}

	// A fresh clock from the current tip. See setMarkerSQL.
	height := int32(s.GetBlockHeight()) //nolint:gosec // a chain height fits int32

	dbTx, err := s.pool.Begin(ctx)
	if err != nil {
		return errors.NewStorageError("[utxoset][SetMinedMulti] begin", err)
	}

	defer func() { _ = dbTx.Rollback(ctx) }()

	// Below the fence a row that exists is a winner, and deleting it would take the chain
	// out from under a stamped UTXO: the boundary error. An un-mine that finds no row there
	// is an invalid deep fork block whose row was a loser and is already gone: allowed and
	// counted, so its mined status can settle. A dropped partition is skipped the same way.
	fence, err := s.takeFenceShared(ctx, dbTx)
	if err != nil {
		return err
	}

	del := true

	switch {
	case fence.dropped(info.BlockHeight):
		fenceNoops.WithLabelValues("dropped_skip").Inc()

		return nil
	case fence.fenced(info.BlockHeight):
		n, err := fencedRowCount(ctx, dbTx, txids, info.BlockHeight, info.BlockID)
		if err != nil {
			return err
		}

		if n > 0 {
			return boundaryError("un_mine", "block %d at height %d is below the stamp fence %d and %d of its transactions still have a containment row there; every row below the fence names a winner",
				info.BlockID, info.BlockHeight, fence.fence, n)
		}

		fenceNoops.WithLabelValues("unmine_absent").Inc()

		del = false
	}

	var deleted []txidFlags

	if del {
		deleted, err = queryTxidFlags(ctx, dbTx, unMineSQL, txids,
			int32(info.BlockHeight), int32(info.BlockID)) //nolint:gosec // heights and ids fit
		if err != nil {
			return errors.NewStorageError("[utxoset][SetMinedMulti] un-mine", err)
		}
	}

	reached := make(map[chainhash.Hash]struct{}, len(txids))

	for _, g := range leafGroups(txids) {
		marked, err := queryTxids(ctx, dbTx, inline(setMarkerSQL, lit{1, int64(g.leaf)}), g.txids, height)
		if err != nil {
			return errors.NewStorageError("[utxoset][SetMinedMulti] set marker", err)
		}

		for _, h := range marked {
			reached[h] = struct{}{}
		}
	}

	if err := dbTx.Commit(ctx); err != nil {
		return errors.NewStorageError("[utxoset][SetMinedMulti] commit un-mine", err)
	}

	for i := range deleted {
		if _, ok := reached[deleted[i].txid]; ok {
			continue
		}

		if deleted[i].flags&FlagCoinbase != 0 {
			continue
		}

		noIdentityReached.WithLabelValues("un_mine").Inc()
	}

	return nil
}

// txidFlags is one (transaction id, flags) pair as the containment statements return it.
type txidFlags struct {
	txid  chainhash.Hash
	flags int16
}

// queryTxidFlags runs a statement whose result is a txid column and a flags column.
func queryTxidFlags(ctx context.Context, q querier, stmt string, args ...any) ([]txidFlags, error) {
	rows, err := q.Query(ctx, stmt, args...)
	if err != nil {
		return nil, err
	}

	defer rows.Close()

	var out []txidFlags

	for rows.Next() {
		var (
			txid  []byte
			flags int16
		)

		if err := rows.Scan(&txid, &flags); err != nil {
			return nil, err
		}

		var r txidFlags

		copy(r.txid[:], txid)
		r.flags = flags

		out = append(out, r)
	}

	return out, rows.Err()
}

// queryTxids runs a statement whose result is one txid column and collects the hashes.
func queryTxids(ctx context.Context, q querier, stmt string, args ...any) ([]chainhash.Hash, error) {
	rows, err := q.Query(ctx, stmt, args...)
	if err != nil {
		return nil, err
	}

	defer rows.Close()

	var out []chainhash.Hash

	for rows.Next() {
		var txid []byte

		if err := rows.Scan(&txid); err != nil {
			return nil, err
		}

		var h chainhash.Hash

		copy(h[:], txid)

		out = append(out, h)
	}

	return out, rows.Err()
}

// leafBatch is one leaf partition and the transactions of a batch that route to it.
type leafBatch struct {
	leaf  int16
	txids [][]byte
}

// leafGroups splits a batch of transaction ids by the partition each routes to, so that every
// statement keyed on (leaf, txid) can run with the LEAF AS A SCALAR and the txids as an array.
//
// That key shape is not a style choice, it is the only one of the three that keeps the cost a
// function of the batch. Measured on this schema, postgres 16, 500 keys spread over all eight
// partitions, EXPLAIN (ANALYZE, BUFFERS), best of eight runs down one connection:
//
//	                            40,000 identity rows     400,000 identity rows
//	leaf = ANY(...), txid = ANY  5.0 ms, Seq Scan x8      41 ms, Seq Scan x8
//	join against unnest(l[],t[]) 9.3 ms, Hash Join + Seq   2.9 ms, index probes
//	leaf scalar, txid = ANY      0.33 ms per group         0.4 ms per group
//
// Both array forms read the identity table. leaf = ANY puts an array on the primary key's
// LEADING column, which makes the planner cost eight times five hundred index descents instead
// of five hundred, so it prefers a sequential scan and stays with it as the table grows -- 41 ms
// at 400,000 rows, where the index path it rejected runs in 15. The join form's plan is worse
// still in that it FLIPS: a hash of the whole table at small sizes, index probes only once the
// table is far larger, so its measured cost depends on statistics that move. With the leaf a
// scalar the partition is fixed, the array sits on the key's second column, and the plan is an
// index scan at both sizes.
//
// The groups come back in ASCENDING LEAF ORDER, which is a lock order rather than tidiness:
// every path that writes a batch of identity rows takes their row locks in the same sequence,
// so two concurrent batches sharing transactions cannot deadlock against each other.
func leafGroups(txids [][]byte) []leafBatch {
	groups := leafIndexGroups(txids)
	out := make([]leafBatch, 0, len(groups))

	for _, g := range groups {
		batch := leafBatch{leaf: g.leaf, txids: make([][]byte, len(g.idx))}

		for j, i := range g.idx {
			batch.txids[j] = txids[i]
		}

		out = append(out, batch)
	}

	return out
}

// leafIndexGroup is one leaf of leafIndexGroups: the leaf and the positions in the input of the
// transactions it holds, in input order.
type leafIndexGroup struct {
	leaf int16
	idx  []int
}

// leafIndexGroups buckets txids by leaf and returns the groups in ASCENDING LEAF ORDER, the lock
// order leafGroups documents. It is the one place that order is decided: leafGroups projects the
// groups onto the txids, and a caller with parallel arrays per transaction (conflictingPlan)
// projects them onto each array.
func leafIndexGroups(txids [][]byte) []leafIndexGroup {
	var byLeaf [NumLeaves][]int

	for i, txid := range txids {
		leaf := LeafFor(txid)
		byLeaf[leaf] = append(byLeaf[leaf], i)
	}

	out := make([]leafIndexGroup, 0, NumLeaves)

	for leaf := range byLeaf {
		if len(byLeaf[leaf]) == 0 {
			continue
		}

		out = append(out, leafIndexGroup{leaf: int16(leaf), idx: byLeaf[leaf]}) //nolint:gosec // a leaf index fits
	}

	return out
}

// minedIDsByTxidSQL reads the block ids tx_mined holds for a set of transactions at or above a
// height floor, $2, in (mined_height, block_id) order. Every column it names is in the
// primary key (txid, mined_height, block_id), so each key is one index descent per live
// partition and, once the visibility map is set, never a heap fetch.
//
// It is minedByTxidSQL's containment step with nothing joined to it, and the keys sit outside
// the same LATERAL with OFFSET 0 fence for the same reason: without the fence the planner may
// hash-join the keys against every live partition. It does not touch tx_body at all, because
// SetMinedMulti's read-back wants only the ids; reading the body there is what put a seq scan
// of every live tx_body partition on setTxMined's path on mainnet. The floor is a scalar bind
// parameter, so partitions below it are pruned at plan time.
const minedIDsByTxidSQL = `
SELECT k.txid, m.block_id
  FROM unnest($1::bytea[]) AS k(txid)
 CROSS JOIN LATERAL (
   SELECT m.mined_height, m.block_id
     FROM tx_mined m
    WHERE m.txid = k.txid
      AND m.mined_height >= $2::int
    ORDER BY m.mined_height, m.block_id
   OFFSET 0
 ) AS m
 ORDER BY k.txid, m.mined_height, m.block_id`

// minedIDsByTxid reads the block ids tx_mined records for a set of transactions at or above
// floor, in (mined_height, block_id) order: the same rows, the same floor and the same order as
// the read path's containment step (minedByTxidSQL), so the ids SetMinedMulti hands back and
// the ids an ordinary Get would report can never disagree about the order.
//
// It has its own query rather than going through readMinedInto because it needs nothing but
// the ids. It reads only primary-key columns of tx_mined, never tx_body, and decodes no payload
// column, so a transaction whose inpoints or body would not decode still reports its blocks
// here; the read path is where that fault surfaces. See minedIDsByTxidSQL for why reading the
// body here stalled setTxMined on mainnet.
//
// A transaction with no containment row at or above the floor is absent from the answer.
func (s *Store) minedIDsByTxid(ctx context.Context, txids [][]byte, floor int32) (map[chainhash.Hash][]uint32, error) {
	return s.readMinedIDs(ctx, txids, floor, nil)
}

// minedIDsByTxidLaneSQL is minedIDsByTxidSQL also reading each containment row's lane_position,
// for block validation's lanes membership check at shadow. lane_position is not in the primary
// key, so each row costs a heap fetch, of a row the insert has usually just written.
var minedIDsByTxidLaneSQL = laneStatement(minedIDsByTxidSQL,
	"SELECT k.txid, m.block_id\n", "SELECT k.txid, m.block_id, m.lane_position\n",
	"   SELECT m.mined_height, m.block_id\n", "   SELECT m.mined_height, m.block_id, m.lane_position\n")

// readMinedIDs is minedIDsByTxid; with lanes non-nil it also reads each transaction's own lane
// position into it, lane.None for one whose rows hold none. The rows of one transaction carry the
// same position, since each copies it from the identity row, where it is written once, so the
// first row read gives it. A transaction the read-back does not find is absent from lanes.
func (s *Store) readMinedIDs(ctx context.Context, txids [][]byte, floor int32, lanes map[chainhash.Hash]uint64) (map[chainhash.Hash][]uint32, error) {
	query := minedIDsByTxidSQL
	if lanes != nil {
		query = minedIDsByTxidLaneSQL
	}

	rows, err := s.pool.Query(ctx, inline(query, lit{2, int64(floor)}), txids)
	if err != nil {
		return nil, errors.NewStorageError("[utxoset][SetMinedMulti] read back block ids", err)
	}

	defer rows.Close()

	out := make(map[chainhash.Hash][]uint32, len(txids))

	var (
		txid     []byte
		blockID  int32
		position *int64
	)

	dest := []any{&txid, &blockID}
	if lanes != nil {
		dest = append(dest, &position)
	}

	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return nil, errors.NewStorageError("[utxoset][SetMinedMulti] read back block ids scan", err)
		}

		var h chainhash.Hash

		copy(h[:], txid)

		out[h] = append(out[h], uint32(blockID)) //nolint:gosec // a block id is never negative

		if _, seen := lanes[h]; lanes != nil && !seen {
			lanes[h] = lane.None
			if position != nil {
				lanes[h] = lane.FromSigned(*position)
			}
		}
	}

	if err := rows.Err(); err != nil {
		return nil, errors.NewStorageError("[utxoset][SetMinedMulti] read back block ids", err)
	}

	return out, nil
}

// recordMinedProbe turns a recordMined statement into copyMined's probe: its SELECT, limited to the
// transactions with no containment row for this block yet, and the INSERT's column list. The
// probe's rows start with exactly the rows the INSERT would add, in its column order, followed by
// three columns of its own: the transaction's place in $2, the size of its tx_inpoints and
// parent_lane_positions, and the running size. It returns rows in $2's order until the running
// size reaches $8 bytes, so a round sends at most one transaction's rows past that cap. The NOT
// EXISTS is fenced (LIMIT 1 OFFSET 0) like every by-txid probe of tx_mined, so the planner cannot
// turn it into an anti-join over a whole partition.
func recordMinedProbe(stmt string) (probe string, cols []string) {
	const (
		head     = "INSERT INTO tx_mined ("
		selectAt = ")\nSELECT k.txid"
		conflict = "ON CONFLICT (txid, mined_height, block_id) DO NOTHING"
	)

	start, end, onConflict := strings.Index(stmt, head), strings.Index(stmt, selectAt), strings.Index(stmt, conflict)
	if start < 0 || end < start || onConflict < end {
		panic("utxoset: recordMined statement has an unexpected shape")
	}

	cols = strings.Split(stmt[start+len(head):end], ",")
	for i := range cols {
		cols[i] = strings.TrimSpace(cols[i])
	}

	const (
		unnest     = "\n  FROM unnest($2::bytea[]) AS k(txid)"
		unnestOrds = "\n  FROM unnest($2::bytea[]) WITH ORDINALITY AS k(txid, ord)"
	)

	sel := stmt[end+2 : onConflict]
	if strings.Count(sel, unnest) != 1 {
		panic("utxoset: recordMined statement has an unexpected unnest")
	}

	size := "COALESCE(octet_length(p.tx_inpoints), 0)"
	if slices.Contains(cols, "parent_lane_positions") {
		size += " + COALESCE(octet_length(p.parent_lane_positions), 0)"
	}

	inner := strings.Replace(sel, unnest, ",\n       k.ord AS probe_ord,\n"+
		"       "+size+" AS probe_bytes,\n"+
		"       sum("+size+") OVER (ORDER BY k.ord) AS probe_run"+unnestOrds, 1)

	probe = "SELECT * FROM (\n" + inner +
		"WHERE NOT EXISTS (SELECT 1 FROM tx_mined x\n" +
		// The floor never excludes the block's own row; it leaves the partitions below it out of the plan.
		"                   WHERE x.txid = k.txid AND x.mined_height >= $6::int\n" +
		"                     AND x.mined_height = $3::int AND x.block_id = $4::int\n" +
		"                   LIMIT 1 OFFSET 0)\n" +
		") AS q\n WHERE q.probe_run - q.probe_bytes < $8::bigint\n ORDER BY q.probe_ord"

	return probe, cols
}

// minedProbe is one recordMined form's probe and column list, built once.
type minedProbe struct {
	stmt string
	cols []string
}

func newMinedProbe(stmt string) minedProbe {
	probe, cols := recordMinedProbe(stmt)

	return minedProbe{stmt: probe, cols: cols}
}

// The probes of recordMinedSQL, recordMinedLaneSQL and recordMinedLaneParentSQL.
var (
	recordMinedProbeSQL           = newMinedProbe(recordMinedSQL)
	recordMinedLaneProbeSQL       = newMinedProbe(recordMinedLaneSQL)
	recordMinedLaneParentProbeSQL = newMinedProbe(recordMinedLaneParentSQL)
)

// recordMinedProbeForm is the probe of the statement recordMinedForm picks.
func (s *Store) recordMinedProbeForm() minedProbe {
	switch {
	case s.laneParentColumn:
		return recordMinedLaneParentProbeSQL
	case s.laneColumn:
		return recordMinedLaneProbeSQL
	default:
		return recordMinedProbeSQL
	}
}

// copyMined writes one leaf group's containment rows for a block by COPY: a probe for the rows the
// block still needs, with the values the ON CONFLICT statement would insert, then a COPY of them.
// It copies in rounds of at most minedCopyBytes of probe rows (copyMinedRound). The transactions
// the probe skipped then go through the ON CONFLICT statement (insertMined), which waits for an
// uncommitted un-mine of the block. A hash listed twice is probed once, because the statement
// inserts it once and a COPY of two equal keys would collide with itself. It returns the txids it
// wrote a containment row for, as insertMined does.
func (s *Store) copyMined(ctx context.Context, dbTx pgx.Tx, g leafBatch, info utxo.MinedBlockInfo, floor int32) ([]chainhash.Hash, error) {
	seen := make(map[string]struct{}, len(g.txids))
	unique := make([][]byte, 0, len(g.txids))

	for _, id := range g.txids {
		if _, ok := seen[string(id)]; !ok {
			seen[string(id)] = struct{}{}
			unique = append(unique, id)
		}
	}

	probed := make(map[string]struct{}, len(unique))

	// Each round probes only the transactions after the last one the previous round copied. One it
	// passed over was skipped by the probe, and goes to the ON CONFLICT pass below.
	for next := 0; next < len(unique); {
		last, full, err := s.copyMinedRound(ctx, dbTx, g.leaf, unique[next:], info, floor, probed)
		if err != nil {
			return nil, err
		}

		if !full {
			break
		}

		next += last
	}

	written := make([]chainhash.Hash, 0, len(unique))
	copied := make([][]byte, 0, len(probed))
	skipped := make([][]byte, 0, len(unique)-len(probed))

	for _, id := range unique {
		if _, ok := probed[string(id)]; ok {
			written = append(written, chainhash.Hash(id))
			copied = append(copied, id)
		} else {
			skipped = append(skipped, id)
		}
	}

	if len(copied) > 0 {
		if _, err := dbTx.Exec(ctx, inline(refreshMinedConflictingSQL, lit{1, int64(g.leaf)}, lit{6, int64(floor)}), copied,
			int32(info.BlockHeight), int32(info.BlockID), FlagConflicting); err != nil { //nolint:gosec // heights and ids fit
			return nil, errors.NewStorageError("[utxoset][SetMinedMulti] refresh conflicting flag", err)
		}
	}

	if len(skipped) == 0 {
		return written, nil
	}

	// The probe reads its snapshot, so it skips a containment row that an un-mine of this block has
	// deleted but not committed. ON CONFLICT DO NOTHING waits for that delete and inserts the row if
	// it commits, so every transaction the probe skipped goes through it.
	more, err := s.insertMined(ctx, dbTx, leafBatch{leaf: g.leaf, txids: skipped}, info, floor)
	if err != nil {
		return nil, err
	}

	return append(written, more...), nil
}

// refreshMinedConflictingSQL re-reads the conflicting bit for the containment rows copyMined has
// just copied, from the row the copy took its payload from, as recordMinedSQL chooses it. The probe
// read the flags a round trip before the COPY wrote them, and a SetConflicting that committed in
// between updated the source row but not the new one, which it could not see. Run after the COPY,
// the read is as late as recordMinedSQL's own, so the window left is the one main has, from here
// to the commit. Only a row whose bit differs from its source is written, and the write flips it.
// The floor ($6) never excludes the block's own row; written into the text, it leaves the partitions
// below it out of the plan.
const refreshMinedConflictingSQL = `
UPDATE tx_mined m
   SET flags = m.flags # $5::smallint
 WHERE m.txid = ANY ($2::bytea[]) AND m.mined_height >= $6::int
   AND m.mined_height = $3::int AND m.block_id = $4::int
   AND (m.flags & $5::smallint) <> (
     SELECT p.bit FROM (
       (SELECT 1 AS pri, i.flags & $5::smallint AS bit
          FROM tx_ident i
         WHERE i.leaf = $1::smallint AND i.txid = m.txid)
       UNION ALL
       (SELECT 2, o.flags & $5::smallint
          FROM tx_mined o
         WHERE o.txid = m.txid
           AND o.mined_height >= $6::int
           AND NOT (o.mined_height = $3::int AND o.block_id = $4::int)
         ORDER BY (o.tx_inpoints IS NULL), o.mined_height, o.block_id
         LIMIT 1)
       ORDER BY pri LIMIT 1
     ) AS p)`

// minedCopyBytes caps the probe rows copyMined holds before it writes them, about 8 MiB. The rows
// carry each transaction's tx_inpoints, about 33 bytes an input, and its parent_lane_positions,
// and a mine runs up to utxostore_maxMinedRoutines calls of utxostore_maxMinedBatchSize
// transactions at once, each writing up to leafConcurrency leaf groups side by side.
const minedCopyBytes = 8 << 20

// copyMinedRound probes for the containment rows the block still needs and copies them, stopping
// at minedCopyBytes. It adds the transactions it copied to probed and reports whether it stopped
// early, and the place in keys (counting from 1) of the last transaction it copied.
func (s *Store) copyMinedRound(ctx context.Context, dbTx pgx.Tx, leaf int16, keys [][]byte, info utxo.MinedBlockInfo,
	floor int32, probed map[string]struct{}) (last int, full bool, err error) {
	probe := s.recordMinedProbeForm()

	limit := minedCopyBytes
	if s.minedCopyByteCap > 0 {
		limit = s.minedCopyByteCap
	}

	rows, err := dbTx.Query(ctx, inline(probe.stmt, lit{1, int64(leaf)}, lit{6, int64(floor)}), keys,
		int32(info.BlockHeight), int32(info.BlockID), int32(info.SubtreeIdx), FlagLocked, int64(limit)) //nolint:gosec // heights and ids fit
	if err != nil {
		return 0, false, errors.NewStorageError("[utxoset][SetMinedMulti] record mined probe", err)
	}

	var (
		out [][]any
		run int64
	)

	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			rows.Close()
			return 0, false, errors.NewStorageError("[utxoset][SetMinedMulti] record mined probe scan", err)
		}

		if len(vals) != len(probe.cols)+3 {
			rows.Close()
			return 0, false, errors.NewStorageError("[utxoset][SetMinedMulti] record mined probe returned %d columns, want %d", len(vals), len(probe.cols)+3)
		}

		out = append(out, vals[:len(probe.cols)])

		if ord, ok := vals[len(probe.cols)].(int64); ok {
			last = int(ord)
		}

		if r, ok := vals[len(probe.cols)+2].(int64); ok {
			run = r
		}
	}

	rows.Close()

	if err := rows.Err(); err != nil {
		return 0, false, errors.NewStorageError("[utxoset][SetMinedMulti] record mined probe rows", err)
	}

	full = len(out) > 0 && run >= int64(limit)

	if len(out) == 0 {
		return 0, false, nil
	}

	if last < 1 {
		return 0, false, errors.NewStorageError("[utxoset][SetMinedMulti] record mined probe returned no place for its rows")
	}

	if s.beforeMinedCopy != nil {
		s.beforeMinedCopy(len(keys))
	}

	if _, err := dbTx.CopyFrom(ctx, pgx.Identifier{"tx_mined"}, probe.cols, pgx.CopyFromRows(out)); err != nil {
		if isUniqueViolationOn(err, "tx_mined") {
			return 0, false, minedCopyCollision{err: err}
		}

		return 0, false, errors.NewStorageError("[utxoset][SetMinedMulti] record mined copy", err)
	}

	for _, vals := range out {
		if id, ok := vals[0].([]byte); ok {
			probed[string(id)] = struct{}{}
		}
	}

	return last, full, nil
}

// minedCopyCollision is copyMined's unique violation on tx_mined. It goes back to recordMined
// unwrapped, because the storage-error wrapper drops the *pgconn.PgError that tells it apart from
// every other failure.
type minedCopyCollision struct{ err error }

func (c minedCopyCollision) Error() string {
	return "[utxoset][SetMinedMulti] record mined copy: " + c.err.Error()
}
