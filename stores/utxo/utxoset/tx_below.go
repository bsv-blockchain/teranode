package utxoset

import (
	"bytes"
	"context"
	"fmt"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/jackc/pgx/v5"
)

// tx_below is the netted below-checkpoint write's record of a transaction at
// utxostore_laneMigration lanes, in place of its tx_mined row: one row per transaction, range
// partitioned on the lane position, so the pruner can drop a whole partition once the lane's floor
// has passed it (tx_below_drop.go). A single row leaves only by Delete.

const (
	// belowWidthPerBlock is the positions a partition spans per block of retention, and
	// belowWidthMax the widest a partition gets.
	belowWidthPerBlock = 524_288
	belowWidthMax      = 33_554_432
)

// belowPartitionWidth, when a test sets it, is the width a new database records instead.
var belowPartitionWidth uint64

// belowDropWaitOverride, when a test sets it, is the blocks a partition waits before it can drop.
var belowDropWaitOverride *uint32

func belowWidthFor(retention uint32) uint64 {
	return min(belowWidthPerBlock*uint64(retention), belowWidthMax)
}

// belowSchemaSQL creates what utxostore_laneMigration lanes adds to the schema, in one transaction
// under an advisory lock on the table's name, so two stores that open at once take turns. A lock
// wait ends after widthsLockTimeout. tx_below's column order packs without padding.
var belowSchemaSQL = fmt.Sprintf(`
SET LOCAL lock_timeout = '%dms';
SELECT pg_advisory_xact_lock(%d, %d);
CREATE TABLE IF NOT EXISTS tx_below (
    lane_position  BIGINT   NOT NULL,
    created_at     BIGINT,
    fee            BIGINT,
    size_in_bytes  INTEGER,
    created_height INTEGER  NOT NULL,
    flags          SMALLINT NOT NULL DEFAULT 0,
    txid           BYTEA    NOT NULL CHECK (length(txid) = 32),
    PRIMARY KEY (txid, lane_position)
) PARTITION BY RANGE (lane_position);
CREATE TABLE IF NOT EXISTS tx_below_partition (
    lane       SMALLINT NOT NULL,
    part       BIGINT   NOT NULL,
    settled_at INTEGER  NOT NULL,
    floor_position BIGINT NOT NULL,
    PRIMARY KEY (lane, part)
);
CREATE TABLE IF NOT EXISTS tx_below_lane (
    lane    SMALLINT PRIMARY KEY,
    dropped BIGINT   NOT NULL
);
CREATE TABLE IF NOT EXISTS tx_below_state (
    id             SMALLINT PRIMARY KEY CHECK (id = 0),
    width          BIGINT   NOT NULL CHECK (width > 0),
    refused_height INTEGER  NOT NULL DEFAULT 0
);
ALTER TABLE applied_block ADD COLUMN IF NOT EXISTS attempt BYTEA`, widthsLockTimeout.Milliseconds(), partitionLockKey1, partitionLockKey2("tx_below"))

// belowPresentSQL reports whether everything belowSchemaSQL creates is there, by schemaHas's rule.
const belowPresentSQL = `
SELECT (SELECT count(*) FROM information_schema.tables
         WHERE table_schema = current_schema()
           AND table_name IN ('tx_below', 'tx_below_partition', 'tx_below_lane', 'tx_below_state')) = 4
   AND EXISTS (SELECT 1 FROM information_schema.columns
                WHERE table_schema = current_schema() AND table_name = 'applied_block'
                  AND column_name = 'attempt')`

// belowRecordWidthSQL records the partition width the first time, and belowWidthSQL reads the one
// recorded, which never changes. The width is written into the text, so the insert goes in one
// message with belowSchemaSQL.
const belowRecordWidthSQL = `INSERT INTO tx_below_state (id, width) VALUES (0, %d) ON CONFLICT (id) DO NOTHING`

const belowWidthSQL = `SELECT width FROM tx_below_state WHERE id = 0`

// openBelow creates tx_below and its tables if absent and reads the database's partition width. A
// database that has them and the width is only read: the DDL locks applied_block against every write.
func (s *Store) openBelow(ctx context.Context) error {
	var present bool
	if err := s.pool.QueryRow(ctx, belowPresentSQL).Scan(&present); err != nil {
		return errors.NewStorageError("[utxoset] look for the tx_below schema", err)
	}

	var recorded int64

	if present {
		err := s.pool.QueryRow(ctx, belowWidthSQL).Scan(&recorded)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return errors.NewStorageError("[utxoset] read the tx_below partition width", err)
		}
	}

	if recorded == 0 {
		width := belowWidthFor(s.settings.GetUtxoStoreBlockHeightRetention())
		if belowPartitionWidth != 0 {
			width = belowPartitionWidth
		}

		// One message is one transaction, so belowSchemaSQL's lock timeout covers the insert.
		if _, err := s.pool.Exec(ctx, belowSchemaSQL+";\n"+fmt.Sprintf(belowRecordWidthSQL, width)); err != nil {
			return errors.NewStorageError("[utxoset] create the tx_below schema", err)
		}

		if err := s.pool.QueryRow(ctx, belowWidthSQL).Scan(&recorded); err != nil {
			return errors.NewStorageError("[utxoset] read the tx_below partition width", err)
		}
	}

	s.belowWidth = uint64(recorded) //nolint:gosec // the schema holds it above zero

	return nil
}

// belowPartition is one tx_below partition: a lane's positions from part*width to (part+1)*width.
type belowPartition struct {
	lane uint8
	part uint64
}

func (p belowPartition) name() string { return fmt.Sprintf("tx_below_l%d_p%d", p.lane, p.part) }

// end is the lane position after the partition's last. A lane's last partition ends before the
// lane's last position, which has no exclusive bound in its own lane.
func (p belowPartition) end(width uint64) uint64 {
	return min((p.part+1)*width, lane.MaxPosition)
}

// bounds are the partition's signed bounds, lower inclusive and upper exclusive. Lanes 128 to 255
// are negative.
func (p belowPartition) bounds(width uint64) (lo, hi int64) {
	return lane.ToSigned(lane.Pack(p.lane, p.part*width)), lane.ToSigned(lane.Pack(p.lane, p.end(width)))
}

func (s *Store) belowPartitionOf(position uint64) belowPartition {
	l, at := lane.Unpack(position)

	return belowPartition{lane: l, part: at / s.belowWidth}
}

// belowDroppedSQL is the lane's dropped mark: every position below it is gone. 0 for a lane with no
// drop.
const belowDroppedSQL = `SELECT COALESCE((SELECT dropped FROM tx_below_lane WHERE lane = $1), 0)`

// belowEnsure is the tx_below partition ensureAttachedPartition makes or finds for one position. It
// refuses the position when the lane has dropped it, and raises the partition's lower bound to the
// lane's dropped mark when that is inside the partition.
type belowEnsure struct {
	partition belowPartition
	// at is the in-lane position asked for.
	at uint64
	// from is the lowest in-lane position the partition takes: its start going in, and the dropped
	// mark when that is higher.
	from uint64
}

// ensureBelowPartitions makes the partition of every position, before a list's chunks run, and
// refuses a position the lane has dropped. A position of a partition this process has made or seen,
// at or above the lowest one that partition took then, costs no round trip.
func (s *Store) ensureBelowPartitions(ctx context.Context, positions []uint64) error {
	for _, position := range positions {
		if !lane.Valid(position) {
			return errors.NewProcessingError("[utxoset][SpendAndCreateMulti] a list below the checkpoint at utxostore_laneMigration lanes needs a lane position for every transaction")
		}

		p := s.belowPartitionOf(position)
		_, at := lane.Unpack(position)

		if from, ok := s.belowPartitions.Load(p); ok && at >= from.(uint64) {
			continue
		}

		lo, hi := p.bounds(s.belowWidth)
		ensure := &belowEnsure{partition: p, at: at, from: p.part * s.belowWidth}

		if err := s.ensureAttachedPartition(ctx, partitionSpec{
			parent: "tx_below",
			child:  p.name(),
			key:    "lane_position",
			lo:     lo,
			hi:     hi,
			below:  ensure,
		}); err != nil {
			return err
		}

		s.belowPartitions.Store(p, ensure.from)
	}

	return nil
}

// forgetBelowPartitions drops the positions' partitions from the cache, so the next list looks at
// them again. A write refused by a closed or a dropped partition calls it.
func (s *Store) forgetBelowPartitions(positions []uint64) {
	for _, position := range positions {
		if lane.Valid(position) {
			s.belowPartitions.Delete(s.belowPartitionOf(position))
		}
	}
}

// belowMarkSQL is the netted write's first probe at lanes: identityHeldSQL's read, with the block
// attempt recorded in applied_block in the same round trip. It returns the refused height, the
// attempt the block's row holds (NULL when the height is refused and no row is written, or the row
// holds none) and the txids that have an identity row. A recorded token other than this one is set
// to the empty value, which no token equals, so both attempts look from then on. An equal or NULL
// one is kept.
const belowMarkSQL = `
WITH state AS (SELECT refused_height FROM tx_below_state WHERE id = 0),
mark AS (
  INSERT INTO applied_block (height, block_hash, chunk_size, chunk_count, attempt)
  SELECT $3::integer, $4::bytea, 0, 0, $5::bytea FROM state WHERE $3::integer > state.refused_height
  ON CONFLICT (block_hash) DO UPDATE SET attempt = CASE WHEN applied_block.attempt <> excluded.attempt
                                                        THEN ''::bytea ELSE applied_block.attempt END
  RETURNING attempt
)
SELECT state.refused_height,
       (SELECT attempt FROM mark),
       ARRAY(SELECT t.txid FROM unnest($1::smallint[], $2::bytea[]) AS t(leaf, txid)
              WHERE EXISTS (SELECT 1 FROM tx_ident i WHERE i.leaf = t.leaf AND i.txid = t.txid OFFSET 0))
  FROM state`

// markBelowAttempt records the list's attempt at its block and reads which of its transactions
// have identity rows. look is true when the block is on record without this attempt's token, another
// attempt's or the empty value of two attempts, so another write may hold some of the transactions
// in tx_below. A block at or below the refused height, which a drop raises before it detaches its
// partition, is refused.
func (s *Store) markBelowAttempt(ctx context.Context, list *utxo.SpendAndCreateMultiList,
	height uint32) (held map[chainhash.Hash]bool, look bool, err error) {
	attempt := list.Options.BlockAttempt

	leaves := make([]int16, len(list.TxIDs))
	ids := make([][]byte, len(list.TxIDs))

	for i := range list.TxIDs {
		leaves[i] = LeafFor(list.TxIDs[i][:])
		ids[i] = list.TxIDs[i][:]
	}

	var (
		refused  int32
		recorded []byte
		found    [][]byte
	)

	if err := s.pool.QueryRow(ctx, belowMarkSQL, leaves, ids, int32(height), attempt.BlockHash[:], attempt.Token[:]). //nolint:gosec // a block height
																Scan(&refused, &recorded, &found); err != nil {
		return nil, false, errors.NewStorageError("[utxoset][SpendAndCreateMulti] record the block attempt", err)
	}

	if int64(height) <= int64(refused) {
		return nil, false, errors.NewProcessingError("[utxoset][SpendAndCreateMulti] a list of block %s at height %d is refused: tx_below partitions up to height %d have been dropped or are about to be",
			attempt.BlockHash.String(), height, refused)
	}

	held = make(map[chainhash.Hash]bool, len(found))

	for _, id := range found {
		held[chainhash.Hash(id)] = true
	}

	return held, !bytes.Equal(recorded, attempt.Token[:]), nil
}

// belowProbeSQL is identityHeldSQL's read with, in the same statement, whether the block's row still
// holds this attempt's token.
const belowProbeSQL = `
SELECT COALESCE((SELECT a.attempt = $4::bytea FROM applied_block a WHERE a.block_hash = $3::bytea), false),
       ARRAY(SELECT t.txid FROM unnest($1::smallint[], $2::bytea[]) AS t(leaf, txid)
              WHERE EXISTS (SELECT 1 FROM tx_ident i WHERE i.leaf = t.leaf AND i.txid = t.txid OFFSET 0))`

// belowProbe reads which of txids have identity rows, and whether the block's row still holds the
// attempt's token. false means another attempt has marked the block, or the row is gone.
func (s *Store) belowProbe(ctx context.Context, q querier, txids []chainhash.Hash,
	attempt *utxo.BlockAttempt) (held map[chainhash.Hash]bool, ours bool, err error) {
	leaves := make([]int16, len(txids))
	ids := make([][]byte, len(txids))

	for i := range txids {
		leaves[i] = LeafFor(txids[i][:])
		ids[i] = txids[i][:]
	}

	var found [][]byte

	if err := q.QueryRow(ctx, belowProbeSQL, leaves, ids, attempt.BlockHash[:], attempt.Token[:]).Scan(&ours, &found); err != nil {
		return nil, false, errors.NewStorageError("[utxoset][SpendAndCreateMulti] identity probe", err)
	}

	held = make(map[chainhash.Hash]bool, len(found))

	for _, id := range found {
		held[chainhash.Hash(id)] = true
	}

	return held, ours, nil
}

// belowHeldSQL is identityHeldSQL for the transactions the first probe did not find, with the
// tx_below and tx_mined rows of the same ones, in one statement. An identity row answers with no
// position, a record with its lane position, zero when it has none. The LATERALs with OFFSET 0 hold
// the planner to a primary key probe per txid in every partition.
const belowHeldSQL = `
SELECT t.txid, NULL::bigint FROM unnest($1::smallint[], $2::bytea[]) AS t(leaf, txid)
 WHERE EXISTS (SELECT 1 FROM tx_ident i WHERE i.leaf = t.leaf AND i.txid = t.txid OFFSET 0)
 UNION ALL
SELECT t.txid, b.lane_position FROM unnest($2::bytea[]) AS t(txid)
 CROSS JOIN LATERAL (SELECT x.lane_position FROM tx_below x WHERE x.txid = t.txid LIMIT 1 OFFSET 0) AS b
 UNION ALL
SELECT t.txid, m.lane_position FROM unnest($2::bytea[]) AS t(txid)
 CROSS JOIN LATERAL (SELECT COALESCE(x.lane_position, 0) AS lane_position FROM tx_mined x
                      WHERE x.txid = t.txid LIMIT 1 OFFSET 0) AS m`

// belowHeld is the under-lock probe of a chunk that looks for an earlier write: it marks each of
// the chunk's unknown transactions that has an identity row, and records the position of each one
// tx_below or tx_mined already holds.
func (s *Store) belowHeld(ctx context.Context, dbTx pgx.Tx, chunk []*netBelowTx, unknown []chainhash.Hash) error {
	leaves := make([]int16, len(unknown))
	ids := make([][]byte, len(unknown))

	for i := range unknown {
		leaves[i] = LeafFor(unknown[i][:])
		ids[i] = unknown[i][:]
	}

	rows, err := dbTx.Query(ctx, belowHeldSQL, leaves, ids)
	if err != nil {
		return errors.NewStorageError("[utxoset][SpendAndCreateMulti] look for an earlier attempt's records", err)
	}

	defer rows.Close()

	items := make(map[chainhash.Hash]*netBelowTx, len(chunk))
	for _, it := range chunk {
		items[it.txid] = it
	}

	for rows.Next() {
		var (
			id       []byte
			position *int64
		)

		if err := rows.Scan(&id, &position); err != nil {
			return errors.NewStorageError("[utxoset][SpendAndCreateMulti] scan an earlier attempt's record", err)
		}

		it := items[chainhash.Hash(id)]

		if position == nil {
			it.ident = true
		} else {
			it.result.Meta = &meta.Data{LanePosition: lane.FromSigned(*position)}
		}
	}

	if err := rows.Err(); err != nil {
		return errors.NewStorageError("[utxoset][SpendAndCreateMulti] read an earlier attempt's records", err)
	}

	return nil
}

// belowClaimSQL is the claim at lanes: each new transaction's tx_below row. It returns the txids it
// inserted.
const belowClaimSQL = `
INSERT INTO tx_below (lane_position, created_at, fee, size_in_bytes, created_height, flags, txid)
SELECT * FROM unnest($1::bigint[], $2::bigint[], $3::bigint[], $4::integer[], $5::integer[],
                     $6::smallint[], $7::bytea[])
ON CONFLICT DO NOTHING
RETURNING txid`

// setLockedBelowSQL is setLockedMinedSQL for tx_below, which SetLocked updates at lanes: a primary
// key probe per txid in every partition behind a fenced LATERAL, and an update keyed on the ids the
// probe found. The flag test is repeated on the update so READ COMMITTED's recheck, after waiting on
// a row, applies it to the row as it now stands. A closed partition refuses the update.
const setLockedBelowSQL = `
UPDATE tx_below b SET flags = CASE WHEN $2::boolean
                                   THEN b.flags | $3::smallint
                                   ELSE b.flags & ~$3::smallint END
 WHERE b.txid = ANY (ARRAY(
         SELECT c.txid
           FROM unnest($1::bytea[]) AS k(txid)
          CROSS JOIN LATERAL (
            SELECT b2.txid
              FROM tx_below b2
             WHERE b2.txid = k.txid
               AND ($2::boolean OR (b2.flags & $3::smallint) <> 0)
            OFFSET 0
          ) AS c))
   AND ($2::boolean OR (b.flags & $3::smallint) <> 0)`
