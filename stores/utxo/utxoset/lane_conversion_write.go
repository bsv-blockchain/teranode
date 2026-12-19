package utxoset

import (
	"context"
	"fmt"
	"io"
	"math"
	"net/url"
	"strings"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sys/unix"
)

// The historical conversion's writes to a stopped utxoset store. Every write sets a lane column only
// on a row that holds none, so a run repeated after a kill at any point writes nothing twice and
// never overwrites a position a row holds. A row holding a different position is left for the
// audit that follows, which counts it as a fault.

// LaneConversionBatch is how many transactions one write statement covers. A variable so a test
// can lower it.
var LaneConversionBatch = 5_000

// OpenLaneConversionPool opens a pool on the store's database for the conversion's writes. Like the
// store's own pool it plans each array statement for its own arguments (force_custom_plan), and like
// the audit pool it bounds each lock wait. It runs none of the schema steps New runs.
func OpenLaneConversionPool(ctx context.Context, storeURL *url.URL) (*pgxpool.Pool, error) {
	cfg, _, err := poolConfig(storeURL)
	if err != nil {
		return nil, err
	}

	cfg.ConnConfig.RuntimeParams["jit"] = "off"
	cfg.ConnConfig.RuntimeParams["plan_cache_mode"] = "force_custom_plan"
	cfg.ConnConfig.RuntimeParams["lock_timeout"] = laneAuditLockTimeout
	cfg.MaxConns = 2

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, errors.NewStorageError("[utxoset] open the conversion pool", err)
	}

	if err = pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, errors.NewStorageError("[utxoset] reach the database", err)
	}

	return pool, nil
}

// LanePosition is a transaction and the lane position the conversion gives it.
type LanePosition struct {
	TxID     chainhash.Hash
	Position uint64
}

// LaneWriteCounts counts the rows a conversion write set a lane column on, by table.
type LaneWriteCounts map[string]int64

// Add adds other's counts.
func (c LaneWriteCounts) Add(other LaneWriteCounts) {
	for table, n := range other {
		c[table] += n
	}
}

// The conversion's position writes set a transaction's position on each of its rows that holds
// none: its identity, containment and preserved rows by their keys, its journal rows by the range of
// their keys, as Delete finds them. Each takes the same arrays: leaf, txid, first key, last key,
// position. They take setLockedSQL's shape: the rows are found by a fenced LATERAL probe of the key,
// and the update is keyed on what it found, so even a generic plan reads no table or index whole.
const (
	laneConvertIdentSQL = `UPDATE tx_ident t SET lane_position = ($3::bigint[])[array_position($2::bytea[], t.txid)]
 WHERE t.leaf = $1::smallint AND t.txid = ANY($2::bytea[]) AND t.lane_position IS NULL`
	laneConvertMinedSQL = `WITH k AS (
    SELECT * FROM unnest($1::smallint[], $2::bytea[], $3::uuid[], $4::uuid[], $5::bigint[]) AS k(leaf, txid, lo, hi, val)
),
hit AS (
    SELECT c.txid, c.mined_height, c.block_id, k.val
      FROM k
     CROSS JOIN LATERAL (
       SELECT r.txid, r.mined_height, r.block_id
         FROM tx_mined r
        WHERE r.txid = k.txid AND r.lane_position IS NULL
       OFFSET 0
     ) AS c
)
UPDATE tx_mined t SET lane_position = hit.val
  FROM hit
 WHERE t.txid >= hit.txid AND t.txid <= hit.txid AND t.mined_height = hit.mined_height AND t.block_id = hit.block_id AND t.lane_position IS NULL`
	laneConvertPreservedSQL = `WITH k AS (
    SELECT * FROM unnest($1::smallint[], $2::bytea[], $3::uuid[], $4::uuid[], $5::bigint[]) AS k(leaf, txid, lo, hi, val)
),
hit AS (
    SELECT c.txid, k.val
      FROM k
     CROSS JOIN LATERAL (
       SELECT r.txid
         FROM preserved_parent r
        WHERE r.txid = k.txid AND r.lane_position IS NULL
       OFFSET 0
     ) AS c
)
UPDATE preserved_parent t SET lane_position = hit.val
  FROM hit
 WHERE t.txid >= hit.txid AND t.txid <= hit.txid AND t.lane_position IS NULL`
	laneConvertJournalSQL = `WITH k AS (
    SELECT * FROM unnest($1::smallint[], $2::bytea[], $3::uuid[], $4::uuid[], $5::bigint[]) AS k(leaf, txid, lo, hi, val)
),
hit AS (
    SELECT c.ukey, c.txid, c.spent_height, k.val
      FROM k
     CROSS JOIN LATERAL (
       SELECT r.ukey, r.txid, r.spent_height
         FROM spend_journal r
        WHERE r.ukey >= k.lo AND r.ukey <= k.hi AND r.txid = k.txid AND r.lane_position IS NULL
       OFFSET 0
     ) AS c
)
UPDATE spend_journal t SET lane_position = hit.val
  FROM hit
 WHERE t.ukey >= hit.ukey AND t.ukey <= hit.ukey AND t.txid = hit.txid AND t.spent_height = hit.spent_height AND t.lane_position IS NULL`
)

// lanePositionWrites are the position writes by table. The unspent outputs are the coin step's.
// The identity rows' write, laneConvertIdentSQL, takes the leaf as a scalar and runs once per leaf
// group, the shape every identity statement takes (setLockedIdentSQL), with no join: each row picks
// its value by its place in the txid array, a linear search over one leaf group's few hundred txids.
var lanePositionWrites = []struct{ table, sql string }{
	{"tx_mined", laneConvertMinedSQL},
	{"preserved_parent", laneConvertPreservedSQL},
	{"spend_journal", laneConvertJournalSQL},
}

// WriteLanePositions writes each transaction's position on every row of it that holds none, in
// batches of LaneConversionBatch transactions, each batch one database transaction over the four
// record and journal tables, and returns how many rows it set by table. A position that is not
// valid is refused before anything is written.
func WriteLanePositions(ctx context.Context, pool *pgxpool.Pool, items []LanePosition) (LaneWriteCounts, error) {
	for _, it := range items {
		if err := lane.CheckPosition(it.Position); err != nil {
			return nil, errors.NewProcessingError("[utxoset] position of %s", it.TxID, err)
		}
	}

	written := LaneWriteCounts{}

	for start := 0; start < len(items); start += LaneConversionBatch {
		counts, err := writeLanePositionBatch(ctx, pool, items[start:min(start+LaneConversionBatch, len(items))])
		if err != nil {
			return written, err
		}

		written.Add(counts)
	}

	return written, nil
}

func writeLanePositionBatch(ctx context.Context, pool *pgxpool.Pool, items []LanePosition) (LaneWriteCounts, error) {
	leaves := make([]int16, len(items))
	txids := make([][]byte, len(items))
	los := make([][16]byte, len(items))
	his := make([][16]byte, len(items))
	positions := make([]int64, len(items))

	for i := range items {
		txid := items[i].TxID[:]
		leaves[i], txids[i] = LeafFor(txid), txid
		los[i], his[i] = Pack(txid, 0), Pack(txid, ^uint32(0))
		positions[i] = lane.ToSigned(items[i].Position)
	}

	counts := LaneWriteCounts{}

	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		for _, g := range leafIndexGroups(txids) {
			groupTxids := make([][]byte, len(g.idx))
			groupPositions := make([]int64, len(g.idx))

			for j, i := range g.idx {
				groupTxids[j], groupPositions[j] = txids[i], positions[i]
			}

			tag, err := tx.Exec(ctx, laneConvertIdentSQL, g.leaf, groupTxids, groupPositions)
			if err != nil {
				return errors.NewStorageError("[utxoset] write lane positions to tx_ident", err)
			}

			counts["tx_ident"] += tag.RowsAffected()
		}

		for _, w := range lanePositionWrites {
			tag, err := tx.Exec(ctx, w.sql, leaves, txids, los, his, positions)
			if err != nil {
				return errors.NewStorageError("[utxoset] write lane positions to %s", w.table, err)
			}

			counts[w.table] += tag.RowsAffected()
		}

		return nil
	})
	if err != nil {
		return nil, err
	}

	return counts, nil
}

// ParentCopyFill counts what FillLaneParentCopies did with each record row that had no copy of its
// parents' positions and stores its inpoints.
type ParentCopyFill struct {
	Written          int64 // rows whose copy was written
	Marked           int64 // transactions whose copy was written with lane 255 position 1 for a parent with no rows
	ParentNoPosition int64 // a parent has rows but none holds a position, so no copy
	ParentsDiffer    int64 // a parent's rows hold different positions, so no copy; the next audit counts the record as missing one
	InpointsFaulty   int64 // the inpoints do not decode, so no copy; the next audit counts the record as missing one
}

// laneParentCopyRowsSQL reads, in txid order after $1 (NULL for the start), up to $2 distinct record
// rows of one table, named by %s, that have no parent copy, are not a coinbase (8 is FlagCoinbase,
// tested as (flags & 8) < 1 so the planner does not estimate the bit test as one row) and store
// inpoints: a sweep of the whole table, run on a stopped node.
const laneParentCopyRowsSQL = `SELECT DISTINCT txid, tx_inpoints FROM %s
 WHERE parent_lane_positions IS NULL AND tx_inpoints IS NOT NULL AND (flags & 8) < 1 AND ($1::bytea IS NULL OR txid > $1)
 ORDER BY txid LIMIT $2`

// The parent copy writes set the copy on each row of a transaction that still has none, is not a
// coinbase and stores inpoints, as laneParentCopyRowsSQL selected it, in the position writes' shape.
// Each takes leaf, txid, first key, last key (unused) and copy.
const (
	laneParentCopyIdentSQL = `UPDATE tx_ident t SET parent_lane_positions = ($3::bytea[])[array_position($2::bytea[], t.txid)]
 WHERE t.leaf = $1::smallint AND t.txid = ANY($2::bytea[]) AND t.parent_lane_positions IS NULL AND t.tx_inpoints IS NOT NULL AND (t.flags & 8) < 1`
	laneParentCopyMinedSQL = `WITH k AS (
    SELECT * FROM unnest($1::smallint[], $2::bytea[], $3::uuid[], $4::uuid[], $5::bytea[]) AS k(leaf, txid, lo, hi, val)
),
hit AS (
    SELECT c.txid, c.mined_height, c.block_id, k.val
      FROM k
     CROSS JOIN LATERAL (
       SELECT r.txid, r.mined_height, r.block_id
         FROM tx_mined r
        WHERE r.txid = k.txid AND r.parent_lane_positions IS NULL AND r.tx_inpoints IS NOT NULL AND (r.flags & 8) < 1
       OFFSET 0
     ) AS c
)
UPDATE tx_mined t SET parent_lane_positions = hit.val
  FROM hit
 WHERE t.txid >= hit.txid AND t.txid <= hit.txid AND t.mined_height = hit.mined_height AND t.block_id = hit.block_id AND t.parent_lane_positions IS NULL AND t.tx_inpoints IS NOT NULL AND (t.flags & 8) < 1`
	laneParentCopyPreservedSQL = `WITH k AS (
    SELECT * FROM unnest($1::smallint[], $2::bytea[], $3::uuid[], $4::uuid[], $5::bytea[]) AS k(leaf, txid, lo, hi, val)
),
hit AS (
    SELECT c.txid, k.val
      FROM k
     CROSS JOIN LATERAL (
       SELECT r.txid
         FROM preserved_parent r
        WHERE r.txid = k.txid AND r.parent_lane_positions IS NULL AND r.tx_inpoints IS NOT NULL AND (r.flags & 8) < 1
       OFFSET 0
     ) AS c
)
UPDATE preserved_parent t SET parent_lane_positions = hit.val
  FROM hit
 WHERE t.txid >= hit.txid AND t.txid <= hit.txid AND t.parent_lane_positions IS NULL AND t.tx_inpoints IS NOT NULL AND (t.flags & 8) < 1`
)

// parentCopyTables are the record tables whose rows carry a parent copy, with the statement that
// writes it. The identity rows' takes the leaf as a scalar (laneConvertIdentSQL).
var parentCopyTables = []struct{ table, write string }{
	{"tx_ident", laneParentCopyIdentSQL},
	{"tx_mined", laneParentCopyMinedSQL},
	{"preserved_parent", laneParentCopyPreservedSQL},
}

// laneParentPositionsSQL lists, for each txid that has rows, the distinct positions they hold, empty
// when none holds one: its records, and one unspent output and one journal row of it, preferring one
// with a position, each a key lookup (laneAuditOwnPositionsSQL for many txids at once). A txid with
// no row in any of the five tables is left out.
const laneParentPositionsSQL = `SELECT k.txid, coalesce(array_agg(DISTINCT x.p) FILTER (WHERE x.p IS NOT NULL), '{}')
  FROM unnest($1::bytea[], $2::smallint[], $3::uuid[], $4::uuid[]) AS k(txid, leaf, lo, hi)
  CROSS JOIN LATERAL (
    SELECT lane_position AS p FROM tx_ident WHERE leaf = k.leaf AND txid = k.txid
    UNION ALL
    SELECT lane_position FROM tx_mined WHERE txid = k.txid
    UNION ALL
    SELECT lane_position FROM preserved_parent WHERE txid = k.txid
    UNION ALL
    (SELECT lane_position FROM utxo
      WHERE leaf = k.leaf AND ukey >= k.lo AND ukey <= k.hi AND txid = k.txid ORDER BY lane_position NULLS LAST LIMIT 1)
    UNION ALL
    (SELECT lane_position FROM spend_journal
      WHERE ukey >= k.lo AND ukey <= k.hi AND txid = k.txid ORDER BY lane_position NULLS LAST LIMIT 1)) x
 GROUP BY k.txid`

// FillLaneParentCopies writes the parent copy of every record row that has none, is not a coinbase
// and stores its inpoints, when every distinct parent the inpoints name either has rows holding one
// position or has no rows at all. The copy lists each distinct parent's position in inpoints parent
// order, as a create writes it. A parent with no rows gets lane 255 position 1, as Aerospike's fill
// gives a parent whose record is gone: pruning deleted it, so it was mined long before. sentinelRow
// writes the genesis map row covering that position; it is called once, before the first copy that
// holds it. A row without inpoints was written below the checkpoint and cannot get one. Run it after
// the positions are written, so a parent numbered by the same conversion is found.
func FillLaneParentCopies(ctx context.Context, pool *pgxpool.Pool, sentinelRow func(context.Context) error) (ParentCopyFill, error) {
	var (
		fill    ParentCopyFill
		written bool
	)

	sentinel := func(ctx context.Context) error {
		if written {
			return nil
		}

		if sentinelRow == nil {
			return errors.NewProcessingError("[utxoset] a parent copy needs lane %d position %d, and the run has no writer for its genesis row", lane.BackfillLane, lane.BackfillSlotSentinel)
		}

		if err := sentinelRow(ctx); err != nil {
			return err
		}

		written = true

		return nil
	}

	for _, t := range parentCopyTables {
		if err := fillParentCopiesOf(ctx, pool, t.table, t.write, sentinel, &fill); err != nil {
			return fill, err
		}
	}

	return fill, nil
}

// parentCopyRow is a record row waiting for its parent copy.
type parentCopyRow struct {
	txid     []byte
	inpoints []byte
}

func fillParentCopiesOf(ctx context.Context, pool *pgxpool.Pool, table, write string, sentinel func(context.Context) error, fill *ParentCopyFill) error {
	// A row that gets its copy leaves the selection, and one that cannot get one is passed by the
	// keyset, so each page reads past the rows the last one left without a copy.
	var after []byte

	for {
		rows, err := pool.Query(ctx, fmt.Sprintf(laneParentCopyRowsSQL, table), after, LaneConversionBatch)
		if err != nil {
			return errors.NewStorageError("[utxoset] read %s rows without a parent copy", table, err)
		}

		page, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (parentCopyRow, error) {
			var p parentCopyRow
			return p, r.Scan(&p.txid, &p.inpoints)
		})
		if err != nil {
			return errors.NewStorageError("[utxoset] read %s rows without a parent copy", table, err)
		}

		if len(page) == 0 {
			return nil
		}

		after = page[len(page)-1].txid

		if err = fillParentCopyPage(ctx, pool, table, write, page, sentinel, fill); err != nil {
			return err
		}
	}
}

func fillParentCopyPage(ctx context.Context, pool *pgxpool.Pool, table, write string, page []parentCopyRow, sentinel func(context.Context) error, fill *ParentCopyFill) error {
	parentsOf := make([][]chainhash.Hash, len(page))
	want := map[chainhash.Hash]struct{}{}

	for i, row := range page {
		decoded, err := subtree.NewTxInpointsFromBytes(row.inpoints)
		if err != nil {
			fill.InpointsFaulty++
			continue
		}

		parentsOf[i] = decoded.GetParentTxHashes()
		for _, p := range parentsOf[i] {
			want[p] = struct{}{}
		}
	}

	held, err := heldLanePositions(ctx, pool, want)
	if err != nil {
		return err
	}

	var (
		leaves []int16
		txids  [][]byte
		copies [][]byte
		marked int64
	)

	for i, row := range page {
		if parentsOf[i] == nil {
			continue
		}

		positions, withMarker, ok := parentCopyFor(parentsOf[i], held, fill)
		if !ok {
			continue
		}

		if withMarker {
			marked++
		}

		leaves = append(leaves, LeafFor(row.txid))
		txids = append(txids, row.txid)
		copies = append(copies, lane.AppendPositions(make([]byte, 0, len(positions)*lane.PositionSize), positions))
	}

	if len(txids) == 0 {
		return nil
	}

	// The genesis row goes first, so no copy holds the marker without the row that covers it.
	if marked > 0 {
		if err = sentinel(ctx); err != nil {
			return err
		}
	}

	fill.Marked += marked

	if table == "tx_ident" {
		for _, g := range leafIndexGroups(txids) {
			groupTxids := make([][]byte, len(g.idx))
			groupCopies := make([][]byte, len(g.idx))

			for j, i := range g.idx {
				groupTxids[j], groupCopies[j] = txids[i], copies[i]
			}

			tag, err := pool.Exec(ctx, write, g.leaf, groupTxids, groupCopies)
			if err != nil {
				return errors.NewStorageError("[utxoset] write parent copies to %s", table, err)
			}

			fill.Written += tag.RowsAffected()
		}

		return nil
	}

	keys := make([][16]byte, len(txids))

	tag, err := pool.Exec(ctx, write, leaves, txids, keys, keys, copies)
	if err != nil {
		return errors.NewStorageError("[utxoset] write parent copies to %s", table, err)
	}

	fill.Written += tag.RowsAffected()

	return nil
}

// parentCopyFor is the copy of parents' positions, in order, with lane 255 position 1 for a parent
// held lists no rows of, and whether it holds that marker. It is false when a parent's rows hold no
// position or more than one, which it counts.
func parentCopyFor(parents []chainhash.Hash, held map[chainhash.Hash][]uint64, fill *ParentCopyFill) ([]uint64, bool, bool) {
	positions := make([]uint64, 0, len(parents))
	marked := false

	for _, p := range parents {
		found, ok := held[p]

		switch {
		case !ok:
			positions = append(positions, lane.Pack(lane.BackfillLane, lane.BackfillSlotSentinel))
			marked = true
		case len(found) == 1:
			positions = append(positions, found[0])
		case len(found) == 0:
			fill.ParentNoPosition++
			return nil, false, false
		default:
			fill.ParentsDiffer++
			return nil, false, false
		}
	}

	return positions, marked, true
}

// heldLanePositions reads the distinct valid positions each of the txids' rows hold, in batches: an
// empty list for a txid whose rows hold none, and no entry for a txid with no rows.
func heldLanePositions(ctx context.Context, pool *pgxpool.Pool, want map[chainhash.Hash]struct{}) (map[chainhash.Hash][]uint64, error) {
	out := make(map[chainhash.Hash][]uint64, len(want))
	all := make([]chainhash.Hash, 0, len(want))

	for h := range want {
		all = append(all, h)
	}

	for start := 0; start < len(all); start += LaneConversionBatch {
		part := all[start:min(start+LaneConversionBatch, len(all))]

		txids := make([][]byte, len(part))
		leaves := make([]int16, len(part))
		los := make([][16]byte, len(part))
		his := make([][16]byte, len(part))

		for i := range part {
			txid := part[i][:]
			txids[i], leaves[i] = txid, LeafFor(txid)
			los[i], his[i] = Pack(txid, 0), Pack(txid, ^uint32(0))
		}

		rows, err := pool.Query(ctx, laneParentPositionsSQL, txids, leaves, los, his)
		if err != nil {
			return nil, errors.NewStorageError("[utxoset] read parents' lane positions", err)
		}

		for rows.Next() {
			var (
				txid []byte
				held []int64
			)

			if err = rows.Scan(&txid, &held); err != nil {
				rows.Close()
				return nil, errors.NewStorageError("[utxoset] read a parent's lane positions", err)
			}

			var positions []uint64

			for _, p := range held {
				if v := lane.FromSigned(p); lane.Valid(v) {
					positions = append(positions, v)
				}
			}

			if positions == nil {
				positions = []uint64{}
			}

			out[chainhash.Hash(txid)] = positions
		}

		rows.Close()

		if err = rows.Err(); err != nil {
			return nil, errors.NewStorageError("[utxoset] read parents' lane positions", err)
		}
	}

	return out, nil
}

// The coin step: each unspent output of a numbered transaction gets its position by an in-place
// update that stays on its page (a HOT update), since lane_position is in no index. A partition is
// walked in physical order, coinPageSpan pages at a time, each range in short committed
// transactions that update at most coinRoundWidth rows a page, so pruning frees the old row versions
// before the next round. Measured on mainnet's row shape: 95% of updates stay on their page, the
// table grows by the filled column only, and no second copy of a partition is needed.

const (
	coinPageSpan   = 2_048
	coinRoundWidth = 3

	// LaneCoinMinFree is the free disk below which the coin step stops before its next partition.
	LaneCoinMinFree uint64 = 20 << 30

	// laneCoinWalSize is the max_wal_size the coin step runs under, so the WAL its updates write is
	// recycled at checkpoints rather than kept up to the server's own, larger, setting.
	laneCoinWalSize = "4GB"
)

// CoinSource calls emit with each transaction of one leaf whose unspent outputs take a position, and
// that position.
type CoinSource func(leaf int16, emit func(txid chainhash.Hash, position uint64) error) error

// CoinWriteOptions are the coin step's limits and where it reports.
type CoinWriteOptions struct {
	// MinFree is the free disk below which the step stops before a partition; FreeDisk reads it
	// (DatabaseFreeDisk unless a test stands in).
	MinFree  uint64
	FreeDisk func(ctx context.Context) (uint64, string, error)
	Out      io.Writer
}

// WriteLaneCoinPositions gives each unspent output of a transaction source names its position, a
// partition at a time, on one connection, writing only an output that holds none. It lowers
// max_wal_size for its own duration, recording the server's value first so a run killed while it
// was lowered puts it back on the next run, and puts it back when it returns. Before each partition
// it prints the free disk and stops with an error when that is below opts.MinFree.
// It returns how many outputs it wrote.
func WriteLaneCoinPositions(ctx context.Context, pool *pgxpool.Pool, source CoinSource, opts CoinWriteOptions) (written int64, err error) {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return 0, errors.NewStorageError("[utxoset] acquire the coin step's connection", err)
	}

	defer conn.Release()

	restore, err := lowerWalSize(ctx, pool, conn, opts.Out)
	if err != nil {
		return 0, err
	}

	defer func() {
		// Put back even when ctx was cancelled: the server must not keep the run's setting.
		restoreCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()

		if rErr := restore(restoreCtx); rErr != nil {
			if err == nil {
				err = rErr
				return
			}

			_, _ = fmt.Fprintf(opts.Out, "coins: max_wal_size was not put back (%v); the next run puts it back\n", rErr)
		}
	}()

	// The planner switches hold for this connection only, and go back to their defaults before it
	// returns to the pool. The pool's lock_timeout stays, so a wait for a lock fails rather than hangs.
	defer func() {
		resetCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()

		if _, rErr := conn.Exec(resetCtx, `RESET enable_hashjoin; RESET enable_mergejoin`); rErr != nil {
			// The pool is not given back a connection with the switches still set.
			_ = conn.Conn().Close(resetCtx)
		}
	}()

	for _, q := range []string{"SET enable_hashjoin = off", "SET enable_mergejoin = off"} {
		if _, err = conn.Exec(ctx, q); err != nil {
			return 0, errors.NewStorageError("[utxoset] prepare the coin step's connection", err)
		}
	}

	for leaf := int16(0); leaf < NumLeaves; leaf++ {
		free, where, fErr := opts.FreeDisk(ctx)
		if fErr != nil {
			return written, fErr
		}

		_, _ = fmt.Fprintf(opts.Out, "coins: partition %d: free disk %d GiB at %s\n", leaf, free>>30, where)

		if free < opts.MinFree {
			return written, errors.NewProcessingError("[utxoset] the coin step stopped before partition %d: free disk %d GiB at %s is below %d GiB; nothing of that partition was written, so free space and run again",
				leaf, free>>30, where, opts.MinFree>>30)
		}

		n, lErr := writeLeafCoins(ctx, conn, leaf, source, opts.Out)
		written += n

		if lErr != nil {
			return written, lErr
		}
	}

	return written, nil
}

// laneCoinPositionsTable holds one partition's transactions and positions while the coin step walks
// it. A plain table, logged as every other.
const laneCoinPositionsTable = "lane_conversion_coin_positions"

// The coin step's walk of one partition, named by %s: the highest line pointer in a page range, and
// the update of one round of it.
const (
	laneCoinMaxOffsetSQL = `SELECT max((ctid::text::point)[1])::int FROM %s WHERE ctid >= $1::tid AND ctid < $2::tid`
	laneCoinUpdateSQL    = `UPDATE %s u SET lane_position = p.pos FROM ` + laneCoinPositionsTable + ` p
 WHERE u.ctid >= $1::tid AND u.ctid < $2::tid AND (u.ctid::text::point)[1] BETWEEN $3 AND $4
   AND u.lane_position IS NULL AND p.txid = u.txid`
)

func writeLeafCoins(ctx context.Context, conn *pgxpool.Conn, leaf int16, source CoinSource, out io.Writer) (int64, error) {
	if _, err := conn.Exec(ctx, `DROP TABLE IF EXISTS `+laneCoinPositionsTable); err != nil {
		return 0, errors.NewStorageError("[utxoset] drop the coin positions table", err)
	}

	if _, err := conn.Exec(ctx, `CREATE TABLE `+laneCoinPositionsTable+` (txid bytea PRIMARY KEY, pos bigint NOT NULL)`); err != nil {
		return 0, errors.NewStorageError("[utxoset] create the coin positions table", err)
	}

	defer func() {
		dropCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()

		// A table left behind is dropped by the next run's first partition.
		if _, err := conn.Exec(dropCtx, `DROP TABLE IF EXISTS `+laneCoinPositionsTable); err != nil {
			_, _ = fmt.Fprintf(out, "coins: the coin positions table was not dropped (%v); the next run drops it\n", err)
		}
	}()

	loaded, err := loadLeafPositions(ctx, conn, leaf, source)
	if err != nil {
		return 0, err
	}

	if loaded == 0 {
		_, _ = fmt.Fprintf(out, "coins: partition %d: no transaction to write\n", leaf)
		return 0, nil
	}

	if _, err = conn.Exec(ctx, `ANALYZE `+laneCoinPositionsTable); err != nil {
		return 0, errors.NewStorageError("[utxoset] analyze the coin positions table", err)
	}

	partition := pgx.Identifier{fmt.Sprintf("utxo_p%d", leaf)}.Sanitize()

	var pages int64
	if err = conn.QueryRow(ctx, `SELECT pg_relation_size($1::regclass) / current_setting('block_size')::bigint`, partition).Scan(&pages); err != nil {
		return 0, errors.NewStorageError("[utxoset] read the size of partition %d", leaf, err)
	}

	started := time.Now()

	var written int64

	for from := int64(0); from < pages; from += coinPageSpan {
		lo, hi := fmt.Sprintf("(%d,0)", from), fmt.Sprintf("(%d,0)", from+coinPageSpan)

		var maxOffset *int32
		if err = conn.QueryRow(ctx, fmt.Sprintf(laneCoinMaxOffsetSQL, partition), lo, hi).Scan(&maxOffset); err != nil {
			return written, errors.NewStorageError("[utxoset] read partition %d pages %d to %d", leaf, from, from+coinPageSpan, err)
		}

		if maxOffset == nil {
			continue
		}

		for round := int32(0); round*coinRoundWidth < *maxOffset; round++ {
			tag, uErr := conn.Exec(ctx, fmt.Sprintf(laneCoinUpdateSQL, partition), lo, hi, round*coinRoundWidth+1, (round+1)*coinRoundWidth)
			if uErr != nil {
				return written, errors.NewStorageError("[utxoset] write positions to partition %d pages %d to %d", leaf, from, from+coinPageSpan, uErr)
			}

			written += tag.RowsAffected()
		}

		if (from/coinPageSpan)%500 == 499 {
			_, _ = fmt.Fprintf(out, "coins: partition %d: %d of %d pages, %d outputs written, %s\n", leaf, from+coinPageSpan, pages, written, time.Since(started).Round(time.Second))
		}
	}

	_, _ = fmt.Fprintf(out, "coins: partition %d: %d transactions, %d outputs written, %s\n", leaf, loaded, written, time.Since(started).Round(time.Second))

	return written, nil
}

// loadLeafPositions copies one leaf's transactions and positions from source into the positions
// table, a batch at a time.
func loadLeafPositions(ctx context.Context, conn *pgxpool.Conn, leaf int16, source CoinSource) (int64, error) {
	var (
		loaded int64
		batch  [][]any
	)

	flush := func() error {
		if len(batch) == 0 {
			return nil
		}

		n, err := conn.CopyFrom(ctx, pgx.Identifier{laneCoinPositionsTable}, []string{"txid", "pos"}, pgx.CopyFromRows(batch))
		if err != nil {
			return errors.NewStorageError("[utxoset] load partition %d's positions", leaf, err)
		}

		loaded += n
		batch = batch[:0]

		return nil
	}

	err := source(leaf, func(txid chainhash.Hash, position uint64) error {
		if err := lane.CheckPosition(position); err != nil {
			return errors.NewProcessingError("[utxoset] position of %s", txid, err)
		}

		batch = append(batch, []any{append([]byte(nil), txid[:]...), lane.ToSigned(position)})
		if len(batch) < 100_000 {
			return nil
		}

		return flush()
	})
	if err != nil {
		return loaded, err
	}

	return loaded, flush()
}

// laneWalSettingTable records the server's max_wal_size while the coin step runs under its own.
const laneWalSettingTable = "lane_conversion_wal_setting"

// laneWalLowerSQL writes the coin step's max_wal_size and laneWalReloadSQL applies it, and
// lanePutBackReloadSQL applies the value put back; a test replaces them to make any of them fail.
var (
	laneWalLowerSQL      = "ALTER SYSTEM SET max_wal_size = '" + laneCoinWalSize + "'"
	laneWalReloadSQL     = "SELECT pg_reload_conf()"
	lanePutBackReloadSQL = "SELECT pg_reload_conf()"

	// lanePutBackStarting runs as the put-back starts on the step's connection; a test closes it there.
	lanePutBackStarting = func(*pgxpool.Conn) {}
)

// lowerWalSize sets max_wal_size to laneCoinWalSize unless it is already that low, recording first
// the value to put back and whether it came from ALTER SYSTEM. A recorded value left by a killed run
// is the one put back. The returned function puts it back and forgets it, on a fresh connection from
// pool when conn has closed (a cancel can close it).
func lowerWalSize(ctx context.Context, pool *pgxpool.Pool, conn *pgxpool.Conn, out io.Writer) (func(context.Context) error, error) {
	var (
		setting    string
		fromAlter  bool
		lowerBytes int64
		curBytes   int64
		recorded   bool
	)

	if err := conn.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, laneWalSettingTable).Scan(&recorded); err != nil {
		return nil, errors.NewStorageError("[utxoset] look for a recorded max_wal_size", err)
	}

	var err error
	if recorded {
		err = conn.QueryRow(ctx, `SELECT setting, from_alter_system FROM `+laneWalSettingTable+` WHERE id = 1`).Scan(&setting, &fromAlter)
	}

	switch {
	case !recorded || errors.Is(err, pgx.ErrNoRows):
		if err = conn.QueryRow(ctx, `SELECT current_setting('max_wal_size'), coalesce(sourcefile LIKE '%postgresql.auto.conf', false) FROM pg_settings WHERE name = 'max_wal_size'`).Scan(&setting, &fromAlter); err != nil {
			return nil, errors.NewStorageError("[utxoset] read max_wal_size", err)
		}

		if err = conn.QueryRow(ctx, `SELECT pg_size_bytes($1), pg_size_bytes($2)`, setting, laneCoinWalSize).Scan(&curBytes, &lowerBytes); err != nil {
			return nil, errors.NewStorageError("[utxoset] read max_wal_size", err)
		}

		if curBytes <= lowerBytes {
			_, _ = fmt.Fprintf(out, "coins: max_wal_size is %s, no higher than %s, so it is left\n", setting, laneCoinWalSize)
			return func(context.Context) error { return nil }, nil
		}

		if err = laneWalPrivileges(ctx, conn); err != nil {
			return nil, err
		}

		if _, err = conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS `+laneWalSettingTable+` (id int PRIMARY KEY, setting text NOT NULL, from_alter_system bool NOT NULL)`); err != nil {
			return nil, errors.NewStorageError("[utxoset] create the max_wal_size record", err)
		}

		if _, err = conn.Exec(ctx, `INSERT INTO `+laneWalSettingTable+` VALUES (1, $1, $2) ON CONFLICT (id) DO NOTHING`, setting, fromAlter); err != nil {
			return nil, errors.NewStorageError("[utxoset] record max_wal_size", err)
		}
	case err != nil:
		return nil, errors.NewStorageError("[utxoset] read the recorded max_wal_size", err)
	default:
		if err = laneWalPrivileges(ctx, conn); err != nil {
			return nil, err
		}

		_, _ = fmt.Fprintf(out, "coins: an earlier run left max_wal_size lowered; %s is put back when this run ends\n", setting)
	}

	// putBack runs on conn, and again on a fresh connection when conn has closed (a cancel can close
	// it), before or during the put-back. conn is released first, so a pool of one connection has a
	// slot for the fresh one.
	released := false
	putBack := func(ctx context.Context) error {
		var pErr error
		if !released && !conn.Conn().IsClosed() {
			lanePutBackStarting(conn)

			if pErr = putBackWalSize(ctx, conn, setting, fromAlter, out); pErr == nil || !conn.Conn().IsClosed() {
				return pErr
			}
		}

		if !released {
			conn.Release()
			released = true
		}

		fresh, aErr := pool.Acquire(ctx)
		if aErr != nil {
			return errors.NewStorageError("[utxoset] put max_wal_size back to %s on a fresh connection (%v)", setting, pErr, aErr)
		}
		defer fresh.Release()

		return putBackWalSize(ctx, fresh, setting, fromAlter, out)
	}

	// undo puts the value back after a failed step that may have written the lowered value, then
	// returns that step's error.
	undo := func(stepErr error) error {
		putCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()

		if pErr := putBack(putCtx); pErr != nil {
			return errors.NewStorageError("%v, then put max_wal_size back", stepErr, pErr)
		}

		return stepErr
	}

	// The lowered value can be written even when the reply is lost, so a failed ALTER SYSTEM is undone too.
	if _, err = conn.Exec(ctx, laneWalLowerSQL); err != nil {
		return nil, undo(errors.NewStorageError("[utxoset] lower max_wal_size to %s for the coin step (it needs a superuser, or GRANT ALTER SYSTEM ON PARAMETER max_wal_size)", laneCoinWalSize, err))
	}

	if err = reloadConf(ctx, conn, laneWalReloadSQL); err != nil {
		// ALTER SYSTEM has written the lowered value, which a later reload would apply: put it back now.
		return nil, undo(err)
	}

	_, _ = fmt.Fprintf(out, "coins: max_wal_size lowered from %s to %s for this step\n", setting, laneCoinWalSize)

	return putBack, nil
}

// laneWalPrivileges refuses, before anything is changed, a user that cannot lower max_wal_size and
// put it back as it was. pg_settings shows where a value was set only to a superuser or a member of
// pg_read_all_settings; without that, a value set with ALTER SYSTEM reads as unset and would be put
// back by a reset. Changing the value and reloading the configuration need their own grants.
func laneWalPrivileges(ctx context.Context, conn *pgxpool.Conn) error {
	var ok bool
	if err := conn.QueryRow(ctx, `SELECT rolsuper OR (pg_has_role(current_user, 'pg_read_all_settings', 'USAGE')
        AND has_parameter_privilege('max_wal_size', 'ALTER SYSTEM')
        AND has_function_privilege('pg_reload_conf()', 'EXECUTE'))
  FROM pg_roles WHERE rolname = current_user`).Scan(&ok); err != nil {
		return errors.NewStorageError("[utxoset] read the coin step's privileges", err)
	}

	if !ok {
		return errors.NewProcessingError("[utxoset] the coin step lowers max_wal_size, which needs a superuser, or a user granted pg_read_all_settings, ALTER SYSTEM ON PARAMETER max_wal_size and EXECUTE ON FUNCTION pg_reload_conf(); nothing was changed")
	}

	return nil
}

// reloadConf runs q, a pg_reload_conf() call, and fails when it returns false, which it does when
// the server could not be signalled.
func reloadConf(ctx context.Context, conn *pgxpool.Conn, q string) error {
	var signalled bool
	if err := conn.QueryRow(ctx, q).Scan(&signalled); err != nil {
		return errors.NewStorageError("[utxoset] reload the configuration", err)
	}

	if !signalled {
		return errors.NewStorageError("[utxoset] reload the configuration: pg_reload_conf() returned false")
	}

	return nil
}

// putBackWalSize sets max_wal_size back to setting, or resets it when the setting did not come from
// ALTER SYSTEM, then forgets the record.
func putBackWalSize(ctx context.Context, conn *pgxpool.Conn, setting string, fromAlter bool, out io.Writer) error {
	q := `ALTER SYSTEM RESET max_wal_size`
	if fromAlter {
		q = `ALTER SYSTEM SET max_wal_size = '` + strings.ReplaceAll(setting, "'", "''") + `'`
	}

	if _, err := conn.Exec(ctx, q); err != nil {
		return errors.NewStorageError("[utxoset] put max_wal_size back to %s", setting, err)
	}

	if err := reloadConf(ctx, conn, lanePutBackReloadSQL); err != nil {
		return err
	}

	if _, err := conn.Exec(ctx, `DROP TABLE IF EXISTS `+laneWalSettingTable); err != nil {
		return errors.NewStorageError("[utxoset] forget the recorded max_wal_size", err)
	}

	_, _ = fmt.Fprintf(out, "coins: max_wal_size put back to %s\n", setting)

	return nil
}

// RecoverLaneCoinStep drops a coin positions table and puts back a max_wal_size that a coin step
// stopped before its end left behind, and does nothing when there is neither. A run calls it whether
// or not it has coins to write, so a run with none left still cleans up.
func RecoverLaneCoinStep(ctx context.Context, pool *pgxpool.Pool, out io.Writer) error {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return errors.NewStorageError("[utxoset] acquire a connection to recover the coin step", err)
	}

	defer conn.Release()

	if _, err = conn.Exec(ctx, `DROP TABLE IF EXISTS `+laneCoinPositionsTable); err != nil {
		return errors.NewStorageError("[utxoset] drop the coin positions table an earlier run left", err)
	}

	var recorded bool
	if err = conn.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, laneWalSettingTable).Scan(&recorded); err != nil {
		return errors.NewStorageError("[utxoset] look for a recorded max_wal_size", err)
	}

	if !recorded {
		return nil
	}

	var (
		setting   string
		fromAlter bool
	)

	err = conn.QueryRow(ctx, `SELECT setting, from_alter_system FROM `+laneWalSettingTable+` WHERE id = 1`).Scan(&setting, &fromAlter)
	if errors.Is(err, pgx.ErrNoRows) {
		// Killed between creating the record and writing it, so before the setting was lowered.
		if _, err = conn.Exec(ctx, `DROP TABLE IF EXISTS `+laneWalSettingTable); err != nil {
			return errors.NewStorageError("[utxoset] forget the empty max_wal_size record", err)
		}

		return nil
	}

	if err != nil {
		return errors.NewStorageError("[utxoset] read the recorded max_wal_size", err)
	}

	if err = putBackWalSize(ctx, conn, setting, fromAlter, out); err != nil {
		return errors.NewStorageError("[utxoset] an earlier coin step lowered max_wal_size and was stopped; the server's value before it was %s", setting, err)
	}

	return nil
}

// DatabaseFreeDisk returns the least free disk, and where, across the database's data directory, its
// WAL directory and its tablespaces. It reads them on this host, so the conversion runs where the
// database's files are.
func DatabaseFreeDisk(pool *pgxpool.Pool) func(ctx context.Context) (uint64, string, error) {
	return func(ctx context.Context) (uint64, string, error) {
		rows, err := pool.Query(ctx, `SELECT current_setting('data_directory') UNION ALL SELECT current_setting('data_directory') || '/pg_wal'
 UNION ALL SELECT pg_tablespace_location(oid) FROM pg_tablespace WHERE pg_tablespace_location(oid) <> ''`)
		if err != nil {
			return 0, "", errors.NewStorageError("[utxoset] read the database's directories", err)
		}

		paths, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return 0, "", errors.NewStorageError("[utxoset] read the database's directories", err)
		}

		least, where := uint64(math.MaxUint64), ""

		for _, p := range paths {
			var st unix.Statfs_t
			if err = unix.Statfs(p, &st); err != nil {
				return 0, "", errors.NewStorageError("[utxoset] read free disk at %s; run the conversion on the database's host", p, err)
			}

			if free := uint64(st.Bavail) * uint64(st.Bsize); free < least { //nolint:gosec,unconvert // field types differ by platform
				least, where = free, p
			}
		}

		return least, where, nil
	}
}
