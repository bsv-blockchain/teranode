package utxoset

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"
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
	cfg.MaxConns = coinWriters + 2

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
// its value by its place in the txid array, a linear search over one batch's txids.
var lanePositionWrites = []struct{ table, sql string }{
	{"tx_mined", laneConvertMinedSQL},
	{"preserved_parent", laneConvertPreservedSQL},
	{"spend_journal", laneConvertJournalSQL},
}

// laneRecordFlushLimit is how many txids WriteLaneRecordPositions keeps before it writes them. A
// variable so a test can lower it.
var laneRecordFlushLimit = 16_000_000

// laneRecordWriters is how many batches WriteLaneRecordPositions writes at once.
const laneRecordWriters = 8

// laneRecordTables are the tables whose rows WriteLaneRecordPositions fills.
var laneRecordTables = []string{"tx_ident", "tx_mined", "preserved_parent", "spend_journal"}

// WriteLaneRecordPositions gives each row of tx_ident, tx_mined, preserved_parent and spend_journal
// that holds no position the position source names for its transaction. It reads the txids of
// those rows once, from one connection, and keeps them by leaf. Each time laneRecordFlushLimit are
// kept, and at the end, it flushes: for each leaf in turn it sorts the txids, drops repeats, loads
// the leaf's positions and writes LaneConversionBatch transactions per statement, up to
// laneRecordWriters statements at once. A row read after an earlier flush wrote its transaction is
// looked up again and nothing is written for it. The unspent outputs are left. It returns how many
// rows it set by table and how many txids the source holds no position for, counted once per flush
// that reads the txid; writeConversion treats any as a fault and stops before the coin step. A store
// seeded without seeding=true holds hundreds of millions of rows without a position and is written
// in many flushes, slowly. It holds one connection to read the rows while its writers take others,
// so it needs a pool of at least two connections, a source and out, and refuses one without.
func WriteLaneRecordPositions(ctx context.Context, pool *pgxpool.Pool, source CoinSource, out io.Writer) (LaneWriteCounts, int64, error) {
	if pool.Config().MaxConns < 2 {
		return nil, 0, errors.NewProcessingError("[utxoset] the record positions step needs its own connection and one more for its writers, and the pool has %d", pool.Config().MaxConns)
	}

	if source == nil || out == nil {
		return nil, 0, errors.NewProcessingError("[utxoset] the record positions step needs a source and out")
	}

	conn, err := pool.Acquire(ctx)
	if err != nil {
		return nil, 0, errors.NewStorageError("[utxoset] acquire a connection to read the rows without a position", err)
	}

	defer conn.Release()

	var (
		kept    [NumLeaves][]chainhash.Hash
		nKept   int
		written = LaneWriteCounts{}
		missing int64
		flushes int
	)

	for _, table := range laneRecordTables {
		written[table] = 0
	}

	flush := func() error {
		for leaf := range kept {
			if len(kept[leaf]) == 0 {
				continue
			}

			counts, none, wErr := writeLeafRecordPositions(ctx, pool, int16(leaf), kept[leaf], source) //nolint:gosec // a leaf index fits

			written.Add(counts)

			missing += none
			kept[leaf] = nil

			if wErr != nil {
				return wErr
			}
		}

		nKept = 0
		flushes++

		_, _ = fmt.Fprintf(out, "write: record positions: flush %d done, rows set so far %s, txids without a position so far %d\n", flushes, formatLaneCounts(written), missing)

		return nil
	}

	for _, table := range laneRecordTables {
		if err = readRowsWithoutPosition(ctx, conn, table, func(txid chainhash.Hash) error {
			leaf := LeafFor(txid[:])
			kept[leaf] = append(kept[leaf], txid)

			if nKept++; nKept < laneRecordFlushLimit {
				return nil
			}

			return flush()
		}); err != nil {
			return written, missing, err
		}
	}

	if nKept > 0 {
		if err = flush(); err != nil {
			return written, missing, err
		}
	}

	return written, missing, nil
}

// formatLaneCounts is c as "table n" pairs in table order.
func formatLaneCounts(c LaneWriteCounts) string {
	parts := make([]string, 0, len(laneRecordTables))

	for _, table := range laneRecordTables {
		parts = append(parts, fmt.Sprintf("%s %d", table, c[table]))
	}

	return strings.Join(parts, ", ")
}

// readRowsWithoutPosition calls each with the txid of every row of table that holds no position. The
// rows are read from one snapshot; each may be called while an earlier call writes.
func readRowsWithoutPosition(ctx context.Context, conn *pgxpool.Conn, table string, each func(chainhash.Hash) error) error {
	rows, err := conn.Query(ctx, "SELECT txid FROM "+table+" WHERE lane_position IS NULL")
	if err != nil {
		return errors.NewStorageError("[utxoset] read the %s rows without a position", table, err)
	}

	defer rows.Close()

	for rows.Next() {
		var txid []byte
		if err = rows.Scan(&txid); err != nil {
			return errors.NewStorageError("[utxoset] read a txid of %s", table, err)
		}

		hash, hErr := chainhash.NewHash(txid)
		if hErr != nil {
			return errors.NewProcessingError("[utxoset] %s holds a txid of %d bytes", table, len(txid), hErr)
		}

		if err = each(*hash); err != nil {
			return err
		}
	}

	if err = rows.Err(); err != nil {
		return errors.NewStorageError("[utxoset] read the %s rows without a position", table, err)
	}

	return nil
}

// writeLeafRecordPositions writes the positions the source names for one leaf's txids, sorted and
// without repeats, and returns the rows set and how many txids the source holds none for.
func writeLeafRecordPositions(ctx context.Context, pool *pgxpool.Pool, leaf int16, txids []chainhash.Hash, source CoinSource) (LaneWriteCounts, int64, error) {
	slices.SortFunc(txids, func(a, b chainhash.Hash) int { return bytes.Compare(a[:], b[:]) })
	txids = slices.Compact(txids)

	positions, err := source(ctx, leaf)
	if err != nil {
		return nil, 0, err
	}

	var (
		mu      sync.Mutex
		written = LaneWriteCounts{}
		missing int64
	)

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(laneRecordWriters)

	for start := 0; start < len(txids) && gctx.Err() == nil; start += LaneConversionBatch {
		items := make([]LanePosition, 0, min(LaneConversionBatch, len(txids)-start))

		for _, txid := range txids[start:min(start+LaneConversionBatch, len(txids))] {
			position, ok := positions.Position(txid)
			if !ok {
				missing++
				continue
			}

			if cErr := lane.CheckPosition(position); cErr != nil {
				_ = g.Wait()
				return written, missing, errors.NewProcessingError("[utxoset] position of %s", txid, cErr)
			}

			items = append(items, LanePosition{TxID: txid, Position: position})
		}

		if len(items) == 0 {
			continue
		}

		g.Go(func() error {
			counts, wErr := writeLanePositionBatch(gctx, pool, items)
			if wErr != nil {
				return wErr
			}

			mu.Lock()
			written.Add(counts)
			mu.Unlock()

			return nil
		})
	}

	err = g.Wait()
	if err == nil {
		err = ctx.Err()
	}

	return written, missing, err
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
	Marked           int64 // transactions, once per table they were written in, whose copy holds lane 255 position 1 for a parent with no rows
	ParentNoPosition int64 // a parent has rows but none holds a position, so no copy
	ParentsDiffer    int64 // a parent's rows hold different positions, so no copy; the next audit counts the record as missing one
	InpointsFaulty   int64 // the inpoints do not decode, so no copy; the next audit counts the record as missing one
}

// laneParentCopyRowsSQL reads, in txid order after $1 (empty for the start, which sorts before every
// txid), up to $2 distinct record rows of one table, named by the first %s, that have no parent copy,
// are not a coinbase (8 is FlagCoinbase, tested as (flags & 8) < 1 so the planner does not estimate
// the bit test as one row) and store inpoints. The second %s is empty, or names one leaf of tx_ident
// (parentCopyScans), whose primary key is (leaf, txid): without the leaf the read sorts the whole
// table for every page; for tx_mined it leaves out the seeded rows (block ID 0).
const laneParentCopyRowsSQL = `SELECT DISTINCT txid, tx_inpoints FROM %s
 WHERE %sparent_lane_positions IS NULL AND tx_inpoints IS NOT NULL AND (flags & 8) < 1 AND txid > $1
 ORDER BY txid LIMIT $2`

// parentCopyScans are the reads that together cover a table's rows without a copy, each walked in
// turn from the start: one read of the table by its primary key, or for tx_ident one of each leaf,
// the leaf written as a literal so the read touches one partition and its index.
func parentCopyScans(table string) []string {
	if table == "tx_mined" {
		// A seeded row (block ID 0) has no inputs, so it never takes a copy: it is not read.
		return []string{fmt.Sprintf(laneParentCopyRowsSQL, table, "block_id <> 0 AND ")}
	}

	if table != "tx_ident" {
		return []string{fmt.Sprintf(laneParentCopyRowsSQL, table, "")}
	}

	scans := make([]string, NumLeaves)
	for leaf := range scans {
		scans[leaf] = fmt.Sprintf(laneParentCopyRowsSQL, table, fmt.Sprintf("leaf = %d AND ", leaf))
	}

	return scans
}

// The parent copy writes set the copy on each row of a transaction that still has none, is not a
// coinbase and stores inpoints, as laneParentCopyRowsSQL selected it, in the position writes' shape.
// Each takes leaf, txid, first key, last key (unused) and copy. The containment write leaves a
// seeded row (block ID 0) alone: the snapshot gave it no inputs, and another row of the same
// transaction, mined in a real block, has the inpoints the copy was built from.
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
        WHERE r.txid = k.txid AND r.block_id <> 0 AND r.parent_lane_positions IS NULL AND r.tx_inpoints IS NOT NULL AND (r.flags & 8) < 1
       OFFSET 0
     ) AS c
)
UPDATE tx_mined t SET parent_lane_positions = hit.val
  FROM hit
 WHERE t.txid >= hit.txid AND t.txid <= hit.txid AND t.mined_height = hit.mined_height AND t.block_id = hit.block_id AND t.block_id <> 0 AND t.parent_lane_positions IS NULL AND t.tx_inpoints IS NOT NULL AND (t.flags & 8) < 1`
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

// parentCopyWorkers is how many pages FillLaneParentCopies handles at once, each over its own
// connection while it reads parents and writes; the reader needs one more, and the pool
// OpenLaneConversionPool opens has more. A variable so a test can lower it.
var parentCopyWorkers = 8

// FillLaneParentCopies writes the parent copy of every record row that has none, is not a coinbase
// and stores its inpoints, when every distinct parent the inpoints name either has rows holding one
// position or has no rows at all. The copy lists each distinct parent's position in inpoints parent
// order, as a create writes it. A parent with no rows gets lane 255 position 1, as Aerospike's fill
// gives a parent whose record is gone: pruning deleted it, so it was mined long before. sentinelRow
// writes the genesis map row covering that position; it is called at most once, by the first worker
// that has a copy holding it, and no worker writes such a copy before it has returned. A row without
// inpoints was written below the checkpoint and cannot get one. Run it after the positions are
// written, so a parent numbered by the same conversion is found. A table is finished before the next
// starts; within one, up to parentCopyWorkers pages are handled at once.
func FillLaneParentCopies(ctx context.Context, pool *pgxpool.Pool, sentinelRow func(context.Context) error) (ParentCopyFill, error) {
	var fill ParentCopyFill

	sentinel := newParentCopySentinel(sentinelRow)

	for _, t := range parentCopyTables {
		if err := fillParentCopiesOf(ctx, pool, t.table, t.write, sentinel.ensure, &fill); err != nil {
			return fill, err
		}
	}

	return fill, nil
}

// add adds other's counts.
func (f *ParentCopyFill) add(other ParentCopyFill) {
	f.Written += other.Written
	f.Marked += other.Marked
	f.ParentNoPosition += other.ParentNoPosition
	f.ParentsDiffer += other.ParentsDiffer
	f.InpointsFaulty += other.InpointsFaulty
}

// parentCopySentinel runs the genesis row's writer once for all the workers of a fill. Its result,
// an error included, is kept: a failed writer is not run again, and every worker that asks gets
// the same error. A worker waiting for another's run stops when its context is cancelled.
type parentCopySentinel struct {
	write func(context.Context) error
	turn  chan struct{} // holds one token: the worker that takes it may run write
	ran   bool          // guarded by the token
	err   error         // guarded by the token
}

func newParentCopySentinel(write func(context.Context) error) *parentCopySentinel {
	s := &parentCopySentinel{write: write, turn: make(chan struct{}, 1)}
	s.turn <- struct{}{}

	return s
}

// ensure returns once the genesis row is written, writing it if no worker has.
func (s *parentCopySentinel) ensure(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	select {
	case <-s.turn:
	case <-ctx.Done():
		return ctx.Err()
	}

	defer func() { s.turn <- struct{}{} }()

	if s.ran {
		return s.err
	}

	s.ran = true

	if s.write == nil {
		s.err = errors.NewProcessingError("[utxoset] a parent copy needs lane %d position %d, and the run has no writer for its genesis row", lane.BackfillLane, lane.BackfillSlotSentinel)
	} else {
		s.err = s.write(ctx)
	}

	return s.err
}

// parentCopyRow is a record row waiting for its parent copy.
type parentCopyRow struct {
	txid     []byte
	inpoints []byte
}

// fillParentCopiesOf reads the table's rows without a copy a page at a time, from one connection,
// and hands each page to one of parentCopyWorkers workers. The reader has at most one page read and
// waiting, so the pages in hand are the workers' and one more.
//
// A page is read after the last txid of the page before it, whether or not that page is written yet:
// the keyset moves past those rows, so a page never needs an earlier page's writes. The query
// returns each txid with one or several inpoints values, in txid order, and the next page starts
// above the page's last txid, so no two pages hold a txid, and the writes, keyed by txid, never
// touch the same row. A txid with two different inpoints values at a page's end has its second
// value left out of the page, but its write still sets the copy of every row of the txid that has
// none. No worker holds a connection while it waits for another: each query, read and write takes
// one and gives it back, so a pool with fewer connections than workers still finishes.
//
// The first error cancels the rest and is the one returned. The counts of the pages handled are in
// fill, also when it returns an error.
func fillParentCopiesOf(ctx context.Context, pool *pgxpool.Pool, table, write string, sentinel func(context.Context) error, fill *ParentCopyFill) error {
	g, gctx := errgroup.WithContext(ctx)
	pages := make(chan []parentCopyRow)

	var mu sync.Mutex

	g.Go(func() error {
		defer close(pages)

		// A row that gets its copy leaves the selection, and one that cannot get one is passed by the
		// keyset, so each page reads past the rows the last one left without a copy. Each scan starts
		// again from the start; the workers go on with the next scan's pages without waiting.
		for _, scan := range parentCopyScans(table) {
			after := []byte{}

			for {
				rows, err := pool.Query(gctx, scan, after, LaneConversionBatch)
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
					break
				}

				after = page[len(page)-1].txid

				select {
				case pages <- page:
				case <-gctx.Done():
					return gctx.Err()
				}
			}
		}

		return nil
	})

	for range max(parentCopyWorkers, 1) {
		g.Go(func() error {
			for page := range pages {
				if err := gctx.Err(); err != nil {
					return err
				}

				var counts ParentCopyFill

				err := fillParentCopyPage(gctx, pool, table, write, page, sentinel, &counts)

				mu.Lock()
				fill.add(counts)
				mu.Unlock()

				if err != nil {
					return err
				}
			}

			return nil
		})
	}

	return g.Wait()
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
		marker []bool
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
		marker = append(marker, withMarker)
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

	// A copy counts as marked once the statement that writes it has succeeded.
	if table == "tx_ident" {
		for _, g := range leafIndexGroups(txids) {
			groupTxids := make([][]byte, len(g.idx))
			groupCopies := make([][]byte, len(g.idx))

			var groupMarked int64

			for j, i := range g.idx {
				groupTxids[j], groupCopies[j] = txids[i], copies[i]

				if marker[i] {
					groupMarked++
				}
			}

			tag, err := pool.Exec(ctx, write, g.leaf, groupTxids, groupCopies)
			if err != nil {
				return errors.NewStorageError("[utxoset] write parent copies to %s", table, err)
			}

			fill.Written += tag.RowsAffected()
			fill.Marked += groupMarked
		}

		return nil
	}

	keys := make([][16]byte, len(txids))

	tag, err := pool.Exec(ctx, write, leaves, txids, keys, keys, copies)
	if err != nil {
		return errors.NewStorageError("[utxoset] write parent copies to %s", table, err)
	}

	fill.Written += tag.RowsAffected()
	fill.Marked += marked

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

// The coin step: each unspent output of a numbered transaction gets its position by an update that
// stays on its page where it can (a HOT update, which writes no index entry, since lane_position is
// in no index). A new row version needs room on its page, and Postgres frees the room of dead
// versions when a later statement reads the page in a table or range scan. So a page is written in
// bands of the few rows its free room holds, and the next band of a page is written only after the
// other ranges of its group (up to coinRotation) have had their turn, with no statement open in
// between. A partition is split into ranges of coinPageSpan pages, walked by up to coinWriters
// connections.

const (
	coinPageSpan = 2_048

	// coinRotation is how many consecutive ranges a writer works through together, a band of each
	// in turn, so a page's next band comes after the turns of the group's other ranges.
	coinRotation = 16

	// coinWriters is the most connections the step writes with, beside its own.
	coinWriters = 16

	// coinStatementTimeout bounds one statement of a writer's connection.
	coinStatementTimeout = "10min"

	// coinProgressEvery is how often a partition's progress line is printed.
	coinProgressEvery = time.Minute

	// LaneCoinMinFree is the free disk below which the coin step stops, before a partition and while
	// one is written.
	LaneCoinMinFree uint64 = 20 << 30

	// laneCoinWalSize is the max_wal_size the coin step runs under, so the WAL its updates write is
	// recycled at checkpoints rather than kept up to the server's own, larger, setting.
	laneCoinWalSize = "16GB"

	heapPageHeaderSize = 24
	linePointerSize    = 4

	// coinExternalAbove is the size above which a script or hash_override is taken to be stored
	// outside the page, where a row holds an 18-byte pointer to it.
	coinExternalAbove = 2_000
	coinExternalSize  = 18
)

// coinDiskCheckEvery is how often the free disk is read while a partition is written. A variable so
// a test can lower it.
var coinDiskCheckEvery = 5 * time.Second

// CoinPositions is the positions of the transactions one partition's unspent outputs take.
type CoinPositions interface {
	// Position is the position of txid, and false when it has none. It is called by several
	// goroutines at once.
	Position(txid chainhash.Hash) (uint64, bool)
	// Len is how many transactions it holds.
	Len() int
}

// CoinSource loads the positions of the transactions whose outputs lie in one partition.
type CoinSource func(ctx context.Context, leaf int16) (CoinPositions, error)

// CoinWriteOptions are the coin step's limits and where it reports.
type CoinWriteOptions struct {
	// MinFree is the free disk below which the step stops, before a partition and every
	// coinDiskCheckEvery while one is written; FreeDisk reads it (DatabaseFreeDisk unless a test
	// stands in). FreeDisk and Out are both required: the step refuses options without either.
	MinFree  uint64
	FreeDisk func(ctx context.Context) (uint64, string, error)
	Out      io.Writer
}

// coinTuning is what the coin step's callers leave at its defaults and a test lowers.
type coinTuning struct {
	pageSpan int64
	rotation int
	writers  int

	// afterRead runs once a range is read and planned, before any of its bands is written, and
	// afterBand after each band is written. An error from either stops the run.
	afterRead func(ctx context.Context, leaf int16, firstPage int64) error
	afterBand func(ctx context.Context) error
}

func defaultCoinTuning() coinTuning {
	return coinTuning{pageSpan: coinPageSpan, rotation: coinRotation, writers: coinWriters}
}

// WriteLaneCoinPositions gives each unspent output of a transaction source names its position, a
// partition at a time, writing only an output that holds none. It writes with up to 16 connections
// beside its own, as bands of the rows each page has room for (see above), and needs a pool of at
// least two connections: its own, which is held for the whole run, and one for opts.FreeDisk. It
// lowers max_wal_size for its own duration, recording the server's value first so a run killed while
// it was lowered puts it back on the next run, and puts it back when it returns. Before each partition it prints the free
// disk and stops with an error when that is below opts.MinFree; while a partition is written it
// reads the free disk every coinDiskCheckEvery and stops the partition's writers the same way, when
// the pool has a connection to spare for the read (a pool without one is checked only before the
// partition). A read that fails stops it too. A partition whose source names no transaction, or
// which holds no page, is not read, so an output with no position there is left for the caller's
// audit to refuse. In a partition it reads, an output with no position that no source names is an
// error once the rest of its partition is written, and no later partition is written. It returns how
// many outputs it wrote, also with an error.
func WriteLaneCoinPositions(ctx context.Context, pool *pgxpool.Pool, source CoinSource, opts CoinWriteOptions) (written int64, err error) {
	return writeLaneCoinPositions(ctx, pool, source, opts, defaultCoinTuning())
}

func writeLaneCoinPositions(ctx context.Context, pool *pgxpool.Pool, source CoinSource, opts CoinWriteOptions, tune coinTuning) (written int64, err error) {
	// The step holds a connection for its whole run, and opts.FreeDisk (DatabaseFreeDisk) takes another.
	if pool.Config().MaxConns < 2 {
		return 0, errors.NewProcessingError("[utxoset] the coin step needs its own connection and one more for reading the free disk, and the pool has %d", pool.Config().MaxConns)
	}

	if opts.FreeDisk == nil || opts.Out == nil {
		return 0, errors.NewProcessingError("[utxoset] the coin step needs opts.FreeDisk and opts.Out")
	}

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

		n, lErr := writeLeafCoins(ctx, pool, conn, leaf, source, opts, tune)
		written += n

		if lErr != nil {
			return written, lErr
		}
	}

	return written, nil
}

// laneCoinPositionsTable is the table an older version of the coin step loaded one partition's
// positions into; RecoverLaneCoinStep drops one a killed older run left.
const laneCoinPositionsTable = "lane_conversion_coin_positions"

// The coin step's statements for one partition, named by %s. R reads every visible row of a page
// range, in physical order, with the sizes of the variable columns. W sets the positions of the rows
// one band names, each found by its address and its txid, and only where the row holds none.
const (
	laneCoinReadSQL = `SELECT ctid, txid, lane_position, coalesce(pg_column_size(script), 0), coalesce(pg_column_size(hash_override), 0)
  FROM %s WHERE ctid >= $1::tid AND ctid < $2::tid`
	laneCoinWriteSQL = `UPDATE %s u SET lane_position = k.pos
  FROM unnest($3::tid[], $4::bytea[], $5::bigint[]) AS k(tid, txid, pos)
 WHERE u.ctid >= $1::tid AND u.ctid < $2::tid AND u.ctid = k.tid AND u.txid = k.txid AND u.lane_position IS NULL`

	laneCoinReadName  = "lane_coin_read"
	laneCoinWriteName = "lane_coin_write"
)

// coinConnSettings are set on a writer's connection and reset before it goes back to the pool: the
// planner must join the band's rows to a TID range scan of the pages, not look each row up, and read
// a partition whose statistics count no row by that scan too, not cost it the same as a sequential one.
var coinConnSettings = []struct{ name, value string }{
	{"enable_seqscan", "off"},
	{"enable_nestloop", "off"},
	{"enable_mergejoin", "off"},
	{"max_parallel_workers_per_gather", "0"},
	{"plan_cache_mode", "force_generic_plan"},
	{"statement_timeout", coinStatementTimeout},
}

// coinAlign8 rounds n up to a multiple of 8, as a page stores a row.
func coinAlign8(n int) int { return (n + 7) &^ 7 }

// coinVarlenaEnd is the offset after a variable-length column of the given stored size placed at off.
// A column over 127 bytes has a 4-byte header and starts at a multiple of 4; a shorter one has a
// 1-byte header and no alignment. One over coinExternalAbove is held outside the page, as a pointer.
func coinVarlenaEnd(off, size int) int {
	if size > coinExternalAbove {
		size = coinExternalSize
	}

	if size > 127 {
		off = (off + 3) &^ 3
	}

	return off + size
}

// coinRowSize is the size on its page of a utxo row's tuple, from the stored sizes of its script and
// hash_override (0 when hash_override is NULL) and whether it holds a lane position. The tuple has a
// 23-byte header, then a null bitmap of 2 bytes (12 columns) when any column is NULL, padded to a
// multiple of 8, then the columns: satoshis (8), four int4, leaf and flags (2 each), ukey (16), txid
// (32 and a 1-byte header), script, hash_override, then the position at a multiple of 8. It is
// exact for a row whose script and hash_override are stored uncompressed in the row or outside it.
func coinRowSize(scriptSize, overrideSize int, hasPosition bool) int {
	hasOverride := overrideSize > 0

	header := 24
	if !hasOverride || !hasPosition {
		header = 32
	}

	size := 8 + 4*4 + 2*2 + 16 + 1 + chainhash.HashSize
	size = coinVarlenaEnd(size, scriptSize)

	if hasOverride {
		size = coinVarlenaEnd(size, overrideSize)
	}

	if hasPosition {
		size = coinAlign8(size) + 8
	}

	return header + size
}

// coinBandRow is the size of a row to write as it is on its page and as its new version will be.
type coinBandRow struct{ old, new int }

// coinNoBand marks a row planCoinBands has not yet given a band.
const coinNoBand = -1

// coinBandCost is the room a row's new version takes on its page, with its line pointer.
func coinBandCost(r coinBandRow) int { return coinAlign8(r.new) + linePointerSize }

// planCoinBands gives each row to write on one page, in line pointer order, the band it is written
// in, and returns the band of each row in bands, reused when it has room. A band takes, in line
// pointer order, each row left whose new version with its line pointer still fits what the band has
// left of the page's room, and skips those that do not, so a row too large for what is left of a
// band does not push the smaller rows behind it into a later one. Every band takes at least one row.
// The old versions stay until a later read of the page frees them, so after a band free is what it
// was less what the band's rows grew and their new line pointers; it only shrinks, so a row that
// does not fit free on its own never will. When no row left fits free on its own, the rest are one
// last band: they will move to another page whatever the order.
func planCoinBands(free int, rows []coinBandRow, bands []int) []int {
	if cap(bands) < len(rows) {
		bands = make([]int, len(rows))
	}

	bands = bands[:len(rows)]
	for i := range bands {
		bands[i] = coinNoBand
	}

	for band, left := 0, len(rows); left > 0; band++ {
		anyFits := false

		for i, r := range rows {
			if bands[i] == coinNoBand && coinBandCost(r) <= free {
				anyFits = true
				break
			}
		}

		if !anyFits {
			for i := range bands {
				if bands[i] == coinNoBand {
					bands[i] = band
				}
			}

			return bands
		}

		room, grown := free, 0

		for i, r := range rows {
			if bands[i] != coinNoBand || coinBandCost(r) > room {
				continue
			}

			room -= coinBandCost(r)
			grown += coinAlign8(r.new) - coinAlign8(r.old) + linePointerSize
			bands[i] = band
			left--
		}

		free -= grown
	}

	return bands
}

// coinWrite is one row a band writes: its address, its txid and its position.
type coinWrite struct {
	txid     chainhash.Hash
	position int64
	block    uint32
	offset   uint16
	band     uint16
}

// coinRange is the pages from (inclusive) to (exclusive) of a partition, with the rows of them to
// write once read, and how many rows each band takes.
type coinRange struct {
	from, to int64
	rows     []coinWrite
	bands    []int
}

// coinPageRow is a row of the page being read that is to be written.
type coinPageRow struct {
	write coinWrite
	size  coinBandRow
}

// coinProgress prints a partition's progress about every coinProgressEvery, from whichever writer
// reports, and keeps the counts for its final line.
type coinProgress struct {
	mu          sync.Mutex
	out         io.Writer
	leaf        int16
	totalPages  int64
	started     time.Time
	lastPrinted time.Time
	pages       int64
	written     int64
	unnumbered  int64
	example     chainhash.Hash // one output without a position, once noPosition has run
	hasExample  bool
}

func (p *coinProgress) add(pages, written, unnumbered int64) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.pages += pages
	p.written += written
	p.unnumbered += unnumbered

	if now := time.Now(); now.Sub(p.lastPrinted) >= coinProgressEvery {
		p.lastPrinted = now
		_, _ = fmt.Fprintf(p.out, "coins: partition %d: %d of %d pages, %d outputs written, %s\n", p.leaf, p.pages, p.totalPages, p.written, now.Sub(p.started).Round(time.Second))
	}
}

// noPosition keeps txid as the example of an output that has no position, unless it holds one.
func (p *coinProgress) noPosition(txid chainhash.Hash) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if !p.hasExample {
		p.example, p.hasExample = txid, true
	}
}

// missing is how many outputs of the partition have no position and are in no source, and the
// transaction of one of them.
func (p *coinProgress) missing() (int64, chainhash.Hash) {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.unnumbered, p.example
}

func (p *coinProgress) finish(transactions int) {
	p.mu.Lock()
	defer p.mu.Unlock()

	_, _ = fmt.Fprintf(p.out, "coins: partition %d: %d transactions, %d outputs written, %d outputs without a position, %s\n",
		p.leaf, transactions, p.written, p.unnumbered, time.Since(p.started).Round(time.Second))
}

// writeLeafCoins writes one partition's outputs with writers connections of the pool, beside the
// step's own conn, which reads the partition's size. While the writers run, a goroutine reads the
// free disk every coinDiskCheckEvery, when the pool has a connection beside the step's and the writers' for the
// read, and stops the writers with the reason when the disk is low or cannot be read; that
// goroutine has ended when this returns. It returns an error, after writing everything else of the
// partition, when an output has no position and no source names one.
func writeLeafCoins(ctx context.Context, pool *pgxpool.Pool, stepConn *pgxpool.Conn, leaf int16, source CoinSource, opts CoinWriteOptions, tune coinTuning) (int64, error) {
	out := opts.Out

	positions, err := source(ctx, leaf)
	if err != nil {
		return 0, err
	}

	// Safe to skip unread: the scan judged every row of the store and found nothing to write in this
	// partition, and the run's second pass scans every row again.
	if positions.Len() == 0 {
		_, _ = fmt.Fprintf(out, "coins: partition %d: no transaction to write\n", leaf)
		return 0, nil
	}

	partition := pgx.Identifier{fmt.Sprintf("utxo_p%d", leaf)}.Sanitize()

	var pages, blockSize int64
	if err = stepConn.QueryRow(ctx, `SELECT pg_relation_size($1::regclass) / current_setting('block_size')::bigint, current_setting('block_size')::bigint`, partition).Scan(&pages, &blockSize); err != nil {
		return 0, errors.NewStorageError("[utxoset] read the size of partition %d", leaf, err)
	}

	// The source holds the positions of every transaction whose txid falls in the leaf, from every
	// table, so it can be non-empty while the partition holds no page.
	if pages == 0 {
		_, _ = fmt.Fprintf(out, "coins: partition %d: the partition holds no page, so no output to write\n", leaf)
		return 0, nil
	}

	ranges := (pages + tune.pageSpan - 1) / tune.pageSpan
	groups := (ranges + int64(tune.rotation) - 1) / int64(tune.rotation)

	writers := min(int64(tune.writers), int64(pool.Config().MaxConns)-1, groups)

	// The disk read takes a connection from the pool: the step's own and each writer's are held, so
	// it needs one more. With none to spare it would wait for a connection the writers hold.
	watch := int64(pool.Config().MaxConns)-1-writers >= 1
	if !watch {
		_, _ = fmt.Fprintf(out, "coins: partition %d: the pool has no connection to spare for reading the free disk while writing, so it is read only before the partition\n", leaf)
	}

	progress := &coinProgress{out: out, leaf: leaf, totalPages: pages, started: time.Now(), lastPrinted: time.Now()}

	var (
		nextGroup atomic.Int64
		written   atomic.Int64
	)

	// stop ends the writers, and the reader of the free disk, with the reason.
	runCtx, stop := context.WithCancelCause(ctx)
	defer stop(nil)

	g, gctx := errgroup.WithContext(runCtx)

	for range writers {
		g.Go(func() error {
			w := &coinWriter{
				pool: pool, leaf: leaf, partition: partition, positions: positions, blockSize: int(blockSize), pages: pages,
				progress: progress, tune: tune, written: &written,
			}
			return w.run(gctx, &nextGroup, groups)
		})
	}

	watchCtx, endWatch := context.WithCancel(runCtx)
	watched := make(chan struct{})

	if watch {
		go func() {
			defer close(watched)

			watchCoinDisk(watchCtx, opts, leaf, stop)
		}()
	} else {
		close(watched)
	}

	err = g.Wait()

	endWatch()
	<-watched

	// A writer stopped for the disk reports its context's cancellation, and a stop that comes as the
	// last writer ends leaves no writer error at all: either way the reason is the cause.
	if cause := context.Cause(runCtx); cause != nil && ctx.Err() == nil {
		err = cause
	}

	if err != nil {
		return written.Load(), err
	}

	progress.finish(positions.Len())

	if missing, example := progress.missing(); missing > 0 {
		return written.Load(), errors.NewProcessingError("[utxoset] %d unspent outputs of partition %d hold no position and are in no position file, one of them of transaction %s; everything else of the partition was written, no later partition is, and the conversion is not complete",
			missing, leaf, example)
	}

	return written.Load(), nil
}

// watchCoinDisk reads the free disk every coinDiskCheckEvery until ctx ends, and when it is below
// opts.MinFree, or cannot be read, calls stop with the reason and returns. A read that ctx
// interrupts is dropped.
func watchCoinDisk(ctx context.Context, opts CoinWriteOptions, leaf int16, stop context.CancelCauseFunc) {
	ticker := time.NewTicker(coinDiskCheckEvery)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		free, where, err := opts.FreeDisk(ctx)
		if ctx.Err() != nil {
			return
		}

		switch {
		case err != nil:
			stop(errors.NewStorageError("[utxoset] the coin step stopped partway through partition %d because the free disk could not be read; what was written stays, so fix that and run again", leaf, err))
			return
		case free < opts.MinFree:
			stop(errors.NewProcessingError("[utxoset] the coin step stopped partway through partition %d: free disk %d GiB at %s is below %d GiB; what was written stays, so free space and run again",
				leaf, free>>30, where, opts.MinFree>>30))
			return
		}
	}
}

// coinWriter is one connection's share of a partition.
type coinWriter struct {
	pool      *pgxpool.Pool
	conn      *pgxpool.Conn // the writer's own, taken from the pool by run
	leaf      int16
	partition string
	positions CoinPositions
	blockSize int
	pages     int64
	progress  *coinProgress
	tune      coinTuning
	written   *atomic.Int64

	prepared []string
	page     []coinPageRow
	sizes    []coinBandRow
	bandOf   []int
}

// run takes groups of ranges from nextGroup until none is left.
func (w *coinWriter) run(ctx context.Context, nextGroup *atomic.Int64, groups int64) (err error) {
	conn, aErr := w.pool.Acquire(ctx)
	if aErr != nil {
		return errors.NewStorageError("[utxoset] acquire a coin writer's connection", aErr)
	}

	defer conn.Release()

	w.conn = conn

	// Before the connection goes back to the pool, its statements are deallocated and its settings
	// reset, and a connection where that fails is closed.
	defer func() {
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()

		w.cleanUp(cleanCtx)
	}()

	if err = w.prepare(ctx); err != nil {
		return err
	}

	for {
		group := nextGroup.Add(1) - 1
		if group >= groups {
			return nil
		}

		if err = ctx.Err(); err != nil {
			return err
		}

		if err = w.writeGroup(ctx, group); err != nil {
			return err
		}
	}
}

// prepare sets the connection's planner settings, prepares the two statements by name and checks
// that each is planned as a TID range scan of its partition.
func (w *coinWriter) prepare(ctx context.Context) error {
	for _, s := range coinConnSettings {
		if _, err := w.conn.Exec(ctx, "SET "+s.name+" = '"+s.value+"'"); err != nil {
			return errors.NewStorageError("[utxoset] prepare the coin step's connection", err)
		}
	}

	for _, st := range []struct{ name, sql, args string }{
		{laneCoinReadName, fmt.Sprintf(laneCoinReadSQL, w.partition), "'(0,0)'::tid, '(1,0)'::tid"},
		{laneCoinWriteName, fmt.Sprintf(laneCoinWriteSQL, w.partition), "'(0,0)'::tid, '(1,0)'::tid, '{}'::tid[], '{}'::bytea[], '{}'::bigint[]"},
	} {
		if _, err := w.conn.Conn().Prepare(ctx, st.name, st.sql); err != nil {
			return errors.NewStorageError("[utxoset] prepare the coin step's %s statement", st.name, err)
		}

		w.prepared = append(w.prepared, st.name)

		var plan []byte
		if err := w.conn.QueryRow(ctx, "EXPLAIN (FORMAT JSON) EXECUTE "+st.name+"("+st.args+")", pgx.QueryExecModeSimpleProtocol).Scan(&plan); err != nil {
			return errors.NewStorageError("[utxoset] plan the coin step's %s statement", st.name, err)
		}

		if err := checkCoinPlan(plan, w.partition); err != nil {
			return errors.NewProcessingError("[utxoset] the coin step's %s statement is not planned as a TID range scan of %s, so it would not free the pages it reads", st.name, w.partition, err)
		}
	}

	return nil
}

// checkCoinPlan is nil when an EXPLAIN (FORMAT JSON) plan has a TID range scan of partition and no
// sequential, TID or index scan of it and no nested loop. The error holds the plan.
func checkCoinPlan(plan []byte, partition string) error {
	var doc []struct {
		Plan map[string]any `json:"Plan"`
	}

	if err := json.Unmarshal(plan, &doc); err != nil || len(doc) == 0 {
		return errors.NewProcessingError("the plan does not parse: %s", plan, err)
	}

	var (
		rangeScan bool
		bad       string
	)

	var walk func(node map[string]any)

	walk = func(node map[string]any) {
		kind, _ := node["Node Type"].(string)
		relation, _ := node["Relation Name"].(string)
		name := pgx.Identifier{relation}.Sanitize()

		switch {
		case kind == "Tid Range Scan" && name == partition:
			rangeScan = true
		case kind == "Nested Loop", name == partition && (kind == "Seq Scan" || kind == "Tid Scan" || kind == "Index Scan"):
			bad = kind
		}

		children, _ := node["Plans"].([]any)
		for _, c := range children {
			if child, ok := c.(map[string]any); ok {
				walk(child)
			}
		}
	}

	walk(doc[0].Plan)

	if rangeScan && bad == "" {
		return nil
	}

	var compact bytes.Buffer
	if err := json.Compact(&compact, plan); err != nil {
		compact.Reset()
		compact.Write(plan)
	}

	reason := "it has no Tid Range Scan of the partition"
	if bad != "" {
		reason = "it has a " + bad
	}

	return errors.NewProcessingError("%s; plan: %s", reason, compact.String())
}

// cleanUp deallocates the statements the writer prepared and resets its settings, and closes the
// connection when either fails, so the pool never gets one back with them still set.
func (w *coinWriter) cleanUp(ctx context.Context) {
	failed := false

	for _, name := range w.prepared {
		if err := w.conn.Conn().Deallocate(ctx, name); err != nil {
			failed = true
		}
	}

	resets := make([]string, 0, len(coinConnSettings))
	for _, s := range coinConnSettings {
		resets = append(resets, "RESET "+s.name)
	}

	if _, err := w.conn.Exec(ctx, strings.Join(resets, "; ")); err != nil {
		failed = true
	}

	if failed {
		_ = w.conn.Conn().Close(ctx)
	}
}

// writeGroup reads, plans and writes the first band of each range of a group in turn, then each
// range's next band in turn, so no page gets its next band until the other ranges have had theirs.
func (w *coinWriter) writeGroup(ctx context.Context, group int64) error {
	first := group * int64(w.tune.rotation)
	ranges := make([]*coinRange, 0, w.tune.rotation)

	for i := range int64(w.tune.rotation) {
		from := (first + i) * w.tune.pageSpan
		if from >= w.pages {
			break
		}

		ranges = append(ranges, &coinRange{from: from, to: min(from+w.tune.pageSpan, w.pages)})
	}

	for _, r := range ranges {
		if err := w.readRange(ctx, r); err != nil {
			return err
		}

		if w.tune.afterRead != nil {
			if err := w.tune.afterRead(ctx, w.leaf, r.from); err != nil {
				return err
			}
		}

		if err := w.writeBand(ctx, r, 0); err != nil {
			return err
		}
	}

	for band := 1; ; band++ {
		more := false

		for _, r := range ranges {
			if band >= len(r.bands) {
				continue
			}

			more = true

			if err := w.writeBand(ctx, r, band); err != nil {
				return err
			}
		}

		if !more {
			return nil
		}
	}
}

// readRange reads every visible row of a range (R) and plans the bands of each page (P).
func (w *coinWriter) readRange(ctx context.Context, r *coinRange) error {
	rows, err := w.conn.Query(ctx, laneCoinReadName, pgtype.TID{BlockNumber: uint32(r.from), Valid: true}, pgtype.TID{BlockNumber: uint32(r.to), Valid: true}) //nolint:gosec // a page number is below 2^32
	if err != nil {
		return errors.NewStorageError("[utxoset] read partition %d pages %d to %d", w.leaf, r.from, r.to, err)
	}

	defer rows.Close()

	var (
		tid          pgtype.TID
		txid         pgtype.DriverBytes
		position     pgtype.Int8
		scriptSize   int32
		overrideSize int32
		block        uint32
		used         int
		unnumbered   int64
	)

	w.page = w.page[:0]

	// flush plans the page read so far, from the room its rows leave.
	flush := func() {
		w.planPage(r, w.blockSize-heapPageHeaderSize-used)
		w.page, used = w.page[:0], 0
	}

	for rows.Next() {
		if err = rows.Scan(&tid, &txid, &position, &scriptSize, &overrideSize); err != nil {
			return errors.NewStorageError("[utxoset] read partition %d pages %d to %d", w.leaf, r.from, r.to, err)
		}

		if len(txid) != chainhash.HashSize {
			return errors.NewProcessingError("[utxoset] partition %d has a row with a txid of %d bytes", w.leaf, len(txid))
		}

		if used > 0 && tid.BlockNumber != block {
			flush()
		}

		block = tid.BlockNumber
		size := coinRowSize(int(scriptSize), int(overrideSize), position.Valid)
		used += coinAlign8(size) + linePointerSize

		if position.Valid {
			continue
		}

		var id chainhash.Hash

		copy(id[:], txid)

		pos, ok := w.positions.Position(id)
		if !ok {
			if unnumbered++; unnumbered == 1 {
				w.progress.noPosition(id)
			}

			continue
		}

		if err = lane.CheckPosition(pos); err != nil {
			return errors.NewProcessingError("[utxoset] position of %s", id, err)
		}

		w.page = append(w.page, coinPageRow{
			write: coinWrite{txid: id, position: lane.ToSigned(pos), block: tid.BlockNumber, offset: tid.OffsetNumber},
			size:  coinBandRow{old: size, new: coinRowSize(int(scriptSize), int(overrideSize), true)},
		})
	}

	if err = rows.Err(); err != nil {
		return errors.NewStorageError("[utxoset] read partition %d pages %d to %d", w.leaf, r.from, r.to, err)
	}

	if used > 0 {
		flush()
	}

	w.progress.add(0, 0, unnumbered)

	return nil
}

// planPage appends the rows of the page just read to the range, each with its band, in the order
// the page lists them.
func (w *coinWriter) planPage(r *coinRange, free int) {
	if len(w.page) == 0 {
		return
	}

	w.sizes = w.sizes[:0]
	for _, row := range w.page {
		w.sizes = append(w.sizes, row.size)
	}

	w.bandOf = planCoinBands(free, w.sizes, w.bandOf)

	for i, row := range w.page {
		band := w.bandOf[i]

		row.write.band = uint16(band) //nolint:gosec // a page holds fewer than 65,536 rows
		r.rows = append(r.rows, row.write)

		for len(r.bands) <= band {
			r.bands = append(r.bands, 0)
		}

		r.bands[band]++
	}
}

// writeBand writes the rows of band of a range (W), and drops the range's rows after its last.
func (w *coinWriter) writeBand(ctx context.Context, r *coinRange, band int) error {
	var written int64

	if band < len(r.bands) {
		n := r.bands[band]
		tids := make([]pgtype.TID, 0, n)
		txids := make([][]byte, 0, n)
		positions := make([]int64, 0, n)

		for i := range r.rows {
			row := &r.rows[i]
			if int(row.band) != band {
				continue
			}

			tids = append(tids, pgtype.TID{BlockNumber: row.block, OffsetNumber: row.offset, Valid: true})
			txids = append(txids, row.txid[:])
			positions = append(positions, row.position)
		}

		tag, err := w.conn.Exec(ctx, laneCoinWriteName, pgtype.TID{BlockNumber: uint32(r.from), Valid: true}, pgtype.TID{BlockNumber: uint32(r.to), Valid: true}, tids, txids, positions) //nolint:gosec // a page number is below 2^32
		if err != nil {
			return errors.NewStorageError("[utxoset] write positions to partition %d pages %d to %d", w.leaf, r.from, r.to, err)
		}

		if tag.RowsAffected() != int64(len(tids)) {
			return errors.NewProcessingError("[utxoset] the coin step wrote %d outputs of partition %d pages %d to %d band %d and meant to write %d; a row changed since it was read, so nothing more is written",
				tag.RowsAffected(), w.leaf, r.from, r.to, band, len(tids))
		}

		written = tag.RowsAffected()
		w.written.Add(written)
	}

	pages := int64(0)

	if band+1 >= len(r.bands) {
		pages = r.to - r.from
		r.rows = nil
	}

	w.progress.add(pages, written, 0)

	if band < len(r.bands) && w.tune.afterBand != nil {
		return w.tune.afterBand(ctx)
	}

	return nil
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

	_, _ = fmt.Fprintf(out, "coins: max_wal_size lowered from %s to %s for this step; a run killed outright leaves it lowered, and the next run of this command puts it back; to put it back by hand run %s, then SELECT pg_reload_conf()\n",
		setting, laneCoinWalSize, walPutBackSQL(setting, fromAlter))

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

// walPutBackSQL is the statement that puts max_wal_size back to setting, or resets it when the
// setting did not come from ALTER SYSTEM.
func walPutBackSQL(setting string, fromAlter bool) string {
	if fromAlter {
		return `ALTER SYSTEM SET max_wal_size = '` + strings.ReplaceAll(setting, "'", "''") + `'`
	}

	return `ALTER SYSTEM RESET max_wal_size`
}

// putBackWalSize sets max_wal_size back to setting, or resets it when the setting did not come from
// ALTER SYSTEM, then forgets the record.
func putBackWalSize(ctx context.Context, conn *pgxpool.Conn, setting string, fromAlter bool, out io.Writer) error {
	if _, err := conn.Exec(ctx, walPutBackSQL(setting, fromAlter)); err != nil {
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
// database's files are. It reads current_setting('data_directory'), which the server shows only to a
// superuser or a member of pg_read_all_settings, whatever max_wal_size is.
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
