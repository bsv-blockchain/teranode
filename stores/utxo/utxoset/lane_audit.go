package utxoset

import (
	"context"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"sync"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lane/audit"
	"github.com/bsv-blockchain/teranode/util/lane/backfill"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"
)

// LaneAuditTables are the tables AuditLaneCoverage can read: the three that hold a transaction's
// record with its own position and parent copy, then the unspent outputs and the spend journal,
// which hold a coin's copy of its creator's position.
var LaneAuditTables = []string{"tx_mined", "tx_ident", "preserved_parent", "utxo", "spend_journal"}

// laneAuditCoinTables are the LaneAuditTables that hold coins, not transaction records.
var laneAuditCoinTables = []string{"utxo", "spend_journal"}

// laneAuditLockTimeout bounds each lock wait of the audit pool's sessions.
const laneAuditLockTimeout = "10s"

// laneAuditProgressRows is how many rows of a table pass between two progress calls. It is also how
// many rows a reader of a coin table tallies before it merges its tally into the table's.
const laneAuditProgressRows = 1_000_000

// laneAuditCoinReaders is how many connections read the utxo table at once: each reads half of one
// of its leaf partitions.
const laneAuditCoinReaders = 16

// OpenLaneAuditPool opens a pool on the store's database in which every transaction is read only,
// so the server refuses any write the audit could make. It runs none of the schema steps New runs.
// A lock wait is bounded: a sampled parent lookup that queued behind another session's lock
// request, itself queued behind a scan, would otherwise wait for ever.
func OpenLaneAuditPool(ctx context.Context, storeURL *url.URL) (*pgxpool.Pool, error) {
	cfg, _, err := poolConfig(storeURL)
	if err != nil {
		return nil, err
	}

	cfg.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
	cfg.ConnConfig.RuntimeParams["jit"] = "off"
	cfg.ConnConfig.RuntimeParams["lock_timeout"] = laneAuditLockTimeout
	cfg.MaxConns = laneAuditCoinReaders

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, errors.NewStorageError("[utxoset] open the audit pool", err)
	}

	if err = pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, errors.NewStorageError("[utxoset] reach the database", err)
	}

	return pool, nil
}

// CheckLaneAuditTables refuses a table list AuditLaneCoverage would refuse by name: a table not in
// LaneAuditTables, or one listed twice.
func CheckLaneAuditTables(tables []string) error {
	for i, table := range tables {
		if !slices.Contains(LaneAuditTables, table) {
			return errors.NewInvalidArgumentError("[utxoset] %q is not one of %s", table, strings.Join(LaneAuditTables, ", "))
		}

		if slices.Contains(tables[:i], table) {
			return errors.NewInvalidArgumentError("[utxoset] %s is listed twice, which would count it twice", table)
		}
	}

	return nil
}

// CheckLaneAuditColumns refuses a store missing a lane column AuditLaneCoverage reads from one of
// tables: lane_position on each, and parent_lane_positions on the record tables. AuditLaneCoverage
// runs it before it reads any table; a caller can run it before anything else is opened.
func CheckLaneAuditColumns(ctx context.Context, pool *pgxpool.Pool, tables []string) error {
	for _, table := range tables {
		columns := []string{"lane_position"}
		if !slices.Contains(laneAuditCoinTables, table) {
			columns = append(columns, "parent_lane_positions")
		}

		for _, column := range columns {
			found, err := schemaHas(ctx, pool, table, column)
			if err != nil {
				return err
			}

			if !found {
				return errors.NewProcessingError("[utxoset] %s has no %s column: the store's lane columns are not installed (prepare-lane-schema installs them)", table, column)
			}
		}
	}

	return nil
}

// AuditLaneCoverage reads tables, a subset of LaneAuditTables, and tallies their lane positions
// against chain. It writes nothing to the store. Stop teranode first, so the counts are of one
// state. progress, if set, is called every million rows of a table and after each table; the rows
// it is given are the table's running total, and two calls never run at once.
//
// numbering, when set, gets every row as a copy of its transaction, and once every table is read
// each transaction that takes a backfill position, judged from all its copies. It needs every table,
// since a transaction's copies can sit in any of them. A coin names no subtree, so each block is one
// subtree for numbering, in txid order.
func AuditLaneCoverage(ctx context.Context, pool *pgxpool.Pool, chain *audit.Chain, tables []string, parentSamples int, numbering *backfill.SourceIndex, progress func(table string, rows int64)) (*audit.Tally, error) {
	return auditLaneCoverage(ctx, pool, chain, tables, parentSamples, numbering, progress, laneAuditProgressRows)
}

// auditLaneCoverage is AuditLaneCoverage with the rows a coin reader tallies before it merges its
// tally into the table's.
func auditLaneCoverage(ctx context.Context, pool *pgxpool.Pool, chain *audit.Chain, tables []string, parentSamples int, numbering *backfill.SourceIndex, progress func(table string, rows int64), mergeRows int64) (*audit.Tally, error) {
	tally := audit.NewTally(chain)
	// The conversion's scan builds a numbering index, and an audit of a store with a recorded
	// conversion segment checks the segments (chain.Namespace): both judge the store as one whose
	// conversion writes positions. An audit of a store never converted keeps its verdict as it stands.
	tally.ConversionWrites = numbering != nil || chain.Namespace != nil

	if err := CheckLaneAuditTables(tables); err != nil {
		return tally, err
	}

	if numbering != nil && len(tables) != len(LaneAuditTables) {
		return tally, errors.NewInvalidArgumentError("[utxoset] numbering reads every copy of a transaction, so it needs all of %s", strings.Join(LaneAuditTables, ", "))
	}

	var number *backfill.IndexWriter
	if numbering != nil {
		number = numbering.Writer()
		defer func() { _ = number.Close() }()
	}

	if err := CheckLaneAuditColumns(ctx, pool, tables); err != nil {
		return tally, err
	}

	samples := audit.NewSampler(parentSamples)

	for _, table := range tables {
		var (
			rows int64
			err  error
		)

		switch table {
		case "tx_mined", "preserved_parent":
			rows, err = auditRecordTable(ctx, pool, tally, samples, number, table, "ARRAY[r.block_id]", progress)
		case "tx_ident":
			// An identity row stays after its transaction is mined, and names no block itself:
			// its blocks are those of its tx_mined rows.
			rows, err = auditRecordTable(ctx, pool, tally, samples, number, table, "b.ids", progress)
		case "utxo":
			rows, err = auditCoinTable(ctx, pool, chain, tally, numbering, table, audit.CoinWithPosition, audit.CoinWithoutPosition, audit.CoinInvalid, mergeRows, progress)
		default: // spend_journal
			rows, err = auditCoinTable(ctx, pool, chain, tally, numbering, table, audit.JournalWithPosition, audit.JournalWithoutPosition, audit.JournalInvalid, mergeRows, progress)
		}

		if err != nil {
			return tally, err
		}

		if progress != nil {
			progress(table, rows)
		}
	}

	if numbering == nil {
		return tally, nil
	}

	if err := number.Close(); err != nil {
		return tally, err
	}

	return tally, numbering.Resolve(ctx, chain, tally.CountNumbering)
}

// auditRecordTable tallies each row r of a table holding transaction records. blocks is the
// expression for the IDs of the blocks the row is mined in, NULL for none. A row's parent copy is
// counted against the distinct parents its tx_inpoints lists; the first rows samples allows have
// each entry checked against the parent's own position as well.
func auditRecordTable(ctx context.Context, pool *pgxpool.Pool, tally *audit.Tally, samples *audit.Sampler, number *backfill.IndexWriter, table, blocks string, progress func(string, int64)) (int64, error) {
	// An identity row names no block of its own; a containment or preserved row names one, and
	// its height, which places a seed's row at block ID 0.
	identity := table == "tx_ident"

	height, from := "r.mined_height", table+" r"
	if identity {
		// Its blocks are its tx_mined rows', and a seeded one's height (block ID 0) is its row's,
		// read in one probe of tx_mined per identity row.
		height = "COALESCE(b.seeded, 0)"
		from += ` LEFT JOIN LATERAL (SELECT array_agg(m.block_id) AS ids, max(m.mined_height) FILTER (WHERE m.block_id = 0) AS seeded
    FROM tx_mined m WHERE m.txid = r.txid) b ON true`
	}

	rows, err := pool.Query(ctx, `SELECT `+blocks+`, `+height+`, r.flags, r.lane_position, r.parent_lane_positions, r.txid, r.tx_inpoints FROM `+from)
	if err != nil {
		return 0, errors.NewStorageError("[utxoset] read %s", table, err)
	}

	defer rows.Close()

	var (
		n int64

		// otherBlocks holds coinbase records whose position names none of the row's blocks. A
		// duplicate coinbase has one row per block, each with the first block's position, so each is
		// judged against every block tx_mined and preserved_parent list for its txid once the scan
		// is done. A position naming none of those is still a fault.
		otherBlocks []pendingCoinbase
	)

	for rows.Next() {
		var (
			blockIDs []int32
			mined    int32
			flags    int16
			own      *int64
			parents  []byte
			txid     []byte
			inpoints []byte
		)

		if err = rows.Scan(&blockIDs, &mined, &flags, &own, &parents, &txid, &inpoints); err != nil {
			return n, errors.NewStorageError("[utxoset] read a %s row", table, err)
		}

		coinbase := flags&FlagCoinbase != 0

		copyCount, entries := parentCopy(coinbase, parents)
		if copyCount == audit.ParentsMissing && inpoints == nil {
			// Written below the checkpoint: no inpoints, so no copy can be built from them.
			copyCount = audit.ParentsNoInputs
		}
		if copyCount == audit.ParentsMissing && slices.Contains(blockIDs, 0) && listsNoParents(inpoints) {
			// A seeded record (block ID 0) has no inputs, so its inpoints list no parent and no copy
			// can be built. A record that is not seeded and lists none is damaged, and stays missing.
			copyCount = audit.ParentsSeededNoInputs
		}
		if copyCount == audit.ParentsPresent {
			copyCount = tally.ParentCopyCount(entries)
		}

		if copyCount == audit.ParentsPresent {
			if copyCount, err = countParents(ctx, pool, tally, samples, txid, entries, inpoints); err != nil {
				return n, err
			}
		}

		record := audit.Record{Kind: "utxoset " + table, Coinbase: coinbase, Parents: copyCount}
		record.Height = uint32(mined) //nolint:gosec // stored from uint32

		if own != nil {
			record.Own = lane.FromSigned(*own)
		}

		record.BlockIDs = blockIDList(blockIDs)

		// Only the conversion repairs rows, so only its scan, which numbers, notes what to repair.
		switch {
		case number == nil, len(record.BlockIDs) != 1:
		case table == "tx_mined":
			tally.RepairFromRecord(record.BlockIDs[0], record.Own)
		case table == "preserved_parent":
			tally.RepairFromPreserved(record.BlockIDs[0], record.Own)
		}

		if number != nil {
			c := backfill.Copy{Identity: identity, Coinbase: coinbase, Own: record.Own}
			if !identity && len(record.BlockIDs) == 1 {
				c.Mined, c.BlockID, c.Height = true, record.BlockIDs[0], uint32(mined) //nolint:gosec // stored from uint32
			}

			if err = addCopy(number, txid, c); err != nil {
				return n, err
			}
		}

		if coinbase && inCoinbaseLane(record.Own) && !namesOneOf(record.Own, record.BlockIDs) {
			otherBlocks = append(otherBlocks, pendingCoinbase{record: record, txid: txid})
		} else {
			tally.Add(record)
		}

		n++
		if progress != nil && n%laneAuditProgressRows == 0 {
			progress(table, n)
		}
	}

	if err = rows.Err(); err != nil {
		return n, errors.NewStorageError("[utxoset] read %s", table, err)
	}

	rows.Close()

	for _, p := range otherBlocks {
		var blockIDs []int32

		if err = pool.QueryRow(ctx, laneAuditTxBlocksSQL, p.txid).Scan(&blockIDs); err != nil {
			return n, errors.NewStorageError("[utxoset] read the blocks of a coinbase in %s", table, err)
		}

		if len(blockIDs) > 0 {
			p.record.BlockIDs = blockIDList(blockIDs)
		}

		tally.Add(p.record)
	}

	return n, nil
}

// laneAuditTxBlocksSQL lists every block a txid has a containment row for.
const laneAuditTxBlocksSQL = `SELECT array_agg(DISTINCT block_id) FROM (
    SELECT block_id FROM tx_mined WHERE txid = $1
    UNION ALL
    SELECT block_id FROM preserved_parent WHERE txid = $1) blocks`

// pendingCoinbase is a coinbase record waiting for the other blocks its txid is listed in.
type pendingCoinbase struct {
	record audit.Record
	txid   []byte
}

func inCoinbaseLane(own uint64) bool {
	l, _ := lane.Unpack(own)
	return lane.Valid(own) && l == lane.CoinbaseLane
}

// namesOneOf reports whether own is the coinbase-lane position of one of blockIDs.
func namesOneOf(own uint64, blockIDs []uint32) bool {
	for _, id := range blockIDs {
		if lane.CoinbasePosition(id) == own {
			return true
		}
	}

	return false
}

func blockIDList(ids []int32) []uint32 {
	out := make([]uint32, 0, len(ids))
	for _, id := range ids {
		out = append(out, uint32(id)) //nolint:gosec // block IDs are stored from uint32
	}

	return out
}

// parentCopy judges a row's parent_lane_positions by itself: eight bytes per entry, each a valid
// position. It returns the entries; their count is checked against the parents afterwards.
func parentCopy(coinbase bool, b []byte) (audit.Count, []uint64) {
	switch {
	case coinbase:
		return audit.ParentsNotApplicable, nil
	case b == nil:
		return audit.ParentsMissing, nil
	case len(b) == 0 || len(b)%lane.PositionSize != 0:
		return audit.ParentsMalformed, nil
	}

	entries, _, err := lane.ReadPositions(b, len(b)/lane.PositionSize)
	if err != nil {
		return audit.ParentsMalformed, nil
	}

	return audit.ParentsPresent, entries
}

// listsNoParents reports inpoints that decode and name no parent.
func listsNoParents(inpoints []byte) bool {
	if inpoints == nil {
		return false
	}

	decoded, err := subtree.NewTxInpointsFromBytes(inpoints)

	return err == nil && len(decoded.GetParentTxHashes()) == 0
}

// countParents judges a parent copy whose entries are valid against the distinct parents the row's
// tx_inpoints lists, and checks each entry of a sampled copy against its parent's own position.
// A row the block path wrote has no tx_inpoints, so its parents cannot be counted.
func countParents(ctx context.Context, pool *pgxpool.Pool, tally *audit.Tally, samples *audit.Sampler, txid []byte, entries []uint64, inpoints []byte) (audit.Count, error) {
	if inpoints == nil {
		return audit.ParentsUncounted, nil
	}

	decoded, err := subtree.NewTxInpointsFromBytes(inpoints)
	if err != nil {
		return audit.ParentsMalformed, nil
	}

	parents := decoded.GetParentTxHashes()

	result := audit.ParentCopy(len(entries), len(parents), true)
	if result != audit.ParentsPresent || !samples.Take() {
		return result, nil
	}

	sample, err := audit.JudgeParentSample(tally, entries, func(i int) ([]uint64, error) {
		var held []int64

		txid := parents[i][:]
		if err := pool.QueryRow(ctx, inline(laneAuditOwnPositionsSQL, lit{2, int64(LeafFor(txid))}), txid, Pack(txid, 0), Pack(txid, ^uint32(0))).Scan(&held); err != nil {
			failed := errors.NewStorageError("[utxoset] read the position of parent %s", parents[i], err)
			if ctx.Err() != nil {
				return nil, failed
			}

			// Counted, as the Aerospike audit counts it, so one lock timeout does not end the run.
			return nil, &audit.ReadError{Err: failed}
		}

		positions := make([]uint64, len(held))
		for j, p := range held {
			positions[j] = lane.FromSigned(p)
		}

		return positions, nil
	})
	if err != nil {
		return "", err
	}

	if sample == audit.ParentsSampleUnread {
		// A lookup that timed out may be queued behind a lock request that waits on this scan's own
		// table lock, so no later record is sampled: each would wait out the same 10 seconds.
		samples.Stop()
	}

	tally.Inc(sample, 1)

	return result, nil
}

// addCopy adds one row to the numbering index as a copy of its transaction.
func addCopy(number *backfill.IndexWriter, txid []byte, c backfill.Copy) error {
	if len(txid) != chainhash.HashSize {
		return errors.NewProcessingError("[utxoset] a row's txid is %d bytes", len(txid))
	}

	return number.AddCopy(chainhash.Hash(txid), c)
}

// laneAuditOwnPositionsSQL lists the own positions a transaction's rows hold: its records, and one
// coin it created, unspent or journalled, for a transaction whose records are gone. Each arm is a
// key lookup: the records by txid, the coins by leaf and the range of their keys, as Delete finds them.
const laneAuditOwnPositionsSQL = `SELECT array_agg(DISTINCT lane_position) FROM (
    SELECT lane_position FROM tx_ident WHERE leaf = $2 AND txid = $1
    UNION ALL
    SELECT lane_position FROM tx_mined WHERE txid = $1
    UNION ALL
    SELECT lane_position FROM preserved_parent WHERE txid = $1
    UNION ALL
    (SELECT lane_position FROM utxo
      WHERE leaf = $2 AND ukey >= $3 AND ukey <= $4 AND txid = $1 AND lane_position IS NOT NULL LIMIT 1)
    UNION ALL
    (SELECT lane_position FROM spend_journal
      WHERE ukey >= $3 AND ukey <= $4 AND txid = $1 AND lane_position IS NOT NULL LIMIT 1)) held
  WHERE lane_position IS NOT NULL`

// auditCoinTable counts a coin table's rows with a valid position, without one, and with a value
// that is not a valid position, and queues each valid one against the block it names. The stamp
// writes that block onto the coins when it deletes the creator's identity row; once the creator's
// tx_mined partition is dropped too, the coins may hold the only copy of its position the store
// keeps (preserved_parent can keep another).
//
// Table utxo is read by laneAuditCoinReaders readers at once, each over half a leaf partition;
// spend_journal by one. Each reader tallies into a tally of its own, which it merges into tally,
// under a mutex, every mergeRows rows and when it ends. chain is the one tally checks against.
func auditCoinTable(ctx context.Context, pool *pgxpool.Pool, chain *audit.Chain, tally *audit.Tally, numbering *backfill.SourceIndex, table string, with, without, invalid audit.Count, mergeRows int64, progress func(string, int64)) (int64, error) {
	from := []string{table}

	if table == "utxo" {
		var err error

		if from, err = laneAuditUtxoRanges(ctx, pool); err != nil {
			return 0, err
		}
	}

	fold := &coinFold{
		into: tally, newTally: func() *audit.Tally {
			part := audit.NewTally(chain)
			part.ConversionWrites = tally.ConversionWrites

			return part
		},
		table: table, with: with, without: without, invalid: invalid, progress: progress,
	}

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(laneAuditCoinReaders)

	for _, source := range from {
		g.Go(func() error { return auditCoinRows(gctx, pool, fold, numbering, source, mergeRows) })
	}

	err := g.Wait()

	return fold.rows, err
}

// laneAuditUtxoPartitionsSQL lists each leaf partition of utxo with its size in pages, from the catalog.
const laneAuditUtxoPartitionsSQL = `SELECT relid::regclass::text, pg_relation_size(relid) / current_setting('block_size')::bigint
	FROM pg_partition_tree('utxo') WHERE isleaf ORDER BY 1`

// laneAuditUtxoRanges lists what to read of table utxo, one entry per reader, each the text after
// FROM: a leaf partition by its own name, split at half its pages by a ctid bound into two Tid Range
// Scans. The second has no upper bound, so a row past the page count is still read. A partition
// of fewer than two pages is one entry, read whole.
func laneAuditUtxoRanges(ctx context.Context, pool *pgxpool.Pool) ([]string, error) {
	rows, err := pool.Query(ctx, laneAuditUtxoPartitionsSQL)
	if err != nil {
		return nil, errors.NewStorageError("[utxoset] list the partitions of utxo", err)
	}

	defer rows.Close()

	var ranges []string

	for rows.Next() {
		var (
			name  string
			pages int64
		)

		if err = rows.Scan(&name, &pages); err != nil {
			return nil, errors.NewStorageError("[utxoset] read the partitions of utxo", err)
		}

		if pages < 2 {
			ranges = append(ranges, name)
			continue
		}

		half := pages / 2
		ranges = append(ranges, fmt.Sprintf("%s WHERE ctid < '(%d,0)'::tid", name, half), fmt.Sprintf("%s WHERE ctid >= '(%d,0)'::tid", name, half))
	}

	if err = rows.Err(); err != nil {
		return nil, errors.NewStorageError("[utxoset] read the partitions of utxo", err)
	}

	if len(ranges) == 0 {
		return nil, errors.NewProcessingError("[utxoset] utxo has no leaf partitions to read")
	}

	return ranges, nil
}

// coinFold gathers what the readers of one coin table tally. Its mutex also serialises progress.
type coinFold struct {
	mu       sync.Mutex
	into     *audit.Tally
	newTally func() *audit.Tally
	table    string
	rows     int64 // the table's rows merged so far, over every reader
	progress func(string, int64)

	with, without, invalid audit.Count
}

// merge adds a reader's tally, and the n rows it read, present of them with a valid position and bad
// of them with a value that is not one, to the table's. Unless last, it then reports the running total.
func (f *coinFold) merge(part *audit.Tally, n, present, bad int64, last bool) {
	part.Inc(f.with, present)
	part.Inc(f.without, n-present-bad)
	part.Inc(f.invalid, bad)

	f.mu.Lock()
	defer f.mu.Unlock()

	f.into.Merge(part)
	f.rows += n

	if !last && f.progress != nil {
		f.progress(f.table, f.rows)
	}
}

// auditCoinRows reads one statement's coin rows, for the one reader that runs it. It merges its
// tally every mergeRows rows and when it ends, whether or not it failed, so no reader holds a whole
// tally of the blocks it saw to the end. With numbering set it adds each row to the index through a
// writer of its own, which it closes before it returns.
func auditCoinRows(ctx context.Context, pool *pgxpool.Pool, fold *coinFold, numbering *backfill.SourceIndex, from string, mergeRows int64) (err error) {
	var (
		part            = fold.newTally()
		n, present, bad int64 // since the last merge
		number          *backfill.IndexWriter
		lastTxID        chainhash.Hash
		lastCopy        backfill.Copy
		haveLast        bool
		txidColumn      = "NULL::bytea" // numbering needs the creator's txid; a plain audit does not read it
	)

	defer func() { fold.merge(part, n, present, bad, true) }()

	if numbering != nil {
		txidColumn = "txid"
		number = numbering.Writer()

		defer number.CloseInto(&err)
	}

	rows, err := pool.Query(ctx, `SELECT mined_height, block_id, flags, lane_position, `+txidColumn+` FROM `+from)
	if err != nil {
		return errors.NewStorageError("[utxoset] read %s", fold.table, err)
	}

	defer rows.Close()

	for rows.Next() {
		var (
			minedHeight, blockID int32
			flags                int16
			own                  *int64
			txid                 []byte
		)

		if err = rows.Scan(&minedHeight, &blockID, &flags, &own, &txid); err != nil {
			return errors.NewStorageError("[utxoset] read a %s row", fold.table, err)
		}

		if number != nil {
			// A coin names its creator's block once the stamp has run, and no block before it.
			c := backfill.Copy{Coinbase: flags&FlagCoinbase != 0, Mined: minedHeight > 0,
				BlockID: uint32(blockID), Height: uint32(minedHeight)} //nolint:gosec // stored from uint32
			if own != nil {
				c.Own = lane.FromSigned(*own)
			}

			// A transaction's coins that say the same thing add one copy, as the index keeps each
			// distinct copy once. The key is copied: pgx may reuse the bytes it scanned into.
			if len(txid) != chainhash.HashSize || !haveLast || chainhash.Hash(txid) != lastTxID || c != lastCopy {
				if err = addCopy(number, txid, c); err != nil {
					return err
				}

				lastTxID, lastCopy, haveLast = chainhash.Hash(txid), c, true
			}
		}

		switch {
		case own == nil:
		case !lane.Valid(lane.FromSigned(*own)):
			bad++
		default:
			present++

			// The rows check below queues journal rows as well as unspent outputs, so the repair reads
			// both: a creator whose outputs are all spent keeps its position on its journal rows only.
			if minedHeight > 0 && numbering != nil {
				part.RepairFromCoin(uint32(blockID), lane.FromSigned(*own)) //nolint:gosec // block IDs are stored from uint32
			}

			part.AddCoin(uint32(blockID), uint32(minedHeight), minedHeight > 0, flags&FlagCoinbase != 0, lane.FromSigned(*own)) //nolint:gosec // block IDs and heights are stored from uint32
		}

		if n++; n >= mergeRows {
			fold.merge(part, n, present, bad, false)
			part, n, present, bad = fold.newTally(), 0, 0, 0
		}
	}

	if err = rows.Err(); err != nil {
		return errors.NewStorageError("[utxoset] read %s", fold.table, err)
	}

	return nil
}
