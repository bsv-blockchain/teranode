package utxoset

import (
	"context"
	"net/url"
	"slices"
	"strings"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lane/audit"
	"github.com/jackc/pgx/v5/pgxpool"
)

// LaneAuditTables are the tables AuditLaneCoverage can read: the three that hold a transaction's
// record with its own position and parent copy, then the unspent outputs and the spend journal,
// which hold a coin's copy of its creator's position. The last two are read as one count each.
var LaneAuditTables = []string{"tx_mined", "tx_ident", "preserved_parent", "utxo", "spend_journal"}

// laneAuditProgressRows is how many rows of a table pass between two progress calls.
const laneAuditProgressRows = 1_000_000

// OpenLaneAuditPool opens a pool on the store's database in which every transaction is read only,
// so the server refuses any write the audit could make. It runs none of the schema steps New runs.
func OpenLaneAuditPool(ctx context.Context, storeURL *url.URL) (*pgxpool.Pool, error) {
	cfg, _, err := poolConfig(storeURL)
	if err != nil {
		return nil, err
	}

	cfg.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
	cfg.ConnConfig.RuntimeParams["jit"] = "off"
	cfg.MaxConns = 2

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

// AuditLaneCoverage reads tables, a subset of LaneAuditTables, and tallies their lane positions
// against chain. It writes nothing. Stop teranode first, so the counts are of one state. progress,
// if set, is called every million rows of a record table and after each table.
func AuditLaneCoverage(ctx context.Context, pool *pgxpool.Pool, chain *audit.Chain, tables []string, progress func(table string, rows int64)) (*audit.Tally, error) {
	tally := audit.NewTally(chain)

	for _, table := range tables {
		if !slices.Contains(LaneAuditTables, table) {
			return tally, errors.NewInvalidArgumentError("[utxoset] %q is not one of %s", table, strings.Join(LaneAuditTables, ", "))
		}

		hasLane, err := schemaHas(ctx, pool, table, "lane_position")
		if err != nil {
			return tally, err
		}

		if !hasLane {
			return tally, errors.NewProcessingError("[utxoset] %s has no lane_position column: the store's lane columns are not installed", table)
		}

		var rows int64

		switch table {
		case "tx_mined", "preserved_parent":
			rows, err = auditRecordTable(ctx, pool, tally, table, "ARRAY[r.block_id]", progress)
		case "tx_ident":
			// An identity row stays after its transaction is mined, and names no block itself:
			// its blocks are those of its tx_mined rows.
			rows, err = auditRecordTable(ctx, pool, tally, table,
				"(SELECT array_agg(m.block_id) FROM tx_mined m WHERE m.txid = r.txid)", progress)
		case "utxo":
			rows, err = auditCoinTable(ctx, pool, tally, table, audit.CoinWithPosition, audit.CoinWithoutPosition, audit.CoinInvalid)
		default: // spend_journal
			rows, err = auditCoinTable(ctx, pool, tally, table, audit.JournalWithPosition, audit.JournalWithoutPosition, audit.JournalInvalid)
		}

		if err != nil {
			return tally, err
		}

		if progress != nil {
			progress(table, rows)
		}
	}

	return tally, nil
}

// auditRecordTable tallies each row r of a table holding transaction records. blocks is the
// expression for the IDs of the blocks the row is mined in, NULL for none.
func auditRecordTable(ctx context.Context, pool *pgxpool.Pool, tally *audit.Tally, table, blocks string, progress func(string, int64)) (int64, error) {
	rows, err := pool.Query(ctx, `SELECT `+blocks+`, r.flags, r.lane_position, r.parent_lane_positions FROM `+table+` r`)
	if err != nil {
		return 0, errors.NewStorageError("[utxoset] read %s", table, err)
	}

	defer rows.Close()

	var n int64

	for rows.Next() {
		var (
			blockIDs []int32
			flags    int16
			own      *int64
			parents  []byte
		)

		if err = rows.Scan(&blockIDs, &flags, &own, &parents); err != nil {
			return n, errors.NewStorageError("[utxoset] read a %s row", table, err)
		}

		coinbase := flags&FlagCoinbase != 0

		record := audit.Record{Kind: "utxoset " + table, Coinbase: coinbase, Parents: parentCopy(coinbase, parents)}

		if own != nil {
			record.Own = lane.FromSigned(*own)
		}

		for _, id := range blockIDs {
			record.BlockIDs = append(record.BlockIDs, uint32(id)) //nolint:gosec // block IDs are stored from uint32
		}

		tally.Add(record)

		n++
		if progress != nil && n%laneAuditProgressRows == 0 {
			progress(table, n)
		}
	}

	if err = rows.Err(); err != nil {
		return n, errors.NewStorageError("[utxoset] read %s", table, err)
	}

	return n, nil
}

// parentCopy judges a row's parent_lane_positions: eight bytes per distinct parent, each a valid
// position. The audit does not read tx_inpoints, so it cannot check the count against the parents.
func parentCopy(coinbase bool, b []byte) audit.Count {
	switch {
	case coinbase:
		return audit.ParentsNotApplicable
	case b == nil:
		return audit.ParentsMissing
	case len(b) == 0 || len(b)%lane.PositionSize != 0:
		return audit.ParentsMalformed
	}

	if _, _, err := lane.ReadPositions(b, len(b)/lane.PositionSize); err != nil {
		return audit.ParentsMalformed
	}

	return audit.ParentsPresent
}

// auditCoinTable counts a coin table's rows with a valid position, without one, and with a value
// that is not a valid position, in one pass on the server.
func auditCoinTable(ctx context.Context, pool *pgxpool.Pool, tally *audit.Tally, table string, with, without, invalid audit.Count) (int64, error) {
	var total, present, bad int64

	err := pool.QueryRow(ctx, `SELECT count(*), count(lane_position), count(*) FILTER (WHERE lane_position & $1 = 0) FROM `+table,
		lane.ToSigned(lane.MaxPosition)).Scan(&total, &present, &bad)
	if err != nil {
		return 0, errors.NewStorageError("[utxoset] count %s", table, err)
	}

	tally.Inc(with, present-bad)
	tally.Inc(without, total-present)
	tally.Inc(invalid, bad)

	return total, nil
}
