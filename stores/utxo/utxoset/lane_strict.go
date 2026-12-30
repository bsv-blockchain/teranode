package utxoset

import (
	"context"
	"strconv"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/jackc/pgx/v5"
)

var (
	_ utxo.LaneStrictStore  = (*Store)(nil)
	_ utxo.SpendLaneChecker = (*Store)(nil)
)

// laneStrict reports whether lane input is strict in this process
// (settings.UtxoStoreSettings.LaneStrict). It is read at each call: the daemon decides it after
// the store has opened. Under strict lane input every spend refuses a parent without a lane
// position (utxo.NewLaneParentMissingError), on every route, and nothing of the spend is written.
func (s *Store) laneStrict() bool {
	return s.settings != nil && s.settings.UtxoStore.LaneStrict()
}

// stopsMinedWrites reports whether this process is at utxostore_laneMigration lanes, where the mined
// write stops and the lane rows say which block mined a transaction. It is read at each call, as
// laneStrict is.
func (s *Store) stopsMinedWrites() bool {
	return s.settings != nil && s.settings.UtxoStore.LaneMigration.StopsMinedWrites()
}

// validLanePosition reports whether a lane_position column holds a valid position (lane.Valid).
func validLanePosition(position *int64) bool {
	return position != nil && lane.Valid(lane.FromSigned(*position))
}

// LaneStrict implements utxo.LaneStrictStore.
func (s *Store) LaneStrict() bool {
	return s.laneStrict()
}

// spendsFailed is the error of a transaction whose spends had failures, failures of n with first
// the first: the strict lane refusal when one input has it, since that is a fault of this node's
// data and not of the transaction, otherwise the UtxoError aggregate callers match on. It wraps a
// pruned-replay refusal (utxo.IsReplayAnswer) in place of first when an input has one, as the
// Aerospike store orders it first (utxo.ReplayRejectionsFirst), so a block path sees the replay.
func spendsFailed(spends []*utxo.Spend, failures, n int, first error) error {
	if laneErr := utxo.FirstLaneParentMissing(spends); laneErr != nil {
		return laneErr
	}

	for _, sp := range spends {
		if sp != nil && utxo.IsReplayAnswer(sp.Err) {
			first = sp.Err

			break
		}
	}

	return errors.NewUtxoError("[utxoset][SpendAndCreate] %d of %d inputs could not be spent", failures, n, first)
}

// spendLanesSQL is the 1-based place in its arrays of the first spend whose coin, live or taken into
// the spend journal by its current spender, holds no valid lane position (lane.Valid).
var spendLanesSQL = refusedSpendLanesSQL + `
 ORDER BY k.n
 LIMIT 1`

// refusedSpendLanesSQL is the 1-based place in its arrays of every spend whose coin, live or taken
// into the spend journal by its current spender, holds no valid lane position (lane.Valid).
var refusedSpendLanesSQL = `SELECT k.n
  FROM unnest($1::uuid[], $2::bytea[]) WITH ORDINALITY AS k(ukey, txid, n)
 WHERE EXISTS (SELECT 1 FROM utxo u
                WHERE u.leaf = (get_byte(k.txid, 0) & 7)::smallint AND u.ukey = k.ukey AND u.txid = k.txid
                  AND (u.lane_position IS NULL OR (u.lane_position & ` + laneMask + `) = 0))
    OR EXISTS (SELECT 1 FROM spend_journal j
                WHERE j.ukey = k.ukey AND j.txid = k.txid
                  AND (j.lane_position IS NULL OR (j.lane_position & ` + laneMask + `) = 0))`

// laneMask is lane.MaxPosition as SQL, the bits of a lane_position that must not all be zero.
var laneMask = strconv.FormatUint(lane.MaxPosition, 10)

// CheckSpendLanes implements utxo.SpendLaneChecker: under strict lane input it refuses the first of
// spends whose coin holds no valid lane position, the check every spend makes of its coin
// (runSpendPlan), so conflict processing can make it before it unspends anything. A database
// without the coin column refuses, as every spend there does.
func (s *Store) CheckSpendLanes(ctx context.Context, spends []*utxo.Spend) error {
	if !s.laneStrict() {
		return nil
	}

	return s.checkSpendLanes(ctx, s.pool, spends)
}

// checkIdentityLanes checks the spends of transactions already stored before a netted chunk.
// Identity-route spends have coin or journal rows. A previously netted mined transaction's spends
// have neither, since the netted write deletes coins without a journal row, so its parents' own
// records are checked instead (storedParentLanesSQL).
func (s *Store) checkIdentityLanes(ctx context.Context, dbTx pgx.Tx, chunk []*netBelowTx, claimed map[string]bool) error {
	var spends, minedSpends []*utxo.Spend

	for _, it := range chunk {
		// A transaction an earlier attempt wrote had its spends checked then.
		if !it.ident && claimed[string(it.txid[:])] || it.writtenBefore() {
			continue
		}

		for _, in := range it.tx.Inputs {
			sp := &utxo.Spend{TxID: in.PreviousTxIDChainHash(), Vout: in.PreviousTxOutIndex}
			spends = append(spends, sp)

			if !it.ident {
				minedSpends = append(minedSpends, sp)
			}
		}
	}

	if err := s.checkSpendLanes(ctx, dbTx, spends); err != nil {
		return err
	}

	if len(minedSpends) == 0 {
		return nil
	}

	leaves := make([]int16, len(minedSpends))
	txids := make([][]byte, len(minedSpends))

	for i, sp := range minedSpends {
		leaves[i] = LeafFor(sp.TxID[:])
		txids[i] = sp.TxID[:]
	}

	var n int64

	stmt := storedParentLanesSQL
	if s.stopsMinedWrites() {
		stmt = storedParentLanesBelowSQL
	}

	err := dbTx.QueryRow(ctx, stmt, leaves, txids).Scan(&n)

	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return nil
	case err != nil:
		return errors.NewStorageError("[utxoset][SpendAndCreateMulti] reading stored parents' lane positions", err)
	case n < 1 || int(n) > len(minedSpends):
		return errors.NewProcessingError("[utxoset][SpendAndCreateMulti] the check named place %d of %d parents", n, len(minedSpends))
	}

	sp := minedSpends[n-1]

	return utxo.NewLaneParentMissingError(sp.TxID, sp.Vout)
}

// storedParentLanesSQL is the 1-based place in its arrays of the first parent that has a record, in
// tx_ident, tx_mined or preserved_parent, none of whose rows holds a valid lane position (lane.Valid).
// A parent with no record passes: its record may have aged out of tx_mined, or a sibling chunk of a
// retried list may be writing it, uncommitted and so not yet visible.
var storedParentLanesSQL = `SELECT k.n
  FROM unnest($1::smallint[], $2::bytea[]) WITH ORDINALITY AS k(leaf, txid, n)
 WHERE (EXISTS (SELECT 1 FROM tx_ident x WHERE x.leaf = k.leaf AND x.txid = k.txid OFFSET 0)
        OR EXISTS (SELECT 1 FROM tx_mined x WHERE x.txid = k.txid OFFSET 0)
        OR EXISTS (SELECT 1 FROM preserved_parent x WHERE x.txid = k.txid OFFSET 0))
   AND NOT EXISTS (SELECT 1 FROM tx_ident x WHERE x.leaf = k.leaf AND x.txid = k.txid
                      AND (x.lane_position & ` + laneMask + `) <> 0 OFFSET 0)
   AND NOT EXISTS (SELECT 1 FROM tx_mined x WHERE x.txid = k.txid
                      AND (x.lane_position & ` + laneMask + `) <> 0 OFFSET 0)
   AND NOT EXISTS (SELECT 1 FROM preserved_parent x WHERE x.txid = k.txid
                      AND (x.lane_position & ` + laneMask + `) <> 0 OFFSET 0)
 ORDER BY k.n
 LIMIT 1`

// storedParentLanesBelowSQL is storedParentLanesSQL at utxostore_laneMigration lanes, where a
// tx_below row is a record of a parent too.
var storedParentLanesBelowSQL = laneStatement(storedParentLanesSQL,
	"OR EXISTS (SELECT 1 FROM preserved_parent x WHERE x.txid = k.txid OFFSET 0))",
	`OR EXISTS (SELECT 1 FROM preserved_parent x WHERE x.txid = k.txid OFFSET 0)
        OR EXISTS (SELECT 1 FROM tx_below x WHERE x.txid = k.txid OFFSET 0))
   AND NOT EXISTS (SELECT 1 FROM tx_below x WHERE x.txid = k.txid
                      AND (x.lane_position & `+laneMask+`) <> 0 OFFSET 0)`)

// refusedSpendLanes returns the index in spends of every spend whose coin, live or in the spend
// journal, holds no valid lane position, in ascending order, from one query: every spend on a
// database without the coin column. Every spend must name its parent.
func (s *Store) refusedSpendLanes(ctx context.Context, dbTx pgx.Tx, spends []*utxo.Spend) ([]int, error) {
	if len(spends) == 0 {
		return nil, nil
	}

	if !s.laneCoinColumn {
		all := make([]int, len(spends))
		for i := range spends {
			all[i] = i
		}

		return all, nil
	}

	ukeys := make([][16]byte, len(spends))
	txids := make([][]byte, len(spends))

	for i, sp := range spends {
		ukeys[i] = Pack(sp.TxID[:], sp.Vout)
		txids[i] = sp.TxID[:]
	}

	rows, err := dbTx.Query(ctx, refusedSpendLanesSQL+"\n ORDER BY k.n", ukeys, txids)
	if err != nil {
		return nil, errors.NewStorageError("[utxoset][SpendAndCreateMulti] reading the lane positions of %d coins", len(spends), err)
	}

	defer rows.Close()

	var refused []int

	for rows.Next() {
		var n int64
		if err := rows.Scan(&n); err != nil {
			return nil, errors.NewStorageError("[utxoset][SpendAndCreateMulti] scanning a coin without a lane position", err)
		}

		if n < 1 || int(n) > len(spends) {
			return nil, errors.NewProcessingError("[utxoset][SpendAndCreateMulti] the check named place %d of %d coins", n, len(spends))
		}

		refused = append(refused, int(n-1))
	}

	if err := rows.Err(); err != nil {
		return nil, errors.NewStorageError("[utxoset][SpendAndCreateMulti] reading the lane positions of %d coins", len(spends), err)
	}

	return refused, nil
}

// rowQuerier is a pool or a database transaction.
type rowQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// checkSpendLanes refuses the first of spends whose coin, live or in the spend journal, holds no
// valid lane position, or the first of them on a database without the coin column.
func (s *Store) checkSpendLanes(ctx context.Context, q rowQuerier, spends []*utxo.Spend) error {
	ukeys := make([][16]byte, 0, len(spends))
	txids := make([][]byte, 0, len(spends))
	checked := make([]*utxo.Spend, 0, len(spends))

	for _, sp := range spends {
		if sp == nil || sp.TxID == nil {
			continue
		}

		ukeys = append(ukeys, Pack(sp.TxID[:], sp.Vout))
		txids = append(txids, sp.TxID[:])
		checked = append(checked, sp)
	}

	if len(checked) == 0 {
		return nil
	}

	if !s.laneCoinColumn {
		return utxo.NewLaneParentMissingError(checked[0].TxID, checked[0].Vout)
	}

	var n int64

	err := q.QueryRow(ctx, spendLanesSQL, ukeys, txids).Scan(&n)

	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return nil
	case err != nil:
		return errors.NewStorageError("[utxoset][CheckSpendLanes] reading the lane positions of %d coins", len(checked), err)
	case n < 1 || int(n) > len(checked):
		return errors.NewProcessingError("[utxoset][CheckSpendLanes] the check named place %d of %d coins", n, len(checked))
	}

	sp := checked[n-1]

	return utxo.NewLaneParentMissingError(sp.TxID, sp.Vout)
}
