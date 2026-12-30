package packedsql

import (
	"context"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/jackc/pgx/v5"
)

// Unspend frees the outputs in one database transaction. An output that records another spend, or
// none, is left as it is.
func (s *Store) Unspend(ctx context.Context, spends []*utxo.Spend, flagAsLocked ...bool) error {
	setLocked := len(flagAsLocked) > 0 && flagAsLocked[0]

	return s.inTx(ctx, "Unspend", func(dbTx pgx.Tx) error { return s.unspendIn(ctx, dbTx, spends, setLocked) })
}

func (s *Store) unspendIn(ctx context.Context, dbTx pgx.Tx, spends []*utxo.Spend, setLocked bool) error {
	for _, sp := range spends {
		if sp == nil || sp.TxID == nil || sp.SpendingData == nil || sp.SpendingData.TxID == nil {
			return errors.NewInvalidArgumentError("packedsql: unspend needs the outpoint and its spending data")
		}
	}

	if err := lockParents(ctx, dbTx, spends); err != nil {
		return err
	}

	for _, sp := range spends {
		if err := s.unspendOne(ctx, dbTx, sp, setLocked); err != nil {
			return err
		}
	}

	return nil
}

// unspendOne frees one output of a parent whose master row the caller has locked. The parent is no
// longer fully spent, so it loses its delete_at_height. A conflicting parent keeps it, because that
// height does not depend on its spends and is what gets the row pruned.
func (s *Store) unspendOne(ctx context.Context, dbTx pgx.Tx, sp *utxo.Spend, setLocked bool) error {
	page := pageOfVout(sp.Vout, s.pageSize)
	slot := slotOfVout(sp.Vout, s.pageSize)
	spendFrom := int(slot)*slotSpendSize + 1
	expected := packSpendingData(sp.SpendingData)
	zeros := make([]byte, slotSpendSize)

	masterExpr := "delete_at_height = CASE WHEN (flags & 4) <> 0 THEN delete_at_height END"
	if setLocked {
		masterExpr = "delete_at_height = NULL, flags = flags | 8, conflict_owner = NULL"
	}

	if page == 0 {
		if _, err := dbTx.Exec(ctx,
			`UPDATE packed_txs SET
			   spends = overlay(spends PLACING $2::bytea FROM $3),
			   spent_count = spent_count - 1, `+masterExpr+`
			 WHERE hash = $1 AND substring(spends FROM $3 FOR 36) = $4::bytea`,
			sp.TxID[:], zeros, spendFrom, expected); err != nil {
			return errors.NewStorageError("packedsql: unspend failed for %s:%d", sp.TxID, sp.Vout, err)
		}

		return nil
	}

	var wasComplete bool

	err := dbTx.QueryRow(ctx,
		`UPDATE packed_tx_pages SET
		   spends = overlay(spends PLACING $3::bytea FROM $4),
		   spent_count = spent_count - 1
		 WHERE hash = $1 AND page = $2 AND substring(spends FROM $4 FOR 36) = $5::bytea
		 RETURNING spent_count + 1 = spendable_count`,
		sp.TxID[:], page, zeros, spendFrom, expected).Scan(&wasComplete)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}

		return errors.NewStorageError("packedsql: unspend page update failed for %s:%d", sp.TxID, sp.Vout, err)
	}

	if wasComplete {
		masterExpr += ", pages_spent = pages_spent - 1"
	}

	if _, err = dbTx.Exec(ctx, `UPDATE packed_txs SET `+masterExpr+` WHERE hash = $1`, sp.TxID[:]); err != nil {
		return errors.NewStorageError("packedsql: unspend master update failed for %s:%d", sp.TxID, sp.Vout, err)
	}

	return nil
}
