package packedsql

import (
	"bytes"
	"context"
	"slices"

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

// unspendIn frees the outputs in hash order, the order every writer locks its rows in.
func (s *Store) unspendIn(ctx context.Context, dbTx pgx.Tx, spends []*utxo.Spend, setLocked bool) error {
	for _, sp := range spends {
		if sp == nil || sp.TxID == nil || sp.SpendingData == nil || sp.SpendingData.TxID == nil {
			return errors.NewInvalidArgumentError("packedsql: unspend needs the outpoint and its spending data")
		}
	}

	ordered := slices.Clone(spends)
	slices.SortStableFunc(ordered, func(a, b *utxo.Spend) int { return bytes.Compare(a.TxID[:], b.TxID[:]) })

	for _, sp := range ordered {
		if err := s.unspendOne(ctx, dbTx, sp, setLocked); err != nil {
			return err
		}
	}

	return nil
}

func (s *Store) unspendOne(ctx context.Context, dbTx pgx.Tx, sp *utxo.Spend, setLocked bool) error {
	page := pageOfVout(sp.Vout, s.pageSize)
	slot := slotOfVout(sp.Vout, s.pageSize)
	spendFrom := int(slot)*slotSpendSize + 1
	expected := packSpendingData(sp.SpendingData)
	zeros := make([]byte, slotSpendSize)

	lockedExpr := ""
	if setLocked {
		lockedExpr = ", flags = flags | 8, conflict_owner = NULL"
	}

	if page == 0 {
		if _, err := dbTx.Exec(ctx,
			`UPDATE packed_txs SET
			   spends = overlay(spends PLACING $2::bytea FROM $3),
			   spent_count = spent_count - 1,
			   delete_at_height = NULL`+lockedExpr+`
			 WHERE hash = $1 AND substring(spends FROM $3 FOR 36) = $4::bytea`,
			sp.TxID[:], zeros, spendFrom, expected); err != nil {
			return errors.NewStorageError("packedsql: unspend failed for %s:%d", sp.TxID, sp.Vout, err)
		}

		return nil
	}

	if err := lockMasters(ctx, dbTx, [][]byte{sp.TxID[:]}); err != nil {
		return err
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

	pagesSpentExpr := ""
	if wasComplete {
		pagesSpentExpr = ", pages_spent = pages_spent - 1"
	}

	if _, err = dbTx.Exec(ctx,
		`UPDATE packed_txs SET delete_at_height = NULL`+pagesSpentExpr+lockedExpr+` WHERE hash = $1`,
		sp.TxID[:]); err != nil {
		return errors.NewStorageError("packedsql: unspend master update failed for %s:%d", sp.TxID, sp.Vout, err)
	}

	return nil
}
