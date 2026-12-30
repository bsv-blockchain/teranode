package packedsql

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/packedsql/pgtx"
	"github.com/jackc/pgx/v5"
)

func (s *Store) Delete(ctx context.Context, hash *chainhash.Hash) error {
	return s.inTx(ctx, "Delete", func(dbTx pgx.Tx) error { return s.deleteIn(ctx, dbTx, hash) })
}

func (s *Store) deleteIn(ctx context.Context, dbTx pgx.Tx, hash *chainhash.Hash) error {
	if err := lockMasters(ctx, dbTx, [][]byte{hash[:]}); err != nil {
		return err
	}

	for _, stmt := range []string{
		`DELETE FROM packed_tx_pages WHERE hash = $1`,
		`DELETE FROM utxo_overrides WHERE hash = $1`,
		`DELETE FROM conflicting_children WHERE hash = $1 OR child_hash = $1`,
		`DELETE FROM packed_txs WHERE hash = $1`,
	} {
		if _, err := dbTx.Exec(ctx, stmt, hash[:]); err != nil {
			return errors.NewStorageError("packedsql: delete failed for %s", hash, err)
		}
	}

	return nil
}

// DeleteComplete removes a transaction and all its associated data. The packedsql
// store deletes the master row, overflow pages, overrides and conflicting-child
// links in one database transaction, so Delete is already complete and
// DeleteComplete is equivalent to it.
func (s *Store) DeleteComplete(ctx context.Context, hash *chainhash.Hash) error {
	return s.Delete(ctx, hash)
}

// DeleteCompleteAndUnspend deletes the transaction's record, when created, and frees the outputs
// its spends took, in one database transaction, so both happen or neither does.
//
// It locks the parents first, in the order SpendAndCreate takes them. A create of the same
// transaction that spends them therefore finishes before the record is read, or starts after the
// unwind commits and spends them again. With created false a record that exists belongs to
// another submission: the call is refused and nothing changes.
func (s *Store) DeleteCompleteAndUnspend(ctx context.Context, hash *chainhash.Hash, spends []*utxo.Spend, created bool) error {
	outcome := utxo.UnwindAbsenceUnverified
	if created {
		outcome = utxo.UnwindDeleteFailed
	}

	if hash == nil {
		return &utxo.UnwindError{Outcome: outcome, Err: errors.NewInvalidArgumentError("packedsql: DeleteCompleteAndUnspend needs a transaction hash")}
	}

	var unowned, absent bool

	err := pgtx.Run(ctx, s.pool, "DeleteCompleteAndUnspend", func(dbTx pgx.Tx) error {
		unowned, absent = false, false

		parents := make([][]byte, len(spends))
		for i, sp := range spends {
			parents[i] = sp.TxID[:]
		}

		if err := lockMasters(ctx, dbTx, parents); err != nil {
			return err
		}

		if created {
			if err := s.deleteIn(ctx, dbTx, hash); err != nil {
				return err
			}
		} else {
			if err := dbTx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM packed_txs WHERE hash = $1)`, hash[:]).Scan(&unowned); err != nil {
				return errors.NewStorageError("packedsql: failed to look for a record of %s", hash, err)
			}

			if unowned {
				return errors.NewProcessingError("packedsql: %s has a record this submission did not create, its spends stay", hash)
			}

			absent = true
		}

		return s.unspendIn(ctx, dbTx, spends, false)
	})
	if err == nil {
		return nil
	}

	unwindErr := &utxo.UnwindError{Outcome: outcome, Err: err}

	commitErr, commitFailed := err.(*pgtx.CommitError) //nolint:errorlint // pgtx.Run returns it unwrapped

	switch {
	case commitFailed && created:
		unwindErr.Outcome, unwindErr.Err = utxo.UnwindDeleteUnverified, commitErr.Unwrap()
	case commitFailed:
		unwindErr.Err = commitErr.Unwrap()
	case unowned:
		unwindErr.Outcome = utxo.UnwindUnownedRecord
	case absent:
		unwindErr.Outcome = utxo.UnwindUnspendFailed
	}

	if created {
		unwindErr.DeleteErr = unwindErr.Err
	}

	return unwindErr
}
