package sql

import (
	"context"
	"database/sql"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
)

func (s *Store) SaveConflictRecovery(ctx context.Context, id chainhash.Hash, r *utxo.ConflictRecovery) (err error) {
	defer wrapDriverFault(&err)

	data, err := utxo.EncodeConflictRecovery(r)
	if err != nil {
		return err
	}
	result, err := s.db.ExecContext(ctx, `UPDATE conflict_intents SET recovery = $2 WHERE intent_id = $1`, id[:], data)
	if err != nil {
		return errors.NewStorageError("saving conflict recovery checklist", err)
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return errors.NewStorageError("conflict recovery intent %s is missing", id.String())
	}
	return nil
}

func (s *Store) LoadConflictRecovery(ctx context.Context, id chainhash.Hash) (_ *utxo.ConflictRecovery, err error) {
	defer wrapDriverFault(&err)

	var data []byte
	err = s.db.QueryRowContext(ctx, `SELECT recovery FROM conflict_intents WHERE intent_id = $1`, id[:]).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, errors.NewStorageError("loading conflict recovery checklist", err)
	}
	return utxo.DecodeConflictRecovery(data)
}

func (s *Store) RestoreConflictSpends(ctx context.Context, spends []*utxo.Spend, height uint32) (err error) {
	defer wrapDriverFault(&err)

	for _, sp := range spends {
		if err := ctx.Err(); err != nil {
			return err
		}
		if sp == nil || sp.SpendingData == nil {
			return errors.NewProcessingError("invalid conflict restoration spend")
		}
		// Run the existing conditional spend writer synchronously, in a transaction on ctx. No queued
		// write may arrive after a timeout and undo a later recovery phase, and the caller's deadline
		// also bounds a statement that blocks: cancelling ctx rolls the transaction back.
		done := make(chan error, 1)
		s.retrySpendBatchContext(ctx, []*batchSpend{{spend: sp, blockHeight: height, errCh: done, ignoreConflicting: true, ignoreLocked: true}}, func(batch []*batchSpend) bool {
			return s.trySendSpendBatch(ctx, batch)
		})
		if err := <-done; err != nil {
			return err
		}
	}
	return nil
}

// ReleaseConflictLocks releases only the locks that conflict_owner shows this operation still owns.
// A lock that another holder took, or that this operation never acquired, is left as it is.
func (s *Store) ReleaseConflictLocks(ctx context.Context, id chainhash.Hash, parents []chainhash.Hash) (err error) {
	defer wrapDriverFault(&err)

	txn, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = txn.Rollback() }()
	for _, h := range parents {
		var rowID int
		err = txn.QueryRowContext(ctx, `UPDATE transactions SET locked = false, conflict_owner = NULL WHERE hash = $1 AND conflict_owner = $2 RETURNING id`, h[:], id[:]).Scan(&rowID)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return errors.NewStorageError("releasing conflict lock %s", h.String(), err)
		}
		if err := s.setDAH(ctx, txn, rowID); err != nil {
			return err
		}
	}
	return txn.Commit()
}

// The owner is the durable operation ID, not the process ID. Ordinary lock
// writers clear conflict_owner atomically when they change locked. Recovery
// therefore cannot release a lock acquired by another operation after a crash.
func (s *Store) SetConflictLocks(ctx context.Context, id chainhash.Hash, parents []chainhash.Hash, locked bool) (err error) {
	defer wrapDriverFault(&err)

	txn, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = txn.Rollback() }()
	for _, h := range parents {
		var rowID int

		if locked {
			err = txn.QueryRowContext(ctx, `UPDATE transactions SET locked = true, conflict_owner = $2, delete_at_height = NULL WHERE hash = $1 AND (locked = false OR conflict_owner = $2) RETURNING id`, h[:], id[:]).Scan(&rowID)
		} else {
			err = txn.QueryRowContext(ctx, `UPDATE transactions SET locked = false, conflict_owner = NULL WHERE hash = $1 AND conflict_owner = $2 RETURNING id`, h[:], id[:]).Scan(&rowID)
			if errors.Is(err, sql.ErrNoRows) {
				var alreadyUnlocked bool

				if e := txn.QueryRowContext(ctx, `SELECT NOT locked FROM transactions WHERE hash = $1`, h[:]).Scan(&alreadyUnlocked); e != nil {
					if errors.Is(e, sql.ErrNoRows) {
						return errors.NewProcessingError("conflict operation %s cannot unlock parent %s: no transaction row", id.String(), h.String(), e)
					}

					return errors.NewStorageError("reading the lock of parent %s", h.String(), e)
				}
				if alreadyUnlocked {
					continue
				}
			}
		}
		if errors.Is(err, sql.ErrNoRows) {
			return errors.NewProcessingError("conflict operation %s does not own parent lock %s", id.String(), h.String(), err)
		}
		if err != nil {
			return errors.NewStorageError("setting conflict operation %s lock on parent %s", id.String(), h.String(), err)
		}
		if !locked {
			if err := s.setDAH(ctx, txn, rowID); err != nil {
				return err
			}
		}
	}
	return txn.Commit()
}
