package packedsql

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/jackc/pgx/v5"
)

type overrideState struct {
	frozen  bool
	spentBy []byte
}

// readOverrideState reads the slot, the flags and the override of one output. The caller holds the
// lock on the parent's master row, which every spend of the parent also takes, so a spend cannot
// commit between this read and the caller's write.
func (s *Store) readOverrideState(ctx context.Context, dbTx pgx.Tx, sp *utxo.Spend) (*overrideState, error) {
	page := pageOfVout(sp.Vout, s.pageSize)
	slot := slotOfVout(sp.Vout, s.pageSize)
	spendFrom := int(slot)*slotSpendSize + 1

	st := &overrideState{}

	var (
		storedSpend []byte
		flags       int16
		err         error
	)

	if page == 0 {
		err = dbTx.QueryRow(ctx,
			`SELECT substring(spends FROM $2 FOR 36), flags FROM packed_txs WHERE hash = $1`,
			sp.TxID[:], spendFrom).Scan(&storedSpend, &flags)
	} else {
		err = dbTx.QueryRow(ctx,
			`SELECT substring(p.spends FROM $3 FOR 36), m.flags
			 FROM packed_tx_pages p JOIN packed_txs m ON m.hash = p.hash
			 WHERE p.hash = $1 AND p.page = $2`,
			sp.TxID[:], page, spendFrom).Scan(&storedSpend, &flags)
	}

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, errors.NewTxNotFoundError("packedsql: transaction %s not found", sp.TxID)
		}

		return nil, errors.NewStorageError("packedsql: failed to read utxo %s:%d", sp.TxID, sp.Vout, err)
	}

	if unpackSpendingData(storedSpend) != nil {
		st.spentBy = storedSpend
	}

	var overrideFrozen bool

	err = dbTx.QueryRow(ctx,
		`SELECT frozen FROM utxo_overrides WHERE hash = $1 AND vout = $2`,
		sp.TxID[:], sp.Vout).Scan(&overrideFrozen)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, errors.NewStorageError("packedsql: failed to read override %s:%d", sp.TxID, sp.Vout, err)
	}

	st.frozen = flags&flagFrozen != 0 || overrideFrozen

	return st, nil
}

func lockParents(ctx context.Context, dbTx pgx.Tx, spends []*utxo.Spend) error {
	return lockMasters(ctx, dbTx, parentHashes(spends))
}

func parentHashes(spends []*utxo.Spend) [][]byte {
	parents := make([][]byte, 0, len(spends))

	for _, sp := range spends {
		if sp != nil && sp.TxID != nil {
			parents = append(parents, sp.TxID[:])
		}
	}

	return parents
}

func (s *Store) FreezeUTXOs(ctx context.Context, spends []*utxo.Spend, tSettings *settings.Settings) error {
	return s.inTx(ctx, "FreezeUTXOs", func(dbTx pgx.Tx) error { return s.freezeIn(ctx, dbTx, spends) })
}

func (s *Store) freezeIn(ctx context.Context, dbTx pgx.Tx, spends []*utxo.Spend) error {
	if err := lockParents(ctx, dbTx, spends); err != nil {
		return err
	}

	for _, sp := range spends {
		st, err := s.readOverrideState(ctx, dbTx, sp)
		if err != nil {
			return err
		}

		if st.spentBy != nil {
			var uh chainhash.Hash
			if sp.UTXOHash != nil {
				uh = *sp.UTXOHash
			}

			return errors.NewUtxoSpentError(*sp.TxID, sp.Vout, uh, unpackSpendingData(st.spentBy))
		}

		if st.frozen {
			return errors.NewUtxoFrozenError("packedsql: transaction %s:%d already frozen", sp.TxID, sp.Vout)
		}
	}

	for _, sp := range spends {
		if _, err := dbTx.Exec(ctx,
			`INSERT INTO utxo_overrides (hash, vout, frozen) VALUES ($1, $2, TRUE)
			 ON CONFLICT (hash, vout) DO UPDATE SET frozen = TRUE`,
			sp.TxID[:], sp.Vout); err != nil {
			return errors.NewStorageError("packedsql: failed to freeze %s:%d", sp.TxID, sp.Vout, err)
		}

		if _, err := dbTx.Exec(ctx,
			`UPDATE packed_txs SET flags = flags | 16 WHERE hash = $1`, sp.TxID[:]); err != nil {
			return errors.NewStorageError("packedsql: failed to set overrides flag for %s", sp.TxID, err)
		}
	}

	return nil
}

func (s *Store) UnFreezeUTXOs(ctx context.Context, spends []*utxo.Spend, tSettings *settings.Settings) error {
	return s.inTx(ctx, "UnFreezeUTXOs", func(dbTx pgx.Tx) error {
		if err := lockParents(ctx, dbTx, spends); err != nil {
			return err
		}

		for _, sp := range spends {
			st, err := s.readOverrideState(ctx, dbTx, sp)
			if err != nil {
				return err
			}

			if !st.frozen {
				return errors.NewUtxoFrozenError("packedsql: transaction %s:%d is not frozen", sp.TxID, sp.Vout)
			}
		}

		for _, sp := range spends {
			if _, err := dbTx.Exec(ctx,
				`DELETE FROM utxo_overrides WHERE hash = $1 AND vout = $2 AND spendable_in IS NULL AND reassigned_hash IS NULL`,
				sp.TxID[:], sp.Vout); err != nil {
				return errors.NewStorageError("packedsql: failed to unfreeze %s:%d", sp.TxID, sp.Vout, err)
			}

			if _, err := dbTx.Exec(ctx,
				`UPDATE utxo_overrides SET frozen = FALSE WHERE hash = $1 AND vout = $2`,
				sp.TxID[:], sp.Vout); err != nil {
				return errors.NewStorageError("packedsql: failed to unfreeze override %s:%d", sp.TxID, sp.Vout, err)
			}

			if _, err := dbTx.Exec(ctx,
				`UPDATE packed_txs SET flags = flags & ~16 WHERE hash = $1
				 AND NOT EXISTS (SELECT 1 FROM utxo_overrides WHERE hash = $1)`,
				sp.TxID[:]); err != nil {
				return errors.NewStorageError("packedsql: failed to clear overrides flag for %s", sp.TxID, err)
			}
		}

		return nil
	})
}

func (s *Store) ReAssignUTXO(ctx context.Context, oldUtxo *utxo.Spend, newUtxo *utxo.Spend, tSettings *settings.Settings) error {
	return s.inTx(ctx, "ReAssignUTXO", func(dbTx pgx.Tx) error {
		if err := lockParents(ctx, dbTx, []*utxo.Spend{oldUtxo}); err != nil {
			return err
		}

		st, err := s.readOverrideState(ctx, dbTx, oldUtxo)
		if err != nil {
			return err
		}

		if !st.frozen {
			return errors.NewUtxoFrozenError("packedsql: transaction %s:%d is not frozen", oldUtxo.TxID, oldUtxo.Vout)
		}

		spendableIn := int64(s.GetBlockHeight()) + int64(utxo.ReassignedSpendableBlocks(tSettings))

		if _, err = dbTx.Exec(ctx,
			`INSERT INTO utxo_overrides (hash, vout, frozen, spendable_in, reassigned_hash) VALUES ($1, $2, FALSE, $3, $4)
			 ON CONFLICT (hash, vout) DO UPDATE SET frozen = FALSE, spendable_in = $3, reassigned_hash = $4`,
			oldUtxo.TxID[:], oldUtxo.Vout, spendableIn, newUtxo.UTXOHash[:]); err != nil {
			return errors.NewStorageError("packedsql: failed to reassign %s:%d", oldUtxo.TxID, oldUtxo.Vout, err)
		}

		return nil
	})
}
