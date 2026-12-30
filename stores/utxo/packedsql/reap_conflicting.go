package packedsql

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	packedpruner "github.com/bsv-blockchain/teranode/stores/utxo/packedsql/pruner"
	spendpkg "github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/jackc/pgx/v5"
)

// reapConflicting deletes one expired conflicting record and frees the parent outputs that still
// name it, in one transaction. It returns false, and changes nothing, when the record is no longer
// eligible or when a conflict intent is pending: a promotion in flight may be about to make the
// record live, so its parents must keep naming it.
//
// The table lock waits for an intent insert in flight and holds a new one back until the reap ends,
// so an intent is either seen here or begins after the record is gone.
func (s *Store) reapConflicting(ctx context.Context, txHash chainhash.Hash, blockHeight, stableHorizon int64) (bool, error) {
	var reaped bool

	err := s.inTx(ctx, "reapConflicting", func(dbTx pgx.Tx) error {
		reaped = false

		md, err := s.getOn(ctx, dbTx, &txHash, []fields.FieldName{fields.Tx})
		if err != nil {
			if errors.Is(err, errors.ErrTxNotFound) {
				return nil
			}

			return err
		}

		spends := make([]*utxo.Spend, len(md.Tx.Inputs))
		toLock := [][]byte{txHash[:]}

		for vin, input := range md.Tx.Inputs {
			parent := input.PreviousTxIDChainHash()
			toLock = append(toLock, parent[:])
			spends[vin] = &utxo.Spend{
				TxID:         parent,
				Vout:         input.PreviousTxOutIndex,
				SpendingData: spendpkg.NewSpendingData(&txHash, vin),
			}
		}

		if err = lockMasters(ctx, dbTx, toLock); err != nil {
			return err
		}

		if _, err = dbTx.Exec(ctx, `LOCK TABLE conflict_intents IN SHARE ROW EXCLUSIVE MODE`); err != nil {
			return errors.NewStorageError("packedsql: failed to lock conflict intents for %s", txHash, err)
		}

		var eligible bool

		if err = dbTx.QueryRow(ctx,
			`SELECT NOT EXISTS (SELECT 1 FROM conflict_intents) AND EXISTS (
			   SELECT 1 FROM packed_txs t WHERE t.hash = $3 AND (t.flags & 4) <> 0 AND `+packedpruner.DefensiveFilter+`)`,
			blockHeight, stableHorizon, txHash[:]).Scan(&eligible); err != nil {
			return errors.NewStorageError("packedsql: failed to check conflicting transaction %s", txHash, err)
		}

		if !eligible {
			return nil
		}

		if err = s.unspendIn(ctx, dbTx, spends, false); err != nil {
			return err
		}

		if err = s.deleteIn(ctx, dbTx, &txHash); err != nil {
			return err
		}

		reaped = true

		return nil
	})

	return reaped && err == nil, err
}
