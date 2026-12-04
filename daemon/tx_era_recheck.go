package daemon

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	"github.com/bsv-blockchain/teranode/services/validator"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
)

// unconfirmedParentHeight is the validator's height for a parent no block holds yet: the script
// engine reads it as a mempool parent, as the validator does when it first accepts a transaction.
const unconfirmedParentHeight = ^uint32(0)

// newTxEraRechecker returns block assembly's TxRechecker: it reads the transaction and its
// parents' outputs and heights from the UTXO store and runs the validator's transaction checks,
// policy included, at blockHeight. It runs in block assembly's process, so it needs no validator
// service.
func newTxEraRechecker(logger ulogger.Logger, tSettings *settings.Settings, utxoStore utxo.Store) blockassembly.TxRechecker {
	txValidator := validator.NewTxValidator(logger, tSettings)

	return func(ctx context.Context, hash chainhash.Hash, blockHeight uint32) error {
		data, err := utxoStore.Get(ctx, &hash, fields.Tx)
		if err != nil {
			return err
		}

		if data == nil || data.Tx == nil {
			return errors.NewProcessingError("[txEraRechecker][%s] the store holds no transaction body", hash)
		}

		tx := data.Tx.Clone()

		if err = utxoStore.PreviousOutputsDecorate(ctx, tx); err != nil {
			return err
		}

		// Each input's parent height: the lowest block holding the parent, as the validator
		// reads it (ParentOutputsForValidation), or unconfirmed.
		parentHeights := make(map[chainhash.Hash]uint32, len(tx.Inputs))
		utxoHeights := make([]uint32, len(tx.Inputs))

		for i, input := range tx.Inputs {
			parent := *input.PreviousTxIDChainHash()

			height, ok := parentHeights[parent]
			if !ok {
				parentData, err := utxoStore.Get(ctx, &parent, fields.BlockHeights)
				if err != nil {
					return err
				}

				height = unconfirmedParentHeight

				for j, h := range parentData.BlockHeights {
					if j == 0 || h < height {
						height = h
					}
				}

				parentHeights[parent] = height
			}

			utxoHeights[i] = height
		}

		return txValidator.ValidateTransaction(tx, blockHeight, utxoHeights, validator.NewDefaultOptions())
	}
}
