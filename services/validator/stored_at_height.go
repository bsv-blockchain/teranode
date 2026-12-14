package validator

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util"
)

// InputParent is what CheckStoredTxAtHeight needs to know of an input's parent.
type InputParent struct {
	IsCoinbase bool
	// Height is the lowest height the parent was mined at.
	Height uint32
}

// CheckStoredTxAtHeight runs, on a tx already in the UTXO store, the checks whose verdict depends
// on the height of the block it is in: no input spends a coinbase output not yet mature, and the
// tx is final. Another candidate block, at another height, may have created the record. It reads
// and writes nothing, so it never takes a spend: parents gives each input's parent, in input order.
// Both are TX_INVALID: opts, with SkipPolicyChecks, carries the block's own candidate times, so either is a verdict on
// the block, as blessMissingTransaction gives it for a tx it validates (errors.IsBlockSpendRuleViolation).
func CheckStoredTxAtHeight(tx *bt.Tx, parents []InputParent, blockHeight uint32, tSettings *settings.Settings, opts *Options) error {
	txID := tx.TxIDChainHash().String()

	if len(parents) != len(tx.Inputs) {
		return errors.NewProcessingError("[CheckStoredTxAtHeight][%s] %d parents for %d inputs", txID, len(parents), len(tx.Inputs))
	}

	for i, parent := range parents {
		if err := immatureCoinbase(parent, blockHeight, tSettings); err != nil {
			return errors.NewTxInvalidError("[CheckStoredTxAtHeight][%s] input %d spends a coinbase output not yet mature at height %d", txID, i, blockHeight, err)
		}
	}

	// a block path checks finality against its candidate times, never the tip's
	comparisonTime, skipFinality, err := selectFinalityComparisonTime(opts, blockHeight, uint32(tSettings.ChainCfgParams.CSVHeight), utxo.BlockState{})
	if err != nil {
		return err
	}

	if !skipFinality {
		if err = util.IsTransactionFinal(tx, blockHeight, comparisonTime); err != nil {
			return errors.NewTxInvalidError("[CheckStoredTxAtHeight][%s] transaction is not final at height %d", txID, blockHeight,
				errors.NewUtxoNonFinalError("transaction is not final", err))
		}
	}

	return nil
}

// immatureCoinbase returns TX_COINBASE_IMMATURE when parent is a coinbase whose outputs are not yet
// spendable at blockHeight. The stores make a coinbase output spendable from its height plus the
// maturity.
func immatureCoinbase(parent InputParent, blockHeight uint32, tSettings *settings.Settings) error {
	maturity := uint32(tSettings.ChainCfgParams.CoinbaseMaturity)

	if parent.IsCoinbase && blockHeight < parent.Height+maturity {
		return errors.NewTxCoinbaseImmatureError("spends a coinbase output mined at %d, spendable from %d", parent.Height, parent.Height+maturity)
	}

	return nil
}

// InputParents reads, for each input of tx, whether its parent is a coinbase and the lowest height
// it was mined at.
func InputParents(ctx context.Context, utxoStore utxo.Store, tx *bt.Tx) ([]InputParent, error) {
	read := make(map[chainhash.Hash]InputParent, len(tx.Inputs))
	parents := make([]InputParent, len(tx.Inputs))

	for i, input := range tx.Inputs {
		hash := *input.PreviousTxIDChainHash()

		parent, ok := read[hash]
		if !ok {
			var err error
			if parent, err = readInputParent(ctx, utxoStore, &hash); err != nil {
				return nil, errors.NewProcessingError("[InputParents][%s] failed to read parent %s", tx.TxIDChainHash().String(), hash.String(), err)
			}

			read[hash] = parent
		}

		parents[i] = parent
	}

	return parents, nil
}

// readInputParent reads whether the tx hash is a coinbase and the lowest height it was mined at.
func readInputParent(ctx context.Context, utxoStore utxo.Store, hash *chainhash.Hash) (InputParent, error) {
	data, err := utxoStore.Get(ctx, hash, fields.IsCoinbase, fields.BlockHeights)
	if err != nil {
		return InputParent{}, err
	}

	return inputParentFromMeta(hash, data.IsCoinbase, data.BlockHeights)
}

// inputParentFromMeta is the InputParent of the tx hash, from its stored coinbase flag and the
// heights of the blocks holding it.
func inputParentFromMeta(hash *chainhash.Hash, isCoinbase bool, blockHeights []uint32) (InputParent, error) {
	parent := InputParent{IsCoinbase: isCoinbase}

	if len(blockHeights) > 0 {
		parent.Height = blockHeights[0]
		for _, h := range blockHeights[1:] {
			parent.Height = min(parent.Height, h)
		}
	} else if parent.IsCoinbase {
		return parent, errors.NewProcessingError("coinbase %s has no block height", hash.String())
	}

	return parent, nil
}

// parentOutputHeight is the height the validator reads for a parent output the store found: the
// height it was created at once mined, or the unconfirmedParentHeight sentinel while no block on
// the chain holds it.
func parentOutputHeight(answer utxo.ParentOutput) uint32 {
	if answer.Status == utxo.ParentOutputMined {
		return answer.Height
	}

	return unconfirmedParentHeight
}

// UnconfirmedParentsAtHeight returns utxoHeights with each unconfirmed-parent sentinel replaced by
// blockHeight, as the validator reads a parent not yet mined when it checks a block at blockHeight:
// in the same block. BIP68 needs it, since the sentinel would make every relative lock unmet.
func UnconfirmedParentsAtHeight(utxoHeights []uint32, blockHeight uint32) []uint32 {
	return resolveUnconfirmedParentsAtCandidateHeight(utxoHeights, blockHeight)
}

// ApplyParentOutputs extends every input of tx from answers, the store's
// ParentOutputsForValidation answers for its inputs in input order, and returns each input's
// parent height, as the validator reads them when it accepts tx (resolveParentOutputs). Every
// input is overwritten, whatever it carried. A missing parent is TX_MISSING_PARENT and a missing
// output TX_INVALID; an answer the store could not give is a processing error.
func ApplyParentOutputs(tx *bt.Tx, answers []utxo.ParentOutput) ([]uint32, error) {
	txID := tx.TxIDChainHash().String()

	if len(answers) != len(tx.Inputs) {
		return nil, errors.NewProcessingError("[ApplyParentOutputs][%s] %d parent outputs for %d inputs", txID, len(answers), len(tx.Inputs))
	}

	// Every read fault first, as the validator does: a fault on one input must not be reported as
	// a missing parent on another, which is a verdict.
	for i, answer := range answers {
		if answer.Err != nil {
			return nil, errors.NewProcessingError("[ApplyParentOutputs][%s] error getting parent transaction %s", txID, tx.Inputs[i].PreviousTxIDChainHash(), answer.Err)
		}
	}

	utxoHeights := make([]uint32, len(tx.Inputs))

	for i, answer := range answers {
		input := tx.Inputs[i]
		parent := input.PreviousTxIDChainHash()

		switch answer.Status {
		case utxo.ParentOutputTxNotFound:
			return nil, errors.NewTxMissingParentError("[ApplyParentOutputs][%s] "+missingParentMarker+"%s", txID, parent)
		case utxo.ParentOutputNoSuchIndex:
			return nil, errors.NewTxInvalidError("[ApplyParentOutputs][%s] parent transaction %s has no output %d", txID, parent, input.PreviousTxOutIndex)
		case utxo.ParentOutputMined, utxo.ParentOutputNotMined:
			utxoHeights[i] = parentOutputHeight(answer)
		default:
			return nil, errors.NewProcessingError("[ApplyParentOutputs][%s] store gave no answer for parent transaction %s", txID, parent)
		}

		input.PreviousTxSatoshis = answer.Satoshis
		input.PreviousTxScript = answer.LockingScript
	}

	return utxoHeights, nil
}

// BatchInputParents is InputParents for many transactions: it reads each distinct parent once,
// with one BatchDecorate. errs has, per transaction, a processing error when a read of one of its
// parents failed, or else TX_MISSING_PARENT when the store does not hold one; a fault on one input
// wins over a missing parent on another, as in the validator. err is set only when the store call
// itself failed.
func BatchInputParents(ctx context.Context, utxoStore utxo.Store, txs []*bt.Tx) (parents [][]InputParent, errs []error, err error) {
	index := make(map[chainhash.Hash]int)
	unresolved := make([]*utxo.UnresolvedMetaData, 0, len(txs))

	for _, tx := range txs {
		for _, input := range tx.Inputs {
			hash := *input.PreviousTxIDChainHash()
			if _, ok := index[hash]; ok {
				continue
			}

			index[hash] = len(unresolved)
			unresolved = append(unresolved, &utxo.UnresolvedMetaData{Hash: hash, Idx: len(unresolved), Fields: []fields.FieldName{fields.IsCoinbase, fields.BlockHeights}})
		}
	}

	if len(unresolved) > 0 {
		if err = utxoStore.BatchDecorate(ctx, unresolved, fields.IsCoinbase, fields.BlockHeights); err != nil {
			return nil, nil, errors.NewProcessingError("[BatchInputParents] failed to read %d parents", len(unresolved), err)
		}
	}

	parents = make([][]InputParent, len(txs))
	errs = make([]error, len(txs))

	for t, tx := range txs {
		parents[t], errs[t] = txInputParents(tx, unresolved, index)
	}

	return parents, errs, nil
}

// txInputParents is the InputParents of tx from BatchInputParents' answers.
func txInputParents(tx *bt.Tx, unresolved []*utxo.UnresolvedMetaData, index map[chainhash.Hash]int) ([]InputParent, error) {
	parents := make([]InputParent, len(tx.Inputs))

	var missing error

	for i, input := range tx.Inputs {
		hash := *input.PreviousTxIDChainHash()
		item := unresolved[index[hash]]

		var parent InputParent

		err := item.Err

		switch {
		case err == nil && item.Data == nil, errors.Is(err, errors.ErrTxNotFound):
			if missing == nil {
				missing = errors.NewTxMissingParentError("[BatchInputParents][%s] "+missingParentMarker+"%s", tx.TxIDChainHash().String(), hash.String())
			}

			continue
		case err == nil:
			parent, err = inputParentFromMeta(&hash, item.Data.IsCoinbase, item.Data.BlockHeights)
		}

		if err != nil {
			return nil, errors.NewProcessingError("[BatchInputParents][%s] failed to read parent %s", tx.TxIDChainHash().String(), hash.String(), err)
		}

		parents[i] = parent
	}

	if missing != nil {
		return nil, missing
	}

	return parents, nil
}
