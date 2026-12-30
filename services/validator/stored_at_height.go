package validator

import (
	"context"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
)

// InputParent is what CheckStoredTxAtHeight needs to know of an input's parent.
type InputParent struct {
	IsCoinbase bool
	// Height is the lowest height the parent was mined at.
	Height uint32
	// LanePosition is the parent's own lane position, unchecked, at utxostore_laneMigration lanes,
	// else 0.
	LanePosition uint64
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

// BlockHeightOf gives the height of the block with the given ID.
type BlockHeightOf func(ctx context.Context, blockID uint32) (uint32, error)

// InputParents reads, for each input of tx, whether its parent is a coinbase and the lowest height
// it was mined at. coinbaseHeight, set at utxostore_laneMigration lanes, gives the height of a
// coinbase whose record lists no block: one created since the mined write stopped, whose lane
// position in the coinbase lane is its block's ID (lane.CoinbasePosition).
func InputParents(ctx context.Context, utxoStore utxo.Store, tx *bt.Tx, coinbaseHeight BlockHeightOf) ([]InputParent, error) {
	read := make(map[chainhash.Hash]InputParent, len(tx.Inputs))
	parents := make([]InputParent, len(tx.Inputs))

	for i, input := range tx.Inputs {
		hash := *input.PreviousTxIDChainHash()

		parent, ok := read[hash]
		if !ok {
			var err error
			if parent, err = readInputParent(ctx, utxoStore, &hash, coinbaseHeight); err != nil {
				return nil, errors.NewProcessingError("[InputParents][%s] failed to read parent %s", tx.TxIDChainHash().String(), hash.String(), err)
			}

			read[hash] = parent
		}

		parents[i] = parent
	}

	return parents, nil
}

// BlockByID is the blockchain call LaneCoinbaseHeights reads a block's height with.
type BlockByID interface {
	GetBlockByID(ctx context.Context, id uint64) (*model.Block, error)
}

// coinbaseHeightTimeout bounds LaneCoinbaseHeights' blockchain call: its callers can hold a
// transaction's lock and a context without a deadline. A variable so a test can shorten it.
var coinbaseHeightTimeout = 10 * time.Second

// LaneCoinbaseHeights is the coinbase height source for InputParents at utxostore_laneMigration lanes,
// nil at off and shadow: a block's height from the process's lane index when it holds the block, else
// from chain.
func LaneCoinbaseHeights(tSettings *settings.Settings, chain BlockByID) BlockHeightOf {
	if tSettings == nil || !tSettings.UtxoStore.LaneMigration.StopsMinedWrites() {
		return nil
	}

	return func(ctx context.Context, blockID uint32) (uint32, error) {
		if s := lanereader.Current().Snapshot(); s != nil {
			if state, height := s.Block(blockID); state != lane.BlockNotLoaded {
				return height, nil
			}
		}

		if chain == nil {
			return 0, errors.NewServiceUnavailableError("no blockchain client to read block %d", blockID)
		}

		ctx, cancel := context.WithTimeout(ctx, coinbaseHeightTimeout)
		defer cancel()

		block, err := chain.GetBlockByID(ctx, uint64(blockID))
		if err != nil {
			return 0, err
		}

		return block.Height, nil
	}
}

// readInputParent reads whether the tx hash is a coinbase and the lowest height it was mined at. A
// coinbase whose record lists no block takes its height from coinbaseHeight by the block ID its lane
// position holds; without coinbaseHeight, or with a position outside the coinbase lane, it is an error.
func readInputParent(ctx context.Context, utxoStore utxo.Store, hash *chainhash.Hash, coinbaseHeight BlockHeightOf) (InputParent, error) {
	var parent InputParent

	read := []fields.FieldName{fields.IsCoinbase, fields.BlockHeights}
	if coinbaseHeight != nil {
		read = append(read, fields.LanePosition)
	}

	data, err := utxoStore.Get(ctx, hash, read...)
	if err != nil {
		return parent, err
	}

	parent.IsCoinbase = data.IsCoinbase
	if coinbaseHeight != nil {
		parent.LanePosition = data.LanePosition
	}

	switch {
	case len(data.BlockHeights) > 0:
		parent.Height = data.BlockHeights[0]
		for _, h := range data.BlockHeights[1:] {
			parent.Height = min(parent.Height, h)
		}
	case !parent.IsCoinbase:
	case coinbaseHeight != nil && lane.InCoinbaseLane(data.LanePosition):
		_, blockID := lane.Unpack(data.LanePosition)

		if parent.Height, err = coinbaseHeight(ctx, uint32(blockID)); err != nil { //nolint:gosec // a coinbase-lane position is a 32-bit block ID
			return parent, errors.NewProcessingError("coinbase %s: reading the height of its block %d", hash.String(), blockID, err)
		}
	default:
		return parent, errors.NewProcessingError("coinbase %s has no block height", hash.String())
	}

	return parent, nil
}
