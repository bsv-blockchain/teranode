package subtreevalidation

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/validator"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// checkStoredConflictingAtHeight runs validator.CheckStoredTxAtHeight on every tx the lookups
// took from a conflicting record. The block path creates a tx as conflicting at its block's
// height, and another candidate block at another height may have created the record: a tx valid
// there can be invalid here, for instance spending a coinbase that matures in between. The check
// reads the tx and its parents and writes nothing; validating the tx again would spend inputs the
// record does not hold. txs, when not nil, holds the block's txs by index; otherwise a tx is read
// from the store.
//
// At utxostore_laneMigration lanes the same parent reads give each tx its parents' lane positions,
// which replace the ones its record holds: a parent may have been deleted and created again since
// the record was written.
func (u *Server) checkStoredConflictingAtHeight(ctx context.Context, txHashes []chainhash.Hash, txMetaSlice []metaSliceItem,
	txs []*bt.Tx, blockHeight uint32, opts *validator.Options) error {
	for i := range txMetaSlice {
		if !txMetaSlice[i].isSet || !txMetaSlice[i].conflicting {
			continue
		}

		var tx *bt.Tx
		if txs != nil {
			tx = txs[i]
		}

		parentPositions, err := u.checkStoredTxAtHeight(ctx, txHashes[i], tx, blockHeight, opts)
		if err != nil {
			return err
		}

		takeParentPositions(&txMetaSlice[i], parentPositions)
	}

	return nil
}

// takeParentPositions replaces item's parents' lane positions with read, one per distinct parent in
// TxInpoints parent order. A parent the read gave no valid position keeps the record's copy of it. A
// nil read, as below lanes, or one that lists another number of parents than item, as when item was
// read without its TxInpoints, changes nothing.
func takeParentPositions(item *metaSliceItem, read []uint64) {
	if read == nil || len(read) != len(item.txInpoints.ParentTxHashes) {
		return
	}

	// read is the caller's own slice; item.parentPositions can point at the txmeta cache's.
	held := item.parents()

	for i := range read {
		if !lane.Valid(read[i]) && i < len(held) {
			read[i] = held[i]
		}
	}

	item.parentPositions = newParentPositions(read)
}

// checkStoredTxAtHeight runs validator.CheckStoredTxAtHeight on one stored tx, reading it from the
// store when tx is nil. At utxostore_laneMigration lanes it returns the lane positions its parent
// reads gave, one per distinct parent in TxInpoints parent order, and below lanes nil.
func (u *Server) checkStoredTxAtHeight(ctx context.Context, txHash chainhash.Hash, tx *bt.Tx, blockHeight uint32, opts *validator.Options) ([]uint64, error) {
	if tx == nil {
		stored, err := u.utxoStore.Get(ctx, &txHash, fields.Tx)
		if err != nil {
			return nil, errors.NewProcessingError("[checkStoredTxAtHeight][%s] failed to read the stored tx", txHash.String(), err)
		}

		if stored.Tx == nil {
			return nil, errors.NewProcessingError("[checkStoredTxAtHeight][%s] the stored tx has no body", txHash.String())
		}

		tx = stored.Tx
	}

	parents, err := validator.InputParents(ctx, u.utxoStore, tx, validator.LaneCoinbaseHeights(u.settings, u.blockchainClient))
	if err != nil {
		return nil, err
	}

	if err = validator.CheckStoredTxAtHeight(tx, parents, blockHeight, u.settings, opts); err != nil {
		return nil, err
	}

	if !u.laneParents() {
		return nil, nil
	}

	inputLanes := make([]uint64, len(parents))
	for i := range parents {
		inputLanes[i] = parents[i].LanePosition
	}

	return utxo.ParentLanePositions(tx, inputLanes), nil
}
