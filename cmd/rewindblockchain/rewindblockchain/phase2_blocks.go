package rewindblockchain

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
)

// phase2Blocks walks deleteList tip-first, removing every block + its
// subtree data + its transactions from the UTXO store.
func (e *env) phase2Blocks(ctx context.Context, pf *preflightResult) error {
	if len(pf.deleteList) > 0 {
		if err := e.clearBlockIDReservations(ctx); err != nil {
			return err
		}
	}

	for _, b := range pf.deleteList {
		if err := e.rewindOneBlock(ctx, pf, b); err != nil {
			return errors.NewProcessingError("rewinding block %s (height %d)", b.hash.String(), b.height, err)
		}
	}
	return nil
}

// blockIDReservationClearer is the store method clearBlockIDReservations needs.
// It is asserted rather than added to blockchain.Store, because only the SQL store
// keeps reservations.
type blockIDReservationClearer interface {
	ClearBlockIDReservations(ctx context.Context) (int64, error)
}

// clearBlockIDReservations deletes every durable block-id reservation before the
// first block is deleted. A deleted block that is stored again gets a new, higher
// id, while a child reserved before the rewind would keep its older, lower id and
// land below its parent, which StoreBlock refuses. Clearing first means a run that
// fails part-way never leaves deleted blocks beside surviving reservations. There
// is no transaction to share: each DeleteBlock is its own store call.
//
// A block whose transactions were already stamped with a cleared reservation gets
// a fresh id when it is validated again, which leaves the old id with no blocks
// row, as any dropped reservation does.
func (e *env) clearBlockIDReservations(ctx context.Context) error {
	clearer, ok := e.blockchainStore.(blockIDReservationClearer)
	if !ok {
		return errors.NewStorageError("blockchain store %T cannot clear block id reservations", e.blockchainStore)
	}

	if e.opts.ForceNotIdle {
		e.logger.Warnf("--force-not-idle was given: a running node keeps block id reservations in memory too, and this tool cannot clear those; restart the node after the rewind so it does not hand out an id reserved before it")
	}

	cleared, err := clearer.ClearBlockIDReservations(ctx)
	if err != nil {
		return err
	}

	e.logger.Infof("cleared %d block id reservations before deleting blocks", cleared)

	return nil
}

func (e *env) rewindOneBlock(ctx context.Context, pf *preflightResult, bl blockToDelete) error {
	block, _, err := e.blockchainStore.GetBlock(ctx, bl.hash)
	if err != nil {
		return errors.NewStorageError("GetBlock", err)
	}

	subtrees, err := block.GetSubtrees(ctx, e.logger, e.subtreeStore, e.concurrency)
	if err != nil {
		return errors.NewStorageError("GetSubtrees", err)
	}

	// The block's proof file is its own, whichever of its subtrees another block shares. It goes
	// before anything else of the block's, at every utxostore_laneMigration setting, since a node set
	// back to off can still hold one. From shadow on a failed delete stops the rewind, so it changes
	// nothing and a rerun starts again; at off it is logged, as a lane bitmaps file's is.
	if delErr := e.subtreeStore.Del(ctx, bl.hash[:], fileformat.FileTypeLaneProof); delErr != nil && !errors.Is(delErr, errors.ErrNotFound) {
		if e.settings != nil && e.settings.UtxoStore.LaneMigration.Stamps() {
			return errors.NewStorageError("deleting the proof file of block %s", bl.hash.String(), delErr)
		}

		e.logger.Warnf("deleting the proof file of block %s failed, the rewind goes on with lanes off: %v", bl.hash.String(), delErr)
	}

	collector := newRemovalCollector()

	if err = forEachBlockTx(subtrees, func(hash *chainhash.Hash) error {
		_, delErr := e.deleteTxWithParents(ctx, hash, pf, collector, false)
		return delErr
	}); err != nil {
		return err
	}

	if block.CoinbaseTx != nil {
		if err = e.deleteCoinbase(ctx, pf, block.CoinbaseTx.TxIDChainHash()); err != nil {
			return err
		}
	}

	if err = e.flushCollector(ctx, collector); err != nil {
		return err
	}

	if err = e.deleteSubtreeBlobs(ctx, pf, block.Subtrees); err != nil {
		return err
	}

	if err = e.blockchainStore.DeleteBlock(ctx, bl.hash); err != nil {
		return errors.NewStorageError("DeleteBlock", err)
	}
	e.stats.BlocksDeleted++

	return nil
}

// forEachBlockTx calls fn for every transaction of a block's subtrees except the coinbase, in the
// order rewindOneBlock deletes them: subtrees in reverse, nodes in reverse. The coinbase placeholder
// at subtree 0 index 0 is skipped; the coinbase itself is handled through block.CoinbaseTx.
func forEachBlockTx(subtrees []*subtree.Subtree, fn func(hash *chainhash.Hash) error) error {
	for si := len(subtrees) - 1; si >= 0; si-- {
		st := subtrees[si]
		if st == nil {
			continue
		}

		for ni := len(st.Nodes) - 1; ni >= 0; ni-- {
			node := st.Nodes[ni]

			if si == 0 && ni == 0 {
				continue
			}
			if node.Hash.Equal(subtree.CoinbasePlaceholderHashValue) {
				continue
			}

			hash := node.Hash
			if err := fn(&hash); err != nil {
				return err
			}
		}
	}

	return nil
}

// deleteCoinbase handles the coinbase for the current block. When the
// coinbase is also referenced by a surviving block (extremely rare), only
// trim BlockIDs. Otherwise Delete outright. At lanes it is deleted without
// reading block IDs: a coinbase is mined by its own block, which the rewind
// deletes.
func (e *env) deleteCoinbase(ctx context.Context, pf *preflightResult, coinbaseHash *chainhash.Hash) error {
	// At lanes the read only says whether the coinbase is stored: its block IDs are not written.
	read := fields.BlockIDs
	if pf.judge != nil {
		read = fields.IsCoinbase
	}

	meta, err := e.utxoStore.Get(ctx, coinbaseHash, read)
	if err != nil {
		if isNotFound(err) {
			return nil
		}
		return errors.NewStorageError("Get coinbase %s", coinbaseHash.String(), err)
	}

	var blockIDs []uint32
	if pf.judge == nil {
		blockIDs = meta.BlockIDs
	}

	deletedHits, survivors := pf.partitionBlockIDs(blockIDs)
	if len(survivors) > 0 {
		if len(deletedHits) > 0 {
			removals := []utxo.BlockIDsRemoval{{TxHash: coinbaseHash, BlockIDs: deletedHits}}
			if err := e.utxoStore.RemoveBlockIDs(ctx, removals); err != nil {
				return errors.NewStorageError("RemoveBlockIDs coinbase", err)
			}
			e.stats.TxsBlockIDsTrimmed++
		}
		return nil
	}

	if err := e.utxoStore.Delete(ctx, coinbaseHash); err != nil {
		if !isNotFound(err) {
			return errors.NewStorageError("Delete coinbase", err)
		}

		return nil
	}
	e.stats.TxsDeleted++
	return nil
}

func (e *env) deleteSubtreeBlobs(ctx context.Context, pf *preflightResult, subtreeHashes []*chainhash.Hash) error {
	for _, sh := range subtreeHashes {
		if sh == nil {
			continue
		}

		shared, err := e.blockchainStore.HasBlockBelowHeightContainingSubtree(ctx, sh, pf.target)
		if err != nil {
			return errors.NewStorageError("HasBlockBelowHeightContainingSubtree", err)
		}
		if shared {
			e.stats.SubtreesSkippedShared++
			continue
		}

		for _, ft := range []fileformat.FileType{
			fileformat.FileTypeSubtree,
			fileformat.FileTypeSubtreeData,
			fileformat.FileTypeSubtreeMeta,
			fileformat.FileTypeSubtreeToCheck,
			fileformat.FileTypeSubtreeConflicting,
			fileformat.FileTypeSubtreeLaneBitmaps,
		} {
			if delErr := e.subtreeStore.Del(ctx, sh[:], ft); delErr != nil {
				// Best effort — tolerate NotFound per file type.
				e.logger.Debugf("subtree blob delete %s %s: %v", sh.String(), ft, delErr)
			}
		}
		e.stats.SubtreesDeleted++
	}
	return nil
}
