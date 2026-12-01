package blockvalidation

import (
	"context"
	"slices"
	"sync"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	safeconversion "github.com/bsv-blockchain/go-safe-conversion"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
)

// minedStatusNotWrittenKey marks setTxMinedStatus failing to write the block's mined status to
// its UTXO records, which is how a missing record fails it.
const minedStatusNotWrittenKey = "mined_status_not_written"

// markMinedStatusNotWritten tags err with minedStatusNotWrittenKey. err must be non-nil.
func markMinedStatusNotWritten(err *errors.Error) error {
	err.SetData(minedStatusNotWrittenKey, true)
	return err
}

// retrySetMinedAfterHeal runs when setTxMinedStatus failed for blockHash. If the block is one a
// quick validation stopped part way and another route then stored, as a shutdown during quick
// validation left mainnet's block 398,436, it finishes the block's records and marks the block
// again. Otherwise it returns setMinedErr unchanged. It costs nothing until setMined has failed to
// write the block's records, the one failure a missing record causes.
func (u *BlockValidation) retrySetMinedAfterHeal(ctx context.Context, blockHash *chainhash.Hash, setMinedErr error) error {
	if !hasErrorMarker(setMinedErr, minedStatusNotWrittenKey) || ctx.Err() != nil {
		return setMinedErr
	}

	healed, err := u.healIncompleteQuickValidation(ctx, blockHash)
	if err != nil {
		u.logger.Warnf("[setTxMined][%s] could not finish the records of a quick validation that stopped part way: %v", blockHash.String(), err)

		return setMinedErr
	}

	if !healed {
		return setMinedErr
	}

	return u.setTxMinedStatus(ctx, blockHash, false)
}

// healIncompleteQuickValidation finishes a stored block whose quick validation stopped part way.
// Quick validation writes a block's records before it stores the block. When it stops part way
// and another route stores the block, the records it never wrote are never written, and setMined
// fails on them for good. This runs quick validation's own create and spend pass over the stored
// block again: it creates the records that are missing, spends again, which the same spender is
// allowed to do, and tags every record with the block. An input another transaction has spent is
// refused there as it always is, and the block stays unmarked.
//
// It reports true when it ran that pass. It runs only for a valid block on the main chain, at or
// below the checkpoint quick validation runs under, whose records are missing, and at most once
// per block while this process runs. It does not run once the chain has gone half the UTXO
// retention past the block, because by then a missing record may be one the pruner deleted after
// it was spent, and writing it again would bring back spent outputs.
func (u *BlockValidation) healIncompleteQuickValidation(ctx context.Context, blockHash *chainhash.Hash, evenWithEveryRecord ...bool) (bool, error) {
	if _, done := u.quickValidationHealed.Load(*blockHash); done {
		return false, nil
	}

	block, err := u.blockchainClient.GetBlock(ctx, blockHash)
	if err != nil {
		return false, err
	}

	_, meta, err := u.blockchainClient.GetBlockHeader(ctx, blockHash)
	if err != nil {
		return false, err
	}

	if meta.Invalid || !u.quickValidationMayHaveRun(block) {
		return false, nil
	}

	onMainChain, err := u.blockchainClient.CheckBlockIsInCurrentChain(ctx, []uint32{meta.ID})
	if err != nil {
		return false, err
	}

	if !onMainChain {
		return false, nil
	}

	if pruned, err := u.recordsMayBePruned(ctx, block); err != nil || pruned {
		return false, err
	}

	defer func() {
		if releaseErr := block.ReleaseSubtreeNodes(nil); releaseErr != nil {
			u.logger.Warnf("[setTxMined][%s] failed closing subtrees after finishing quick validation's records: %v", blockHash.String(), releaseErr)
		}
	}()

	existing, missing, total, err := u.countMissingRecords(ctx, block)
	if err != nil || (missing == 0 && (len(evenWithEveryRecord) == 0 || !evenWithEveryRecord[0])) {
		return false, err
	}

	markerID, err := u.markHealInProgress(ctx, block, existing)
	if err != nil {
		return false, err
	}

	u.logger.Warnf("[setTxMined][%s] block %d holds records of a quick validation that stopped part way (%d of %d never written); running its create and spend pass again", blockHash.String(), block.Height, missing, total)

	if err = block.ReleaseSubtreeNodes(nil); err != nil {
		return false, err
	}

	// In parent order, so a kill part way leaves records missing, which brings the heal back, rather
	// than records whose inputs are unspent, which setMined would pass.
	if _, err = u.processBlockSubtrees(withHealPass(ctx), block, u.quickValidateOutpointOnly(block), nil); err != nil {
		return false, err
	}

	if err = u.unmarkHealInProgress(ctx, block, existing, markerID); err != nil {
		return false, err
	}

	// No unlock pass: the setMined that follows clears the lock flag on every record it marks.
	u.quickValidationHealed.Store(*blockHash, struct{}{})
	u.logger.Infof("[setTxMined][%s] wrote the missing records of block %d", blockHash.String(), block.Height)

	return true, nil
}

// quickValidationMayHaveRun reports whether quick validation can have written block's records: it
// runs at or below the highest hardcoded checkpoint, and up to the catch-up checkpoint override.
func (u *BlockValidation) quickValidationMayHaveRun(block *model.Block) bool {
	if block.Height <= blockchain.HighestCheckpointHeight(u.settings.ChainCfgParams.Checkpoints) {
		return true
	}

	override := u.settings.BlockValidation.CatchupCheckpointHeight

	return override > 0 && block.Height <= uint32(override)
}

// recordsMayBePruned reports whether a record of block may have been deleted by the pruner. A
// record is deleted once the chain reaches its delete-at height, which is set when its last
// output is spent: the spending block's height plus the UTXO retention. Its outputs are spent at
// the block's height or later, and the store's height trails the chain by a few blocks at most,
// so while the chain is under half the retention past the block none can have been deleted.
// Retention 0 sets no delete-at height, so nothing is pruned.
func (u *BlockValidation) recordsMayBePruned(ctx context.Context, block *model.Block) (bool, error) {
	retention := u.settings.GetUtxoStoreBlockHeightRetention()
	if retention == 0 {
		return false, nil
	}

	bestHeight, _, err := u.blockchainClient.GetBestHeightAndTime(ctx)
	if err != nil {
		return false, err
	}

	if bestHeight < block.Height+retention/2 {
		return false, nil
	}

	u.logger.Warnf("[setTxMined][%s] not writing the missing records of block %d: the chain is at %d, half the UTXO retention of %d or more past it, so a missing record may have been pruned", block.Hash().String(), block.Height, bestHeight, retention)

	return true, nil
}

// countMissingRecords loads block's subtrees and counts the transactions, coinbase aside, that
// have no record in the UTXO store. It returns those that have one by subtree index.
func (u *BlockValidation) countMissingRecords(ctx context.Context, block *model.Block) (existing map[int][]*chainhash.Hash, missing, total int, err error) {
	subtrees, err := block.GetSubtrees(ctx, u.logger, u.subtreeStore, u.settings.Block.GetAndValidateSubtreesConcurrency)
	if err != nil {
		return nil, 0, 0, err
	}

	var (
		unresolved  []*utxo.UnresolvedMetaData
		subtreeIdxs []int
	)

	for subtreeIdx, subtree := range subtrees {
		for _, node := range subtree.Nodes {
			if node.Hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) {
				continue
			}

			unresolved = append(unresolved, &utxo.UnresolvedMetaData{Hash: node.Hash, Idx: len(unresolved)})
			subtreeIdxs = append(subtreeIdxs, subtreeIdx)
		}
	}

	if err = u.utxoStore.BatchDecorate(ctx, unresolved, fields.BlockIDs); err != nil {
		return nil, 0, 0, err
	}

	existing = make(map[int][]*chainhash.Hash)

	for _, item := range unresolved {
		switch {
		case item.Err == nil:
			existing[subtreeIdxs[item.Idx]] = append(existing[subtreeIdxs[item.Idx]], &item.Hash)
		case errors.Is(item.Err, errors.ErrTxNotFound):
			missing++
		default:
			return nil, 0, 0, item.Err
		}
	}

	return existing, missing, len(unresolved), nil
}

// markHealInProgress tags the records of block that exist with an id no stored block holds, before
// the heal's pass writes anything, and returns that id, or 0 when no record exists. A kill part way
// through the pass can leave every record present and some inputs unspent, which no missing record
// shows; the id it leaves on the records makes setMined's unstored-id trigger run the heal again.
// unmarkHealInProgress takes the id off once the pass is done, so a record carrying it means a heal
// that stopped part way.
func (u *BlockValidation) markHealInProgress(ctx context.Context, block *model.Block, existing map[int][]*chainhash.Hash) (uint32, error) {
	if len(existing) == 0 {
		return 0, nil
	}

	markerID, err := u.healMarkerID(ctx, block.Hash())
	if err != nil {
		return 0, err
	}

	return markerID, u.setHealMarker(ctx, block, existing, markerID, false)
}

// unmarkHealInProgress takes markHealInProgress's id off the records it tagged.
func (u *BlockValidation) unmarkHealInProgress(ctx context.Context, block *model.Block, existing map[int][]*chainhash.Hash, markerID uint32) error {
	if markerID == 0 {
		return nil
	}

	return u.setHealMarker(ctx, block, existing, markerID, true)
}

func (u *BlockValidation) setHealMarker(ctx context.Context, block *model.Block, existing map[int][]*chainhash.Hash, markerID uint32, unset bool) error {
	for subtreeIdx, hashes := range existing {
		info := utxo.MinedBlockInfo{BlockID: markerID, BlockHeight: block.Height, SubtreeIdx: subtreeIdx, UnsetMined: unset}

		if err := utxo.SetMinedMultiChunked(ctx, u.logger, u.utxoStore, hashes, info,
			u.settings.UtxoStore.MaxMinedBatchSize, u.settings.UtxoStore.MaxMinedRoutines); err != nil {
			return err
		}
	}

	return nil
}

// healMarkerID is the id the heal of blockHash marks its records with: one reserved under a hash
// derived from the block's, which no block has, so every run of the heal gets the same one.
func (u *BlockValidation) healMarkerID(ctx context.Context, blockHash *chainhash.Hash) (uint32, error) {
	marker := chainhash.DoubleHashH(append([]byte("teranode heal in progress "), blockHash[:]...))

	id, err := u.blockchainClient.AssignBlockID(ctx, &marker)
	if err != nil {
		return 0, err
	}

	return safeconversion.Uint64ToUint32(id)
}

// ancestorQueryRecorder passes CheckBlockIsAncestorOfBlock through and keeps every block id it was
// asked about. model.UpdateTxMinedStatus asks it about the ids its records carry that are neither
// the block's own nor a recent ancestor's, so in normal running it is never called.
type ancestorQueryRecorder struct {
	client interface {
		CheckBlockIsAncestorOfBlock(ctx context.Context, blockIDs []uint32, blockHash *chainhash.Hash) (bool, error)
	}

	mu      sync.Mutex
	queried map[uint32]struct{}
}

func (r *ancestorQueryRecorder) CheckBlockIsAncestorOfBlock(ctx context.Context, blockIDs []uint32, blockHash *chainhash.Hash) (bool, error) {
	r.mu.Lock()
	if r.queried == nil {
		r.queried = make(map[uint32]struct{}, len(blockIDs))
	}

	for _, id := range blockIDs {
		r.queried[id] = struct{}{}
	}
	r.mu.Unlock()

	return r.client.CheckBlockIsAncestorOfBlock(ctx, blockIDs, blockHash)
}

func (r *ancestorQueryRecorder) ids() []uint32 {
	r.mu.Lock()
	defer r.mu.Unlock()

	ids := make([]uint32, 0, len(r.queried))
	for id := range r.queried {
		ids = append(ids, id)
	}

	return ids
}

// healIfRecordsNameAnUnstoredBlock runs the heal when a record of the block carries an id no stored
// block holds. Quick validation tags its records with the id it reserved and stores the block under
// that id, so such an id means a run that stopped part way, before another route stored the block or
// during an earlier heal. Its records can all exist with their inputs unspent, which no missing
// record would show. ids are the ones setMined's slow path asked about, empty in normal running.
func (u *BlockValidation) healIfRecordsNameAnUnstoredBlock(ctx context.Context, blockHash *chainhash.Hash, ids []uint32) error {
	for _, id := range ids {
		if _, err := u.blockchainClient.GetBlockByID(ctx, uint64(id)); err == nil {
			continue
		} else if !errors.Is(err, errors.ErrBlockNotFound) {
			return err
		}

		healed, err := u.healIncompleteQuickValidation(ctx, blockHash, true)
		if err != nil || healed {
			return err
		}

		return u.refuseInterruptedHeal(ctx, blockHash, ids)
	}

	return nil
}

// refuseInterruptedHeal fails setMined when the heal did not run and ids include the mark of a heal
// that stopped part way: an input may still be unspent, so the block must stay unmarked. Any other
// id no stored block holds, such as one an older quick validation reserved, leaves setMined to go on.
func (u *BlockValidation) refuseInterruptedHeal(ctx context.Context, blockHash *chainhash.Hash, ids []uint32) error {
	if _, done := u.quickValidationHealed.Load(*blockHash); done {
		return nil
	}

	markerID, err := u.healMarkerID(ctx, blockHash)
	if err != nil {
		return err
	}

	if slices.Contains(ids, markerID) {
		return errors.NewProcessingError("[setTxMined][%s] records carry the mark of a heal that stopped part way and the heal cannot run again, so the block is left unmarked", blockHash.String())
	}

	return nil
}
