package blockvalidation

import (
	"context"
	"sync"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	safeconversion "github.com/bsv-blockchain/go-safe-conversion"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util/lane"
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
// below the checkpoint quick validation runs under, with a record missing unless
// evenWithEveryRecord is set, and not again in this process once it has finished a block. It does not run once the chain has gone half the UTXO
// retention past the block, because by then a missing record may be one the pruner deleted after
// it was spent, and writing it again would bring back spent outputs. At strict lane input it runs
// only when evenWithEveryRecord is set and every record its lane bitmaps files do not list exists.
func (u *BlockValidation) healIncompleteQuickValidation(ctx context.Context, blockHash *chainhash.Hash, evenWithEveryRecord ...bool) (bool, error) {
	// At lanes the mined write it repairs and the block ids it reads are gone; it never runs there.
	if u.settings.UtxoStore.LaneMigration.StopsMinedWrites() {
		return false, nil
	}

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

	// An invalid block is never on the main chain, so the main-chain check below refuses it. On the
	// netted route only quick validation stores a block, which finishes a cut run itself, and utxoset
	// refuses the un-mine the heal ends with, so the heal stops there before its first write.
	if !u.quickValidationMayHaveRun(block) || u.mustStayOnQuickValidation(block) {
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
		if err == nil && len(evenWithEveryRecord) > 0 && evenWithEveryRecord[0] {
			// A record names an id no stored block holds, as a heal that stopped part way leaves, so an
			// input may be unspent; the heal cannot run this far past the block, so leave it unmarked.
			return false, errors.NewProcessingError("[setTxMined][%s] a record of block %d names an id no stored block holds and the heal cannot run this far past it, so the block is left unmarked", blockHash.String(), block.Height)
		}

		return false, err
	}

	defer func() {
		if releaseErr := block.ReleaseSubtreeNodes(nil); releaseErr != nil {
			u.logger.Warnf("[setTxMined][%s] failed closing subtrees after finishing quick validation's records: %v", blockHash.String(), releaseErr)
		}
	}()

	// At strict lane input the subtrees' lane bitmaps files list the data-only transactions quick
	// validation stored no record for. Those are not counted missing, and the heal pass creates none.
	strict := u.settings.UtxoStore.LaneStrict()

	var withoutRecord map[int]*roaring64.Bitmap

	if strict {
		files, err := u.readMinedLaneFiles(ctx, block)
		if err != nil {
			return false, err
		}

		withoutRecord = files.noRecordBySubtree()
	}

	existing, carried, missing, total, err := u.countMissingRecords(ctx, block, withoutRecord)
	if err != nil || (missing == 0 && (len(evenWithEveryRecord) == 0 || !evenWithEveryRecord[0])) {
		return false, err
	}

	// At strict lane input a missing record the files do not list is refused: the blockchain store
	// refuses to store a block over a quick validation that stopped part way, so such a record is a
	// fault. The block stays not yet mined, with its lane bitmaps files kept. Records that all exist
	// but name an id no stored block holds, as a retry after a refused stale id reservation leaves
	// them, are healed, with the files kept: the pass creates no record they list.
	if strict && missing > 0 {
		lane.CountStrictRefusal(laneBlockValidationService, lane.StrictMinedStep, lane.StrictReasonHeal, 1)

		return false, errors.NewProcessingError("[setTxMined][%s] block %d has %d of %d records missing; strict lane input does not write them again, so the block is left not yet mined", blockHash.String(), block.Height, missing, total)
	}

	// Before strict lane input the mined step builds the block's rows from its subtrees' lane bitmaps
	// files, which predate the records this heal creates. Deleted before the heal's first write, the
	// mined step writes each one again from the records whenever it next runs, however far the heal got.
	if !strict {
		if err = u.deleteLaneBitmapsFiles(ctx, block); err != nil {
			return false, err
		}
	}

	markerID, err := u.healMarkerID(ctx, block.Hash())
	if err != nil {
		return false, err
	}

	if err = u.setBlockIDOn(ctx, block, markerID, existing, false); err != nil {
		return false, err
	}

	u.logger.Warnf("[setTxMined][%s] block %d holds records of a quick validation that stopped part way (%d of %d never written); running its create and spend pass again", blockHash.String(), block.Height, missing, total)

	if err = block.ReleaseSubtreeNodes(nil); err != nil {
		return false, err
	}

	// In parent order, so a kill part way leaves records missing, which brings the heal back, rather
	// than records whose inputs are unspent, which setMined would pass.
	if _, err = u.processBlockSubtrees(withHealPass(ctx, withoutRecord), block, u.quickValidateOutpointOnly(block), nil); err != nil {
		return false, err
	}

	if err = u.dropUnstoredIDs(ctx, block, meta.ID, markerID, existing, carried); err != nil {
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

	// The override counts only with its hash, as catch-up and the blockchain store read it.
	override := u.settings.BlockValidation.CatchupCheckpointHeight

	return u.settings.BlockValidation.CatchupCheckpointHash != "" && override > 0 && block.Height <= uint32(override)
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

// recordReadChunk is the most records countMissingRecords reads in one batch. A var so tests can
// shrink it.
var recordReadChunk = 1000

// countMissingRecords loads block's subtrees and counts the transactions, coinbase aside, that
// have no record in the UTXO store and that withoutRecord, by subtree index and node index, does
// not list. It returns those that have one by subtree index, and by each block id their records carry.
func (u *BlockValidation) countMissingRecords(ctx context.Context, block *model.Block, withoutRecord map[int]*roaring64.Bitmap) (existing map[int][]*chainhash.Hash, carried map[uint32]map[int][]*chainhash.Hash, missing, total int, err error) {
	subtrees, err := block.GetSubtrees(ctx, u.logger, u.subtreeStore, u.settings.Block.GetAndValidateSubtreesConcurrency)
	if err != nil {
		return nil, nil, 0, 0, err
	}

	var (
		unresolved  []*utxo.UnresolvedMetaData
		subtreeIdxs []int
		nodeIdxs    []uint64
	)

	for subtreeIdx, subtree := range subtrees {
		for nodeIdx, node := range subtree.Nodes {
			if node.Hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) {
				continue
			}

			unresolved = append(unresolved, &utxo.UnresolvedMetaData{Hash: node.Hash, Idx: len(unresolved)})
			subtreeIdxs = append(subtreeIdxs, subtreeIdx)
			nodeIdxs = append(nodeIdxs, uint64(nodeIdx)) //nolint:gosec // a node index is never negative
		}
	}

	// In chunks: Aerospike refuses a batch over its batch-max-requests, 5,000 keys per node by
	// default, and its reads take no context.
	for start := 0; start < len(unresolved); start += recordReadChunk {
		if err = ctx.Err(); err != nil {
			return nil, nil, 0, 0, err
		}

		end := min(start+recordReadChunk, len(unresolved))
		if err = u.utxoStore.BatchDecorate(ctx, unresolved[start:end], fields.BlockIDs); err != nil {
			return nil, nil, 0, 0, err
		}
	}

	existing = make(map[int][]*chainhash.Hash)
	carried = make(map[uint32]map[int][]*chainhash.Hash)

	for _, item := range unresolved {
		switch {
		case item.Err == nil:
			subtreeIdx := subtreeIdxs[item.Idx]
			existing[subtreeIdx] = append(existing[subtreeIdx], &item.Hash)

			if item.Data == nil {
				continue
			}

			for _, id := range item.Data.BlockIDs {
				if carried[id] == nil {
					carried[id] = make(map[int][]*chainhash.Hash)
				}

				carried[id][subtreeIdx] = append(carried[id][subtreeIdx], &item.Hash)
			}
		case errors.Is(item.Err, errors.ErrTxNotFound):
			if listed := withoutRecord[subtreeIdxs[item.Idx]]; listed == nil || !listed.Contains(nodeIdxs[item.Idx]) {
				missing++
			}
		default:
			return nil, nil, 0, 0, item.Err
		}
	}

	return existing, carried, missing, len(unresolved), nil
}

// healMarkerHash is the hash the heal of blockHash reserves its marker id under. No block has it, and
// the id comes from the block id sequence, so no block ever holds it either.
func healMarkerHash(blockHash *chainhash.Hash) chainhash.Hash {
	return chainhash.DoubleHashH(append([]byte("teranode heal in progress "), blockHash[:]...))
}

// healMarkerID is the id the heal of blockHash tags the block's existing records with before its pass.
// A kill part way through the pass can leave every record present and some inputs unspent, which no
// missing record shows; the id left on the records makes setMined's unstored-id trigger run the heal
// again. It is reserved under healMarkerHash, so it comes from the block id sequence and no block
// ever holds it.
func (u *BlockValidation) healMarkerID(ctx context.Context, blockHash *chainhash.Hash) (uint32, error) {
	marker := healMarkerHash(blockHash)

	id, err := u.blockchainClient.AssignBlockID(ctx, &marker)
	if err != nil {
		return 0, err
	}

	return safeconversion.Uint64ToUint32(id)
}

// deleteLaneBitmapsFiles deletes, at utxostore_laneMigration shadow, the lane bitmaps file of each
// of block's subtrees.
func (u *BlockValidation) deleteLaneBitmapsFiles(ctx context.Context, block *model.Block) error {
	if !u.settings.UtxoStore.LaneMigration.Stamps() || u.subtreeStore == nil {
		return nil
	}

	for i, hash := range block.Subtrees {
		if err := u.subtreeStore.Del(ctx, hash[:], fileformat.FileTypeSubtreeLaneBitmaps); err != nil && !errors.Is(err, errors.ErrNotFound) {
			return errors.NewStorageError("[setTxMined][%s] deleting the lane bitmaps of subtree %d (%s) before the heal", block.Hash().String(), i, hash.String(), err)
		}
	}

	return nil
}

// setBlockIDOn tags records, by subtree index, with id, or takes id off them when unset.
func (u *BlockValidation) setBlockIDOn(ctx context.Context, block *model.Block, id uint32, records map[int][]*chainhash.Hash, unset bool) error {
	for subtreeIdx, hashes := range records {
		info := utxo.MinedBlockInfo{BlockID: id, BlockHeight: block.Height, SubtreeIdx: subtreeIdx, UnsetMined: unset}

		if err := utxo.SetMinedMultiChunked(ctx, u.logger, u.utxoStore, hashes, info,
			u.settings.UtxoStore.MaxMinedBatchSize, u.settings.UtxoStore.MaxMinedRoutines); err != nil {
			return err
		}
	}

	return nil
}

// dropUnstoredIDs takes off the block's records, once the heal's pass is done, the marker and every
// other id they carried that no stored block holds: the mark of an earlier heal that stopped part way,
// under another marker id if a rewind cleared its reservation, and the id an older quick validation
// reserved and never stored. A record left naming such an id would make a later setMined past half
// the retention leave the block unmarked.
func (u *BlockValidation) dropUnstoredIDs(ctx context.Context, block *model.Block, blockID, markerID uint32,
	existing map[int][]*chainhash.Hash, carried map[uint32]map[int][]*chainhash.Hash) error {
	if err := u.setBlockIDOn(ctx, block, markerID, existing, true); err != nil {
		return err
	}

	for id, records := range carried {
		if id == blockID || id == markerID {
			continue
		}

		if _, err := u.blockchainClient.GetBlockByID(ctx, uint64(id)); err == nil {
			continue
		} else if !errors.Is(err, errors.ErrBlockNotFound) {
			return err
		}

		if err := u.setBlockIDOn(ctx, block, id, records, true); err != nil {
			return err
		}
	}

	return nil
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
// It reports true when the heal ran.
func (u *BlockValidation) healIfRecordsNameAnUnstoredBlock(ctx context.Context, blockHash *chainhash.Hash, ids []uint32) (bool, error) {
	unstored, err := u.recordsNameAnUnstoredBlock(ctx, ids)
	if err != nil || !unstored {
		return false, err
	}

	return u.healIncompleteQuickValidation(ctx, blockHash, true)
}

// recordsNameAnUnstoredBlock reports whether one of ids, block ids the block's records carry, has no
// stored block. setMined passes the ids its slow path asked about, and the stored-rows shortcut adds
// every id the records hold, failed batches included.
func (u *BlockValidation) recordsNameAnUnstoredBlock(ctx context.Context, ids []uint32) (bool, error) {
	for _, id := range ids {
		if _, err := u.blockchainClient.GetBlockByID(ctx, uint64(id)); err == nil {
			continue
		} else if !errors.Is(err, errors.ErrBlockNotFound) {
			return false, err
		}

		return true, nil
	}

	return false, nil
}
