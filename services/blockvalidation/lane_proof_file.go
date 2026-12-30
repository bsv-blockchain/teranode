package blockvalidation

import (
	"context"
	"maps"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	bloboptions "github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// A block's proof file (util/lane ProofFile), at utxostore_laneMigration shadow and later: the
// block's subtrees in block order, each with the positions it took by lane, so a merkle proof finds
// the subtree holding a transaction from its lane position. The mined step writes it on each run
// that reaches the write, for every block, this node's own included, from the lane bitmaps files it
// reads for the rows, after the strict checks and before the rows insert, and checks it is still
// there after the insert (confirmMinedProofFile). So at strict lane input a block this step marks
// mined has its file, holding the positions its rows hold, unless the pruner deletes it after that
// check. A run again that keeps a converted block's stored rows (judgeStoredLaneRows) writes the file
// from the lane bitmaps files too, so it lacks the positions the conversion added to the rows. A pruner that acquired the file's deletion row before this step cancelled it works through
// its batch one row at a time: pruner_blobDeletionBatchSize rows (1000 by default) plus the rows
// the pass already tried, so up to twice the setting. That delete can land any time until it
// reaches the row; only the backfill, or a run after mined_set is cleared, writes the file again.
// Before strict a block can be marked mined with no file from this step: marked before this step
// wrote files, its write failed, or a stored-rows shortcut marked it on a run that stopped before
// the write (markMinedAfterIncompleteWrite, or markMinedIfLaneRowsStored after rows that could not
// be built). It can also be marked with a file whose positions differ from the stored rows
// (markMinedIfLaneRowsStored after a failed insert keeps the rows stored before), with one as
// incomplete as its lane bitmaps files (a count mismatch the step logs and lets through), or with
// one due for deletion before its subtree files (a keep that failed and could not make it permanent
// again). This step does not run again for a block while it stays marked mined, so the backfill
// repairs such a file, and has to overwrite a proof file that is there rather than pass over it; a
// later run after something clears mined_set, such as a revalidation, writes it again too.
// Otherwise it lives as the block's subtree files do: written permanent and lowered to the longer
// of the two subtree retentions unless they are permanent already, made permanent by the block
// persister with them, extended with them after a failed attempt or a conflicting rewrite, and
// deleted with them by the rewind tool. A block with no subtrees has no proof file: its coinbase is
// the whole block.

// minedProofFile is block's proof file from files, its subtrees' lane bitmaps in subtree order,
// with the coinbase's position in the coinbase lane (lane.CoinbaseLaneBitmaps) in subtree 0, which
// holds the coinbase. Block ID 0 gives the coinbase no position. files' bitmaps are left as they
// are: the rows are built from them.
func minedProofFile(block *model.Block, blockID uint32, files *minedLaneFiles) (lane.ProofFile, error) {
	if len(files.bitmaps) != len(block.Subtrees) {
		return lane.ProofFile{}, errors.NewProcessingError("%d lane bitmaps for %d subtrees", len(files.bitmaps), len(block.Subtrees))
	}

	p := lane.ProofFile{BlockHash: *block.Hash(), Subtrees: make([]lane.SubtreeBitmaps, len(block.Subtrees))}

	for i, hash := range block.Subtrees {
		p.Subtrees[i] = lane.SubtreeBitmaps{SubtreeHash: *hash, Lanes: files.bitmaps[i]}
	}

	coinbase := lane.CoinbaseLaneBitmaps(blockID)
	if coinbase == nil || len(p.Subtrees) == 0 {
		return p, nil
	}

	first := maps.Clone(p.Subtrees[0].Lanes)
	if first == nil {
		first = lane.LaneBitmaps{}
	}

	position := coinbase[lane.CoinbaseLane]
	if bm, ok := first[lane.CoinbaseLane]; ok {
		position = bm.Clone()
		position.Or(coinbase[lane.CoinbaseLane])
	}

	first[lane.CoinbaseLane] = position
	p.Subtrees[0].Lanes = first

	return p, nil
}

// storeMinedProofFile writes block's proof file for the mined step, and reports whether it wrote
// one. A failure goes to proofFileFailed.
func (u *BlockValidation) storeMinedProofFile(ctx context.Context, block *model.Block, blockID uint32, files *minedLaneFiles) (bool, error) {
	err := u.writeMinedProofFile(ctx, block, blockID, files)
	if err == nil {
		return len(block.Subtrees) > 0, nil
	}

	return false, u.proofFileFailed(block, err)
}

// confirmMinedProofFile runs after the rows insert, the last step before mined_set, and checks that
// the proof file this attempt wrote is still there. A pruner that took the file's deletion row
// before this attempt cancelled it deletes the rewritten file from its copy of the row, so a file
// found missing is written and kept again, and one still missing fails as a failed write does. A
// delete that lands after this check is not caught.
func (u *BlockValidation) confirmMinedProofFile(ctx context.Context, block *model.Block, blockID uint32, files *minedLaneFiles) error {
	hash := block.Hash()

	exists, err := u.subtreeStore.Exists(ctx, hash[:], fileformat.FileTypeLaneProof)
	if err == nil && !exists {
		u.logger.Warnf("[setTxMined][%s] the block's proof file was deleted after this attempt wrote it, and is written again", hash.String())

		if err = u.writeMinedProofFile(ctx, block, blockID, files); err == nil {
			if exists, err = u.subtreeStore.Exists(ctx, hash[:], fileformat.FileTypeLaneProof); err == nil && !exists {
				err = errors.NewStorageError("[setTxMined][%s] the block's proof file was deleted again after it was written", hash.String())
			}
		}
	}

	if err != nil {
		return u.proofFileFailed(block, err)
	}

	return nil
}

// proofFileFailed counts a failed proof file. At strict lane input it refuses the block
// (refuseMinedStep), which stays not yet mined for the retry; before strict it logs, and the step
// goes on.
func (u *BlockValidation) proofFileFailed(block *model.Block, err error) error {
	lane.CountProofFileFailure(lane.BlockPeer)

	if u.settings.UtxoStore.LaneStrict() {
		return refuseMinedStep(block, lane.StrictReasonProofFile, 1, err)
	}

	u.logger.Warnf("[setTxMined][%s] the block's proof file could not be built, written, kept with its subtree files or confirmed, and the step goes on: %v", block.Hash().String(), err)

	return nil
}

// writeMinedProofFile encodes and writes block's proof file, then gives it the life of the block's
// subtree files. A block with no subtrees has none.
func (u *BlockValidation) writeMinedProofFile(ctx context.Context, block *model.Block, blockID uint32, files *minedLaneFiles) error {
	if len(block.Subtrees) == 0 {
		return nil
	}

	p, err := minedProofFile(block, blockID, files)
	if err != nil {
		return errors.NewProcessingError("[setTxMined][%s] building the block's proof file", block.Hash().String(), err)
	}

	data, err := lane.EncodeProofFile(p)
	if err != nil {
		return errors.NewProcessingError("[setTxMined][%s] encoding the block's proof file", block.Hash().String(), err)
	}

	hash := block.Hash()

	// As a rewritten lane bitmaps file: a deletion an earlier attempt scheduled is cancelled first,
	// since a write with no deletion height does not cancel it, and the file is then written with
	// none. A failed first check, or a stop before it, leaves the file kept for good. An attempt
	// stopped between its lowering and its second check can leave it lowered under subtree files the
	// block persister promoted in between; the next attempt cancels that.
	if err = u.subtreeStore.SetDAH(ctx, hash[:], fileformat.FileTypeLaneProof, 0); err != nil && !errors.Is(err, errors.ErrNotFound) {
		return errors.NewStorageError("[setTxMined][%s] cancelling an earlier deletion of the block's proof file", hash.String(), err)
	}

	if err = u.subtreeStore.Set(ctx, hash[:], fileformat.FileTypeLaneProof, data, bloboptions.WithAllowOverwrite(true)); err != nil {
		return errors.NewStorageError("[setTxMined][%s] storing the block's proof file", hash.String(), err)
	}

	// The block persister promotes the proof file after every subtree file, so the first subtree
	// file stands for them all. It is lowered to the deletion height a rewritten lane bitmaps file is.
	// A block that shares its first subtree with a persisted block finds it permanent and keeps its
	// proof file for good, even if the block never reaches the main chain: a small file kept too
	// long, never one deleted too early.
	if err = u.keepLaneFileWithSubtree(ctx, block.Subtrees[0], hash, fileformat.FileTypeLaneProof, u.rewrittenLaneBitmapsDAH(block)); err != nil {
		return errors.NewStorageError("[setTxMined][%s] keeping the block's proof file as long as its subtree files", hash.String(), err)
	}

	return nil
}
