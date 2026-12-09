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
// the subtree holding a transaction from its lane position. The mined step writes it, for every
// block, this node's own included, from the lane bitmaps files it reads for the rows, after the
// strict checks and before the rows insert. So at strict lane input a block this step marks mined
// has its file. A block marked mined before this step wrote files, or whose write failed before
// strict, can lack one until a backfill or a later run of this step writes it. It is kept as long
// as the block's subtree files: written with the longer of the two subtree retentions, made permanent by the block persister with them, extended with them after a
// failed attempt or a conflicting rewrite, and deleted with them by the rewind tool. A block with
// no subtrees has no proof file: its coinbase is the whole block.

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

// storeMinedProofFile writes block's proof file for the mined step. Before strict lane input a
// failure is counted and logged and the step goes on; at strict it refuses the block
// (refuseMinedStep), which stays not yet mined for the retry.
func (u *BlockValidation) storeMinedProofFile(ctx context.Context, block *model.Block, blockID uint32, files *minedLaneFiles) error {
	err := u.writeMinedProofFile(ctx, block, blockID, files)
	if err == nil {
		return nil
	}

	lane.CountProofFileFailure(lane.BlockPeer)

	if u.settings.UtxoStore.LaneStrict() {
		return refuseMinedStep(block, lane.StrictReasonProofFile, 1, err)
	}

	u.logger.Warnf("[setTxMined][%s] the block's proof file could not be built, written or kept with its subtree files, and the step goes on to its rows: %v", block.Hash().String(), err)

	return nil
}

// writeMinedProofFile encodes and writes block's proof file, then keeps it as long as the block's
// subtree files (keepProofFileWithItsSubtrees). A block with no subtrees has none.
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

	// As a rewritten lane bitmaps file: from the higher of the block's height and the current one,
	// with the longer of the two retentions the subtree files' writers use.
	dah := max(block.Height, u.utxoStore.GetBlockHeight()) + max(u.subtreeBlockHeightRetention, u.settings.GlobalBlockHeightRetention)

	if err = u.subtreeStore.Set(ctx, hash[:], fileformat.FileTypeLaneProof, data,
		bloboptions.WithAllowOverwrite(true), bloboptions.WithDeleteAt(dah)); err != nil {
		return errors.NewStorageError("[setTxMined][%s] storing the block's proof file", hash.String(), err)
	}

	return u.keepProofFileWithItsSubtrees(ctx, block)
}

// keepProofFileWithItsSubtrees makes block's proof file, just written with a deletion height,
// permanent when the block persister has already made the block's subtree files permanent: the
// persister promotes the proof file only after every subtree file, and passes over one not yet
// written. So a first subtree file that is permanent after the write means the persister may have
// passed the proof file over, and one that is not means its promotion is still to come and finds
// the file. When the check fails it tries to make the file permanent, so it is kept too long rather
// than deleted early, and returns the error; if that also fails, the file keeps its deletion height.
func (u *BlockValidation) keepProofFileWithItsSubtrees(ctx context.Context, block *model.Block) error {
	hash := block.Hash()

	permanent, err := u.subtreeFilePermanent(ctx, block.Subtrees[0][:])
	if err != nil {
		keepCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), keepLaneBitmapsTimeout)
		if keepErr := u.subtreeStore.SetDAH(keepCtx, hash[:], fileformat.FileTypeLaneProof, 0); keepErr != nil {
			u.logger.Errorf("[setTxMined][%s] making the block's proof file permanent after its check failed: %v", hash.String(), keepErr)
		}

		cancel()

		return errors.NewStorageError("[setTxMined][%s] keeping the block's proof file as long as its subtree files", hash.String(), err)
	}

	if !permanent {
		return nil
	}

	if err = u.subtreeStore.SetDAH(ctx, hash[:], fileformat.FileTypeLaneProof, 0); err != nil {
		return errors.NewStorageError("[setTxMined][%s] making the block's proof file permanent with its subtree files", hash.String(), err)
	}

	return nil
}
