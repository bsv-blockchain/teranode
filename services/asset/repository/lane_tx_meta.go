package repository

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
)

// GetTxMetaPlaced is GetTxMeta that, at utxostore_laneMigration lanes, also answers where a
// transaction mined since the switch was mined. The mined write has stopped there, so such a record
// lists no block: its own lane position on the main chain's lane rows names the block and height,
// and the block's proof file names the subtree. settled is true when only a lane floor took the
// position: the transaction is mined in a settled main-chain block, and nothing names which, so
// the metadata lists no block. A record that lists blocks, from before the switch, is returned as
// it is. At off and shadow it is GetTxMeta.
func (repo *Repository) GetTxMetaPlaced(ctx context.Context, hash *chainhash.Hash) (*meta.Data, bool, error) {
	md, err := repo.GetTxMeta(ctx, hash)
	if err != nil || md == nil || len(md.BlockIDs) > 0 || repo.settings == nil || !repo.settings.UtxoStore.LaneMigration.StopsMinedWrites() {
		return md, false, err
	}

	withLane, err := repo.UtxoStore.Get(ctx, hash, fields.LanePosition)
	if err != nil {
		return nil, false, err
	}

	p := lanereader.Current().PlaceOnMain(withLane.LanePosition)

	switch {
	case p.Unjudged == lanereader.KindNoPosition:
		// A record with no lane position was never given one, so no block took it: not mined, as the
		// record says.
		return md, false, nil
	case p.Unjudged != "":
		return nil, false, errors.NewServiceUnavailableError("the lane index cannot say whether %s is mined (%s)", hash.String(), p.Unjudged)
	case !p.Mined:
		// A main-chain block still without rows reads not mined, as today before its mined write.
		return md, false, nil
	case p.BlockID == 0:
		return md, true, nil
	}

	subtreeIdx, err := repo.laneSubtreeIdx(ctx, p.BlockID, withLane.LanePosition)
	if err != nil {
		return nil, false, err
	}

	md.BlockIDs = []uint32{p.BlockID}
	md.BlockHeights = []uint32{p.Height}
	md.SubtreeIdxs = []int{subtreeIdx}

	return md, false, nil
}

// laneSubtreeIdx is the index, in block blockID, of the subtree that holds lane position pos, from
// the block's proof file. A coinbase is in the first subtree. -1 when the proof file names no subtree
// for pos.
func (repo *Repository) laneSubtreeIdx(ctx context.Context, blockID uint32, pos uint64) (int, error) {
	if lane.InCoinbaseLane(pos) {
		return 0, nil
	}

	block, err := repo.GetBlockByID(ctx, uint64(blockID))
	if err != nil {
		return 0, err
	}

	if block == nil || block.Header == nil {
		return 0, errors.NewBlockNotFoundError("block %d not found", blockID)
	}

	b, err := repo.SubtreeStore.Get(ctx, block.Hash()[:], fileformat.FileTypeLaneProof)
	if err != nil {
		return 0, errors.NewServiceError("error reading the proof file of block %s", block.Hash().String(), err)
	}

	proof, err := lane.DecodeProofFile(b)
	if err != nil {
		return 0, errors.NewProcessingError("error decoding the proof file of block %s", block.Hash().String(), err)
	}

	return proof.SubtreeOf(pos), nil
}
