package blockvalidation

import (
	"bufio"
	"context"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	bloboptions "github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// storeMinedLaneRows is the mined step's lane part, at utxostore_laneMigration shadow: it inserts the
// block's rows from its lane bitmaps files (laneRows) before setTxMinedStatus sets mined_set. The
// insert is insert-only and takes the same rows twice, so a retry after a kill, or rows block
// assembly stored with its own block, change nothing. A block of only its coinbase, an invalid
// block, a run that unmarks a block, and a block whose files hold no position take no rows, and
// none of them holds mined_set back. A failure returns an error, which leaves mined_set false for
// the retry, unless the block already has rows: those are kept, and the block is marked mined.
// withoutRecord is the number of the block's transactions stored without a record (laneRows):
// quick validation's commit knows it; the setMined worker passes 0, so such a transaction counts
// as a mismatch there, and the rows still go in.
func (u *BlockValidation) storeMinedLaneRows(ctx context.Context, block *model.Block, meta *model.BlockHeaderMeta, unsetMined bool, withoutRecord uint64) error {
	if unsetMined || meta.Invalid || block.TransactionCount <= 1 || u.settings == nil || !u.settings.UtxoStore.LaneMigration.Stamps() {
		return nil
	}

	rows, err := u.laneRows(ctx, block, withoutRecord)
	if err != nil {
		return err
	}

	if len(rows) == 0 {
		return nil
	}

	if err = u.blockchainClient.InsertLaneMapRows(ctx, block.Hash(), rows); err != nil {
		lane.CountRowInsertFailure(lane.BlockPeer)

		// Rows already stored for the block are its rows, whatever failed this insert: the map is
		// insert-only, so rows that differ, as block assembly's own can, would be refused on every retry.
		if stored, readErr := u.blockchainClient.LaneMapRows(ctx, meta.ID); readErr == nil && len(stored) > 0 {
			u.logger.Warnf("[setTxMined][%s] the block already has lane map rows, keeping them after this insert failed: %v", block.Hash().String(), err)

			return nil
		}

		return errors.NewServiceError("[setTxMined][%s] storing the block's lane map rows", block.Hash().String(), err)
	}

	return nil
}

// rewriteSubtreeLaneBitmaps writes the lane bitmaps file of the subtree at index i of block, whose
// file is missing or unreadable, from the positions of the subtree's records, read as subtree
// validation reads an existing record's (fillLanePosition). The block is stored, so the subtree's
// other files are kept: they are the block's own data.
func (u *BlockValidation) rewriteSubtreeLaneBitmaps(ctx context.Context, block *model.Block, i int) (lane.LaneBitmaps, error) {
	hash := block.Subtrees[i]

	reader, err := u.subtreeStore.GetIoReader(ctx, hash[:], fileformat.FileTypeSubtree)
	if err != nil {
		return nil, errors.NewStorageError("[setTxMined][%s] reading subtree %d (%s) to write its lane bitmaps", block.Hash().String(), i, hash.String(), err)
	}

	st := &subtreepkg.Subtree{}
	err = st.DeserializeFromReader(bufio.NewReader(reader))
	_ = reader.Close()

	if err != nil {
		return nil, errors.NewStorageError("[setTxMined][%s] reading subtree %d (%s) to write its lane bitmaps", block.Hash().String(), i, hash.String(), err)
	}

	if err = model.ValidateSubtreeMatchesKey(st, hash); err != nil {
		return nil, errors.NewStorageError("[setTxMined][%s] subtree %d (%s)", block.Hash().String(), i, hash.String(), err)
	}

	nodes := st.Nodes
	hashes := make([]*chainhash.Hash, 0, len(nodes))

	for j := range nodes {
		if i == 0 && j == 0 && nodes[j].Hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) {
			continue
		}

		hashes = append(hashes, &nodes[j].Hash)
	}

	q := newQuickLanePositions()
	u.readExistingLanePositions(ctx, q, i, hashes)

	if q.hasFailed() {
		return nil, errors.NewStorageError("[setTxMined][%s] reading the lane positions of subtree %d (%s)", block.Hash().String(), i, hash.String(), q.failed)
	}

	lanes := q.subtreeBitmaps(i + 1)[i]

	data, err := lane.EncodeSubtreeBitmaps(lane.SubtreeBitmaps{SubtreeHash: *hash, Lanes: lanes})
	if err != nil {
		return nil, errors.NewProcessingError("[setTxMined][%s] encoding the lane bitmaps of subtree %d (%s)", block.Hash().String(), i, hash.String(), err)
	}

	if err = u.subtreeStore.Set(ctx, hash[:], fileformat.FileTypeSubtreeLaneBitmaps, data,
		bloboptions.WithAllowOverwrite(true), bloboptions.WithDeleteAt(block.Height+u.subtreeBlockHeightRetention)); err != nil {
		return nil, errors.NewStorageError("[setTxMined][%s] storing the lane bitmaps of subtree %d (%s)", block.Hash().String(), i, hash.String(), err)
	}

	return lanes, nil
}
