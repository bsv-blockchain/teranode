package blockvalidation

import (
	"bufio"
	"context"
	"maps"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	bloboptions "github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/lane"
)

// storeMinedLaneRows is the mined step's lane part, at utxostore_laneMigration shadow: it inserts the
// block's rows from its lane bitmaps files (laneRows) before setTxMinedStatus sets mined_set, for
// every block, one this node mined included. The rows list the block's coinbase in the coinbase
// lane at the block's ID (meta.ID), so a block of only its coinbase takes one row. The insert is
// insert-only and takes the same rows twice, so a retry after a kill changes nothing. An invalid
// block and a run that unmarks a block take no rows, and neither holds mined_set back. A failure
// returns an error, which leaves mined_set false for the retry.
// withoutRecord is the number of the block's transactions stored without a record (laneRows):
// quick validation's commit knows it; the setMined worker passes 0, so such a transaction counts
// as a mismatch there, and the rows still go in. members is what the block's mined write returned
// for its members' own lane positions, nil when the run made no mined write (quick validation's
// commit); once the rows are in, the membership check compares the two (checkLaneMembership).
func (u *BlockValidation) storeMinedLaneRows(ctx context.Context, block *model.Block, meta *model.BlockHeaderMeta, unsetMined bool, withoutRecord uint64,
	members *utxo.MinedLanePositions) error {
	if unsetMined || meta.Invalid || u.settings == nil || !u.settings.UtxoStore.LaneMigration.Stamps() {
		return nil
	}

	rows, err := u.laneBlockRows(ctx, block, meta.ID, withoutRecord)
	if err != nil {
		return err
	}

	taken := rows.Taken

	if len(rows.Rows) > 0 {
		if err = u.blockchainClient.InsertLaneMapRows(ctx, block.Hash(), rows.Rows); err != nil {
			if !u.rowsStoredBeforeCoinbaseLane(ctx, block, meta.ID, rows.Rows) {
				lane.CountRowInsertFailure(lane.BlockPeer)

				return errors.NewServiceError("[setTxMined][%s] storing the block's lane map rows", block.Hash().String(), err)
			}

			// The block keeps its rows stored before coinbases took the coinbase lane, which are the
			// built rows less the coinbase's, so the check compares those.
			taken = maps.Clone(rows.Taken)
			delete(taken, lane.CoinbaseLane)
		}
	}

	u.checkLaneMembership(block, meta.ID, taken, members)

	return nil
}

// markMinedIfLaneRowsStored runs when the mined step failed on block: at its row insert, or at its
// mined write when that write only left records unmarked (model.MinedWriteIncompleteKey), so it
// found no transaction already on our chain among the records it did mark, and ran the check
// against older blocks. It does not check the transactions of the batches that failed. It sets mined_set when the block's lane map rows are already stored and its mined_set
// generation is still 0, and reports whether it did. Two kinds of rows can be stored then:
//   - Rows block validation wrote. Quick validation's commit inserts them after its creates, which
//     mark every record mined, and the mined step after its mined write; both are the last write
//     before mined_set. Only a write that bumps the generation clears mined_set or untags a record,
//     so at generation 0 these rows mean a mined step finished the block's records.
//   - Rows the seeder wrote. They stand for the snapshot's records, which carry block id 0, not the
//     block's, and no mined step ran. The seeder stores its own blocks with mined_set true, so only
//     a block a forced seed found already stored reaches here, and setting mined_set gives it the
//     state the seeder gives its own blocks.
//
// Either way only mined_set is left. A full run would fail at the mined write on a transaction
// quick validation stores without a record, or on a record the pruner has since deleted, and the
// heal would add records the stored rows do not hold, so the insert would never match them. A
// block with no rows yet, at a later generation, or invalid (as every unmarking run's block is) is
// left failed.
func (u *BlockValidation) markMinedIfLaneRowsStored(ctx context.Context, block *model.Block, meta *model.BlockHeaderMeta) (bool, error) {
	if meta.Invalid || meta.MinedSetGeneration != 0 || u.settings == nil || !u.settings.UtxoStore.LaneMigration.Stamps() {
		return false, nil
	}

	rows, err := u.blockchainClient.LaneMapRows(ctx, meta.ID)
	if err != nil {
		return false, errors.NewServiceError("[setTxMined][%s] reading the block's lane map rows", block.Hash().String(), err)
	}

	if len(rows) == 0 {
		return false, nil
	}

	// A block taken from lastValidatedBlocks may hold mmap-backed subtrees, which have no finalizer.
	if releaseErr := block.ReleaseSubtreeNodes(nil); releaseErr != nil {
		u.logger.Warnf("[setTxMined][%s] failed closing subtrees of a block whose lane map rows are stored: %v", block.Hash().String(), releaseErr)
	}

	if err = u.blockchainClient.SetBlockMinedSet(ctx, block.Hash(), 0); err != nil {
		if errors.Is(err, errors.ErrStateError) {
			return false, &setMinedRequeueError{reason: "mined_set generation moved before the block's stored rows were marked: " + err.Error()}
		}

		return false, errors.NewServiceError("[setTxMined][%s] failed to set block mined", block.Hash().String(), err)
	}

	u.logger.Infof("[setTxMined][%s] block %d already has its lane map rows at mined_set generation 0, so only mined_set was set", block.Hash().String(), meta.ID)

	return true, nil
}

// rowsStoredBeforeCoinbaseLane reports whether block already has rows that are rows without its
// coinbase's: a block whose mined step stored rows before coinbases took the coinbase lane and runs
// again, after an upgrade between that insert and mined_set or after the block is validated again.
// Rows are insert-only, so the block keeps them. The insert of rows less the coinbase's checks them
// against the stored ones and, since some are stored, writes nothing.
func (u *BlockValidation) rowsStoredBeforeCoinbaseLane(ctx context.Context, block *model.Block, blockID uint32, rows []lane.MapRow) bool {
	withoutCoinbase := make([]lane.MapRow, 0, len(rows))

	for _, r := range rows {
		if r.Lane != lane.CoinbaseLane {
			withoutCoinbase = append(withoutCoinbase, r)
		}
	}

	if len(withoutCoinbase) == len(rows) || len(withoutCoinbase) == 0 {
		return false
	}

	// With nothing stored the first insert failed for another reason, and this one must not write.
	stored, err := u.blockchainClient.LaneMapRows(ctx, blockID)
	if err != nil || len(stored) == 0 {
		return false
	}

	if err = u.blockchainClient.InsertLaneMapRows(ctx, block.Hash(), withoutCoinbase); err != nil {
		return false
	}

	u.logger.Warnf("[setTxMined][%s] block %d keeps the lane map rows stored before coinbases took the coinbase lane, which do not list its coinbase", block.Hash().String(), blockID)

	return true
}

// rewriteSubtreeLaneBitmaps writes the lane bitmaps file of the subtree at index i of block, whose
// file is missing or unreadable, from the positions of the subtree's records, read as subtree
// validation reads an existing record's (fillLanePosition). The block is stored, so the subtree's
// other files are kept: they are the block's own data. The subtree is read from its validated file,
// or from its to-check file when there is none, as the block's own loader does.
func (u *BlockValidation) rewriteSubtreeLaneBitmaps(ctx context.Context, block *model.Block, i int) (lane.LaneBitmaps, error) {
	hash := block.Subtrees[i]

	reader, err := u.subtreeStore.GetIoReader(ctx, hash[:], fileformat.FileTypeSubtree)
	if subtreeAbsent(err) {
		reader, err = u.subtreeStore.GetIoReader(ctx, hash[:], fileformat.FileTypeSubtreeToCheck)
	}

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

// recordsNameABlockOnOurChain reports whether a record of the block names a block on its own chain
// other than itself, which means a transaction already on our chain. It judges carried ids, every
// block id the block's records hold, the way the mined write judges the ids of the batches that
// succeeded. ids is the block's own id followed by its recent ancestors' ids, and older ids are
// asked of the blockchain. The batches that failed are judged only here. Block id 0 is skipped: the
// seeder writes it on every snapshot record it creates, and no transaction of a later block can be
// mined in genesis.
func (u *BlockValidation) recordsNameABlockOnOurChain(ctx context.Context, blockHash *chainhash.Hash, ids []uint32, carried map[uint32]map[int][]*chainhash.Hash) (bool, error) {
	recent := make(map[uint32]struct{}, len(ids))
	for _, id := range ids[1:] {
		recent[id] = struct{}{}
	}

	var older []uint32

	for id := range carried {
		if id == ids[0] || id == 0 {
			continue
		}

		if _, ok := recent[id]; ok {
			return true, nil
		}

		older = append(older, id)
	}

	if len(older) == 0 {
		return false, nil
	}

	return u.blockchainClient.CheckBlockIsAncestorOfBlock(ctx, older, blockHash)
}
