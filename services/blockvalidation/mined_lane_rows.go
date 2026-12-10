package blockvalidation

import (
	"bufio"
	"context"
	"maps"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	bloboptions "github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/blob/storetypes"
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
// Before the insert it writes the block's proof file from the same files (storeMinedProofFile), and
// after it checks the file is still there (confirmMinedProofFile).
// files are the block's lane bitmaps files the setMined worker read before its mined write, or nil
// to read them here (readMinedLaneFiles). members is what the block's mined write returned
// for its members' own lane positions, nil when the run made no mined write (quick validation's
// commit); once the rows are in, the membership check compares the two (checkLaneMembership), and
// at strict lane input it compares them before the insert and refuses a mismatch or a member whose
// position a route could not say.
func (u *BlockValidation) storeMinedLaneRows(ctx context.Context, block *model.Block, meta *model.BlockHeaderMeta, unsetMined bool,
	files *minedLaneFiles, members *utxo.MinedLanePositions) error {
	if unsetMined || meta.Invalid || u.settings == nil || !u.settings.UtxoStore.LaneMigration.Stamps() {
		return nil
	}

	if files == nil {
		var err error

		if files, err = u.readMinedLaneFiles(ctx, block); err != nil {
			return err
		}
	}

	rows, err := u.laneBlockRows(ctx, block, meta.ID, files)
	if err != nil {
		return err
	}

	// At strict lane input the membership check runs before the insert, and a mismatch refuses the
	// block: this attempt inserts no rows, and the block stays not yet mined. A run with no mined write has no answers
	// to compare, so its rows rest on the member count alone.
	if members != nil && u.settings.UtxoStore.LaneStrict() {
		res := u.checkLaneMembership(block, meta.ID, rows.Taken, members)

		switch {
		case res.outcome() == lane.MembershipMismatch:
			return refuseMinedStep(block, lane.StrictReasonMembershipMismatch, 1,
				errors.NewProcessingError("the block's lane rows and its mined write disagree on %d lane positions", res.mismatchedPositions()))
		case res.unread > 0:
			return refuseMinedStep(block, lane.StrictReasonMembershipUnread, 1,
				errors.NewProcessingError("the block's mined write could not say the lane position of %d members", res.unread))
		}

		members = nil
	}

	// The proof file goes in after the checks and before the rows. An attempt the checks refuse
	// neither writes one nor removes one an earlier attempt wrote.
	proofWritten := false

	if files != nil {
		if proofWritten, err = u.storeMinedProofFile(ctx, block, meta.ID, files); err != nil {
			return err
		}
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

	if proofWritten {
		return u.confirmMinedProofFile(ctx, block, meta.ID, files)
	}

	return nil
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

	// A deletion an earlier writer scheduled for this key, such as quick validation's or the one a
	// deleted file leaves behind, is cancelled first: a write with no deletion height does not cancel
	// it. The file is then written with none, so a failed check, or a stop before it, leaves the file
	// kept for good rather than due before its subtree file. A file that is there is read and not
	// checked again.
	if err = u.subtreeStore.SetDAH(ctx, hash[:], fileformat.FileTypeSubtreeLaneBitmaps, 0); err != nil && !errors.Is(err, errors.ErrNotFound) {
		return nil, errors.NewStorageError("[setTxMined][%s] cancelling an earlier deletion of the lane bitmaps of subtree %d (%s)", block.Hash().String(), i, hash.String(), err)
	}

	if err = u.subtreeStore.Set(ctx, hash[:], fileformat.FileTypeSubtreeLaneBitmaps, data, bloboptions.WithAllowOverwrite(true)); err != nil {
		return nil, errors.NewStorageError("[setTxMined][%s] storing the lane bitmaps of subtree %d (%s)", block.Hash().String(), i, hash.String(), err)
	}

	// From the higher of the block's height and the current one, and with the longer of the two
	// retentions the subtree file's writers use: an older block's subtree file, validated during
	// catch-up, is kept from the current height, and block assembly keeps its own for the global one.
	if err = u.keepLaneBitmapsWithTheirSubtree(ctx, hash, u.rewrittenLaneBitmapsDAH(block)); err != nil {
		return nil, errors.NewStorageError("[setTxMined][%s] keeping the lane bitmaps of subtree %d (%s) as long as its subtree file", block.Hash().String(), i, hash.String(), err)
	}

	return lanes, nil
}

// keepLaneBitmapsWithTheirSubtree gives the subtree's lane bitmaps file, just written with no
// deletion height, the life of its subtree file (keepLaneFileWithSubtree).
func (u *BlockValidation) keepLaneBitmapsWithTheirSubtree(ctx context.Context, hash *chainhash.Hash, dah uint32) error {
	return u.keepLaneFileWithSubtree(ctx, hash, hash, fileformat.FileTypeSubtreeLaneBitmaps, dah)
}

// keepLaneFileWithSubtree gives a lane file at key, a lane bitmaps file or a block's proof file, the
// life of subtree's file. It stays permanent when the validated subtree file has no scheduled
// deletion, as after the block persister made it permanent, and is otherwise lowered to dah. The
// persister makes the subtree file permanent before it promotes the lane file, so the subtree file
// is checked again after the lowering, and a promotion that ran alongside is not undone. When the
// lowering, the second check or the final cancel fails, the file is made permanent again, as a
// failed first check leaves a file just written. A lane bitmaps file read after a restart keeps
// what it had when the first check fails, and the retry, which reconciles it again, decides. The
// calls are bounded by keepLaneBitmapsCheckTimeout.
func (u *BlockValidation) keepLaneFileWithSubtree(ctx context.Context, subtree, key *chainhash.Hash, fileType fileformat.FileType, dah uint32) error {
	ctx, cancel := context.WithTimeout(ctx, keepLaneBitmapsCheckTimeout)
	defer cancel()

	permanent, err := u.subtreeFilePermanent(ctx, subtree)
	if err != nil {
		return err
	}

	if !permanent {
		if err = u.subtreeStore.SetDAH(ctx, key[:], fileType, dah); err == nil {
			permanent, err = u.subtreeFilePermanent(ctx, subtree)
		}

		if err != nil {
			u.keepLaneFileForGood(ctx, key, fileType)

			return err
		}

		if !permanent {
			return nil
		}
	}

	// Also cancels a deletion an earlier writer of this file scheduled. Failed, as when the bound
	// ends, the file may be left lowered under a permanent subtree file, so it is made permanent again.
	if err = u.subtreeStore.SetDAH(ctx, key[:], fileType, 0); err != nil {
		u.keepLaneFileForGood(ctx, key, fileType)

		return err
	}

	return nil
}

// rewrittenLaneBitmapsDAH is the deletion height a lane bitmaps file of block is lowered to under a
// subtree file due for deletion: the higher of the block's height and the current one, plus the
// longer of the subtree and global retentions.
func (u *BlockValidation) rewrittenLaneBitmapsDAH(block *model.Block) uint32 {
	return max(block.Height, u.utxoStore.GetBlockHeight()) + max(u.subtreeBlockHeightRetention, u.settings.GlobalBlockHeightRetention)
}

// reconcileLaneBitmapsAfterStop runs, for a block this process's first mined-not-set pass found,
// keepLaneBitmapsWithTheirSubtree on each lane bitmaps file it read. A stop between a rewrite's
// lowering and its second check, after the block persister promoted the subtree file, leaves the
// file due under a permanent subtree file and the block without mined_set, so this run repairs it.
// It runs once per block and process; a stop during it leaves the block for the next process. Until
// a pass records, after one failed, it runs for every block.
func (u *BlockValidation) reconcileLaneBitmapsAfterStop(ctx context.Context, block *model.Block, outcomes []int) error {
	// The flag first: once it reads set, the pass's stores of the blocks before it are visible.
	recorded := u.minedNotSetAtStartRecorded.Load()
	_, rerun := u.minedNotSetAtStart.Load(*block.Hash())

	if !rerun && (recorded || !u.minedNotSetUnrecorded.Load()) {
		return nil
	}

	dah := u.rewrittenLaneBitmapsDAH(block)

	for i, outcome := range outcomes {
		if outcome != bitmapsRead {
			continue
		}

		if err := u.keepLaneBitmapsWithTheirSubtree(ctx, block.Subtrees[i], dah); err != nil {
			return errors.NewStorageError("[setTxMined][%s] keeping the lane bitmaps of subtree %d (%s), read after a restart, as long as its subtree file", block.Hash().String(), i, block.Subtrees[i].String(), err)
		}
	}

	u.minedNotSetAtStart.Delete(*block.Hash())

	return nil
}

// keepLaneBitmapsTimeout bounds keepLaneFileForGood.
const keepLaneBitmapsTimeout = 10 * time.Second

// keepLaneBitmapsCheckTimeout bounds keepLaneFileWithSubtree, which runs on the one setMined
// worker: a blockchain service that stops answering fails the attempt, which is retried, rather than
// holding every queued block. A var so a test can shorten it.
var keepLaneBitmapsCheckTimeout = 30 * time.Second

// keepLaneFileForGood makes the lane file at key permanent after keeping it with its subtree file
// failed past the first check, which may have left it lowered under a subtree file the block
// persister made permanent alongside. The caller's context may have ended, at shutdown say, so the
// call has its own bound. If it fails too, the failure is logged and the file keeps what it had.
func (u *BlockValidation) keepLaneFileForGood(ctx context.Context, key *chainhash.Hash, fileType fileformat.FileType) {
	keepCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), keepLaneBitmapsTimeout)
	defer cancel()

	if err := u.subtreeStore.SetDAH(keepCtx, key[:], fileType, 0); err != nil {
		u.logger.Errorf("[setTxMined] making the %s file %s permanent after keeping it with its subtree file failed: %v", fileType, key.String(), err)
	}
}

// subtreeFilePermanent reports whether the subtree's validated file exists with no scheduled
// deletion. Extending a deletion to height 0 moves nothing; it only says whether one is scheduled.
func (u *BlockValidation) subtreeFilePermanent(ctx context.Context, hash *chainhash.Hash) (bool, error) {
	validated, err := u.subtreeStore.Exists(ctx, hash[:], fileformat.FileTypeSubtree)
	if err != nil || !validated {
		return false, err
	}

	scheduled, err := u.blockchainClient.ExtendBlobDeletion(ctx, hash[:], string(fileformat.FileTypeSubtree), storetypes.SUBTREESTORE, 0)
	if err != nil {
		return false, err
	}

	return !scheduled, nil
}
