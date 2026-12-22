package blockvalidation

import (
	"bufio"
	"context"
	"maps"
	"math"
	"sync/atomic"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	bloboptions "github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/blob/storetypes"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/lane"
	"golang.org/x/sync/errgroup"
)

// storeMinedLaneRows is the mined step's lane part, at utxostore_laneMigration shadow: it inserts the
// block's rows from its lane bitmaps files (laneRows) before setTxMinedStatus sets mined_set, for
// every block, one this node mined included. The rows list the block's coinbase in the coinbase
// lane at the block's ID (meta.ID), so a block of only its coinbase takes one row. The insert is
// insert-only and takes the same rows twice, so a retry after a kill changes nothing. An invalid
// block and a run that unmarks a block take no rows, and neither holds mined_set back. A failure
// returns an error. The caller then leaves mined_set false for the retry, unless lane input is not
// strict and the block's rows are already stored at generation 0 (markMinedIfLaneRowsStored).
// Before the insert it writes the block's proof file from the same files (storeMinedProofFile), and
// after it checks the file is still there (confirmMinedProofFile).
// files are the block's lane bitmaps files the setMined worker read before its mined write, or nil
// to read them here (readMinedLaneFiles). members is what the block's mined write returned
// for its members' own lane positions, nil when the run made no mined write (quick validation's
// commit); once the rows are in, the membership check compares the two (checkLaneMembership), and
// at strict lane input it compares them before the insert and refuses a mismatch or a member whose
// position a route could not say. refuseRepeats, set by the setMined worker at lanes, checks the
// built rows against the block's chain before anything is stored (refuseRepeatedLaneRows). At
// strict lane input a run again on a block whose rows are stored is judged on those rows instead
// (judgeStoredLaneRows).
func (u *BlockValidation) storeMinedLaneRows(ctx context.Context, block *model.Block, meta *model.BlockHeaderMeta, unsetMined bool,
	files *minedLaneFiles, members *utxo.MinedLanePositions, refuseRepeats bool) error {
	if unsetMined || meta.Invalid || u.settings == nil || !u.settings.UtxoStore.LaneMigration.Stamps() {
		return nil
	}

	// A run again at strict lane input keeps the stored rows it proves, and writes the proof file
	// again from the lane bitmaps files, as a run that inserts rows does.
	if kept, err := u.judgeStoredLaneRows(ctx, block, meta, members); err != nil {
		return err
	} else if kept && files != nil {
		written, pErr := u.storeMinedProofFile(ctx, block, meta.ID, files)
		if pErr != nil || !written {
			return pErr
		}

		return u.confirmMinedProofFile(ctx, block, meta.ID, files)
	} else if kept {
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

	// At lanes the duplicate check reads the built rows, before anything of the block is stored.
	if refuseRepeats {
		if err = refuseRepeatedLaneRows(ctx, block, rows.Rows); err != nil {
			return err
		}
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
			switch {
			case u.rowsStoredBeforeCoinbaseLane(ctx, block, meta.ID, rows.Rows):
				// The block keeps its rows stored before coinbases took the coinbase lane, which are the
				// built rows less the coinbase's, so the check compares those.
				taken = maps.Clone(rows.Taken)
				delete(taken, lane.CoinbaseLane)
			default:
				lane.CountRowInsertFailure(lane.BlockPeer)

				return errors.NewServiceError("[setTxMined][%s] storing the block's lane map rows", block.Hash().String(), err)
			}
		}
	}

	u.checkLaneMembership(block, meta.ID, taken, members)

	if proofWritten {
		return u.confirmMinedProofFile(ctx, block, meta.ID, files)
	}

	return nil
}

// markMinedIfLaneRowsStored is the stored-rows shortcut at the mined step's row step: when the step
// failed (rows that cannot be built, or the insert) and the
// block's lane map rows are already stored at mined_set generation 0, it sets mined_set and reports
// that it did. The mined write before the row step succeeded, so every record it wrote carries the
// block's id; it passed over the transactions the lane bitmaps files list as stored without a record,
// a record of which, if one exists, keeps what it held before, as after a normal run. A failed
// read of the lane bitmaps files returns before the mined write, so it never reaches this shortcut.
// The membership check does not run for a block marked this way. The caller does not call it at
// strict lane input.
func (u *BlockValidation) markMinedIfLaneRowsStored(ctx context.Context, block *model.Block, meta *model.BlockHeaderMeta) (bool, error) {
	stored, err := u.laneRowsStoredAtGenerationZero(ctx, block, meta)
	if err != nil || !stored {
		return false, err
	}

	if err = u.setMinedOnStoredRows(ctx, block, meta); err != nil {
		return false, err
	}

	return true, nil
}

// markMinedAfterIncompleteWrite is the stored-rows shortcut at the mined write. It runs only when the
// only records the write left unmarked are ones that do not exist, and it found nothing else
// (model.MinedWriteIncompleteKey): every other record the write sent was marked in full, its extra
// records unlocked, the batches that succeeded hold no transaction already on our chain, and the check
// against older blocks ran. The write sends no transaction the lane bitmaps files list as stored
// without a record; the record read below checks those too. It sets mined_set when all of these hold, and reports whether it did:
//   - the block's lane map rows are stored at mined_set generation 0;
//   - every record of the block carries the block's id (ids[0]), the failed batches' included;
//   - no record names a block id that no stored block holds, which is a heal cut part way;
//   - no record names a block on our chain other than the block itself.
//
// A record the store does not have is allowed: quick validation stores a transaction with only
// unspendable outputs without one, and the pruner deletes spent ones. That holds for every record
// too: a block of only such transactions, or one whose records were all pruned, is marked on its
// rows. queried is the ids the mined write's check against older blocks asked about. An error from
// its own reads is returned for the caller to log; the block is then left to the failure path, as
// when a condition does not hold. The mined_set write's own failures, setMinedRequeueError and
// storedRowsMarkError, are the run's result. The caller does not call it at strict lane input.
func (u *BlockValidation) markMinedAfterIncompleteWrite(ctx context.Context, block *model.Block, meta *model.BlockHeaderMeta, ids, queried []uint32) (bool, error) {
	stored, err := u.laneRowsStoredAtGenerationZero(ctx, block, meta)
	if err != nil || !stored {
		return false, err
	}

	existing, carried, _, _, err := u.countMissingRecords(ctx, block, nil)
	if err != nil {
		return false, errors.NewServiceError("[setTxMined][%s] reading the block ids the block's records carry", block.Hash().String(), err)
	}

	// A record without the block's id keeps the shortcut off. It may be unfinished, untagged since, or
	// an existing record quick validation listed as stored without a record; the failure path judges it.
	if countHashes(carried[ids[0]]) != countHashes(existing) {
		return false, nil
	}

	allIDs := queried
	for id := range carried {
		allIDs = append(allIDs, id)
	}

	if unstored, idsErr := u.recordsNameAnUnstoredBlock(ctx, allIDs); idsErr != nil || unstored {
		return false, idsErr
	}

	// A record of a failed batch that names a block on our chain only keeps the shortcut off. The
	// verdict is held on purpose: the mined write gives it once that batch goes through, as it does
	// for every batch, and the block stays unmarked until then.
	if onChain, chainErr := u.recordsNameABlockOnOurChain(ctx, block.Hash(), ids, carried); chainErr != nil || onChain {
		return false, chainErr
	}

	if err = u.setMinedOnStoredRows(ctx, block, meta); err != nil {
		return false, err
	}

	return true, nil
}

// laneRowsStoredAtGenerationZero reports whether block's lane map rows are stored and its mined_set
// generation is still 0, on a valid block with lanes stamping: the state both stored-rows shortcuts
// need. Two kinds of rows can be stored then. Rows block validation wrote go in after quick
// validation's creates, which mark mined every record they write, or after the mined step's mined
// write; both are the last write before mined_set, and only a write that bumps the generation clears
// mined_set or untags a record. Rows the seeder wrote stand for snapshot records that carry block id 0, not the
// block's, so at the mined write the record check leaves such a block to the failure path. A block
// with no rows yet, at a later generation, or invalid (as every unmarking run's block is) is left
// failed: a full run would fail at the mined write on a transaction stored without a record, or on
// a record the pruner has since deleted, and the heal would add records the stored rows do not hold.
func (u *BlockValidation) laneRowsStoredAtGenerationZero(ctx context.Context, block *model.Block, meta *model.BlockHeaderMeta) (bool, error) {
	// meta.Invalid repeats what callers already ensure (every unmarking run's block is invalid, and
	// neither shortcut runs for one); it is kept so the gate reads whole on its own.
	if meta.Invalid || meta.MinedSetGeneration != 0 || u.settings == nil || !u.settings.UtxoStore.LaneMigration.Stamps() {
		return false, nil
	}

	rows, err := u.blockchainClient.LaneMapRows(ctx, meta.ID)
	if err != nil {
		return false, errors.NewServiceError("[setTxMined][%s] reading the block's lane map rows", block.Hash().String(), err)
	}

	return len(rows) > 0, nil
}

// setMinedOnStoredRows sets mined_set at generation 0 on block, whose lane map rows are stored. A
// generation that moved since is returned as setMinedRequeueError, and any other failure as
// storedRowsMarkError, which keeps the block from the heal.
func (u *BlockValidation) setMinedOnStoredRows(ctx context.Context, block *model.Block, meta *model.BlockHeaderMeta) error {
	if err := u.blockchainClient.SetBlockMinedSet(ctx, block.Hash(), 0); err != nil {
		if errors.Is(err, errors.ErrStateError) {
			return &setMinedRequeueError{reason: "mined_set generation moved before the block's stored rows were marked: " + err.Error()}
		}

		return &storedRowsMarkError{err: errors.NewServiceError("[setTxMined][%s] failed to set block mined", block.Hash().String(), err)}
	}

	u.logger.Infof("[setTxMined][%s] block %d already has its lane map rows at mined_set generation 0, so only mined_set was set", block.Hash().String(), meta.ID)

	return nil
}

// countHashes is the number of hashes across bySubtree's lists.
func countHashes(bySubtree map[int][]*chainhash.Hash) int {
	n := 0
	for _, hashes := range bySubtree {
		n += len(hashes)
	}

	return n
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

// judgeStoredLaneRows is the mined step run again at strict lane input on block, whose mined_set
// something cleared (its generation is above 0) and whose rows are stored. The block keeps those
// rows, and its mined write's answers must match them exactly, as they must match built rows on a
// first run. A completed historical conversion adds positions to stored rows (lane 255 numbering,
// lane 254 coinbases, positions a block's records held that its rows missed) and leaves the lane
// bitmaps files as they were, so rows built again would hold fewer. It reports false, reading
// nothing, for any other run, and for a block with no stored rows.
func (u *BlockValidation) judgeStoredLaneRows(ctx context.Context, block *model.Block, meta *model.BlockHeaderMeta, members *utxo.MinedLanePositions) (bool, error) {
	if members == nil || meta.MinedSetGeneration == 0 || !u.settings.UtxoStore.LaneStrict() {
		return false, nil
	}

	stored, err := u.blockchainClient.LaneMapRows(ctx, meta.ID)
	if err != nil {
		return false, errors.NewServiceError("[setTxMined][%s] reading the block's stored lane map rows", block.Hash().String(), err)
	}

	if len(stored) == 0 {
		return false, nil
	}

	taken := map[uint8]*roaring64.Bitmap{}

	for _, r := range stored {
		positions, pErr := r.Positions()
		if pErr != nil {
			return false, errors.NewProcessingError("[setTxMined][%s] reading the block's stored lane map rows", block.Hash().String(), pErr)
		}

		if taken[r.Lane] == nil {
			taken[r.Lane] = roaring64.New()
		}

		taken[r.Lane].Or(positions)
	}

	res := u.checkLaneMembership(block, meta.ID, taken, members)

	switch {
	case res.outcome() == lane.MembershipMismatch:
		return false, refuseMinedStep(block, lane.StrictReasonMembershipMismatch, 1,
			errors.NewProcessingError("the block's stored lane rows and its mined write disagree on %d lane positions", res.mismatchedPositions()))
	case res.unread > 0:
		return false, refuseMinedStep(block, lane.StrictReasonMembershipUnread, 1,
			errors.NewProcessingError("the block's mined write could not say the lane position of %d members", res.unread))
	}

	u.logger.Infof("[setTxMined][%s] block %d keeps its stored lane map rows, which its mined write matches, on a mined step run again", block.Hash().String(), meta.ID)

	return true, nil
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

// recordsNameABlockOnOurChain reports whether a record of the block names a block on its own chain
// other than itself, which means a transaction already on our chain. It judges carried ids, every
// block id the block's records hold, the way the mined write judges the ids of the batches that
// succeeded. ids is the block's own id followed by its recent ancestors' ids, and older ids are
// asked of the blockchain. The batches that failed are judged only here.
func (u *BlockValidation) recordsNameABlockOnOurChain(ctx context.Context, blockHash *chainhash.Hash, ids []uint32, carried map[uint32]map[int][]*chainhash.Hash) (bool, error) {
	recent := make(map[uint32]struct{}, len(ids))
	for _, id := range ids[1:] {
		recent[id] = struct{}{}
	}

	var older []uint32

	for id := range carried {
		if id == ids[0] {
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

// reorgFiles are the files of a subtree a reorg undoes a block from at utxostore_laneMigration
// lanes, with the file label each is counted under.
var reorgFiles = [...]struct {
	fileType fileformat.FileType
	label    string
}{
	{fileformat.FileTypeSubtreeLanePositions, lane.ReorgFilePositions},
	{fileformat.FileTypeSubtreeMeta, lane.ReorgFileMeta},
}

// keepReorgFiles moves the deletion of the reorgFiles of block's subtrees to reorgFileKeepHeight.
// Their first deletion height is counted from when the subtree was stored, which can be many blocks
// before a block takes it. The move is extend-only, so a later deletion or a permanent file is left
// alone. An invalid block and a run that unmarks the block are passed over. A missing file is allowed,
// since subtrees stored before the upgrade have none: it is counted, and warned about once for the
// block, except at or below the highest checkpoint, where quick validation stores no positions file.
// Any other failure is returned, so mined_set stays unset and the retry runs the step again.
func (u *BlockValidation) keepReorgFiles(ctx context.Context, block *model.Block, meta *model.BlockHeaderMeta, unsetMined bool) error {
	if unsetMined || meta.Invalid {
		return nil
	}

	dah := u.reorgFileKeepHeight(block.Height)

	var missing [len(reorgFiles)]atomic.Int64

	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(queuedSubtreeKeepConcurrency)

	seen := make(map[chainhash.Hash]struct{}, len(block.Subtrees))

	for _, subtreeHash := range block.Subtrees {
		if subtreeHash == nil || *subtreeHash == subtreepkg.CoinbasePlaceholderHashValue {
			continue
		}

		if _, ok := seen[*subtreeHash]; ok {
			continue
		}

		seen[*subtreeHash] = struct{}{}

		group.Go(func() (err error) {
			defer recoverChildPanic(u.logger, recoveredPanicPathBlockValidation, &err, nil, "[setTxMined][%s] keeping the reorg files of subtree %s", block.Hash().String(), subtreeHash.String())

			for i, file := range reorgFiles {
				// Some stores' SetDAH accepts a missing file, so presence is asked first.
				exists, err := u.subtreeStore.Exists(groupCtx, subtreeHash[:], file.fileType)
				if err == nil && exists {
					err = u.subtreeStore.SetDAH(groupCtx, subtreeHash[:], file.fileType, dah, bloboptions.WithExtendOnly())
					if subtreeAbsent(err) {
						exists, err = false, nil
					}
				}

				if err != nil {
					return errors.NewStorageError("[setTxMined][%s] keeping the %s file of subtree %s until height %d", block.Hash().String(), file.label, subtreeHash.String(), dah, err)
				}

				if !exists {
					missing[i].Add(1)
				}
			}

			return nil
		})
	}

	if err := group.Wait(); err != nil {
		return err
	}

	if u.settings.ChainCfgParams != nil && model.BelowCheckpoint(u.settings.ChainCfgParams.Checkpoints, block.Height) {
		return nil
	}

	// Counted only when no file failed, so an attempt that fails here counts nothing.
	var total int64

	for i, file := range reorgFiles {
		for range missing[i].Load() {
			lane.CountReorgFileFailure(file.label, lane.ReorgFileNotExtended)
		}

		total += missing[i].Load()
	}

	if total > 0 {
		u.logger.Warnf("[setTxMined][%s] files a reorg needs are missing, so they were not kept until height %d: %d subtrees without a %s file, %d without a %s file", block.Hash().String(), dah, missing[0].Load(), reorgFiles[0].label, missing[1].Load(), reorgFiles[1].label)
	}

	return nil
}

// reorgFileKeepHeight is the height the reorgFiles of a block at height are kept until: height plus
// the longest of the subtree retention, the global retention and the reorg depth, capped at the
// largest height. The reorg depth mirrors block assembly's reorgNeedsReset: the UTXO store
// retention, or the coinbase maturity when that is 0.
func (u *BlockValidation) reorgFileKeepHeight(height uint32) uint32 {
	reorgDepth := u.settings.GetUtxoStoreBlockHeightRetention()
	if reorgDepth == 0 && u.settings.ChainCfgParams != nil {
		reorgDepth = uint32(u.settings.ChainCfgParams.CoinbaseMaturity)
	}

	keep := max(u.settings.GetSubtreeValidationBlockHeightRetention(), u.settings.GlobalBlockHeightRetention, reorgDepth)

	return uint32(min(uint64(height)+uint64(keep), math.MaxUint32)) // #nosec G115 -- capped to the uint32 range
}
