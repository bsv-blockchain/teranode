package blockassembly

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/retry"
)

// BestTipPositionStateKey is the key under which block assembly persists its replay position, the
// place in the blockchain store's best-tip order of the last block it handled (a serialised
// model.BestTipKey). It is kept apart from StateKey so an older binary, which decodes that blob
// strictly, can still start after a rollback. It replaces BlockAssemblerBestTipSeq, an 8-byte
// sequence number an unreleased build wrote, which is never read.
const BestTipPositionStateKey = "BlockAssemblerBestTipPos"

// SkippedForkMarkStateKey is the key under which block assembly records, as one byte, whether a
// mark of skipped fork transactions (markSkippedForkTxs) is unfinished, so a restart finishes it.
// A pending byte 1 may be followed by the 32-byte hashes of held transactions it still has to
// mark off the longest chain (skippedForkHeldRepair).
const SkippedForkMarkStateKey = "BlockAssemblerSkippedForkMark"

// SkippedForkRecheckStateKey is the key under which block assembly records, at
// utxostore_laneMigration lanes, the 32-byte hashes on skippedForkRecheck: transactions whose mark
// off waits for the lane index to judge them, and which keep their markOwed stamp until it does. A
// restart reads them back (finishSkippedForkMarkAtStart), so a stamp is not left on for good.
const SkippedForkRecheckStateKey = "BlockAssemblerSkippedForkRecheck"

const (
	// bestTipPageSize is how many blocks one BlocksBetterThan call returns.
	bestTipPageSize = 1000

	// bestTipPositionSaveInterval is the least time between two saves of the replay position
	// after a pass. A restart replays at most this much of blocks already handled, each a no-op.
	bestTipPositionSaveInterval = 10 * time.Second

	// bestTipPositionShutdownSaveTimeout bounds the save of the replay position on shutdown.
	bestTipPositionShutdownSaveTimeout = 5 * time.Second

	// maxBestTipReplayFailures is how many passes in a row the replay may fail before block
	// assembly follows the best header once instead, so a block it cannot apply does not hold
	// it off the tip for ever.
	maxBestTipReplayFailures = 3

	// bestTipProbeInterval is how often block assembly asks a blockchain service that did not
	// serve BlocksBetterThan whether it does now, as it will once it is upgraded.
	bestTipProbeInterval = time.Minute

	// skippedForkMarkRetryBase is how long an unfinished mark of skipped fork transactions waits
	// before it runs again after its first failure; each failure after it doubles the wait, up
	// to skippedForkMarkRetryMax.
	skippedForkMarkRetryBase = 5 * time.Second
	skippedForkMarkRetryMax  = 5 * time.Minute

	// maxRestampPresizePerBlock bounds how many hashes per block restampStaleBranch allocates
	// up front from the blocks' transaction counts; blockTxHashes grows it past that once.
	maxRestampPresizePerBlock = 10_000_000
)

// errBestTipReset reports that applying a block from the replay ran a full reset, which leaves
// block assembly on the chain's current best tip rather than on that block.
var errBestTipReset = errors.NewBlockAssemblyResetError("reset while replaying a change of the best tip")

// bestTipProbeKey sorts above every block: chain work is 32 bytes, and none reaches all ones. A
// read better than it is empty and touches no index entry, so it costs a probe nothing.
var bestTipProbeKey = model.BestTipKey{ChainWork: bytes.Repeat([]byte{0xff}, 32)}

// isStateNotFound reports whether a GetState error means the key is not set.
func isStateNotFound(err error) bool {
	return errors.Is(err, errors.ErrNotFound) || strings.Contains(err.Error(), sql.ErrNoRows.Error())
}

// loadBestTipPosition reads the replay position at start-up. A persisted position is used as it
// is: the best tips made while block assembly was down sort better than it. Without one, block
// assembly starts at the best tip when it is on it, since there is nothing to replay, and at its
// own tip otherwise, where the height floor in replayBestTipChanges limits the replay to recent
// blocks. If the blockchain service does not serve BlocksBetterThan the position stays unknown,
// and a wake-up asks again after bestTipProbeInterval.
func (b *BlockAssembler) loadBestTipPosition(ctx context.Context) {
	if _, _, _, err := b.blockchainClient.BlocksBetterThan(ctx, bestTipProbeKey, nil, 0, 1); err != nil {
		b.lastBestTipProbe.Store(time.Now().UnixNano())

		if b.bestTipUnsupportedLogged.CompareAndSwap(false, true) {
			b.logger.Warnf("[BlockAssembler] blockchain service does not serve the best-tip order, following the best header and asking again every %s: %v", bestTipProbeInterval, err)
		} else {
			b.logger.Debugf("[BlockAssembler] blockchain service still does not serve the best-tip order: %v", err)
		}

		return
	}

	var pos model.BestTipKey

	data, err := b.blockchainClient.GetState(ctx, BestTipPositionStateKey)

	switch {
	case err == nil:
		if pos, err = model.NewBestTipKeyFromBytes(data); err != nil {
			b.logger.Warnf("[BlockAssembler] ignoring persisted best tip position: %v", err)

			if pos, err = b.startingBestTipPosition(ctx); err != nil {
				b.logger.Warnf("[BlockAssembler] error choosing a best tip position, following the best header until it can be chosen: %v", err)
				return
			}
		}
	case isStateNotFound(err):
		if pos, err = b.startingBestTipPosition(ctx); err != nil {
			b.logger.Warnf("[BlockAssembler] error choosing a best tip position, following the best header until it can be chosen: %v", err)
			return
		}
	default:
		b.logger.Warnf("[BlockAssembler] error reading best tip position, following the best header until it can be read: %v", err)
		return
	}

	b.setBestTipPos(pos)
	b.bestTipPosSaved.Store(&pos)
	b.bestTipPosKnown.Store(true)

	b.logger.Infof("[BlockAssembler] best tip replay position %s (id %d)", pos.Hash, pos.ID)
}

// followBestTipChanges runs one replay pass and reports whether the caller should still move to
// the best header. It does when the blockchain service does not serve the best-tip order, when
// the replay has failed maxBestTipReplayFailures passes in a row, and when the pass found nothing
// although block assembly is not on the best tip, which no move of the tip should ever leave.
func (b *BlockAssembler) followBestTipChanges(ctx context.Context) bool {
	if !b.bestTipPosKnown.Load() {
		if time.Since(time.Unix(0, b.lastBestTipProbe.Load())) < bestTipProbeInterval {
			return true
		}

		b.loadBestTipPosition(ctx)

		if !b.bestTipPosKnown.Load() {
			return true
		}
	}

	found, err := b.replayBestTipChanges(ctx)
	if err != nil {
		failures := b.bestTipReplayFailures.Add(1)
		prometheusBlockAssemblyProcessingStuck.WithLabelValues("best_tip_replay").Inc()

		if failures < maxBestTipReplayFailures {
			b.logger.Errorf("[BlockAssembler] replay of best tip changes failed (%d in a row), will retry: %v", failures, err)
			return false
		}

		// The history given up may hold blocks that were the best tip only briefly, also when
		// block assembly is on the best tip already, for example after a reset, which does not
		// pass them. Giving it up persists the replay position past them, so the mark they owe
		// is recorded first; without the record the history is kept, and the next pass, a
		// failure again, tries once more.
		if saveErr := b.saveSkippedForkMark(ctx, true); saveErr != nil {
			prometheusBlockAssemblyProcessingStuck.WithLabelValues("skipped_fork_mark_record").Inc()
			b.logger.Errorf("[BlockAssembler] replay of best tip changes failed %d times in a row, keeping its history: the mark of skipped fork transactions giving it up owes cannot be recorded: %v (replay: %v)", failures, saveErr, err)

			return false
		}

		b.skippedForkMarkPending = true
		b.bestTipReplayFailures.Store(0)

		// The best-header path moves straight to the tip, so the blocks before it are
		// given up. A block that sorts better after this read is replayed on the next pass.
		//
		// That includes the history a reset left pending. Holding on would keep every
		// candidate empty for as long as the failure lasts. When the reset finished, it
		// rebuilt the pool on its target, so giving the history up leaves the pool as it
		// was before the replay existed. When it rotated the tx map and then failed
		// (bestTipResetIncomplete), the pool may be partial: the flag stays set, so every
		// later pass retries the reset's reload. The history's hold on candidates is dropped
		// either way. While the pool is not loaded (unminedPoolOut) candidates stay
		// coinbase-only, until a reload succeeds.
		if b.bestTipResetReplayPending.Load() {
			if b.bestTipResetIncomplete.Load() {
				b.logger.Errorf("[BlockAssembler] replay failed %d times in a row, giving up the history a reset left pending so candidates are no longer held for it, the reset did not finish so its reload is retried on every pass, and candidates stay coinbase-only while the pool is not loaded: %v", failures, err)
			} else {
				b.logger.Errorf("[BlockAssembler] replay failed %d times in a row, giving up the history a reset left pending so candidates are no longer held for it: %v", failures, err)
			}

			prometheusBlockAssemblyProcessingStuck.WithLabelValues("best_tip_reset_replay_abandoned").Inc()
			b.bestTipResetReplayPending.Store(false)
		}

		b.logger.Errorf("[BlockAssembler] replay of best tip changes failed %d times in a row, following the best header instead: %v", failures, err)

		b.giveUpBestTipHistory(ctx)

		return true
	}

	b.bestTipReplayFailures.Store(0)

	if found > 0 {
		return false
	}

	best, _, err := b.blockchainClient.GetBestBlockHeader(ctx)
	if err != nil {
		b.logger.Errorf("[BlockAssembler] error getting best block header after replay: %v", err)
		return false
	}

	tip, _ := b.CurrentBlock()
	if tip != nil && best.Hash().IsEqual(tip.Hash()) {
		return false
	}

	// A block stored after the read above is replayed by its own notification. Look once more
	// before giving up on the replay, so that case does not take the best-header path.
	if found, err = b.replayBestTipChanges(ctx); err != nil || found > 0 {
		return false
	}

	b.logger.Warnf("[BlockAssembler] no block better than the replay position leads to the best block %s, following the best header", best.Hash())

	return true
}

// markSkippedForkTxs runs after block assembly followed the best header instead of replaying
// the changes of the best tip, or reached it by a reset the replay does not follow. That skips a
// block that was the best tip only briefly: block validation marked its transactions mined, but
// block assembly never moved onto it and back, so reorgBlocks never marked them again; following
// the best header may even reach the best tip by a plain catch-up. Those transactions would stay
// marked mined while off the longest chain, and a restart, which reloads only unmined
// transactions, would drop them.
//
// It marks the transactions of recent fork blocks that no block of the best chain contains
// (branchOnlyTxs) and that are marked mined as not on the longest chain, as the replay's restamp
// does (markOffLongestChain). Which fork block was the best tip does not matter: one still
// stamped unmined is left as it is. At utxostore_laneMigration lanes unmined_since is not read:
// every record branchOnlyMeta kept, judged by the lane rows alone, is marked, except one still being
// created, which is left to the creating sweep. When one it marked is not in the pool and is not
// conflicting, which the pool never loads, the pool needs a reload (skippedForkReloadPending), which
// it runs unless beforeReload. beforeReload says a load of the unmined transactions follows anyway,
// at start-up or in the reset that comes next, and the need stays recorded until that load is done;
// it also lets the run start off the best tip, since that load is on the best tip. Otherwise the
// run waits for block assembly to be on the best tip, where its own blocks are not fork blocks:
// it returns errSkippedForkMarkOffTip and stays pending, without a back-off.
//
// The fork blocks are the valid blocks at or above the floor that the best chain does not hold
// (skippedForkBlocks, skippedForkMarkFloor). Of them, the ones with subtrees are read: block
// validation sets subtrees_set before it marks a block's transactions mined. One whose mined_set
// is not set yet is left for a later run, so a setTxMined still writing it cannot clear
// unmined_since again after the mark. A block is recorded as soon as its transactions are marked,
// and is not read again; the pool reload it may need is kept apart (skippedForkReloadPending).
// At lanes a block with a transaction the lane index could not judge yet, although its lane
// position is valid, is not recorded: the run counts it, marks and pools the transactions it
// could judge, and keeps the others (skippedForkUnjudged). A later run looks up only those, once
// the index holds the best block and its rows, without reading the block's subtrees again.
// Before a load of the unmined transactions (beforeReload) the block is recorded, since that load
// judges every record by the rows itself.
//
// It returns an error when the run did not finish, for example on a fork block it cannot read or
// at lanes one with a transaction the lane index could not judge yet.
// The run then stays pending, in memory and under SkippedForkMarkStateKey: every later pass runs
// it again, the idle reconcile wakes one after a back-off (noteSkippedForkMarkFailure), and the
// next start finishes it before it loads the unmined transactions, or fails. A fork block whose
// subtree the subtree store does not have is given up, counted and logged, not retried: the file
// can be gone lawfully, for example after the retention was raised, and nothing else could read
// it. Before that, the transactions of it block assembly still holds are marked off the longest
// chain (repairHeldTxsOfGoneBlocks); its others stay marked mined.
func (b *BlockAssembler) markSkippedForkTxs(ctx context.Context, beforeReload bool) (err error) {
	best, bestMeta, bestErr := b.blockchainClient.GetBestBlockHeader(ctx)

	if bestErr == nil && !beforeReload {
		if tip, _ := b.CurrentBlock(); tip == nil || !tip.Hash().IsEqual(best.Hash()) {
			b.logger.Debugf("[BlockAssembler] block assembly is not on the best tip %s, marking skipped fork transactions once it is", best.Hash())
			return errSkippedForkMarkOffTip
		}
	}

	b.skippedForkMarkPending = true
	b.skippedForkMarkRan = true

	defer func() {
		// A hash this run deferred and could not record keeps the run pending, so a restart reads the
		// readable fork blocks still above the floor again and defers it again. One only the held
		// repair found in the pool, which is empty after a restart, or one whose block fell below the
		// floor first, is recorded only by a successful write before a restart; after one it is lost.
		if err == nil {
			err = b.saveLaneRecheck(ctx)
		}

		if err == nil {
			b.skippedForkMarkPending = false
		}

		// A record left saying pending would only repeat a finished run at the next start, but
		// the run stays pending until the record is right.
		// While a load still has to read transactions by hash (skippedForkPoolable) the record stays
		// pending too, so a restart marks the fork blocks again and its load reads them.
		if saveErr := b.saveSkippedForkMark(ctx, b.skippedForkMarkPending || len(b.skippedForkPoolable) > 0); saveErr != nil && err == nil {
			b.skippedForkMarkPending = true
			err = saveErr
		}

		if err == nil {
			b.noteSkippedForkMarkSuccess()
			return
		}

		prometheusBlockAssemblyProcessingStuck.WithLabelValues("skipped_fork_mark_unfinished").Inc()
		b.noteSkippedForkMarkFailure(time.Now())
		b.logger.Errorf("[BlockAssembler] mark of skipped fork transactions unfinished, retrying at %s: %v", b.skippedForkMarkRetryAt.Format(time.RFC3339), err)
	}()

	if bestErr != nil {
		return errors.NewProcessingError("[markSkippedForkTxs] error getting the best block header", bestErr)
	}

	floor := b.skippedForkMarkFloor(bestMeta.Height)

	for hash, height := range b.skippedForkBlocksMarked {
		if height < floor {
			delete(b.skippedForkBlocksMarked, hash)
		}
	}

	forkBlocks, err := b.skippedForkBlocks(ctx, best, bestMeta.Height, floor)
	if err != nil {
		return errors.NewProcessingError("[markSkippedForkTxs] error listing the fork blocks", err)
	}

	if b.skippedForkBlocksMarked == nil {
		b.skippedForkBlocksMarked = make(map[chainhash.Hash]uint32)
	}

	// A block that is not a fork block this run, such as one that joined the best chain or fell
	// below the floor, has to be read in full if it is one again.
	inRun := make(map[chainhash.Hash]struct{}, len(forkBlocks))
	for _, fb := range forkBlocks {
		inRun[*fb.header.Hash()] = struct{}{}
	}

	atLanes := b.settings != nil && b.settings.UtxoStore.LaneMigration == settings.LaneMigrationLanes

	for hash, wait := range b.skippedForkUnjudged {
		if _, listed := inRun[hash]; listed {
			continue
		}

		// A block that fell below the floor is read no more, so what the index could not judge of it
		// is left to the next pool reload, as before a load. One that joined the best chain has its
		// transactions mined.
		if wait.height < floor {
			b.owePoolReloadFor(wait.hashes, b.subtreeProcessor.GetCurrentTxMap().Exists, atLanes)
		}

		b.endSkippedForkRun(hash, 0, false)
	}

	// The held transactions of fork blocks whose subtree is gone are repaired, or at least
	// recorded, before any other step of the run can fail: a restart in between would find an
	// empty pool and could not find them again (repairHeldTxsOfGoneBlocks).
	gone := b.goneForkBlocks(ctx, forkBlocks)
	heldErr := b.repairHeldTxsOfGoneBlocks(ctx, gone, best)

	goneSet := make(map[chainhash.Hash]struct{}, len(gone))
	for _, fb := range gone {
		goneSet[*fb.header.Hash()] = struct{}{}
	}

	if _, err = b.recheckSkippedForkMarks(ctx); err != nil {
		return err
	}

	if len(forkBlocks) == 0 {
		if err = b.reloadAfterSkippedForkMark(ctx, beforeReload); err != nil {
			return err
		}

		return heldErr
	}

	txMap := b.subtreeProcessor.GetCurrentTxMap()
	unread, unprocessed, unjudged := 0, 0, 0

	var lateGone []blockHeaderWithMeta

	// Block by block, so a block that cannot be read does not hold up the others; it is not
	// recorded, and the next run reads it again.
	for _, fb := range forkBlocks {
		b.heartbeat.BeatIfStarted()

		hash := *fb.header.Hash()

		if _, isGone := goneSet[hash]; isGone {
			continue
		}

		// A block the header read shows without mined_set is asked again: block validation may
		// set it between the two reads.
		if !fb.meta.MinedSet {
			mined, err := b.blockchainClient.GetBlockIsMined(ctx, &hash)
			if err != nil {
				return errors.NewProcessingError("[markSkippedForkTxs] error checking whether fork block %s is processed", hash, err)
			}

			if !mined {
				b.logger.Infof("[BlockAssembler] fork block %s is not processed by block validation yet, marking its skipped transactions on a later run", hash)
				unprocessed++

				continue
			}
		}

		// A block kept for the lane index is looked up again by its unjudged transactions alone.
		wait, kept := b.skippedForkUnjudged[hash]
		hashes := wait.hashes

		var err error
		if !kept {
			hashes, err = b.blockTxHashes(ctx, fb.header, nil)
		}

		if err != nil {
			// Its files went after goneForkBlocks found them. The subtree read reports any
			// failure of its fallback read as not found too, so the store is asked directly; a
			// failure to answer is retried like any other.
			filesGone := false
			if errors.Is(err, errors.ErrNotFound) {
				var existsErr error
				if filesGone, existsErr = b.subtreeFilesGone(ctx, fb.header); existsErr != nil {
					b.logger.Errorf("[BlockAssembler] error checking the subtree files of fork block %s: %v", hash, existsErr)
				}
			}

			if filesGone {
				b.logger.Errorf("[BlockAssembler] fork block %s has no subtree in the subtree store: %v", hash, err)
				lateGone = append(lateGone, fb)

				continue
			}

			b.logger.Errorf("[BlockAssembler] error reading fork block %s to mark skipped fork transactions: %v", hash, err)
			unread++

			continue
		}

		stateField, leftOut := b.markOffExclusion()

		branchOnly, _, unjudgedHashes, err := b.branchOnlyMeta(ctx, hashes, map[uint32]struct{}{fb.meta.ID: {}}, best, stateField, fields.Conflicting)
		if err != nil {
			return errors.NewProcessingError("[markSkippedForkTxs] error finding the transactions of fork block %s off the best chain", hash, err)
		}

		toMark := make([]chainhash.Hash, 0, len(branchOnly))
		poolable := make(map[chainhash.Hash]struct{})

		var onBest, byHash []chainhash.Hash

		for _, u := range branchOnly {
			// Below lanes one still stamped unmined is left out: no block marked it mined on the
			// longest chain, as for one only a fork block that never was the best tip has. At lanes
			// only one still being created is left out: the creating sweep owns it, and block
			// validation may stamp it markOwed after branchOnlyMeta's judgement.
			if u.Data == nil || leftOut(u.Data) {
				continue
			}

			toMark = append(toMark, u.Hash)

			if !u.Data.Conflicting {
				if !txMap.Exists(u.Hash) {
					poolable[u.Hash] = struct{}{}
				}

				if atLanes {
					byHash = append(byHash, u.Hash)
				}
			}
		}

		if len(toMark) > 0 {
			// Set before the write: once it is written, a later run finds those transactions
			// unmined already and would not know the pool still lacks them.
			reloadOwed := b.skippedForkReloadPending
			if len(poolable) > 0 {
				b.skippedForkReloadPending = true
			}

			// At lanes the next pool reload reads them by hash too, those the pool holds included: a
			// reload rebuilds the pool from the lane window, which may not hold their records (a mark
			// off writes nothing on utxoset).
			b.addSkippedForkPoolable(byHash)

			b.heartbeat.BeatIfStarted()

			var markErr error
			if onBest, markErr = b.markOffLongestChain(ctx, toMark); markErr != nil {
				return errors.NewProcessingError("[markSkippedForkTxs] error marking %d transactions of fork block %s as not on the longest chain", len(toMark), hash, markErr)
			}

			b.heartbeat.BeatIfStarted()

			// Those the best chain holds by now are marked mined again and stay out of the pool,
			// and a reload would stamp the pool's copies of them unmined.
			for _, txHash := range onBest {
				delete(poolable, txHash)
			}

			b.skippedForkReloadPending = reloadOwed || len(poolable) > 0

			b.logger.Warnf("[BlockAssembler] followed the best header without the replay: marked %d transactions of fork block %s as not on the longest chain", len(toMark)-len(onBest), hash)
		}

		// A load of the unmined transactions follows and judges the unjudged ones by the rows, but
		// it does not run if the reset that comes next fails first: the reload stays owed until a
		// load succeeds, for those the pool lacks.
		if beforeReload {
			b.owePoolReloadFor(unjudgedHashes, txMap.Exists, atLanes)
		}

		waiting := len(unjudgedHashes) > 0 && !beforeReload

		switch {
		case len(onBest) > 0:
			// The block may have joined the best chain during the run and could leave it again
			// without block assembly moving onto it, so it is read in full on a later run.
			b.endSkippedForkRun(hash, 0, false)

			if waiting {
				unjudged++
			}

			continue
		case waiting:
			// The transactions it could judge are marked above; the others wait for the lane index.
			b.logger.Infof("[BlockAssembler] the lane index cannot judge %d transactions of fork block %s yet, looking them up again on a later run", len(unjudgedHashes), hash)

			if b.skippedForkUnjudged == nil {
				b.skippedForkUnjudged = make(map[chainhash.Hash]skippedForkWait)
			}

			b.skippedForkUnjudged[hash] = skippedForkWait{height: fb.meta.Height, hashes: unjudgedHashes}
			unjudged++

			continue
		}

		b.endSkippedForkRun(hash, fb.meta.Height, true)
	}

	if len(lateGone) > 0 {
		if lateErr := b.repairHeldTxsOfGoneBlocks(ctx, lateGone, best); lateErr != nil && heldErr == nil {
			heldErr = lateErr
		}
	}

	// A reload is a reset, which waits for every block block validation has not finished; with
	// such a fork block in the run it would hold block assembly until that block is done. The
	// reload waits for the run that finds none: until block validation sets mined_set on each
	// such fork block above the floor, or the floor passes it. Until then the transactions the
	// run marked are unmined and not in the pool, so this node does not mine them; a restart
	// loads them.
	if unprocessed == 0 {
		if err = b.reloadAfterSkippedForkMark(ctx, beforeReload); err != nil {
			return err
		}
	}

	if heldErr != nil {
		return errors.NewProcessingError("[markSkippedForkTxs] error repairing the transactions block assembly holds of fork blocks whose subtree is gone", heldErr)
	}

	if unread > 0 {
		return errors.NewProcessingError("[markSkippedForkTxs] %d of %d fork blocks could not be read", unread, len(forkBlocks))
	}

	if unjudged > 0 {
		return errors.NewProcessingError("[markSkippedForkTxs] %d of %d fork blocks have transactions the lane index cannot judge yet", unjudged, len(forkBlocks))
	}

	if unprocessed > 0 {
		return &skippedForkUnprocessedError{count: unprocessed}
	}

	return nil
}

// skippedForkWait is what a fork block kept for the lane index waits for: the transactions the index
// could not judge, and the block's height, to tell a block that fell below the floor from one that left the run.
type skippedForkWait struct {
	height uint32
	hashes []chainhash.Hash
}

// owePoolReloadFor owes the next pool reload the transactions of a fork block that the lane index
// could not judge: the reload is owed for those the pool lacks, and at lanes it reads all
// of them by hash, those the pool holds included, and judges them by the rows.
func (b *BlockAssembler) owePoolReloadFor(hashes []chainhash.Hash, inPool func(chainhash.Hash) bool, atLanes bool) {
	for _, txHash := range hashes {
		if !inPool(txHash) {
			b.skippedForkReloadPending = true
		}
	}

	if atLanes {
		b.addSkippedForkPoolable(hashes)
	}
}

// addSkippedForkPoolable adds hashes to skippedForkPoolable, the transactions the next pool reload
// reads by hash.
func (b *BlockAssembler) addSkippedForkPoolable(hashes []chainhash.Hash) {
	if len(hashes) == 0 {
		return
	}

	if b.skippedForkPoolable == nil {
		b.skippedForkPoolable = make(map[chainhash.Hash]struct{}, len(hashes))
	}

	for _, txHash := range hashes {
		b.skippedForkPoolable[txHash] = struct{}{}
	}
}

// clearSkippedForkReload ends the pool reload a mark of skipped fork transactions owes, once a load
// has succeeded. The transactions that load's lane window read by hash leave skippedForkPoolable;
// those added since stay, and a failed load keeps them all. When that empties the set and no run is
// owed, the mark's record is written as finished, so a restart does not mark the fork blocks again;
// a write that fails only leaves that repeat.
func (b *BlockAssembler) clearSkippedForkReload(ctx context.Context) {
	b.skippedForkReloadPending = false

	loaded := b.skippedForkPoolableLoaded.Swap(nil)
	if loaded == nil {
		return
	}

	for hash := range *loaded {
		delete(b.skippedForkPoolable, hash)
	}

	if len(b.skippedForkPoolable) == 0 && !b.skippedForkMarkPending && len(b.skippedForkHeldRepair) == 0 {
		if err := b.saveSkippedForkMark(ctx, false); err != nil {
			b.logger.Warnf("[BlockAssembler] the pool reload read the skipped fork transactions, but the mark's record could not be written as finished, so a restart marks the fork blocks again: %v", err)
		}
	}
}

// endSkippedForkRun ends fork block hash's run of the mark. Its list of transactions waiting for the
// lane index is dropped, so a later run that meets the block reads it in full (a caller that leaves
// the block for good owes those transactions the pool reload first); done also records the block as
// marked (skippedForkBlocksMarked).
func (b *BlockAssembler) endSkippedForkRun(hash chainhash.Hash, height uint32, done bool) {
	delete(b.skippedForkUnjudged, hash)

	if done {
		b.skippedForkBlocksMarked[hash] = height
	}
}

// errSkippedForkMarkOffTip is markSkippedForkTxs waiting for block assembly to reach the best tip.
var errSkippedForkMarkOffTip = errors.NewProcessingError("[markSkippedForkTxs] block assembly is not on the best tip")

// skippedForkUnprocessedError reports a run of markSkippedForkTxs that read every fork block it
// could except some block validation has not finished.
type skippedForkUnprocessedError struct {
	count int
}

func (e *skippedForkUnprocessedError) Error() string {
	return fmt.Sprintf("[markSkippedForkTxs] %d fork blocks are not processed by block validation yet", e.count)
}

// skippedForkWorkOwed reports whether a mark of skipped fork transactions is unfinished, the pool
// reload one needs has not run, or transactions it wrote off the longest chain still need their
// check against the best chain (skippedForkRecheck). Every pass and wake that finishes that work reads this, so
// neither can be left owed with nothing to retry it.
func (b *BlockAssembler) skippedForkWorkOwed() bool {
	return b.skippedForkMarkPending || b.skippedForkReloadPending || len(b.skippedForkRecheck) > 0
}

// markOffLongestChain marks the transactions as not on the longest chain, then marks again as on
// it each one a block of the best chain contains by then, which it returns. The write is decided
// on a read of the best chain: a block that became the best tip since, and whose setTxMined
// cleared unmined_since before the write, would otherwise be left with it set while it is mined
// on the best chain, and moving forward onto that block does not mark it again.
//
// A failure leaves the hashes in skippedForkRecheck, so the next run of markSkippedForkTxs
// checks them again: the block that holds one may be on the best chain now, and no fork block it
// reads would show it. That includes a failed write, which the stores do in chunks and may have
// done in part. A restart's load of the unmined transactions marks such a transaction mined as
// well.
//
// At utxostore_laneMigration lanes the mark off only removes create-first's markOwed stamp, and a
// stamp removed from a transaction that is mined lets the creating sweep roll its record back. So
// the hashes are judged against the best chain first (branchOnlyMeta): those on it are marked as on
// it instead, and those the lane index cannot judge are left for the recheck, unmarked.
func (b *BlockAssembler) markOffLongestChain(ctx context.Context, hashes []chainhash.Hash) ([]chainhash.Hash, error) {
	var judgedOnBest []chainhash.Hash

	if b.settings != nil && b.settings.UtxoStore.LaneMigration == settings.LaneMigrationLanes {
		var err error
		if hashes, judgedOnBest, err = b.judgeBeforeMarkOff(ctx, hashes); err != nil {
			return nil, err
		}
	}

	if len(hashes) > 0 {
		if err := b.utxoStore.MarkTransactionsOnLongestChain(ctx, hashes, false); err != nil {
			b.addSkippedForkRecheck(hashes)
			return nil, err
		}
	}

	onBest, err := b.remarkOnBestChain(ctx, hashes)
	if err != nil {
		b.addSkippedForkRecheck(hashes)
		return nil, err
	}

	return append(onBest, judgedOnBest...), nil
}

// judgeBeforeMarkOff splits hashes, at utxostore_laneMigration lanes, into those no block of the best
// chain holds, which it returns to be marked off, and those one does, which it marks as on the
// longest chain and returns second. One the lane index cannot judge is in neither: branchOnlyMeta
// leaves it for the recheck.
func (b *BlockAssembler) judgeBeforeMarkOff(ctx context.Context, hashes []chainhash.Hash) ([]chainhash.Hash, []chainhash.Hash, error) {
	best, _, err := b.blockchainClient.GetBestBlockHeader(ctx)
	if err != nil {
		b.addSkippedForkRecheck(hashes)
		return nil, nil, errors.NewProcessingError("[markOffLongestChain] error getting the best block header", err)
	}

	kept, onBest, _, err := b.branchOnlyMeta(ctx, hashes, nil, best)
	if err != nil {
		b.addSkippedForkRecheck(hashes)
		return nil, nil, err
	}

	if len(onBest) > 0 {
		if err = b.utxoStore.MarkTransactionsOnLongestChain(ctx, onBest, true); err != nil {
			b.addSkippedForkRecheck(hashes)
			return nil, nil, errors.NewProcessingError("[markOffLongestChain] error marking %d transactions of the best chain as mined", len(onBest), err)
		}
	}

	offBest := make([]chainhash.Hash, len(kept))
	for i, u := range kept {
		offBest[i] = u.Hash
	}

	return offBest, onBest, nil
}

// remarkOnBestChain marks as on the longest chain each of the transactions a block of the best
// chain, read now, contains, and returns them.
func (b *BlockAssembler) remarkOnBestChain(ctx context.Context, hashes []chainhash.Hash) ([]chainhash.Hash, error) {
	best, _, err := b.blockchainClient.GetBestBlockHeader(ctx)
	if err != nil {
		return nil, errors.NewProcessingError("[remarkOnBestChain] error getting the best block header", err)
	}

	_, onBest, _, err := b.branchOnlyMeta(ctx, hashes, nil, best)
	if err != nil {
		return nil, err
	}

	if len(onBest) > 0 {
		if err = b.utxoStore.MarkTransactionsOnLongestChain(ctx, onBest, true); err != nil {
			return nil, errors.NewProcessingError("[remarkOnBestChain] error marking %d transactions of the best chain as mined", len(onBest), err)
		}
	}

	return onBest, nil
}

// recheckSkippedForkMarks finishes the check against the best chain of transactions an earlier
// mark wrote off it without finishing (skippedForkRecheck). judged is false when it owed some and
// could judge none of them.
func (b *BlockAssembler) recheckSkippedForkMarks(ctx context.Context) (judged bool, err error) {
	if len(b.skippedForkRecheck) == 0 {
		return true, nil
	}

	hashes := make([]chainhash.Hash, 0, len(b.skippedForkRecheck))
	for hash := range b.skippedForkRecheck {
		hashes = append(hashes, hash)
	}

	// Cleared first, so a hash the check could not judge, which it adds back, stays owed. The record
	// keeps them all until the check has finished (skippedForkRechecking).
	b.skippedForkRecheck = nil
	b.skippedForkRechecking = hashes

	defer func() {
		b.skippedForkRechecking = nil
		_ = b.saveLaneRecheck(ctx) // SetState writes it again before the tip
	}()

	// At utxostore_laneMigration lanes a hash may be owed because the lane index could not judge it
	// before its mark off, so the recheck finishes that mark off once the index judges it off the best
	// chain, and marks it as on the chain if a row of it took the hash.
	check := b.remarkOnBestChain
	if b.settings != nil && b.settings.UtxoStore.LaneMigration == settings.LaneMigrationLanes {
		check = b.markOffLongestChain
	}

	if _, err = check(ctx, hashes); err != nil {
		b.addSkippedForkRecheck(hashes)
		return false, errors.NewProcessingError("[recheckSkippedForkMarks] error checking %d transactions written off the longest chain", len(hashes), err)
	}

	return len(b.skippedForkRecheck) < len(hashes), nil
}

// takeDeferredMarkOffs moves onto skippedForkRecheck the transactions the subtree processor's reorg
// left unmarked because the lane index could not judge them, so the recheck marks each off once the
// index judges it off the best chain.
func (b *BlockAssembler) takeDeferredMarkOffs(ctx context.Context) {
	if d, ok := b.subtreeProcessor.(interface{ TakeDeferredMarkOffs() []chainhash.Hash }); ok {
		if hashes := d.TakeDeferredMarkOffs(); len(hashes) > 0 {
			b.addSkippedForkRecheck(hashes)
			_ = b.saveLaneRecheck(ctx) // SetState writes it again before the tip
		}
	}
}

// saveLaneRecheck records, at utxostore_laneMigration lanes, the transactions skippedForkRecheck
// owes and those a recheck is checking (SkippedForkRecheckStateKey). Below lanes a hash there
// already had its stamp taken by the mark that failed after, as on main, so nothing is recorded. A
// record that cannot be written is logged and returned; SetState writes it again before the tip, and
// does not write the tip while it fails.
func (b *BlockAssembler) saveLaneRecheck(ctx context.Context) error {
	if b.settings == nil || b.settings.UtxoStore.LaneMigration != settings.LaneMigrationLanes {
		return nil
	}

	list := make(map[chainhash.Hash]struct{}, len(b.skippedForkRecheck)+len(b.skippedForkRechecking))
	for hash := range b.skippedForkRecheck {
		list[hash] = struct{}{}
	}

	for _, hash := range b.skippedForkRechecking {
		list[hash] = struct{}{}
	}

	// A list the record already holds is not written again, so a recheck that judges nothing, which
	// runs on every pass while one is owed, writes nothing.
	if len(list) == len(b.skippedForkRecorded) {
		same := true

		for hash := range list {
			if _, ok := b.skippedForkRecorded[hash]; !ok {
				same = false
				break
			}
		}

		if same {
			return nil
		}
	}

	value := make([]byte, 0, chainhash.HashSize*len(list))
	for hash := range list {
		value = append(value, hash[:]...)
	}

	if err := b.blockchainClient.SetState(ctx, SkippedForkRecheckStateKey, value); err != nil {
		b.logger.Errorf("[BlockAssembler] error recording %d transactions whose mark off waits for the lane index; the tip is not recorded until they are: %v", len(list), err)
		return errors.NewStorageError("[BlockAssembler] error writing state[%s]", SkippedForkRecheckStateKey, err)
	}

	b.skippedForkRecorded = list

	return nil
}

// loadLaneRecheck puts back on skippedForkRecheck, at utxostore_laneMigration lanes, the
// transactions the previous process recorded (saveLaneRecheck). A record that cannot be read fails
// the start: their stamps would otherwise stay on for good.
func (b *BlockAssembler) loadLaneRecheck(ctx context.Context) error {
	if b.settings == nil || b.settings.UtxoStore.LaneMigration != settings.LaneMigrationLanes {
		return nil
	}

	data, err := b.blockchainClient.GetState(ctx, SkippedForkRecheckStateKey)

	switch {
	case err != nil && isStateNotFound(err):
		return nil
	case err != nil:
		return errors.NewStorageError("[BlockAssembler] error reading state[%s]", SkippedForkRecheckStateKey, err)
	case len(data)%chainhash.HashSize != 0:
		return errors.NewStorageError("[BlockAssembler] state[%s] of %d bytes is not a list of 32-byte transaction hashes; clear it to start without the mark offs it lists", SkippedForkRecheckStateKey, len(data))
	}

	hashes := make([]chainhash.Hash, 0, len(data)/chainhash.HashSize)
	for i := 0; i < len(data); i += chainhash.HashSize {
		hashes = append(hashes, chainhash.Hash(data[i:i+chainhash.HashSize]))
	}

	b.skippedForkRecorded = make(map[chainhash.Hash]struct{}, len(hashes))
	for _, hash := range hashes {
		b.skippedForkRecorded[hash] = struct{}{}
	}

	if len(hashes) > 0 {
		b.logger.Warnf("[BlockAssembler] %d transactions whose mark off waited for the lane index before the restart are owed again", len(hashes))
		b.addSkippedForkRecheck(hashes)
	}

	return nil
}

// addSkippedForkRecheck adds transactions to skippedForkRecheck, each once however often a
// write of it fails.
func (b *BlockAssembler) addSkippedForkRecheck(hashes []chainhash.Hash) {
	if b.skippedForkRecheck == nil {
		b.skippedForkRecheck = make(map[chainhash.Hash]struct{}, len(hashes))
	}

	for _, hash := range hashes {
		b.skippedForkRecheck[hash] = struct{}{}
	}
}

// skippedForkMarkFloor is the lowest height of a fork block markSkippedForkTxs reads: the replay
// floor, raised to where the subtree validation retention still keeps subtree files. A subtree
// file it writes is kept until the UTXO store's height when it was written, normally one below
// its block, plus that retention. A lower fork block may have lost it, and was the best tip, if
// ever, a retention ago. Above the floor a file can still be gone, for example one block
// assembly wrote with the global retention alone, and such a block is given up.
func (b *BlockAssembler) skippedForkMarkFloor(bestHeight uint32) uint32 {
	floor := b.bestTipFloor(bestHeight)

	if retention := b.settings.GetSubtreeValidationBlockHeightRetention(); retention > 0 && bestHeight+2 > retention {
		floor = max(floor, bestHeight+2-retention)
	}

	return floor
}

// skippedForkBlocks returns the blocks markSkippedForkTxs has to read: the valid blocks at or
// above floor that the best chain does not hold, that block validation has set subtrees for, and
// that are not recorded as marked already, with their meta. GetBlockHeadersFromHeight returns
// every stored block in a window of heights, of every chain, so a page holds whole heights and
// a height never needs more than one read. The windows go on past the best tip, which a fork of
// less work can reach, until one is empty; no chain leaves a gap in its heights. The best chain is
// read from the best header down. Neither read computes a branch length, which on the SQL store
// costs up to a 1000-block walk per stale leaf (GetChainTips).
func (b *BlockAssembler) skippedForkBlocks(ctx context.Context, best *model.BlockHeader, bestHeight, floor uint32) ([]blockHeaderWithMeta, error) {
	pageSize := uint32(bestTipPageSize)
	if limit := b.settings.BlockChain.MaxBlockHeadersPerRequest; limit > 0 && uint64(limit) < uint64(pageSize) {
		pageSize = uint32(limit) //nolint:gosec // limit is positive and below bestTipPageSize
	}

	onBest := make(map[chainhash.Hash]struct{}, bestHeight-floor+1)

	for next, height := best.Hash(), bestHeight; height >= floor; {
		b.heartbeat.BeatIfStarted()

		headers, metas, err := b.blockchainClient.GetBlockHeaders(ctx, next, uint64(min(pageSize, height-floor+1)))
		if err != nil {
			return nil, err
		}

		if len(headers) == 0 || len(metas) != len(headers) {
			return nil, errors.NewProcessingError("[skippedForkBlocks] read %d headers with %d metas from %s", len(headers), len(metas), next)
		}

		for _, header := range headers {
			onBest[*header.Hash()] = struct{}{}
		}

		last := metas[len(metas)-1]
		if last.Height == 0 {
			break
		}

		next, height = headers[len(headers)-1].HashPrevBlock, last.Height-1
	}

	var forks []blockHeaderWithMeta

	for start := floor; ; start += pageSize {
		b.heartbeat.BeatIfStarted()

		// The window's metadata carries no flags; GetBlockHeader below reads them.
		headers, _, err := b.blockchainClient.GetBlockHeadersFromHeight(ctx, start, pageSize)
		if err != nil {
			return nil, err
		}

		if len(headers) == 0 && start > bestHeight {
			return forks, nil
		}

		for _, header := range headers {
			hash := *header.Hash()

			if _, main := onBest[hash]; main {
				continue
			}

			if _, done := b.skippedForkBlocksMarked[hash]; done {
				continue
			}

			_, meta, err := b.blockchainClient.GetBlockHeader(ctx, &hash)
			if err != nil {
				return nil, err
			}

			// A block without subtrees has not been through block validation, which marked
			// nothing mined in it; it is looked at again on a later run. An invalid block's
			// transactions are block validation's to unmark.
			if meta.Invalid || !meta.SubtreesSet {
				continue
			}

			forks = append(forks, blockHeaderWithMeta{header: header, meta: meta})
		}
	}
}

// reloadAfterSkippedForkMark reloads the pool on block assembly's tip, as the replay's restamp
// does, once markSkippedForkTxs marked a transaction the pool could hold and does not, such as
// one only a skipped fork block had. It is a full reset, so it runs only then. The need is kept
// until a reset succeeds (onResetDone), since a later run finds those transactions unmined
// already. Before a load of the unmined transactions (beforeReload) that load does it.
//
// A reset whose reload did not finish leaves the pool partial. Such a reset happens only with a
// replay position, and the replay retries it (retryIncompleteReset); its reload covers this one,
// so the run waits for it rather than run a second reset in the same pass.
func (b *BlockAssembler) reloadAfterSkippedForkMark(ctx context.Context, beforeReload bool) error {
	if beforeReload || !b.skippedForkReloadPending {
		return nil
	}

	if b.bestTipResetIncomplete.Load() {
		return errors.NewProcessingError("[reloadAfterSkippedForkMark] the pool reload waits for the retry of a reset that did not finish")
	}

	tip, height := b.CurrentBlock()

	// The reset marks tip history pending when the replay position is known, which keeps mining
	// candidates empty until a replay passes it. It stays on block assembly's own tip, so it
	// leaves no history to replay, also when its reload fails: bestTipResetIncomplete then has it
	// retried, and candidates are coinbase-only until a reload succeeds.
	wasPending := b.bestTipResetReplayPending.Load()
	err := b.resetToBlockAndRecord(ctx, tip, height, true)
	b.bestTipResetReplayPending.Store(wasPending)

	if err != nil {
		return errors.NewProcessingError("[reloadAfterSkippedForkMark] error reloading the pool after marking skipped fork transactions", err)
	}

	return nil
}

// saveSkippedForkMark records under SkippedForkMarkStateKey whether a run of markSkippedForkTxs
// is unfinished, so a restart finishes it: the byte 0 or 1, and after a pending 1 the hashes of
// skippedForkHeldRepair, which a restart cannot find otherwise.
func (b *BlockAssembler) saveSkippedForkMark(ctx context.Context, pending bool) error {
	value := []byte{0}
	if pending {
		value = make([]byte, 1, 1+chainhash.HashSize*len(b.skippedForkHeldRepair))
		value[0] = 1

		for _, hash := range b.skippedForkHeldRepair {
			value = append(value, hash[:]...)
		}
	}

	if err := b.blockchainClient.SetState(ctx, SkippedForkMarkStateKey, value); err != nil {
		return errors.NewStorageError("[saveSkippedForkMark] error saving state[%s]=%d with %d held transactions to repair", SkippedForkMarkStateKey, value[0], (len(value)-1)/chainhash.HashSize, err)
	}

	return nil
}

// goneForkBlocks returns the fork blocks block validation has finished whose subtree files the
// subtree store says are gone. It runs before any other step of the run that can fail, and
// returns nothing it cannot check: a block whose check fails is left to the read that follows.
func (b *BlockAssembler) goneForkBlocks(ctx context.Context, forkBlocks []blockHeaderWithMeta) []blockHeaderWithMeta {
	var gone []blockHeaderWithMeta

	for _, fb := range forkBlocks {
		b.heartbeat.BeatIfStarted()

		if !fb.meta.MinedSet {
			if mined, err := b.blockchainClient.GetBlockIsMined(ctx, fb.header.Hash()); err != nil || !mined {
				continue
			}
		}

		filesGone, err := b.subtreeFilesGone(ctx, fb.header)
		if err != nil {
			b.logger.Errorf("[BlockAssembler] error checking the subtree files of fork block %s: %v", fb.header.Hash(), err)
			continue
		}

		if filesGone {
			b.logger.Errorf("[BlockAssembler] fork block %s has no subtree in the subtree store", fb.header.Hash())
			gone = append(gone, fb)
		}
	}

	return gone
}

// repairHeldTxsOfGoneBlocks marks off the longest chain the transactions block assembly holds
// that a fork block in gone, whose subtree is gone, mined: those no block of the best chain holds,
// less those markOffExclusion leaves out. Then it gives the blocks in gone up. The fork block
// cannot say which transactions it has, but block assembly still holds those it had; a reorg marks
// only the transactions it moves back. With no block in gone it finishes a repair an earlier
// run or the previous process left (skippedForkHeldRepair).
//
// They are added to skippedForkHeldRepair and recorded before the write, so a restart, whose
// pool is empty, repairs them too; at start the pool is not read. A restart before they are
// recorded loses them: after block validation marked one mined in a fork block that was the
// best tip for a moment, and before a run of the mark lists and checks that block and reads
// the metadata of the pool's transactions, for example while block assembly is not on the best
// tip yet, or the blockchain or UTXO store does not answer. Which of them to record is known
// only after that read. A restart before the reorg's whole-pool mark, which ran on every reorg,
// lost them the same way. A record that cannot be written does not hold the write back, so
// they are lost only if their UTXO write fails too and a restart follows before a run writes
// them; the reorg's whole-pool mark failing on the same UTXO store lost them the same way, as
// the reset it fell back to, whose own mark fails too, kept them only until a restart.
// The pool read covers the subtrees, not the intake queue, as the reset's whole-pool mark does.
func (b *BlockAssembler) repairHeldTxsOfGoneBlocks(ctx context.Context, gone []blockHeaderWithMeta, best *model.BlockHeader) error {
	if len(gone) > 0 && !b.skippedForkAtStart {
		repair, err := b.heldTxsOfGoneBlocks(ctx, gone, best)
		if err != nil {
			return err
		}

		if len(repair) > 0 {
			b.addHeldRepair(repair)

			// Without the record a restart could not find them again, so they are written now
			// anyway: once written, nothing is left to record. A write that fails too keeps
			// them in memory for the next run.
			if err = b.saveSkippedForkMark(ctx, true); err != nil {
				b.logger.Errorf("[BlockAssembler] error recording %d held transactions of fork blocks whose subtree is gone, repairing them without the record: %v", len(b.skippedForkHeldRepair), err)
			}
		}
	}

	onBest, err := b.applyHeldRepair(ctx, best)
	if err != nil {
		return err
	}

	atLanes := b.settings != nil && b.settings.UtxoStore.LaneMigration == settings.LaneMigrationLanes

	// A block that mined one of them joined the best chain during the run and could leave it
	// again without block assembly moving onto it, so the blocks are checked again on a later
	// run, as a readable fork block is. A gone block cannot be read again, so what the lane index
	// could not judge of it is owed to the next pool reload first, which judges it by the rows.
	if len(onBest) > 0 {
		for _, fb := range gone {
			if wait, kept := b.skippedForkUnjudged[*fb.header.Hash()]; kept {
				b.owePoolReloadFor(wait.hashes, b.subtreeProcessor.GetCurrentTxMap().Exists, atLanes)
			}

			b.endSkippedForkRun(*fb.header.Hash(), 0, false)
		}

		return nil
	}

	for _, fb := range gone {
		prometheusBlockAssemblyProcessingStuck.WithLabelValues("skipped_fork_subtree_lost").Inc()
		b.logger.Errorf("[BlockAssembler] giving up the mark of the skipped transactions of fork block %s, whose subtree is gone, but those block assembly holds", fb.header.Hash())

		// What the lane index could not judge of it is left to the next pool reload, which the held
		// repair does not cover: it holds only what the pool holds.
		if wait, kept := b.skippedForkUnjudged[*fb.header.Hash()]; kept {
			b.owePoolReloadFor(wait.hashes, b.subtreeProcessor.GetCurrentTxMap().Exists, atLanes)
		}

		b.endSkippedForkRun(*fb.header.Hash(), fb.meta.Height, true)
	}

	return nil
}

// markOffExclusion returns the field that markSkippedForkTxs and the held repair ask
// branchOnlyMeta for, and the test of it that leaves a record out of their mark off: below
// utxostore_laneMigration lanes one stamped unmined, at lanes one still being created. Creating is
// read only at lanes: on Aerospike it also reads Hold, which changes what a rolled-back record looks
// like to the other migration steps.
func (b *BlockAssembler) markOffExclusion() (fields.FieldName, func(*meta.Data) bool) {
	if b.settings != nil && b.settings.UtxoStore.LaneMigration == settings.LaneMigrationLanes {
		return fields.Creating, func(data *meta.Data) bool { return data.Creating }
	}

	return fields.UnminedSince, func(data *meta.Data) bool { return data.UnminedSince != 0 }
}

// heldTxsOfGoneBlocks returns the transactions block assembly holds that a block in gone mined and
// that no block of the best chain holds, less those markOffExclusion leaves out. It copies the hashes
// of the whole pool first (GetTransactionHashes, 32 bytes a transaction: about 12 GB at 380
// million), as the reorg's whole-pool mark did on every reorg and the reset's still does; it
// runs only when a fork block's subtree is gone. Their metadata it reads a chunk at a time, so
// it keeps the metadata of one chunk. At utxostore_laneMigration lanes it finds only records mined
// before the switch, since lanes writes no block IDs and only such a record can name a block in gone.
func (b *BlockAssembler) heldTxsOfGoneBlocks(ctx context.Context, gone []blockHeaderWithMeta, best *model.BlockHeader) ([]chainhash.Hash, error) {
	goneIDs := make(map[uint32]struct{}, len(gone))
	for _, fb := range gone {
		goneIDs[fb.meta.ID] = struct{}{}
	}

	held := b.subtreeProcessor.GetTransactionHashes(ctx)
	if err := ctx.Err(); err != nil {
		return nil, errors.NewProcessingError("[heldTxsOfGoneBlocks] error reading the transactions block assembly holds", err)
	}

	var repair []chainhash.Hash

	stateField, leftOut := b.markOffExclusion()

	for start := 0; start < len(held); start += resetExistenceChunkSize {
		offBest, _, _, err := b.branchOnlyMeta(ctx, held[start:min(start+resetExistenceChunkSize, len(held))], nil, best, stateField)
		if err != nil {
			return nil, err
		}

		for _, u := range offBest {
			if u.Data == nil || leftOut(u.Data) {
				continue
			}

			for _, id := range u.Data.BlockIDs {
				if _, inGone := goneIDs[id]; inGone {
					repair = append(repair, u.Hash)
					break
				}
			}
		}
	}

	return repair, nil
}

// addHeldRepair adds transactions to skippedForkHeldRepair, each once.
func (b *BlockAssembler) addHeldRepair(hashes []chainhash.Hash) {
	seen := make(map[chainhash.Hash]struct{}, len(b.skippedForkHeldRepair)+len(hashes))
	for _, hash := range b.skippedForkHeldRepair {
		seen[hash] = struct{}{}
	}

	for _, hash := range hashes {
		if _, dup := seen[hash]; !dup {
			seen[hash] = struct{}{}
			b.skippedForkHeldRepair = append(b.skippedForkHeldRepair, hash)
		}
	}
}

// applyHeldRepair marks off the longest chain the transactions of skippedForkHeldRepair that no
// block of the best chain holds, less those markOffExclusion leaves out, then clears it.
// markOffLongestChain marks again those a block of the best chain holds by then, which it returns.
func (b *BlockAssembler) applyHeldRepair(ctx context.Context, best *model.BlockHeader) ([]chainhash.Hash, error) {
	if len(b.skippedForkHeldRepair) == 0 {
		return nil, nil
	}

	stateField, leftOut := b.markOffExclusion()

	offBest, _, _, err := b.branchOnlyMeta(ctx, b.skippedForkHeldRepair, nil, best, stateField)
	if err != nil {
		return nil, err
	}

	toMark := make([]chainhash.Hash, 0, len(offBest))

	for _, u := range offBest {
		if u.Data != nil && !leftOut(u.Data) {
			toMark = append(toMark, u.Hash)
		}
	}

	var onBest []chainhash.Hash

	if len(toMark) > 0 {
		if onBest, err = b.markOffLongestChain(ctx, toMark); err != nil {
			return nil, errors.NewProcessingError("[applyHeldRepair] error marking %d held transactions of fork blocks whose subtree is gone as not on the longest chain", len(toMark), err)
		}

		b.logger.Warnf("[BlockAssembler] marked %d held transactions of fork blocks whose subtree is gone as not on the longest chain", len(toMark)-len(onBest))
	}

	b.skippedForkHeldRepair = nil

	return onBest, nil
}

// finishSkippedForkMarkAtStart runs a mark of skipped fork transactions left pending before a
// restart, before the start loads the unmined transactions, so it finds those the mark makes
// unmined. Without a record there is nothing pending; a single byte other than 0 is read as
// pending, and so is a 1 followed by the hashes of held transactions to repair. A longer record
// of any other form fails the start. A run that does not finish fails the start: the pool would
// be loaded without the transactions it owes. Block validation starts alongside block assembly,
// so a fork block it is still finishing is waited for and the run tried once more first.
func (b *BlockAssembler) finishSkippedForkMarkAtStart(ctx context.Context) error {
	if err := b.loadLaneRecheck(ctx); err != nil {
		return err
	}

	data, err := b.blockchainClient.GetState(ctx, SkippedForkMarkStateKey)

	switch {
	case err != nil && isStateNotFound(err):
		return nil
	case err != nil:
		return errors.NewStorageError("[BlockAssembler] error reading state[%s]", SkippedForkMarkStateKey, err)
	case len(data) == 1 && data[0] == 0:
		return nil
	case len(data) > 1 && data[0] == 1 && (len(data)-1)%chainhash.HashSize == 0:
		b.skippedForkHeldRepair = make([]chainhash.Hash, 0, (len(data)-1)/chainhash.HashSize)
		for i := 1; i < len(data); i += chainhash.HashSize {
			b.skippedForkHeldRepair = append(b.skippedForkHeldRepair, chainhash.Hash(data[i:i+chainhash.HashSize]))
		}
	case len(data) > 1:
		// It carries held transactions to repair that cannot be read: a pool loaded without
		// them could not find them again.
		return errors.NewStorageError("[BlockAssembler] state[%s] of %d bytes is not a pending mark with 32-byte transaction hashes; clear it to start without the held transactions it lists", SkippedForkMarkStateKey, len(data))
	}

	b.logger.Warnf("[BlockAssembler] a mark of skipped fork transactions was left unfinished before the restart, finishing it with %d held transactions to repair", len(b.skippedForkHeldRepair))

	b.skippedForkAtStart = true
	defer func() { b.skippedForkAtStart = false }()

	err = b.markSkippedForkTxs(ctx, true)

	if _, unprocessed := err.(*skippedForkUnprocessedError); unprocessed {
		b.logger.Warnf("[BlockAssembler] waiting for block validation before marking skipped fork transactions again: %v", err)

		if !b.skipWaitForPendingBlocks {
			if err = b.subtreeProcessor.WaitForPendingBlocks(ctx); err != nil {
				return errors.NewProcessingError("[BlockAssembler] error waiting for pending blocks to finish a mark of skipped fork transactions", err)
			}
		}

		err = b.markSkippedForkTxs(ctx, true)
	}

	if err != nil {
		return errors.NewProcessingError("[BlockAssembler] a mark of skipped fork transactions left unfinished before the restart could not finish, not loading the unmined transactions without it", err)
	}

	return nil
}

// noteSkippedForkMarkFailure schedules the next run of an unfinished mark of skipped fork
// transactions: skippedForkMarkRetryBase after the first failure, twice as long after each one
// that follows, up to skippedForkMarkRetryMax. A run that cannot read a fork block would
// otherwise be repeated on every idle tick, each one in StateReconciling, where mining
// candidates are empty.
func (b *BlockAssembler) noteSkippedForkMarkFailure(now time.Time) {
	if b.skippedForkMarkWait == 0 {
		b.skippedForkMarkWait = skippedForkMarkRetryBase
	} else {
		b.skippedForkMarkWait = retry.CappedExponentialBackoff(b.skippedForkMarkWait, 2, skippedForkMarkRetryMax)
	}

	b.skippedForkMarkRetryAt = now.Add(b.skippedForkMarkWait)
}

// noteSkippedForkMarkSuccess clears the back-off once a run finishes.
func (b *BlockAssembler) noteSkippedForkMarkSuccess() {
	b.skippedForkMarkWait = 0
	b.skippedForkMarkRetryAt = time.Time{}
}

// runOwedSkippedForkWork runs the work skippedForkWorkOwed reports. Every pass ends with it
// (processNewBlockAnnouncement, handleResetRequests), whatever path the pass took, so owed work
// never waits for one path in particular. A pass that ran the mark already, before a reset, does
// not run it a second time: a run that did not finish waits for the next pass, or for the idle
// wake after its back-off, and is counted once.
func (b *BlockAssembler) runOwedSkippedForkWork(ctx context.Context) {
	if b.skippedForkMarkRan || !b.skippedForkWorkOwed() {
		return
	}

	if b.skippedForkMarkPending || b.skippedForkReloadPending {
		_ = b.markSkippedForkTxs(ctx, false)
		return
	}

	// Only a recheck is owed, for example after the replay's restamp failed: it needs no run of
	// the mark, and not block assembly on the best tip.
	judged, err := b.recheckSkippedForkMarks(ctx)
	if err != nil {
		prometheusBlockAssemblyProcessingStuck.WithLabelValues("skipped_fork_mark_unfinished").Inc()
		b.noteSkippedForkMarkFailure(time.Now())
		b.logger.Errorf("[BlockAssembler] recheck of skipped fork transactions unfinished, retrying at %s: %v", b.skippedForkMarkRetryAt.Format(time.RFC3339), err)

		return
	}

	// A recheck that could judge none of them waits out the back-off rather than run on every idle
	// tick: at utxostore_laneMigration lanes a stamped record with no lane position may never be judged.
	if !judged {
		b.noteSkippedForkMarkFailure(time.Now())
		return
	}

	b.noteSkippedForkMarkSuccess()
}

// skippedForkMarkDue reports whether the work of a mark of skipped fork transactions
// (skippedForkWorkOwed) is due to run again.
func (b *BlockAssembler) skippedForkMarkDue(now time.Time) bool {
	return b.skippedForkWorkOwed() && !now.Before(b.skippedForkMarkRetryAt)
}

// blockTxHashes appends to dst the hashes of the transactions in a stored block, without its
// coinbase, growing dst at most once.
func (b *BlockAssembler) blockTxHashes(ctx context.Context, header *model.BlockHeader, dst []chainhash.Hash) ([]chainhash.Hash, error) {
	block, err := b.blockchainClient.GetBlock(ctx, header.Hash())
	if err != nil {
		return dst, errors.NewProcessingError("[blockTxHashes] error getting block %s", header.Hash(), err)
	}

	subtrees, err := block.GetSubtrees(ctx, b.logger, b.subtreeStore, b.settings.Block.GetAndValidateSubtreesConcurrency)
	if err != nil {
		return dst, errors.NewProcessingError("[blockTxHashes] error getting subtrees of block %s", header.Hash(), err)
	}

	count := 0
	for _, st := range subtrees {
		count += len(st.Nodes)
	}

	if cap(dst)-len(dst) < count {
		grown := make([]chainhash.Hash, len(dst), len(dst)+count)
		copy(grown, dst)
		dst = grown
	}

	for _, st := range subtrees {
		for _, node := range st.Nodes {
			if !node.Hash.IsEqual(subtree.CoinbasePlaceholderHash) {
				dst = append(dst, node.Hash)
			}
		}
	}

	return dst, nil
}

// subtreeFilesGone reports whether the subtree store has neither the subtree file nor the one
// still to be checked for some subtree of a stored block. An error means the store did not
// answer.
func (b *BlockAssembler) subtreeFilesGone(ctx context.Context, header *model.BlockHeader) (bool, error) {
	block, err := b.blockchainClient.GetBlock(ctx, header.Hash())
	if err != nil {
		return false, errors.NewProcessingError("[subtreeFilesGone] error getting block %s", header.Hash(), err)
	}

	for _, subtreeHash := range block.Subtrees {
		for _, fileType := range []fileformat.FileType{fileformat.FileTypeSubtree, fileformat.FileTypeSubtreeToCheck} {
			exists, err := b.subtreeStore.Exists(ctx, subtreeHash[:], fileType)
			if err != nil {
				return false, errors.NewProcessingError("[subtreeFilesGone] error checking subtree %s of block %s", subtreeHash, header.Hash(), err)
			}

			if exists {
				break
			}

			if fileType == fileformat.FileTypeSubtreeToCheck {
				return true, nil
			}
		}
	}

	return false, nil
}

// giveUpBestTipHistory moves the replay position to the best tip after the replay kept failing,
// persists it, and then clears a low-water mark, so the next pass does not replay the history
// that kept failing. A failure to read the best tip leaves the position where it is.
func (b *BlockAssembler) giveUpBestTipHistory(ctx context.Context) {
	_, bestKey, err := b.bestBlockKey(ctx)
	if err != nil {
		b.logger.Errorf("[BlockAssembler] error getting best block header to give up the replay history: %v", err)
		return
	}

	b.setBestTipPos(bestKey)

	_, markData, err := b.readBestTipLowWater(ctx)
	if err != nil || markData == nil {
		return
	}

	b.settleBestTipLowWater(ctx, markData)
}

// readBestTipLowWater reads the blockchain store's low-water mark of the best tip. It returns no
// mark when none is set. An unreadable mark is cleared, since nothing can replay from it, and
// reported as none.
func (b *BlockAssembler) readBestTipLowWater(ctx context.Context) (*model.BestTipLowWater, []byte, error) {
	data, err := b.blockchainClient.GetState(ctx, model.BestTipLowWaterStateKey)
	if err != nil {
		if isStateNotFound(err) {
			return nil, nil, nil
		}

		return nil, nil, errors.NewProcessingError("[readBestTipLowWater] error reading the best tip low-water mark", err)
	}

	mark, err := model.NewBestTipLowWaterFromBytes(data)
	if err != nil {
		b.logger.Errorf("[BlockAssembler] clearing unreadable best tip low-water mark: %v", err)

		if clearErr := b.blockchainClient.ClearBestTipLowWater(ctx, data); clearErr != nil {
			b.logger.Errorf("[BlockAssembler] error clearing unreadable best tip low-water mark: %v", clearErr)
		}

		return nil, nil, nil
	}

	return &mark, data, nil
}

// readBestTipLowWaterIfDue reads the low-water mark unless it cannot have changed since a read
// that found none. It can after a BlockMinedUnset notification, which the blockchain service
// sends for every invalidation, so that clears bestTipLowWaterQuiet. A lost notification is
// covered by reading anyway once per blockassembly_reconcileInterval. A delete records a drop as
// well, but only the offline rewind tool deletes blocks, and the first pass after a start reads
// the mark. Skipping the read on the other passes saves a call to the blockchain service per
// block, which counts during initial sync.
//
// The quiet flag is set before the read, so a notification that arrives during it clears the flag
// again. A read that fails or finds a mark clears it too, so the next pass reads again.
func (b *BlockAssembler) readBestTipLowWaterIfDue(ctx context.Context) (*model.BestTipLowWater, []byte, error) {
	now := time.Now()

	if b.bestTipLowWaterQuiet.Load() {
		interval := b.settings.BlockAssembly.ReconcileInterval
		if interval <= 0 || now.Sub(time.Unix(0, b.lastBestTipLowWaterRead.Load())) < interval {
			return nil, nil, nil
		}
	}

	b.bestTipLowWaterQuiet.Store(true)
	b.lastBestTipLowWaterRead.Store(now.UnixNano())

	mark, data, err := b.readBestTipLowWater(ctx)
	if err != nil || mark != nil {
		b.bestTipLowWaterQuiet.Store(false)
	}

	return mark, data, err
}

// settleBestTipLowWater persists the replay position and then clears the low-water mark the
// replay read, if the mark still holds data. It runs once the position has moved past the mark.
// The order makes a crash between the two harmless: the mark is still there on restart and the
// replay goes over the same blocks again, each a no-op or a move that ends where it started. A
// drop recorded after the read changed the mark, so the clear leaves it for the next pass.
func (b *BlockAssembler) settleBestTipLowWater(ctx context.Context, data []byte) {
	pos := b.bestTipPos.Load()
	if pos == nil {
		return
	}

	if err := b.blockchainClient.SetState(ctx, BestTipPositionStateKey, pos.Bytes()); err != nil {
		b.logger.Errorf("[BlockAssembler] error saving best tip position before clearing the low-water mark, keeping the mark: %v", err)
		return
	}

	b.bestTipPosSaved.Store(pos)

	if err := b.blockchainClient.ClearBestTipLowWater(ctx, data); err != nil {
		b.logger.Errorf("[BlockAssembler] error clearing the best tip low-water mark, the next pass replays from it again: %v", err)
	}
}

// replayBestTipChanges moves block assembly, in order, through every valid block that sorts
// better than its position in the blockchain store's best-tip order, and moves the position to
// each one it handles. It returns how many blocks it read, and stops at the first one it fails
// to apply, leaving the position on the one before so the next pass retries it.
//
// Without an invalidation the best tip only ever moves to a block that sorts better, so every
// block that was the best tip since the position is among these, in an order it could have
// become the tip in. Moving to each in turn is what makes a branch that won and lost again
// before block assembly looked go forward and back through the subtree processor: its
// transactions are re-added ahead of any child spending them, its conflicts are swapped both
// ways, and its transactions are re-stamped unmined. A block that a later block of the same page
// builds on is not moved to on its own, because moving to the later one passes through it.
//
// A drop of the best tip, by an invalidation or a delete, is recorded by the store in a
// low-water mark. The pass reads the mark when it may have changed (readBestTipLowWaterIfDue) and also replays the blocks at or above it, so the
// block the tip dropped to and every branch that won after it are handled although they may
// sort below the position. The mark also names the blocks that were the best tip when it
// dropped. One that block assembly never applied is in no read of valid blocks, so the pass
// resets for it first (resetForUnappliedDroppedTips). Once the position has moved past the mark,
// the position is persisted and the mark cleared. Valid fork blocks that sort better but were never the tip are moved to
// as well; the pool still ends right, at the cost of those extra moves.
//
// Blocks below the height floor are skipped: retention bounds how far back block assembly can
// move, and a deeper move is a reset either way.
func (b *BlockAssembler) replayBestTipChanges(ctx context.Context) (int, error) {
	read := 0

	// A reset can finalize its target before its reload or state write fails.
	// Retry that rebuild before the hash-equality fast path can acknowledge it.
	if b.bestTipResetIncomplete.Load() {
		historyGivenUp := !b.bestTipResetReplayPending.Load()

		if err := b.retryIncompleteReset(ctx); err != nil {
			if !historyGivenUp {
				return read, err
			}

			// The history was given up after this reset kept failing, so it no longer holds
			// candidates. A failed retry must not hold them for it again or stop the replay; the
			// pool is out of them meanwhile if the reload did not succeed (unminedPoolOut), and the
			// next pass retries.
			b.bestTipResetReplayPending.Store(false)
			prometheusBlockAssemblyProcessingStuck.WithLabelValues("best_tip_reset_reload").Inc()
			b.logger.Errorf("[BlockAssembler] retry of a reset that did not finish its reload failed, the pool may be partial, retrying on the next pass: %v", err)
		}
	}

	mark, markData, err := b.readBestTipLowWaterIfDue(ctx)
	if err != nil {
		return read, err
	}

	var from *model.BestTipKey
	if mark != nil {
		from = &mark.Key
		b.logger.Infof("[BlockAssembler] best tip dropped to %s since the last replay, replaying from there", mark.Key.Hash)

		// The mark is cleared only once the reset has run and the position is saved, so a
		// crash in between repeats the reset, which is safe.
		if err = b.resetForUnappliedDroppedTips(ctx, mark); err != nil {
			return read, err
		}
	}

	// settle clears the mark once the position has moved past it, also when the pass stops
	// at a failure after that.
	settle := func() {
		if markData != nil && from == nil {
			b.settleBestTipLowWater(ctx, markData)
			markData = nil
		}
	}

	for {
		pos := b.bestTipPos.Load()
		if pos == nil {
			return read, errors.NewProcessingError("[replayBestTipChanges] no replay position")
		}

		_, tipHeight := b.CurrentBlock()

		headers, metas, more, err := b.blockchainClient.BlocksBetterThan(ctx, *pos, from, b.bestTipFloor(tipHeight), bestTipPageSize)
		if err != nil {
			return read, errors.NewProcessingError("[replayBestTipChanges] error getting blocks better than the replay position", err)
		}

		if len(metas) != len(headers) {
			return read, errors.NewProcessingError("[replayBestTipChanges] %d headers with %d metas", len(headers), len(metas))
		}

		read += len(headers)

		if len(headers) == 0 {
			// Nothing at or above the mark is left within the floor, so it is spent too.
			from = nil
			settle()
			b.bestTipResetReplayPending.Store(false)

			return read, nil
		}

		// A block whose child is later in the page is on the child's path.
		parents := make(map[chainhash.Hash]struct{}, len(headers))
		for _, h := range headers {
			parents[*h.HashPrevBlock] = struct{}{}
		}

		reachedBest := false

		for i := range headers {
			hash := headers[i].Hash()

			if _, hasChild := parents[*hash]; hasChild && i+1 < len(headers) {
				continue
			}

			// The best tip sorts better than every other valid block, so a page with nothing
			// after it ends with the best tip. That saves a read of the best header per pass.
			last := !more && i+1 == len(headers)

			if err = b.applyBestTipChange(ctx, headers[i], metas[i], last); err != nil && !errors.Is(err, errors.ErrBlockAssemblyReset) {
				// The position stays before this block, which the next pass retries. The
				// blocks skipped above are on its path, so they are retried with it.
				settle()
				return read, err
			}

			// Valid blocks reset to their own target. Invalid ones reset after
			// validation has made their transactions recoverable.
			b.setBestTipPos(model.NewBestTipKey(headers[i], metas[i]))
			from = nil
			reachedBest = last
		}

		settle()

		if reachedBest {
			b.bestTipResetReplayPending.Store(false)
			return read, nil
		}
	}
}

// retryIncompleteReset runs again a reset that rotated the tx map and then failed, on block
// assembly's current tip, or to the best tip when that tip is invalid now or not worth waiting for
// (laneReloadNeedsNewTarget).
func (b *BlockAssembler) retryIncompleteReset(ctx context.Context) error {
	tip, height := b.CurrentBlock()
	if tip == nil {
		return errors.NewProcessingError("cannot retry incomplete reset without a tip")
	}

	_, meta, err := b.blockchainClient.GetBlockHeader(ctx, tip.Hash())
	if err != nil {
		return err
	}

	if meta.Invalid {
		return b.resetAndRecord(ctx, true)
	}

	err = b.resetToBlockAndRecord(ctx, tip, height, true)
	if laneReloadNeedsNewTarget(err) {
		b.logger.Warnf("[BlockAssembler] the lane index cannot judge block assembly's tip %s, so the reset is retried on the best tip: %v", tip.Hash(), err)

		return b.resetAndRecord(ctx, true)
	}

	return err
}

// applyBestTipChange moves block assembly to one block the replay read. last says the block is
// the best tip now.
//
// A block already on block assembly's chain is skipped unless it is the best tip. Moving back to
// it and forward again to a later block nets out, but when it is the best tip the tip moved back
// to it, for example after an invalidation of block assembly's tip, and block assembly must move
// back too.
//
// A block that is invalid is never moved to. The replay reads only valid blocks, so this guards
// a caller that passes metadata read earlier. If block assembly's chain contains the block, a
// later block moves off it, through the reset rule for invalid blocks. If not, block assembly
// never applied it, and its block-only transactions reach the pool only through a reset, once
// block validation has stamped them unmined again, which it does when it processes the
// invalidation.
func (b *BlockAssembler) applyBestTipChange(ctx context.Context, header *model.BlockHeader, meta *model.BlockHeaderMeta, last bool) error {
	tip, tipHeight := b.CurrentBlock()
	if tip == nil {
		return errors.NewProcessingError("[applyBestTipChange] block assembly has no tip")
	}

	hash := header.Hash()

	if hash.IsEqual(tip.Hash()) {
		return nil
	}

	// A block extending the tip cannot be on its chain, so it needs no ancestry check.
	if !last && !header.HashPrevBlock.IsEqual(tip.Hash()) && meta.Height <= tipHeight {
		onChain, err := b.blockchainClient.CheckBlockIsAncestorOfBlock(ctx, []uint32{meta.ID}, tip.Hash())
		if err != nil {
			return errors.NewProcessingError("[applyBestTipChange] error checking whether %s is on block assembly's chain", hash, err)
		}

		if onChain {
			// Already applied, for example by a reset that went straight to a later tip, and
			// a later change moves block assembly on from it.
			return nil
		}
	}

	if meta.Invalid {
		b.logger.Warnf("[BlockAssembler] best tip change %s is invalid now and was never applied, resetting so its transactions are reloaded", hash)

		if err := b.resetAfterInvalidBlocks(ctx, []chainhash.Hash{*hash}); err != nil {
			return errors.NewProcessingError("[applyBestTipChange] error resetting after invalid block %s", hash, err)
		}

		return errBestTipReset
	}

	if !last && !header.HashPrevBlock.IsEqual(tip.Hash()) {
		restamped, err := b.restampPastStaleBranch(ctx, header, meta)
		if err != nil || restamped {
			return err
		}
	}

	b.logger.Infof("[BlockAssembler] replaying best tip change %d: %s", meta.Height, hash)

	return b.moveToBlock(ctx, header, meta)
}

// resetAfterInvalidBlocks runs one reset to the best tip for invalid blocks block assembly never
// applied. Their block-only transactions are in no valid block and in no pool, and block
// validation stamps them unmined when it processes the invalidation, so the reset's reload finds
// them. The reset waits for that, a bounded wait per block, and resets anyway once it gives up,
// as a reset that moves back over an invalid block does.
func (b *BlockAssembler) resetAfterInvalidBlocks(ctx context.Context, hashes []chainhash.Hash) error {
	for i := range hashes {
		if err := b.waitForBlockMinedSet(ctx, &hashes[i]); err != nil {
			if ctx.Err() != nil {
				return err
			}

			b.logger.Warnf("[BlockAssembler] gave up waiting for invalid block %s to be processed: %v (resetting anyway)", hashes[i], err)
		}
	}

	return b.resetAndRecord(ctx, false)
}

// resetForUnappliedDroppedTips resets block assembly once if the low-water mark names a block
// that was the best tip when it was invalidated or deleted and that block assembly never applied.
// The replay reads only valid blocks, so without this such a block's block-only transactions
// would reach the pool only at the next reset or restart.
//
// A dropped tip on block assembly's own chain needs no reset here: the replay moves block
// assembly off it, and a move back over an invalid block is a reset already. One that is valid
// again needs none either, since it sorts better than the mark and the replay moves to it like
// any other block. A mark that lost tips (DroppedTipsOverflow) resets regardless. One reset
// covers every tip the mark names.
func (b *BlockAssembler) resetForUnappliedDroppedTips(ctx context.Context, mark *model.BestTipLowWater) error {
	unapplied := make([]chainhash.Hash, 0, len(mark.DroppedTips))

	for _, hash := range mark.DroppedTips {
		needs, err := b.droppedTipNeedsReset(ctx, hash)
		if err != nil {
			return err
		}

		if needs {
			unapplied = append(unapplied, hash)
		}
	}

	if len(unapplied) == 0 && !mark.DroppedTipsOverflow {
		return nil
	}

	if len(unapplied) == 0 {
		b.logger.Warnf("[BlockAssembler] best tip low-water mark lost track of some dropped tips, resetting so their transactions are reloaded")
	} else {
		b.logger.Warnf("[BlockAssembler] %d dropped best tips were never applied (first %s), resetting so their transactions are reloaded", len(unapplied), unapplied[0])
	}

	if err := b.resetAfterInvalidBlocks(ctx, unapplied); err != nil {
		return errors.NewProcessingError("[resetForUnappliedDroppedTips] error resetting after dropped best tips", err)
	}

	return nil
}

// droppedTipNeedsReset reports whether a block that was the best tip when it dropped needs a reset
// to bring its transactions back: it is invalid or gone, and not on block assembly's chain.
func (b *BlockAssembler) droppedTipNeedsReset(ctx context.Context, hash chainhash.Hash) (bool, error) {
	tip, tipHeight := b.CurrentBlock()
	if tip != nil && tip.Hash().IsEqual(&hash) {
		return false, nil
	}

	_, meta, err := b.blockchainClient.GetBlockHeader(ctx, &hash)
	if err != nil {
		if errors.Is(err, errors.ErrBlockNotFound) || errors.Is(err, errors.ErrNotFound) {
			// Deleted, and not block assembly's tip.
			return true, nil
		}

		return false, errors.NewProcessingError("[droppedTipNeedsReset] error getting dropped best tip %s", hash, err)
	}

	if !meta.Invalid {
		return false, nil
	}

	if tip == nil || meta.Height > tipHeight {
		return true, nil
	}

	onChain, err := b.blockchainClient.CheckBlockIsAncestorOfBlock(ctx, []uint32{meta.ID}, tip.Hash())
	if err != nil {
		return false, errors.NewProcessingError("[droppedTipNeedsReset] error checking whether %s is on block assembly's chain", hash, err)
	}

	return !onChain, nil
}

// restampPastStaleBranch handles a past change whose move would take block assembly back over
// blocks of the current best chain in a way that cannot be undone or cannot run. It reports
// whether it handled the change, in which case block assembly has not moved.
//
// Two cases need it:
//
//   - Coinbase spends. Moving back a block deletes every child spend of its coinbase
//     (removeCoinbaseUtxos). On a real reorg those spends are on the losing side. Here the
//     blocks moved back are on the chain that won, and moving forward again recreates only the
//     coinbases, so confirmed transactions would be lost and the coinbases would read as
//     unspent. A coinbase can be spent from coinbase maturity blocks above it, so a move back is
//     safe while the best tip is less than maturity blocks above the lowest block it moves back.
//     That always holds for a change replayed from the change before it, which is the move the
//     chain itself made. It can fail when block assembly is ahead of the change: after a reset
//     straight to the best tip, after a crash late in a long pass, or on a start without a
//     persisted position.
//   - Conflict swaps. Moving back a block that resolved a double spend reverses its swap, and the
//     current-chain guard refuses to demote a winner mined in a block of the current chain. The
//     move would fail on every pass until the replay gives its history up, which skips the branch
//     again. That can happen at any depth: the best tip goes from X to its sibling Y and then to
//     X's child X2, so replaying Y moves X back while X is on the best chain. Block assembly's
//     own tip may have lost meanwhile: on X2 when the best tip went to Y and then to Z2, another
//     child of X, the move back to Y passes X2, which is off the best chain, and then X, which
//     is on it. So every block moved back that is on the best chain is checked.
//
// Such a change is applied at its own depth instead. Block assembly never applied the stale
// branch, so it never swapped the branch's conflicts or created its coinbases, and what is left to
// undo is the mined mark block validation gave the branch's transactions. restampStaleBranch
// clears that mark and reloads the pool on block assembly's current tip. It costs a pool reload,
// so the plain move is kept for every other change.
func (b *BlockAssembler) restampPastStaleBranch(ctx context.Context, header *model.BlockHeader, meta *model.BlockHeaderMeta) (bool, error) {
	moveBack, moveForward, err := b.getReorgBlockHeaders(ctx, header, meta.Height)
	if err != nil {
		return false, errors.NewProcessingError("[restampPastStaleBranch] error getting the path to %s", header.Hash(), err)
	}

	if len(moveBack) == 0 {
		return false, nil
	}

	best, bestMeta, err := b.blockchainClient.GetBestBlockHeader(ctx)
	if err != nil {
		return false, errors.NewProcessingError("[restampPastStaleBranch] error getting best block header", err)
	}

	lowest := moveBack[len(moveBack)-1]
	maturity := uint64(b.settings.ChainCfgParams.CoinbaseMaturity) //nolint:gosec // maturity is a small positive chain parameter

	// Spendable from height lowest+maturity, and the next block is bestHeight+1.
	pastMaturity := uint64(bestMeta.Height)+1 >= uint64(lowest.meta.Height)+maturity

	// moveBack runs from block assembly's tip down to the fork point, so the blocks on the best
	// chain are a run at its end. If the lowest is off it, none is.
	onBest, err := b.blockchainClient.CheckBlockIsAncestorOfBlock(ctx, []uint32{lowest.meta.ID}, best.Hash())
	if err != nil {
		return false, errors.NewProcessingError("[restampPastStaleBranch] error checking whether %s is on the best chain", lowest.header.Hash(), err)
	}

	if !onBest {
		// Every block moved back is on a branch that lost, with its coinbase spends and its
		// conflict swaps.
		return false, nil
	}

	reason := "past coinbase maturity"

	if !pastMaturity {
		onBestRun, err := b.bestChainRun(ctx, moveBack, best)
		if err != nil {
			return false, err
		}

		resolved, err := b.blocksResolvedConflicts(ctx, onBestRun)
		if err != nil || !resolved {
			return false, err
		}

		reason = "with resolved double spends"
	}

	b.logger.Warnf("[BlockAssembler] best tip change %d: %s is on a stale branch forking %d blocks below the best tip, restamping its %d blocks instead of moving back over the best chain %s", meta.Height, header.Hash(), bestMeta.Height-lowest.meta.Height+1, len(moveForward), reason)

	return true, b.restampStaleBranch(ctx, moveForward, best)
}

// bestChainRun returns the blocks at the end of moveBack that are on the best chain, given that
// the last one is. moveBack runs down from block assembly's tip, so the run stops at the first
// block, going up, that is off the best chain.
func (b *BlockAssembler) bestChainRun(ctx context.Context, moveBack []blockHeaderWithMeta, best *model.BlockHeader) ([]blockHeaderWithMeta, error) {
	start := len(moveBack) - 1

	for start > 0 {
		hm := moveBack[start-1]

		onBest, err := b.blockchainClient.CheckBlockIsAncestorOfBlock(ctx, []uint32{hm.meta.ID}, best.Hash())
		if err != nil {
			return nil, errors.NewProcessingError("[bestChainRun] error checking whether %s is on the best chain", hm.header.Hash(), err)
		}

		if !onBest {
			break
		}

		start--
	}

	return moveBack[start:], nil
}

// blocksResolvedConflicts reports whether any of the blocks lists conflicting transactions in its
// subtrees, so that moving it back would reverse a conflict swap.
func (b *BlockAssembler) blocksResolvedConflicts(ctx context.Context, blocks []blockHeaderWithMeta) (bool, error) {
	for _, hm := range blocks {
		block, err := b.blockchainClient.GetBlock(ctx, hm.header.Hash())
		if err != nil {
			return false, errors.NewProcessingError("[blocksResolvedConflicts] error getting block %s", hm.header.Hash(), err)
		}

		for _, subtreeHash := range block.Subtrees {
			conflicting, err := b.subtreeConflictingNodes(ctx, subtreeHash)
			if err != nil {
				return false, errors.NewProcessingError("[blocksResolvedConflicts] error reading conflicting nodes of subtree %s in block %s", subtreeHash, hm.header.Hash(), err)
			}

			if len(conflicting) > 0 {
				return true, nil
			}
		}
	}

	return false, nil
}

// subtreeConflictingNodes reads the conflicting nodes of one subtree, from the stored subtree or,
// failing that, the one still waiting to be checked, as the subtree processor does.
func (b *BlockAssembler) subtreeConflictingNodes(ctx context.Context, subtreeHash *chainhash.Hash) ([]chainhash.Hash, error) {
	reader, err := b.subtreeStore.GetIoReader(ctx, subtreeHash[:], fileformat.FileTypeSubtree)
	if err != nil {
		if reader, err = b.subtreeStore.GetIoReader(ctx, subtreeHash[:], fileformat.FileTypeSubtreeToCheck); err != nil {
			return nil, err
		}
	}

	defer func() {
		_ = reader.Close()
	}()

	return subtree.DeserializeSubtreeConflictingFromReader(reader)
}

// restampStaleBranch marks every transaction of the given stale blocks that no block of the best
// chain contains as not on the longest chain, then reloads the pool on block assembly's tip so
// those transactions are in it. A transaction the UTXO store has pruned is left out: it has no
// record to mark. Invalid blocks are left to block validation, which unmarks their transactions
// when it processes the invalidation.
//
// It first waits for block validation to finish marking every pending block mined. A branch block
// that was briefly the best tip has its transactions marked mined with onLongestChain=true, in
// chunks. A chunk written after the mark below would clear it again, and the reload would then
// miss those transactions while no block of the best chain has them.
func (b *BlockAssembler) restampStaleBranch(ctx context.Context, branch []blockHeaderWithMeta, best *model.BlockHeader) error {
	if err := b.subtreeProcessor.WaitForPendingBlocks(ctx); err != nil {
		return errors.NewProcessingError("[restampStaleBranch] error waiting for pending blocks", err)
	}

	staleIDs := make(map[uint32]struct{}, len(branch))
	txCount := uint64(0)
	for _, hm := range branch {
		txCount += hm.meta.TxCount
	}

	hashes := make([]chainhash.Hash, 0, min(txCount, uint64(len(branch))*maxRestampPresizePerBlock))

	for _, hm := range branch {
		if hm.meta.Invalid {
			continue
		}

		b.heartbeat.BeatIfStarted()

		staleIDs[hm.meta.ID] = struct{}{}

		var err error
		if hashes, err = b.blockTxHashes(ctx, hm.header, hashes); err != nil {
			return errors.NewProcessingError("[restampStaleBranch] error reading block %s", hm.header.Hash(), err)
		}
	}

	branchOnly, err := b.branchOnlyTxs(ctx, hashes, staleIDs, best)
	if err != nil {
		return err
	}

	if len(branchOnly) > 0 {
		b.heartbeat.BeatIfStarted()

		// Owed before the write, as the mark's reload is: once written, a later mark finds
		// them unmined already and would not know the pool lacks them. The reset below
		// clears it (onResetDone).
		b.skippedForkReloadPending = true

		if _, err = b.markOffLongestChain(ctx, branchOnly); err != nil {
			// The reload it owes now is backed off like any failed mark, so the idle wake
			// does not run a pass on every tick for it.
			if !time.Now().Before(b.skippedForkMarkRetryAt) {
				b.noteSkippedForkMarkFailure(time.Now())
			}

			// The failed write is the pass's one attempt, as a failed reset below is.
			b.skippedForkMarkRan = true

			return errors.NewProcessingError("[restampStaleBranch] error marking %d stale branch transactions as not on the longest chain", len(branchOnly), err)
		}
	}

	b.logger.Infof("[BlockAssembler] restamped %d of %d stale branch transactions, reloading the pool", len(branchOnly), len(hashes))

	tip, height := b.CurrentBlock()

	if err = b.resetToBlockAndRecord(ctx, tip, height, true); err != nil {
		// The failed reset is the pass's one attempt: the reload it owes waits for the next
		// pass, or the idle wake after a back-off, counted once in the pass.
		if b.skippedForkWorkOwed() && !time.Now().Before(b.skippedForkMarkRetryAt) {
			b.noteSkippedForkMarkFailure(time.Now())
		}

		b.skippedForkMarkRan = true

		return err
	}

	return nil
}

// branchOnlyTxs returns the hashes, in order, whose transaction no block of the best chain
// contains. A hash the UTXO store has no record of (pruned) is left out.
func (b *BlockAssembler) branchOnlyTxs(ctx context.Context, hashes []chainhash.Hash, staleIDs map[uint32]struct{}, best *model.BlockHeader) ([]chainhash.Hash, error) {
	kept, _, _, err := b.branchOnlyMeta(ctx, hashes, staleIDs, best)
	if err != nil {
		return nil, err
	}

	branchOnly := make([]chainhash.Hash, len(kept))
	for i, u := range kept {
		branchOnly[i] = u.Hash
	}

	return branchOnly, nil
}

// branchOnlyMeta is branchOnlyTxs returning each transaction's record, read with its block ids
// and the extra fields asked for, and also the hashes whose transaction a block of the best chain
// contains.
//
// At utxostore_laneMigration lanes no mined write fills block ids, so a transaction is also on the
// best chain when a lane row of that chain takes its lane position. One the lane index cannot judge,
// or one stamped markOwed with no lane position, is in none of the first two results: it goes to
// skippedForkRecheck, whose recheck marks it on the longest chain once the index finds it there,
// and nothing marks it off meanwhile.
//
// The third result lists those the index could not judge although their lane position is valid, as
// it cannot until it holds the best block and its rows: a later call judges them. One stamped
// markOwed with no lane position is not in it, since it is still being created and would never
// become judgeable.
func (b *BlockAssembler) branchOnlyMeta(ctx context.Context, hashes []chainhash.Hash, staleIDs map[uint32]struct{}, best *model.BlockHeader, extra ...fields.FieldName) ([]*utxo.UnresolvedMetaData, []chainhash.Hash, []chainhash.Hash, error) {
	kept := make([]*utxo.UnresolvedMetaData, 0, len(hashes))
	var mined, undecided, unjudged []chainhash.Hash
	requested := append([]fields.FieldName{fields.BlockIDs}, extra...)
	onBest := make(map[uint32]bool)

	var (
		laneSnap *lane.IndexSnapshot
		laneView *lane.ChainView
	)

	atLanes := b.settings != nil && b.settings.UtxoStore.LaneMigration == settings.LaneMigrationLanes
	if atLanes {
		requested = append(requested, fields.LanePosition, fields.MarkOwed)

		if laneSnap = lanereader.Current().Snapshot(); laneSnap != nil {
			laneView, _ = laneSnap.ViewFrom(*best.Hash())
		}
	}

	for start := 0; start < len(hashes); start += resetExistenceChunkSize {
		b.heartbeat.BeatIfStarted()

		chunk := hashes[start:min(start+resetExistenceChunkSize, len(hashes))]

		unresolved := make([]*utxo.UnresolvedMetaData, len(chunk))
		for i := range chunk {
			unresolved[i] = &utxo.UnresolvedMetaData{Hash: chunk[i], Idx: i}
		}

		if err := b.utxoStore.BatchDecorate(ctx, unresolved, requested...); err != nil {
			return nil, nil, nil, errors.NewProcessingError("[branchOnlyMeta] error reading block ids", err)
		}

	next:
		for i, u := range unresolved {
			switch {
			case errors.Is(u.Err, errors.ErrTxNotFound):
				continue
			case u.Err != nil:
				return nil, nil, nil, errors.NewProcessingError("[branchOnlyMeta] error reading block ids of %s", chunk[i], u.Err)
			}

			if u.Data != nil {
				for _, id := range u.Data.BlockIDs {
					if _, stale := staleIDs[id]; stale {
						continue
					}

					on, known := onBest[id]
					if !known {
						var err error
						if on, err = b.blockchainClient.CheckBlockIsAncestorOfBlock(ctx, []uint32{id}, best.Hash()); err != nil {
							return nil, nil, nil, errors.NewProcessingError("[branchOnlyMeta] error checking whether block %d is on the best chain", id, err)
						}

						onBest[id] = on
					}

					if on {
						mined = append(mined, chunk[i])
						continue next
					}
				}
			}

			if atLanes && u.Data != nil {
				// A record with no lane position has only its block IDs to go by, which lanes does not
				// write: one stamped markOwed is not marked off on them, as one the index cannot judge.
				taken, judged := false, !u.Data.MarkOwed

				positioned := lane.Valid(u.Data.LanePosition)
				if positioned {
					taken, judged = lanereader.JudgeTaken(laneSnap, laneView, u.Data.LanePosition)
				}

				switch {
				case taken:
					mined = append(mined, chunk[i])
					continue next
				case !judged:
					undecided = append(undecided, chunk[i])

					if positioned {
						unjudged = append(unjudged, chunk[i])
					}

					continue next
				}
			}

			kept = append(kept, u)
		}
	}

	if len(undecided) > 0 {
		b.logger.Warnf("[branchOnlyMeta] the lane index cannot judge %d of %d transactions against the best chain %s, first %s: left for the recheck", len(undecided), len(hashes), best.Hash(), undecided[0])
		b.addSkippedForkRecheck(undecided)
		_ = b.saveLaneRecheck(ctx) // markSkippedForkTxs and SetState write it again
	}

	return kept, mined, unjudged, nil
}

// bestBlockKey returns the best block and its place in the best-tip order. The place is read from
// the block's own header metadata: over gRPC, GetBestBlockHeader's metadata carries no block id,
// and a key without it sorts better than the best block itself, so the replay would miss a block
// of equal work that becomes the best tip on a lower id.
func (b *BlockAssembler) bestBlockKey(ctx context.Context) (*model.BlockHeader, model.BestTipKey, error) {
	best, _, err := b.blockchainClient.GetBestBlockHeader(ctx)
	if err != nil {
		return nil, model.BestTipKey{}, err
	}

	header, meta, err := b.blockchainClient.GetBlockHeader(ctx, best.Hash())
	if err != nil {
		return nil, model.BestTipKey{}, err
	}

	return header, model.NewBestTipKey(header, meta), nil
}

// startingBestTipPosition is the replay position without a persisted one. On the best tip, block
// assembly starts there: replaying older blocks would move it onto every stale branch within the
// floor and back again. Off it, it starts at its own tip, the last block it processed, and the
// replay moves it to the best tip through the blocks that sort better.
func (b *BlockAssembler) startingBestTipPosition(ctx context.Context) (model.BestTipKey, error) {
	best, bestKey, err := b.bestBlockKey(ctx)
	if err != nil {
		return model.BestTipKey{}, err
	}

	tip, _ := b.CurrentBlock()
	if tip == nil || best.Hash().IsEqual(tip.Hash()) {
		b.logger.Infof("[BlockAssembler] no persisted best tip position, block assembly is on the best tip, starting there")
		return bestKey, nil
	}

	header, meta, err := b.blockchainClient.GetBlockHeader(ctx, tip.Hash())
	if err != nil {
		return model.BestTipKey{}, err
	}

	b.logger.Infof("[BlockAssembler] no persisted best tip position, replaying from block assembly's tip %s", tip.Hash())

	return model.NewBestTipKey(header, meta), nil
}

// wakeIdleReconcile is the idle tick's check: it wakes a pass (triggerReconcile) when one is due
// (reconcileDue) and needed (idleReconcileNeeded).
func (b *BlockAssembler) wakeIdleReconcile(ctx context.Context) {
	if b.reconcileDue(time.Now()) && b.idleReconcileNeeded(ctx) {
		b.triggerReconcile()
	}
}

// idleReconcileNeeded reports whether the idle tick should start a replay: when a low-water mark
// is set, when a block sorts better than the replay position, or when block assembly is not on
// the best tip. It runs outside StateReconciling, so a mining candidate asked for during the
// check is built as usual. It stamps lastBestTipReplay, so the next check waits a full interval.
func (b *BlockAssembler) idleReconcileNeeded(ctx context.Context) bool {
	b.lastBestTipReplay.Store(time.Now().UnixNano())
	if b.bestTipResetReplayPending.Load() || b.skippedForkMarkDue(time.Now()) {
		return true
	}

	if b.bestTipPosKnown.Load() {
		if _, err := b.blockchainClient.GetState(ctx, model.BestTipLowWaterStateKey); err == nil {
			return true
		}

		if pos := b.bestTipPos.Load(); pos != nil {
			_, tipHeight := b.CurrentBlock()

			if headers, _, _, err := b.blockchainClient.BlocksBetterThan(ctx, *pos, nil, b.bestTipFloor(tipHeight), 1); err == nil && len(headers) > 0 {
				return true
			}
		}
	}

	best, _, err := b.blockchainClient.GetBestBlockHeader(ctx)
	if err != nil {
		// The replay reports the error.
		return true
	}

	tip, _ := b.CurrentBlock()

	return tip == nil || !best.Hash().IsEqual(tip.Hash())
}

// bestTipFloor is the lowest height of a block the replay reads, the tip minus the UTXO
// retention. With retention 0 (pruning off) nothing is skipped.
func (b *BlockAssembler) bestTipFloor(tipHeight uint32) uint32 {
	retention := b.settings.GetUtxoStoreBlockHeightRetention()
	if retention == 0 || tipHeight <= retention {
		return 0
	}

	return tipHeight - retention
}

// setBestTipPos moves the replay position to key. The replay reads blocks in the store's order
// and moves the position along it, so the position never needs comparing here.
func (b *BlockAssembler) setBestTipPos(key model.BestTipKey) {
	b.bestTipPos.Store(&key)
}

// returnToRunning ends a block-processing state and then persists the replay position, at most
// once per bestTipPositionSaveInterval. The save is one write to the blockchain service, and a
// mining candidate asked for during a processing state is an empty one, so the save waits until
// block assembly is running again.
func (b *BlockAssembler) returnToRunning(ctx context.Context) {
	b.setCurrentRunningState(StateRunning)

	if time.Since(time.Unix(0, b.lastBestTipPosSave.Load())) >= bestTipPositionSaveInterval {
		b.saveBestTipPosition(ctx)
	}
}

// saveBestTipPosition persists the replay position when it moved since the last save. A failed,
// missed or deferred save only costs a restart replaying blocks block assembly already handled,
// each of which is then a no-op or a move that ends where it started, so it is logged and not
// returned. During initial sync that is a few seconds of blocks, against a write per block saved.
func (b *BlockAssembler) saveBestTipPosition(ctx context.Context) {
	b.lastBestTipPosSave.Store(time.Now().UnixNano())

	if !b.bestTipPosKnown.Load() {
		return
	}

	pos := b.bestTipPos.Load()
	if pos == nil {
		return
	}

	if saved := b.bestTipPosSaved.Load(); saved != nil && bytes.Equal(saved.Bytes(), pos.Bytes()) {
		return
	}

	if err := b.blockchainClient.SetState(ctx, BestTipPositionStateKey, pos.Bytes()); err != nil {
		if !errors.Is(err, context.Canceled) {
			b.logger.Errorf("[BlockAssembler] error saving best tip position %s: %v", pos.Hash, err)
		}

		return
	}

	b.bestTipPosSaved.Store(pos)
}

// reconcileDue reports whether the idle tick should wake a replay: none has run for
// blockassembly_reconcileInterval. It covers lost notifications, because the blockchain
// service drops a subscriber whose buffer fills and nothing arrives until it reconnects.
func (b *BlockAssembler) reconcileDue(now time.Time) bool {
	// Recovery of a reset that already discarded its pool, and an unfinished mark of skipped
	// fork transactions once its back-off is over, are mandatory even when ordinary
	// lost-notification reconciliation is disabled.
	if b.bestTipResetReplayPending.Load() || b.skippedForkMarkDue(now) {
		return true
	}

	interval := b.settings.BlockAssembly.ReconcileInterval
	if interval <= 0 {
		return false
	}

	return now.Sub(time.Unix(0, b.lastBestTipReplay.Load())) >= interval
}
