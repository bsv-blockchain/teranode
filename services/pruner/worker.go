package pruner

import (
	"context"
	"fmt"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/retry"
)

// warnCatchupGuardStopped makes the skipDuringCatchup guard's stop-switch case
// visible. RUNNING is reached only by an explicit RUN event - an operator
// command or the gRPC convenience method; no service start-up path fires it.
// A node that was never RUN sits in IDLE forever, and IDLE is a healthy
// response from every external probe, so with the guard enabled "skipping
// during catchup" can mean "pruning will never run on this node" - a stop
// switch with no log line and no failing check. Warn by name when the state
// changes, then at most once an interval while it persists; genuine transient
// catchup (CATCHINGBLOCKS) gets the same treatment one level down and rotates
// out on its own.
func (s *Server) warnCatchupGuardStopped(state *blockchain.FSMStateType) {
	name := "unknown(nil)"
	if state != nil {
		name = state.String()
	}

	// IDLE is the surprising state: it is not catching up, it is waiting for
	// an instruction. Escalate it; keep others at debug unless they linger.
	if name != "IDLE" {
		s.logger.Debugf("[pruner] skipDuringCatchup: skipping, FSM state %s", name)
		// A lingering non-IDLE state still deserves the periodic warning below.
		if name == s.lastGuardStateName && time.Since(s.lastGuardWarnedAt) < time.Hour {
			return
		}
	}

	if name == s.lastGuardStateName && time.Since(s.lastGuardWarnedAt) < 10*time.Minute {
		return
	}

	s.lastGuardStateName = name
	s.lastGuardWarnedAt = time.Now()

	hint := "if this is not catchup, the node may simply never have received the RUN command - only an operator RUN reaches RUNNING, no start-up path does; pruning stays stopped while the FSM is not RUNNING"
	if name == "IDLE" {
		s.logger.Warnf("[pruner] skipDuringCatchup: FSM state is IDLE and pruning is halted - %s", hint)
	} else {
		s.logger.Warnf("[pruner] skipDuringCatchup: FSM state is %s and pruning is halted - %s", name, hint)
	}
}

// checkBlockAssemblySafeForPruner verifies that block assembly is in "running" state
// and has caught up to the specified height. Returns true if safe, false otherwise.
// This function will retry checking the block assembly state until the configured
// timeout is reached, allowing for temporary state transitions (e.g., brief reorgs).
func (s *Server) checkBlockAssemblySafeForPruner(ctx context.Context, phase string, height uint32) bool {
	// If no block assembly client (e.g., in tests), skip safety check
	if s.blockAssemblyClient == nil {
		return true
	}

	// Create a context with timeout based on settings
	timeoutCtx, cancel := context.WithTimeout(ctx, s.settings.Pruner.BlockAssemblyWaitTimeout)
	defer cancel()

	// Use retry logic to wait for Block Assembly to be in "running" state and at correct height
	_, err := retry.Retry(timeoutCtx, s.logger, func() (bool, error) {
		state, err := s.blockAssemblyClient.GetBlockAssemblyState(timeoutCtx)
		if err != nil {
			return false, errors.NewProcessingError("failed to get block assembly state", err)
		}

		if state.BlockAssemblyState != "running" {
			return false, errors.NewProcessingError("block assembly state is %s (not running)", state.BlockAssemblyState)
		}

		// Check that block assembly has caught up to the height being pruned
		// Allow 1 block tolerance for race conditions during rapid block generation
		if state.CurrentHeight < height-1 {
			return false, errors.NewProcessingError("block assembly height %d is behind pruner height %d", state.CurrentHeight, height)
		}

		// If within tolerance but not caught up, log and retry
		if state.CurrentHeight < height {
			s.logger.Debugf("[pruner][height:%d] block assembly catching up (ba:%d, pruner:%d)", height, state.CurrentHeight, height)
			return false, errors.NewProcessingError("block assembly catching up")
		}

		// State is "running" and height is correct, success!
		return true, nil
	},
		retry.WithBackoffDurationType(1*time.Second),
		retry.WithBackoffMultiplier(1), // Linear backoff for predictable timing
		retry.WithRetryCount(1000),     // 1000 attempts with 1s intervals = ~1000s max
		retry.WithMessage(fmt.Sprintf("[pruner][height:%d] waiting for block assembly to be ready for %s", height, phase)),
	)

	if err != nil {
		// Timeout or persistent error - log and skip pruning
		s.logger.Warnf("Skipping %s for height %d: block assembly wait timeout or error: %v", phase, height, err)
		prunerSkipped.WithLabelValues("block_assembly_timeout").Inc()
		return false
	}

	// Block Assembly is ready
	return true
}

// waitForBlockMinedStatus waits for the block to have mined_set=true, indicating that
// block validation has completed. Returns true if mined, false otherwise.
// This function will retry checking the mined status until the configured timeout is reached,
// allowing time for block validation to complete.
func (s *Server) waitForBlockMinedStatus(ctx context.Context, blockHash *chainhash.Hash) bool {
	// Create a context with timeout based on settings
	timeoutCtx, cancel := context.WithTimeout(ctx, s.settings.Pruner.BlockAssemblyWaitTimeout)
	defer cancel()

	// Use retry logic to wait for block to have mined_set=true
	_, err := retry.Retry(timeoutCtx, s.logger, func() (bool, error) {
		isMined, err := s.blockchainClient.GetBlockIsMined(timeoutCtx, blockHash)
		if err != nil {
			return false, errors.NewProcessingError("failed to check mined_set status", err)
		}

		if !isMined {
			return false, errors.NewProcessingError("block has mined_set=false")
		}

		// Block has mined_set=true, success!
		return true, nil
	},
		retry.WithBackoffDurationType(500*time.Millisecond), // Faster initial checks
		retry.WithBackoffMultiplier(1),                      // Linear backoff for predictable timing
		retry.WithRetryCount(1000),                          // 1000 attempts with 500ms intervals = ~500s max
		retry.WithMessage(fmt.Sprintf("[Pruner] Waiting for block %s to have mined_set=true", blockHash)),
	)

	if err != nil {
		// Timeout or persistent error - skip this block. This skip is the ordinary
		// case (a notified block can legitimately never reach mined_set here, e.g.
		// a losing fork branch), but silently is how a persistent skip - a pruner
		// permanently outrunning validation - hides. Warn and count it the way the
		// block-assembly wait already does, so both waits are visible on the same
		// dashboard instead of only the rarer one.
		s.logger.Warnf("Skipping pruning for block %s: mined_set wait timeout or error: %v", blockHash, err)
		prunerSkipped.WithLabelValues("mined_set_timeout").Inc()
		return false
	}

	// Block has mined_set=true
	return true
}

// prunerProcessor processes pruning operations triggered by notification signals.
// It reads the latest target height from an atomic variable (set by the notification handler),
// then performs a two-phase pruning operation:
//
// PHASE 1 - PARENT PRESERVATION:
// Preserves parents of old unmined transactions by setting PreserveUntil flags.
// This ensures parent transactions remain available if unmined children are later
// mined or resubmitted. Only runs when UTXO store is available.
//
// PHASE 2 - DAH DELETION:
// Delete-at-height pruning removes old transaction records from storage.
// Records are only deleted if they've passed the retention window and are not preserved.
// It never runs in a cycle where Phase 1 failed: the next block notification retries
// both, and teranode_pruner_preserve_parents_consecutive_failures counts the streak.
//
// CATCHUP SKIP MODE:
// When SkipDuringCatchup is enabled (default: false), the pruner skips all operations
// in any state other than FSMStateRUNNING (CATCHINGBLOCKS, or IDLE after an operator
// STOP mid-catchup). This prevents race conditions where block
// validation marks transactions as mined faster than the pruner can preserve their parents.
// Once the node transitions to FSMStateRUNNING, the pruner resumes normal operation.
//
// SAFETY CHECKS:
// Block assembly state is checked before pruning to ensure it's safe to proceed. This prevents
// pruning during reorgs or other state transitions.
//
// DEDUPLICATION:
// Only one pruner operation runs at a time. The atomic target height always reflects the latest
// notification, so intermediate heights are naturally skipped.
func (s *Server) prunerProcessor(ctx context.Context) {
	s.logger.Infof("Starting pruner processor")

	for {
		select {
		case <-ctx.Done():
			s.logger.Infof("Stopping pruner processor")
			return

		case sig := <-s.pruneNotify:
			blockHeight := sig.blockHeight
			blockHashStr := sig.blockHash.String()

			if !s.shouldPrune(ctx, sig) {
				continue
			}

			// Safety check passed - wake blob deletion worker to run concurrently with Phase 1&2.
			// It works off the blockchain service's queued blob batches, independent of parent
			// preservation, so it runs even in a cycle whose Phase 1 fails.
			select {
			case <-s.blobNotify:
			default:
			}
			s.blobNotify <- sig
			s.logger.Debugf("[pruner][%s:%d] notified blob deletion worker", blockHashStr, blockHeight)

			// And the stamp worker, the same way: the start conditions have passed, so a
			// notification-driven drain gets them by construction.
			if s.stamper != nil {
				select {
				case <-s.stampNotify:
				default:
				}
				s.stampNotify <- sig
				s.logger.Debugf("[pruner][%s:%d] notified stamp worker", blockHashStr, blockHeight)
			}

			// And the lane floor worker, the same way. Its walk can be long, a first run walks to
			// genesis, so it runs beside the pruning phases and never in front of them.
			if s.laneFloorsOn() {
				select {
				case <-s.laneFloorNotify:
				default:
				}
				s.laneFloorNotify <- sig
				s.logger.Debugf("[pruner][%s:%d] notified lane floor worker", blockHashStr, blockHeight)
			}

			prunerActive.Set(1)

			switch s.runPrunePhases(ctx, blockHeight, blockHashStr) {
			case prunePhasesShutdown:
				prunerActive.Set(0)
				return
			case prunePhasesSkippedDeletion:
				prunerActive.Set(0)

				// Do not update lastProcessedHeight: the next notification must be processed
				continue
			}

			prunerCurrentHeight.Set(float64(blockHeight))
			prunerActive.Set(0)

			// Update last processed height atomically
			s.lastProcessedHeight.Store(blockHeight)
		}
	}
}

// shouldPrune runs the start conditions for one notification: the height
// gates, the FSM state, the mined_set wait and the block assembly safety check.
// It returns false when this notification must be skipped, having already logged
// and counted why.
func (s *Server) shouldPrune(ctx context.Context, sig pruneSignal) bool {
	blockHeight := sig.blockHeight
	blockHashStr := sig.blockHash.String()

	if blockHeight <= s.lastProcessedHeight.Load() {
		return false
	}

	// Skip all pruning until block height exceeds minimum threshold
	if s.settings.Pruner.MinBlockHeight > 0 && blockHeight <= s.settings.Pruner.MinBlockHeight {
		s.logger.Debugf("[pruner][%s:%d] skipping - block height below minimum (%d)", blockHashStr, blockHeight, s.settings.Pruner.MinBlockHeight)
		prunerSkipped.WithLabelValues("below_min_height").Inc()
		return false
	}

	// Check FSM state - skip during CATCHINGBLOCKS if configured.
	// Guard against a nil blockchainClient (e.g. in tests) the same
	// way the blockAssemblyClient check below does.
	if s.settings.Pruner.SkipDuringCatchup && s.blockchainClient != nil {
		fsmState, err := s.blockchainClient.GetFSMCurrentState(ctx)
		if err != nil {
			s.logger.Warnf("Failed to get FSM state, skipping pruner: %v", err)
			prunerSkipped.WithLabelValues("fsm_error").Inc()
			return false
		}
		// Only RUNNING proves no catchup is in flight: an operator STOP
		// parks a catching-up node in IDLE while its batch still runs.
		if fsmState == nil || *fsmState != blockchain.FSMStateRUNNING {
			s.warnCatchupGuardStopped(fsmState)
			prunerSkipped.WithLabelValues("catchup_mode").Inc()
			return false
		}
	}

	// Wait for block to have mined_set=true before pruning.
	// Both trigger modes need this: OnBlockMined notifications arrive before
	// setTxMined completes, and OnBlockPersisted notifications arrive before
	// setTxMined completes because block persister doesn't check mined_set.
	// Without this wait, the pruner can delete transactions via DAH that
	// setTxMined still needs to process.
	if s.blockAssemblyClient != nil {
		s.logger.Debugf("[pruner][%s:%d] waiting for mined_set=true", blockHashStr, blockHeight)
		if !s.waitForBlockMinedStatus(ctx, &sig.blockHash) {
			return false
		}
		s.logger.Debugf("[pruner][%s:%d] block has mined_set=true", blockHashStr, blockHeight)
	}

	// Safety check before pruning
	return s.checkBlockAssemblySafeForPruner(ctx, "pruner", blockHeight)
}

// prunePhasesResult tells prunerProcessor how a cycle of runPrunePhases ended.
type prunePhasesResult int

const (
	// prunePhasesDone: every phase ran (a phase may still have failed and been counted)
	prunePhasesDone prunePhasesResult = iota
	// prunePhasesSkippedDeletion: Phase 1 failed, so Phase 2 did not run and the
	// height must be retried on the next notification
	prunePhasesSkippedDeletion
	// prunePhasesShutdown: the context was cancelled during Phase 1
	prunePhasesShutdown
)

// runPrunePhases runs the three pruning phases for one block height in order:
// preserve parents, expire old preservations, then DAH deletion. A failed Phase 1b
// or Phase 2 is logged and counted. A failed Phase 1 still lets Phase 1b run, but
// Phase 2 is skipped, because a stale DeleteAtHeight on a parent of an old unmined
// transaction would not have been cleared and Phase 2 could delete it.
func (s *Server) runPrunePhases(ctx context.Context, blockHeight uint32, blockHashStr string) prunePhasesResult {
	// Phase 1: Preserve parents of old unmined transactions
	// This must run before Phase 2 to protect parents from deletion
	phase1Failed := false
	// At utxostore_laneMigration lanes only half-written records carry unminedSince, so Phase 1,
	// which finds old unmined transactions by it, does not run. The lane rule keeps parents instead: the Aerospike
	// pruner deletes a parent only once its own lane position and every spender's are settled,
	// except a conflicting parent, which goes at its current delete height whatever its spenders say.
	phase1AtLanes := s.settings.UtxoStore.LaneMigration == settings.LaneMigrationLanes
	if s.utxoStore != nil && !s.settings.Pruner.SkipPreserveParents && !phase1AtLanes {
		s.logger.Debugf("[pruner][%s:%d] phase 1: preserving parents", blockHashStr, blockHeight)
		startTime := time.Now()
		if recordsProcessed, err := utxo.PreserveParentsOfOldUnminedTransactions(
			ctx, s.utxoStore, blockHeight, blockHashStr, s.settings, s.logger,
		); err != nil {
			if ctx.Err() != nil {
				// shutting down, not a Phase 1 failure
				return prunePhasesShutdown
			}

			s.logger.Errorf("[pruner][%s:%d] phase 1: failed to preserve parents, phase 2 skipped this cycle: %v", blockHashStr, blockHeight, err)
			prunerErrors.WithLabelValues("preserve_parents").Inc()
			prunerPreserveParentsFailing.Inc()
			phase1Failed = true
		} else {
			prunerPreserveParentsFailing.Set(0)
			prunerDuration.WithLabelValues("preserve_parents").Observe(time.Since(startTime).Seconds())
			if recordsProcessed > 0 {
				prunerUpdatingParents.Add(float64(recordsProcessed))
			}
		}
	} else if s.utxoStore == nil {
		// Louder than the skip-flag line on purpose: an operator who set
		// pruner_skipPreserveParents made a choice; a missing coin store is
		// a wiring failure while deletion keeps running unprotected.
		s.logger.Warnf("[pruner][%s:%d] phase 1: no coin store wired - parents of unmined transactions are NOT protected from deletion", blockHashStr, blockHeight)
	} else if phase1AtLanes {
		prunerPreserveParentsFailing.Set(0)
		s.logger.Debugf("[pruner][%s:%d] phase 1: not run at utxostore_laneMigration=lanes, the lane rule keeps parents", blockHashStr, blockHeight)
	} else if s.settings.Pruner.SkipPreserveParents {
		prunerPreserveParentsFailing.Set(0)
		s.logger.Infof("[pruner][%s:%d] phase 1: skipped (pruner_skipPreserveParents=true)", blockHashStr, blockHeight)
	}

	// Phase 1b: Expire old parent preservations
	// Clears PreserveUntil on preserved parents that have reached their expiry height and
	// re-stamps DeleteAtHeight ONLY when the parent is genuinely safe to prune (the eligibility
	// check lives in the store). Without this, preserved parents keep PreserveUntil set and
	// DeleteAtHeight cleared forever and are never pruned. Runs before Phase 2; any DAH it
	// re-stamps is in the future (currentHeight+retention), so nothing it touches is deleted
	// this cycle. It still runs when Phase 1 failed: it deletes nothing, and a DAH it stamps
	// on a parent that turns out to have unmined children is cleared again by the next
	// successful Phase 1 before any Phase 2 runs.
	if s.utxoStore != nil && !s.settings.Pruner.SkipProcessExpiredPreservations {
		s.logger.Debugf("[pruner][%s:%d] phase 1b: expiring old preservations", blockHashStr, blockHeight)
		startTime := time.Now()
		if err := s.utxoStore.ProcessExpiredPreservations(ctx, blockHeight); err != nil {
			s.logger.Warnf("[pruner][%s:%d] phase 1b: failed to expire preservations: %v", blockHashStr, blockHeight, err)
			prunerErrors.WithLabelValues("expire_preservations").Inc()
		} else {
			prunerDuration.WithLabelValues("expire_preservations").Observe(time.Since(startTime).Seconds())
		}
	} else if s.utxoStore == nil {
		s.logger.Warnf("[pruner][%s:%d] phase 1b: no coin store wired - expired preservations cannot be processed", blockHashStr, blockHeight)
	} else if s.settings.Pruner.SkipProcessExpiredPreservations {
		s.logger.Infof("[pruner][%s:%d] phase 1b: skipped (pruner_skipProcessExpiredPreservations=true)", blockHashStr, blockHeight)
	}

	// Phase 1c: roll forward transactions abandoned in the create-first
	// "creating" state (crash between spend and finalize). Not gated on the
	// create-first flag: the consumer-side guards are unconditional, so turning
	// the flag off must not strand mid-flight records. A store without
	// create-first support returns nothing, which keeps the pass cheap.
	// pruner_creatingTxSweepMinAgeBlocks = 0 disables it.
	if s.utxoStore != nil && s.settings.Pruner.CreatingTxSweepMinAgeBlocks > 0 {
		startTime := time.Now()
		s.sweepCreatingTxs(ctx, blockHeight)
		prunerDuration.WithLabelValues("creating_sweep").Observe(time.Since(startTime).Seconds())
	}

	// Phase 2: DAH pruning (deletion)
	// Deletes transactions marked for deletion at or before the current height.
	// Never runs in a cycle where Phase 1 failed: a stale DeleteAtHeight on a parent of an old
	// unmined transaction would not have been cleared, so Phase 2 could delete it.
	if phase1Failed {
		s.logger.Warnf("[pruner][%s:%d] phase 2: skipped because phase 1 failed; the next block notification retries pruning", blockHashStr, blockHeight)
		prunerSkipped.WithLabelValues("preserve_parents_failed").Inc()

		return prunePhasesSkippedDeletion
	}

	if s.prunerService != nil {
		startTime := time.Now()
		recordsProcessed, err := s.prunerService.Prune(ctx, blockHeight, blockHashStr)
		// A failed prune can still have deleted records before the error, so they are counted either way.
		prunerDeletingChildren.Add(float64(recordsProcessed))

		if err != nil {
			s.logger.Errorf("[pruner][%s:%d] phase 2: DAH pruner failed: %v", blockHashStr, blockHeight, err)
			prunerErrors.WithLabelValues("dah_pruner").Inc()
		} else {
			prunerDuration.WithLabelValues("dah_pruner").Observe(time.Since(startTime).Seconds())
		}
	}

	return prunePhasesDone
}
