package aerospike

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util"
	"golang.org/x/sync/errgroup"
)

// MarkTransactionsOnLongestChain updates unmined_since for transactions based on their chain status.
//
// This function is critical for maintaining data integrity during blockchain reorganizations.
// Uses a worker-pool pattern matching SetTxMined's proven production approach: a fixed number
// of worker goroutines each process sequential batches with pooled memory, avoiding the
// goroutine churn and allocation overhead of per-chunk goroutines.
//
// Behavior:
//   - onLongestChain=true: Clears unmined_since (transaction is mined on main chain). A record
//     without it is on the longest chain already and is left alone, read but not written, delete
//     height included: none while an output is unspent, otherwise the stamp setMined or a later
//     spend gave it.
//   - onLongestChain=false: Leaves an existing unmined_since untouched. Only when the bin is
//     absent (the transaction was mined and a reorg/reset moved its block off the longest
//     chain) is it stamped, with utxo.BackdatedUnminedSince: current height minus
//     unminedTxRetention, floored at 1.
//
// At utxostore_laneMigration lanes neither direction writes unmined_since or the delete height.
// The create-first settle below still runs on a mark on, and a mark off still removes markOwed.
//
// Both rules protect the same invariant: a parent must not be pruned while an unmined child
// still references it. The pruner's parent-preservation scan keys off unmined_since, while
// the parent's deleteAtHeight was stamped when this transaction spent it and keeps counting.
// Overwriting an existing unmined_since re-armed the child's protection clock against a
// parent delete clock that did not restart, and a late enough re-stamp let the parent be
// pruned while the child still needed it; stamping the current height on a mined->unmined
// transition started the protection clock unminedTxRetention blocks late for the same
// reason (issue 1768).
//
// CRITICAL - Resilient Error Handling (Must Not Fail Fast):
// This function attempts to update ALL transactions even if some fail.
//
// Error handling strategy:
//   - Processes ALL transactions concurrently (does not stop on first error)
//   - Collects up to 10 errors for logging/debugging (prevents log spam)
//   - Logs summary: attempted, succeeded, failed counts
//   - Returns aggregated errors after attempting all transactions
//   - onLongestChain=true: transactions the store does not hold are logged and skipped
//   - onLongestChain=false: a transaction the store does not hold is FATAL
//
// Missing on the longest chain: the transaction is mined and has no unminedSince
// to clear, and its record can be gone legitimately. A side-chain transaction whose
// outputs were all spent is pruned once its deleteAtHeight passes, and a reorg can
// still bring its block forward on a chain at height <= 1000 (reorgBlocks takes
// reorgs deeper than CoinbaseMaturity there) or with a short
// utxostore_blockHeightRetention. reorgBlocks calls this after its commit point,
// and exiting the process repaired nothing.
//
// Missing off the longest chain stays fatal: the transaction goes back into block
// assembly, and without a record its parents lose the pruner's protection.
//
// A pagination-record DAH write that still fails after its retry is returned as an error, and
// reorgBlocks turns it into a failed reorg that handleReorg answers with a full block assembly reset.
// That is deliberate: the reset reloads the unmined transactions and re-marks the ones the master
// restore (applyLongestChainChildDAH) left in a mined state with unmined_since set, so nothing is lost,
// at the price of one transient page failure costing an incremental reorg. Do not swallow this error.
//
// Create-first: onLongestChain=true clears unmined_since, and a record that is still creating needs
// it, because the creating sweep selects by it and a creating record without it is never found
// again. The call therefore settles the creating records among txHashes first, by the rule the
// setMined pre-flight uses (rollForwardCreatingRecords). A record it cannot complete, one that is
// rolling back included, is left out of the mark and keeps its unmined_since for the sweep, the rest
// are marked, and the call returns an error that names the first of them. A hash whose creating
// state could not be read is left out in the same way: it is not known to be complete. At lanes a
// record that was completed but whose unlock failed is named in that error too. A repeat of the call
// does not unlock it, because the record is no longer creating.
//
// The read of the creating state is as wide as the mark, so it runs in the mark's batches and on
// the mark's workers, and one batch that fails leaves only its own hashes unmarked.
//
// The transaction of a creating record that this call finds is in a block of the longest chain,
// so the record is stamped (markOwed) before it is rolled forward: no rollback claims it from then
// on, and the sweep does not announce it to block assembly. A mark off the longest chain removes
// the stamp again on the expression write path.
func (s *Store) MarkTransactionsOnLongestChain(ctx context.Context, txHashes []chainhash.Hash, onLongestChain bool) error {
	if len(txHashes) == 0 || !onLongestChain {
		return s.markTransactionsOnLongestChain(ctx, txHashes, onLongestChain)
	}

	ptrs := make([]*chainhash.Hash, len(txHashes))
	for i := range txHashes {
		ptrs[i] = &txHashes[i]
	}

	// The height is the least the roll-forward of a record runs at: a record that carries the height
	// of its own block runs at that height when it is the higher of the two.
	failed, err := s.rollForwardCreatingRecords(ctx, ptrs, s.GetBlockHeight(), true, true, nil)
	if err != nil {
		return errors.NewProcessingError("[MarkTransactionsOnLongestChain] the creating records could not be settled before the mark, nothing was marked", err)
	}

	if len(failed) == 0 {
		return s.markTransactionsOnLongestChain(ctx, txHashes, true)
	}

	markable := make([]chainhash.Hash, 0, len(txHashes))

	var first chainhash.Hash

	var firstErr error

	for _, h := range txHashes {
		failure, isFailed := failed[h]
		if !isFailed {
			markable = append(markable, h)

			continue
		}

		if firstErr == nil {
			first, firstErr = h, failure
		}
	}

	unsettled := errors.NewProcessingError("[MarkTransactionsOnLongestChain] %d records were not marked and keep unmined_since: a creating record that could not be completed, or a record whose creating state could not be read, first %s", len(failed), first.String(), firstErr)

	// errors.Join keeps the type of its errors only when the first one has it.
	if markErr := s.markTransactionsOnLongestChain(ctx, markable, true); markErr != nil {
		return errors.Join(markErr, unsettled)
	}

	return unsettled
}

// markTransactionsOnLongestChain is the mark itself, for records that need no settling.
//
// At utxostore_laneMigration lanes it writes neither unminedSince nor the delete height: the lane
// rows say whether a transaction is on the longest chain, and the pruner keeps a parent by the lane
// rule. A mark on the longest chain writes nothing, and a mark off it only removes the markOwed
// stamp. The settle in MarkTransactionsOnLongestChain runs at every step, and at lanes it unlocks a
// locked record that it completes.
func (s *Store) markTransactionsOnLongestChain(ctx context.Context, txHashes []chainhash.Hash, onLongestChain bool) error {
	atLanes := s.settings.UtxoStore.LaneMigration == settings.LaneMigrationLanes
	if len(txHashes) == 0 || (atLanes && onLongestChain) {
		return nil
	}

	allErrors := make([]error, 0, 10)
	firstMissing := make([]chainhash.Hash, 0, 10)
	var errorCount, missingCount, childDAHFailed int64
	var droppedErrors int // child errors beyond the allErrors cap, guarded by mu
	var mu sync.Mutex

	currentBlockHeight := s.GetBlockHeight()
	batchPolicy := util.GetAerospikeBatchPolicy(s.settings)
	batchWritePolicy := aerospike.NewBatchWritePolicy()
	batchWritePolicy.RecordExistsAction = aerospike.UPDATE_ONLY

	// A record without unmined_since is on the longest chain already: setMined cleared it for its
	// block, and the mark would only restamp its delete height. The filter lets the server skip it
	// with a read, not a replicated write. A reorg's winners are mostly such records.
	//
	// The resend of records a node rejected sub-op 14 for is not filtered: a node may have applied
	// the mark before failing to answer, and only the write's own reply carries the delete height
	// its pages must follow.
	resendWritePolicy := batchWritePolicy

	var onChainFilter *aerospike.Expression
	if onLongestChain {
		onChainFilter = aerospike.ExpBinExists(fields.UnminedSince.String())

		// While the running cap runs the mark also unlocks (unlockOp below), so a locked record is let
		// through too: the settle can finalize a locked creating record and clear its unmined_since.
		if s.settings.UtxoStore.LaneMigration.Stamps() {
			onChainFilter = aerospike.ExpOr(onChainFilter, aerospike.ExpAnd(
				aerospike.ExpBinExists(fields.Locked.String()),
				aerospike.ExpEq(aerospike.ExpBoolBin(fields.Locked.String()), aerospike.ExpBoolVal(true)),
			))
		}

		filtered := *batchWritePolicy
		filtered.FilterExpression = onChainFilter
		batchWritePolicy = &filtered
	}

	batchSize := s.settings.UtxoStore.MaxMinedBatchSize
	numChunks := (len(txHashes) + batchSize - 1) / batchSize
	numWorkers := min(s.settings.UtxoStore.MaxMinedRoutines, numChunks)

	// Pre-create the shared operations: identical for every transaction (same bin names, same
	// values). The aerospike *Operation struct is immutable after creation and only read during
	// serialization, so sharing one slice across all batch writes is safe.
	retention := s.settings.GetUtxoStoreSpentDeleteRetention()
	restampDAH := onLongestChain && retention > 0

	// The backdated unminedSince stamped off the longest chain (see the doc comment).
	unminedSince := utxo.BackdatedUnminedSince(currentBlockHeight, s.settings.UtxoStore.UnminedTxRetention)

	// The expression path's operations. They are built even when the call starts native, because a
	// worker whose records a node rejects sub-op 14 for switches to them.
	var exprOps []*aerospike.Operation

	// While the running cap runs (lane positions kept), mark-on also unlocks the master, in the
	// same write that removes unminedSince. The cap locks only while that bin exists (LockUnmined),
	// and a fork block that mined the transaction can then become best; this mark is the write that
	// takes it onto the longest chain, as setMined is for a block already on it.
	var unlockOp *aerospike.Operation
	if onLongestChain && s.settings.UtxoStore.LaneMigration.Stamps() {
		unlockOp = aerospike.PutOp(aerospike.NewBin(fields.Locked.String(), false))
	}

	if onLongestChain {
		unminedOp := aerospike.PutOp(aerospike.NewBin(fields.UnminedSince.String(), nil))

		if restampDAH {
			// The pruner clears the DAH of unmined records, and txs validated while their block was on
			// a fork get none from setMined, so a tx brought onto the longest chain here must get its
			// DAH again. This is the common case in reorgBlocks (the txs of the blocks moved forward),
			// not only the BlockAssembler repair path.
			//
			// The old and new DAH are read around the write so pagination records can follow the master.
			exprOps = append(exprOps,
				aerospike.GetBinOp(fields.DeleteAtHeight.String()),
				aerospike.GetBinOp(fields.External.String()),
				aerospike.GetBinOp(fields.TotalExtraRecs.String()),
				aerospike.GetBinOp(fields.UnminedSince.String()), // old value, for a restore
				unminedOp,
			)
			if unlockOp != nil {
				exprOps = append(exprOps, unlockOp)
			}
			// +1: the store height trails the block being validated, the allowance the spend path makes
			exprOps = append(exprOps, s.buildDeleteAtHeightOps(currentBlockHeight+1, retention, true, false)...)
			exprOps = append(exprOps, aerospike.GetBinOp(fields.DeleteAtHeight.String()))
		} else {
			exprOps = []*aerospike.Operation{unminedOp}
			if unlockOp != nil {
				exprOps = append(exprOps, unlockOp)
			}
		}
	} else {
		// Only stamp unminedSince when the bin is absent. ExpUnknown with EvalNoFail makes the
		// existing-value branch a no-op, so an earlier unminedSince is never overwritten.
		//
		// A creating record that was stamped as owed the longest-chain mark is no longer owed it once
		// its block has left the longest chain, so the stamp goes. Only this path removes it: the
		// native sub-op does not know the bin. A stamp that outlived its block would keep the record
		// from every rollback, also when its transaction can no longer win its inputs, so a mark off
		// the longest chain always takes this path (see native below).
		exprOps = []*aerospike.Operation{
			aerospike.ExpWriteOp(
				fields.UnminedSince.String(),
				aerospike.ExpCond(
					aerospike.ExpBinExists(fields.UnminedSince.String()), aerospike.ExpUnknown(),
					aerospike.ExpIntVal(int64(unminedSince)),
				),
				aerospike.ExpWriteFlagEvalNoFail,
			),
			aerospike.PutOp(aerospike.NewBin(fields.MarkOwed.String(), nil)),
		}

		if atLanes {
			exprOps = []*aerospike.Operation{aerospike.PutOp(aerospike.NewBin(fields.MarkOwed.String(), nil))}
		}
	}

	// With native sub-op 14 each record is one TeranodeModifyOp the server's C module runs, in place
	// of the expression operations above. Its arguments do not depend on the transaction, so the
	// call shares one payload, as the expression path shares its ops.
	//
	// Only a mark on the longest chain goes native. A mark off it must remove the markOwed stamp,
	// which sub-op 14 does not know, and its expression write is one conditional put per record.
	var nativeOps []*aerospike.Operation

	native := onLongestChain && s.useNativeMark()
	if native {
		// +1: the store height trails the block being validated, the allowance the spend path makes
		payload, encErr := encodeMarkLongestChainPayload(onLongestChain, currentBlockHeight+1, retention, unminedSince)
		if encErr != nil {
			s.logger.Warnf("[MarkTransactionsOnLongestChain] markLongestChain payload encode failed: %v; using the expression path", encErr)

			native = false
		} else {
			nativeOps = []*aerospike.Operation{aerospike.TeranodeModifyOp(nativeOpResultBin, payload)}
			if unlockOp != nil {
				nativeOps = append(nativeOps, unlockOp)
			}
		}
	}

	// A node that rejects sub-op 14 turns the store's native mark off (never the other native ops),
	// and the worker that saw it resends the rejected records down the expression path straight away.
	// Every worker checks the flag before each batch, so the running call stops sending native too.
	disableNativeMark := func() {
		if s.useNativeMarkLongestChain.CompareAndSwap(true, false) {
			s.logger.Warnf("[MarkTransactionsOnLongestChain] server rejected sub-op 14 (markLongestChain); the mark uses its expression path from now on and resends the rejected records that way")
		}
	}

	// The native path takes the same filter, on a copy: the store's policy is shared by the other ops.
	nativeWritePolicy := s.nativeOpBatchWritePolicy
	if native && onChainFilter != nil {
		filtered := *s.nativeOpBatchWritePolicy
		filtered.FilterExpression = onChainFilter
		nativeWritePolicy = &filtered
	}

	// Divide work evenly across workers (fewer goroutines, sequential batches within each)
	rangeSize := (len(txHashes) + numWorkers - 1) / numWorkers

	g, gCtx := errgroup.WithContext(ctx)

	for w := 0; w < numWorkers && w*rangeSize < len(txHashes); w++ {
		workerStart := w * rangeSize
		workerEnd := min(workerStart+rangeSize, len(txHashes))
		workerHashes := txHashes[workerStart:workerEnd]

		g.Go(func() error {
			// One set of batch slots per worker and path, reused by each of its sequential batches, so a
			// transaction costs no key, batch-write or hash allocation of its own (see longestChainSlots).
			// A native worker makes its expression slots only if a node rejects sub-op 14.
			slotCount := min(batchSize, len(workerHashes))

			var nativeSlots, exprSlots, resendSlots *longestChainSlots

			if native {
				nativeSlots = newLongestChainSlots(slotCount, nativeWritePolicy, nativeOps)
			} else {
				exprSlots = newLongestChainSlots(slotCount, batchWritePolicy, exprOps)
			}

			// states is only read for the records followUps queued, within the same batch.
			states := make(map[chainhash.Hash]masterState)

			// One sub-op 14 response per worker, reset for each record.
			var res LuaMapResponse

			// markBatch writes one batch down one path and returns the records a node rejected sub-op 14
			// for, appended to rejected. Only the native path rejects.
			//
			// resend marks the expression-path resend of those records. Some may already be written: a
			// record left unanswered beside a rejection can belong to a node that applied sub-op 14 and
			// then failed before replying. Its resend reads a DAH that already moved, so the resend
			// queues each external master's page follow-up from the DAH it reads, changed or not.
			markBatch := func(useNative bool, chunk []chainhash.Hash, rejected []chainhash.Hash, resend bool) []chainhash.Hash {
				slots := nativeSlots

				switch {
				case !useNative && resend:
					if resendSlots == nil {
						resendSlots = newLongestChainSlots(slotCount, resendWritePolicy, exprOps)
					}

					slots = resendSlots
				case !useNative:
					if exprSlots == nil {
						exprSlots = newLongestChainSlots(slotCount, batchWritePolicy, exprOps)
					}

					slots = exprSlots
				}

				// batchHashes[j] is the hash of batchRecords[j] (a key that failed to build is left out)
				n := 0

				for idx := range chunk {
					if err := slots.set(n, &chunk[idx], s.namespace, s.setName); err != nil {
						atomic.AddInt64(&errorCount, 1)
						mu.Lock()
						if len(allErrors) < 10 {
							allErrors = append(allErrors, err)
						}
						mu.Unlock()
						continue
					}

					n++
				}

				if n == 0 {
					return rejected
				}

				batchRecords := slots.records[:n]
				batchHashes := slots.hashes[:n]

				// nodeRejected: a node that does not serve sub-op 14 failed its whole share of the batch,
				// while other nodes may already have applied theirs.
				nodeRejected := false

				if err := s.batchOperate(batchPolicy, batchRecords); err != nil && useNative && hasResultCode(err, types.PARAMETER_ERROR) {
					disableNativeMark()

					// A one-record batch goes out as a single operate, so the error is the record's.
					if n == 1 {
						return append(rejected, batchHashes...)
					}

					// The client resets each record's result before sending, so the rejecting node's
					// records come back with neither a record nor an error, and are resent below. The
					// other nodes' records keep their native results and their page follow-ups.
					nodeRejected = true
				} else if err != nil {
					count := int64(len(batchRecords))
					atomic.AddInt64(&errorCount, count)
					mu.Lock()
					if len(allErrors) < 10 {
						allErrors = append(allErrors, errors.NewProcessingError("could not batch operate longest chain flag", err))
					}
					mu.Unlock()

					return rejected // Don't fail fast — continue processing other batches
				}

				// Pagination records of external txs whose master DAH changed. Applied per batch, in
				// bounded chunks, so one worker never holds sum(totalExtraRecs) writes at once and the
				// follow-up still runs if another worker fails. A page missing its DAH is harmless: pages
				// are deleted by computed key together with their master when the master is pruned.
				//
				// followUps points into batchHashes, which the next batch overwrites, so it and states
				// must not outlive this call: applyLongestChainChildDAH below consumes both.
				var followUps childDAHFollowUps

				clear(states)

				// Check individual record results
				for j, batchRecord := range batchRecords {
					if nodeRejected && batchRecord.BatchRec().Err == nil && batchRecord.BatchRec().Record == nil {
						rejected = append(rejected, batchHashes[j])

						continue
					}

					if useNative {
						switch outcome, recErr := s.nativeMarkResult(batchRecord.BatchRec(), &res); outcome {
						case nativeMarkOnChainAlready:
							// filtered out: nothing written, so no page follows
						case nativeMarkOK:
							if restampDAH {
								collectNativeMarkFollowUp(&followUps, states, &batchHashes[j], &res)
							}
						case nativeMarkMissing:
							atomic.AddInt64(&missingCount, 1)
							mu.Lock()
							if len(firstMissing) < 10 {
								firstMissing = append(firstMissing, batchHashes[j])
							}
							mu.Unlock()
						case nativeMarkUnsupported:
							// This node rejected sub-op 14 (a server older than the probe's node):
							// the record is resent down the expression path once this batch is done.
							disableNativeMark()

							rejected = append(rejected, batchHashes[j])
						default:
							atomic.AddInt64(&errorCount, 1)
							mu.Lock()
							if len(allErrors) < 10 {
								s.logger.Errorf("[MarkTransactionsOnLongestChain] error %d: transaction %s: %v",
									atomic.LoadInt64(&errorCount), batchHashes[j], recErr)
								allErrors = append(allErrors, recErr)
							}
							mu.Unlock()
						}

						continue
					}

					recErr := batchRecord.BatchRec().Err
					if recErr == nil {
						// collect queues nothing for a record that is not external, and states is read only
						// for queued records, so the parse is skipped for the rest (most transactions).
						if restampDAH && batchRecord.BatchRec().Record != nil && binsSayExternal(batchRecord.BatchRec().Record.Bins) {
							if state, perr := s.parseSetMinedState(batchRecord.BatchRec().Record.Bins); perr == nil {
								h := &batchHashes[j]
								if resend {
									collectResentFollowUp(&followUps, h, state)
								} else {
									followUps.collect(h, state)
								}
								states[*h] = masterState{oldDAH: state.OldDeleteAtHeight, newDAH: state.NewDeleteAtHeight, oldUnminedSince: oldUnminedSinceFrom(batchRecord.BatchRec().Record.Bins)}
							}
						}

						continue
					}

					if isFilteredOut(recErr) {
						continue // on the longest chain already: nothing written, so no page follows
					}

					if errors.Is(recErr, aerospike.ErrKeyNotFound) {
						atomic.AddInt64(&missingCount, 1)
						mu.Lock()
						if len(firstMissing) < 10 {
							firstMissing = append(firstMissing, batchHashes[j])
						}
						mu.Unlock()

						continue
					}

					atomic.AddInt64(&errorCount, 1)
					mu.Lock()
					if len(allErrors) < 10 {
						s.logger.Errorf("[MarkTransactionsOnLongestChain] error %d: transaction %s: %v",
							atomic.LoadInt64(&errorCount), batchHashes[j], recErr)
						allErrors = append(allErrors, recErr)
					}
					mu.Unlock()
				}

				if err := s.applyLongestChainChildDAH(gCtx, &followUps, states, &childDAHFailed); err != nil {
					mu.Lock()
					if len(allErrors) < 10 {
						allErrors = append(allErrors, err)
					} else {
						droppedErrors++ // the cap must not hide a child failure
					}
					mu.Unlock()
				}

				return rejected
			}

			// rejected holds the records of one batch a node rejected sub-op 14 for, at most batchSize.
			var rejected []chainhash.Hash

			useNative := native

			for i := 0; i < len(workerHashes); i += batchSize {
				if gCtx.Err() != nil {
					return gCtx.Err()
				}

				// another worker saw a node reject sub-op 14
				if useNative && !s.useNativeMark() {
					useNative = false
				}

				batchEnd := min(i+batchSize, len(workerHashes))

				rejected = markBatch(useNative, workerHashes[i:batchEnd], rejected[:0], false)

				// Records a node rejected sub-op 14 for are written now through the expression path, so
				// every write still lands before this call returns.
				if len(rejected) > 0 {
					useNative = false

					markBatch(false, rejected, nil, true)
				}
			}

			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return err
	}

	attempted := len(txHashes)
	finalErrorCount := int(atomic.LoadInt64(&errorCount))
	finalMissingCount := int(atomic.LoadInt64(&missingCount))
	succeeded := attempted - finalErrorCount - finalMissingCount

	s.logger.Infof("[MarkTransactionsOnLongestChain] completed: attempted=%d, succeeded=%d, failed=%d, missing=%d, childDAHFailed=%d, onLongestChain=%t, native=%t",
		attempted, succeeded, finalErrorCount, finalMissingCount, atomic.LoadInt64(&childDAHFailed), onLongestChain, native)

	if finalMissingCount > 0 {
		if !onLongestChain {
			s.logger.Fatalf("CRITICAL: %d missing transactions during MarkTransactionsOnLongestChain(false) - data integrity compromised, first: %v",
				finalMissingCount, firstMissing)
		} else {
			s.logger.Errorf("[MarkTransactionsOnLongestChain] skipped %d transactions the store does not hold, first: %v",
				finalMissingCount, firstMissing)
		}
	}

	if len(allErrors) > 0 {
		if finalErrorCount > 10 {
			s.logger.Errorf("[MarkTransactionsOnLongestChain] only returned first 10 of %d errors", finalErrorCount)
		}
		mu.Lock()
		dropped := droppedErrors
		mu.Unlock()

		if dropped > 0 {
			s.logger.Errorf("[MarkTransactionsOnLongestChain] %d further pagination-record DAH errors were not returned", dropped)
		}

		return errors.Join(allErrors...)
	}

	return nil
}

// applyLongestChainChildDAH applies the pagination-record follow-ups of one batch through the shared
// applyChildDAHFollowUps (unsets first, chunked, each chunk retried once).
//
// The master write already happened (DAH stamped or cleared, unmined_since cleared), and a retry of
// MarkTransactionsOnLongestChain would see old == new and queue nothing, so a child write that still
// fails must not be left behind:
//   - failed UNSET: the pages keep a stale DAH under a master that has none, so the DAH pruner could
//     delete them while the master is live;
//   - failed RAISE (X -> Y): the pages stay at the lower X while the master is at Y, so they could be
//     pruned before the master.
//
// Both restore the master with the shared restoreDAHBatch, in one write per master that puts back the
// previous DAH AND the previous unmined_since (the same write cleared it; a record with a stale DAH and
// no unmined_since would be invisible to the repair scan). The restore only applies while the record is
// still in the state this call left it in: DAH unchanged, unmined_since absent, not preserved. A failed
// first-time SET (nil -> X) only leaks: the master carries the DAH and the pages cannot be pruned
// early; it is reported, not rolled back. A page merely missing its DAH is harmless: pages are deleted
// with their master by computed key.
//
// Child failures are counted in childDAHFailed, not in the per-transaction error count. The returned
// error is never dropped by the caller's error cap (see its use).
func (s *Store) applyLongestChainChildDAH(ctx context.Context, f *childDAHFollowUps, st map[chainhash.Hash]masterState, childDAHFailed *int64) error {
	applied := s.applyChildDAHFollowUps(ctx, f)

	atomic.AddInt64(childDAHFailed, int64(len(applied.failedUnsets)+len(applied.failedSets)))

	failed := applied.failedUnsets
	for _, item := range applied.failedSets {
		if st[*item.TxID].oldDAH != nil {
			failed = append(failed, item)
		}
	}

	restores := make([]dahRestore, 0, len(failed))

	for _, item := range failed {
		id := *item.TxID

		key, err := aerospike.NewKey(s.namespace, s.setName, id[:])
		if err != nil {
			continue
		}

		m := st[id]

		dahBin := aerospike.NewBin(fields.DeleteAtHeight.String(), nil)
		if m.oldDAH != nil {
			dahBin = aerospike.NewBin(fields.DeleteAtHeight.String(), int(*m.oldDAH))
		}

		unminedBin := aerospike.NewBin(fields.UnminedSince.String(), nil)
		if m.oldUnminedSince != nil {
			unminedBin = aerospike.NewBin(fields.UnminedSince.String(), *m.oldUnminedSince)
		}

		restores = append(restores, dahRestore{
			ID:   id.String(),
			Key:  key,
			Bins: []*aerospike.Bin{dahBin, unminedBin},
			Filter: aerospike.ExpAnd(
				dahUnchangedExpression(m.newDAH),
				aerospike.ExpNot(aerospike.ExpBinExists(fields.UnminedSince.String())),
				aerospike.ExpNot(aerospike.ExpBinExists(fields.PreserveUntil.String())),
			),
		})
	}

	var restoreErr error
	if len(restores) > 0 {
		restoreErr = s.restoreDAHBatch(ctx, restores, prometheusTxMetaAerospikeLongestChainRestoreFailed)
	}

	if err := errors.JoinCapped(10, applied.unsetErr, applied.setErr, restoreErr); err != nil {
		return errors.NewProcessingError("could not update DAH of pagination records", err)
	}

	return nil
}

// masterState is a master's state before and after the longest-chain write, as read by that write.
type masterState struct {
	oldDAH, newDAH  *uint32
	oldUnminedSince *int
}

// oldUnminedSinceFrom extracts the unmined_since value read before the write (bare or as the first
// operation result); nil if the bin was absent.
func oldUnminedSinceFrom(bins aerospike.BinMap) *int {
	switch v := bins[fields.UnminedSince.String()].(type) {
	case int:
		return &v
	case aerospike.OpResults:
		if len(v) > 0 {
			if n, ok := v[0].(int); ok {
				return &n
			}
		}
	case []interface{}:
		if len(v) > 0 {
			if n, ok := v[0].(int); ok {
				return &n
			}
		}
	}

	return nil
}

// longestChainSlots is one worker's reusable batch for MarkTransactionsOnLongestChain. Slot k holds
// the hash of records[k] in hashes[k], and keys[k] reads that hash through values[k], so a later
// batch only copies a hash in and recomputes the key's digest in place (Key.SetValue).
//
// The mark writes one record per transaction of the blocks a reorg moves, hundreds of millions at
// scale. Allocating a key, its boxed value, a hash copy and a BatchWrite for each one fed the
// garbage collector of block assembly's very large heap, and the mark's goroutines spent their time
// in GC assist. Each slot now allocates once per call, on its first use.
//
// Reuse is safe because BatchOperate returns only after every node command has finished, and it
// resets each record's result fields (Record, ResultCode, Err, InDoubt) before sending, so a
// result never carries over from the previous batch. The slots are scoped to one call, so no key
// keeps a reference to memory after the call returns.
type longestChainSlots struct {
	hashes  []chainhash.Hash
	values  []aerospike.Value
	keys    []*aerospike.Key
	records []aerospike.BatchRecordIfc

	// newRecord makes the batch record of a slot, once, for the key the slot keeps.
	newRecord func(key *aerospike.Key) aerospike.BatchRecordIfc
}

func newLongestChainSlots(size int, policy *aerospike.BatchWritePolicy, ops []*aerospike.Operation) *longestChainSlots {
	return newBatchSlots(size, func(key *aerospike.Key) aerospike.BatchRecordIfc {
		// NewBatchWrite, not a struct literal: it sets the unexported flag that routes the record as a write.
		return aerospike.NewBatchWrite(policy, key, ops...)
	})
}

// newBatchReadSlots returns slots whose records read bins, for a read that is as wide as the mark.
func newBatchReadSlots(size int, policy *aerospike.BatchReadPolicy, bins []string) *longestChainSlots {
	return newBatchSlots(size, func(key *aerospike.Key) aerospike.BatchRecordIfc {
		return aerospike.NewBatchRead(policy, key, bins)
	})
}

func newBatchSlots(size int, newRecord func(key *aerospike.Key) aerospike.BatchRecordIfc) *longestChainSlots {
	return &longestChainSlots{
		hashes:    make([]chainhash.Hash, size),
		values:    make([]aerospike.Value, size),
		keys:      make([]*aerospike.Key, size),
		records:   make([]aerospike.BatchRecordIfc, size),
		newRecord: newRecord,
	}
}

// set points slot k at hash. On an error the caller leaves the transaction out of the batch and
// gives slot k to the next transaction, whose set resets the slot's key again.
func (ls *longestChainSlots) set(k int, hash *chainhash.Hash, namespace, setName string) error {
	ls.hashes[k] = *hash

	if ls.keys[k] != nil {
		// values[k] already reads hashes[k]; only the digest changes.
		return ls.keys[k].SetValue(ls.values[k])
	}

	if ls.values[k] == nil {
		// Boxed once per slot: the slice header never changes, only the bytes it points at.
		ls.values[k] = aerospike.BytesValue(ls.hashes[k][:])
	}

	key, err := aerospike.NewKey(namespace, setName, ls.values[k])
	if err != nil {
		return err
	}

	ls.keys[k] = key
	ls.records[k] = ls.newRecord(key)

	return nil
}

// collectResentFollowUp queues the page follow-up of an external master written by a resend. Unlike
// childDAHFollowUps.collect it does not compare the DAH before and after: the record may have been
// written by a node that failed before replying, so the resend can read a DAH that already moved
// while its pages never did. The pages are set to the master's DAH, or cleared when it has none,
// which is idempotent, and a resend only follows a node rejecting sub-op 14.
func collectResentFollowUp(f *childDAHFollowUps, hash *chainhash.Hash, state SetMinedState) {
	if !state.External || state.TotalExtraRecs == nil || *state.TotalExtraRecs <= 0 {
		return
	}

	if state.NewDeleteAtHeight != nil {
		f.addSet(hash, *state.TotalExtraRecs, *state.NewDeleteAtHeight, state.DAHVersion)

		return
	}

	f.addUnset(hash, *state.TotalExtraRecs, state.DAHVersion)
}

// binsSayExternal reports whether a longest-chain write read back external=true, the only case in
// which childDAHFollowUps.collect queues anything (it also needs totalExtraRecs, checked there).
func binsSayExternal(bins aerospike.BinMap) bool {
	external, ok := bins[fields.External.String()].(bool)

	return ok && external
}

// nativeMarkOutcome classifies one sub-op 14 batch record.
type nativeMarkOutcome int

const (
	nativeMarkOK nativeMarkOutcome = iota
	nativeMarkMissing
	nativeMarkUnsupported
	nativeMarkFailed
	// nativeMarkOnChainAlready: the record had no unmined_since, so the mark's filter skipped it.
	nativeMarkOnChainAlready
)

// nativeMarkResult reads one sub-op 14 result into res. A missing record comes back as
// KEY_NOT_FOUND (the native write is UPDATE_ONLY) or as a TX_NOT_FOUND status; a PARAMETER_ERROR
// means the node does not serve sub-op 14. It never demotes the other native ops: an older server
// rejects only this sub-op.
func (s *Store) nativeMarkResult(br *aerospike.BatchRecord, res *LuaMapResponse) (nativeMarkOutcome, error) {
	if br.Err != nil {
		switch {
		case isFilteredOut(br.Err):
			return nativeMarkOnChainAlready, nil
		case isKeyNotFound(br.Err):
			return nativeMarkMissing, nil
		case hasResultCode(br.Err, types.PARAMETER_ERROR):
			return nativeMarkUnsupported, br.Err
		default:
			return nativeMarkFailed, br.Err
		}
	}

	if br.Record == nil {
		return nativeMarkFailed, errors.NewStorageError("[MarkTransactionsOnLongestChain] markLongestChain returned no record")
	}

	res.Reset()

	if err := s.parseLuaMapResponseInto(br.Record.Bins[nativeOpResultBin], res); err != nil {
		return nativeMarkFailed, errors.NewStorageError("[MarkTransactionsOnLongestChain] unparsable markLongestChain response", err)
	}

	if res.Status != LuaStatusOK {
		if res.ErrorCode == LuaErrorCodeTxNotFound {
			return nativeMarkMissing, nil
		}

		return nativeMarkFailed, errors.NewStorageError("[MarkTransactionsOnLongestChain] markLongestChain failed: %s: %s", res.ErrorCode, res.Message)
	}

	return nativeMarkOK, nil
}

// collectNativeMarkFollowUp queues the pagination-record follow-up of an external master from its
// sub-op 14 response, as childDAHFollowUps.collect does from the expression path's bins: a DAHSET
// copies the new deleteAtHeight to the pages, a DAHUNSET clears them. The server signals only for an
// external master whose deleteAtHeight changed. states gets the values the restore needs if a page
// write fails. hash must stay valid until the batch's follow-ups are applied.
func collectNativeMarkFollowUp(f *childDAHFollowUps, states map[chainhash.Hash]masterState, hash *chainhash.Hash, res *LuaMapResponse) {
	var newDAH *uint32

	switch res.Signal {
	case LuaSignalDAHSet:
		if !res.HasDeleteAtHeight {
			return
		}

		dah := uint32(res.DeleteAtHeight)
		newDAH = &dah
		f.addSet(hash, res.ChildCount, dah, reportedDAHVersion(res))
	case LuaSignalDAHUnset:
		f.addUnset(hash, res.ChildCount, reportedDAHVersion(res))
	default:
		return
	}

	state := masterState{newDAH: newDAH}

	if res.HasOldDeleteAtHeight {
		old := uint32(res.OldDeleteAtHeight)
		state.oldDAH = &old
	}

	if res.HasOldUnminedSince {
		old := res.OldUnminedSince
		state.oldUnminedSince = &old
	}

	states[*hash] = state
}
