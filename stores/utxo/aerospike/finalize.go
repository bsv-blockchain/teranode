package aerospike

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-batcher/v2/completion"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
)

// batchFinalize represents a request to clear the tentative "creating" state of a
// transaction (create-first phase 2). Batched across transactions so the common
// single-record case coalesces into one BatchOperate.
type batchFinalize struct {
	ctx       context.Context
	tx        *bt.Tx
	attempt   []byte
	lease     []byte
	group     *completion.Group
	completed atomic.Bool
	result    error // written by the CAS winner, after the CAS and before group.Done(); see complete
	// onError, if set, is invoked the first time this item completes with a
	// non-nil error, so FinalizeTransaction can cancel its wait immediately.
	onError func(error)
}

// complete writes err into the item's result slot and marks the shared group's
// completion counter. Idempotent (CAS-guarded), mirroring batchLocked.complete.
func (b *batchFinalize) complete(err error) {
	if b.completed.CompareAndSwap(false, true) {
		b.result = err
		if err != nil && b.onError != nil {
			b.onError(err)
		}
		b.group.Done()
	}
}

// FinalizeTransaction clears the tentative creating state set by
// Create(..., WithCreating(true)), making the transaction's outputs spendable.
//
// It returns nil only to the caller whose write cleared the state, and that caller owns the
// hand-off of the transaction. The write records who made it: lease is the spend lease the caller
// holds on the attempt, the attempt token for the call that created the record and the lease of
// TakeSpendLease for a roll-forward, and the write puts it in the attempt bin of the master. A
// call that finds the record final reads that bin. Its own lease there means that an earlier send
// of this same finalize cleared the state, with its answer lost, and the call returns nil. Any
// other value means that another actor did, and the call returns an ErrTxExists for which
// utxo.IsAlreadyFinal is true. A repeat of a finalize is therefore safe, and exactly one caller
// gets nil. A caller with no lease passes nil and is never told that the write was its own.
//
// The write removes the caller's lease from the spenders bin and leaves the leases of other
// spenders, so a delete of the record is refused while one of them may still spend.
//
// attempt is the token of the attempt the caller created or read: the clear is
// filtered on it, on the master and on every pagination child, so a finalize left over from an
// earlier attempt of the same txid cannot clear a later attempt's creating state. Returns
// ErrTxNotFound if the record has vanished, is rolling back (BeginCreateFirstRollback) or
// belongs to another attempt: all three mean this attempt's record will not be completed, and
// the owner of the rollback reverses the caller's spends of its inputs once the caller has released
// its spend lease. A batch that completed cleanly returns nil even if
// ctx was cancelled afterwards, because the record is finalized. Otherwise a cancelled ctx returns
// its context error, then a recorded batch error, then a timeout error.
func (s *Store) FinalizeTransaction(ctx context.Context, tx *bt.Tx, attempt, lease []byte) error {
	if tx == nil {
		return errors.NewProcessingError("[FinalizeTransaction] nil tx")
	}

	group := completion.NewGroup(1)

	// Cancel the wait the moment this item fails, matching SetLocked's fail-fast.
	//
	// The wait is also the deadline of the item, so a caller with no deadline of its own is bound by
	// batcherWait too: no write of the item starts after the caller has stopped waiting, whatever the
	// deadline of ctx and whatever the settings of the batch policy. Without it the bound of a write
	// would hold only while batcherWait (batcherWaitFor) outlasts the deadline the caller sets.
	waitCtx, cancel := context.WithCancel(ctx)
	if s.batcherWait > 0 {
		cancel()

		waitCtx, cancel = context.WithTimeout(ctx, s.batcherWait)
	}

	defer cancel()

	var (
		mu       sync.Mutex
		firstErr error
	)

	// The item carries waitCtx, which this function cancels on every return. A caller can give up
	// without its own context ending: the wait below returns a timeout error while the item is
	// still queued. The write must not land after that, because it would stamp the record with the
	// lease of a caller that has returned an error. waitCtx has the deadline of ctx.
	item := &batchFinalize{
		ctx:     waitCtx,
		tx:      tx,
		attempt: attempt,
		lease:   lease,
		group:   group,
		onError: func(err error) {
			mu.Lock()
			if firstErr == nil {
				firstErr = err
				cancel()
			}
			mu.Unlock()
		},
	}

	if putErr := safeBatcherPutCtx(s.finalizeBatcher, ctx, item, "FinalizeTransaction"); putErr != nil {
		return putErr
	}

	waitErr := group.Wait(waitCtx, s.batcherWait)

	mu.Lock()
	fe := firstErr
	mu.Unlock()

	if waitErr == nil && fe == nil {
		return nil
	}

	// Parent-context cancellation takes precedence over a recorded error: surface the raw context error.
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}

	if fe != nil {
		return fe
	}

	return errors.NewServiceUnavailableError("finalize transaction did not complete within %s", s.batcherWait)
}

// finalizeRecordCount returns the number of Aerospike records a tx spans, mirroring
// splitIntoBatches: ceil(len(outputs)/utxoBatchSize), at least one record.
func (s *Store) finalizeRecordCount(tx *bt.Tx) int {
	n := len(tx.Outputs)
	if n == 0 || s.utxoBatchSize <= 0 {
		return 1
	}

	return (n + s.utxoBatchSize - 1) / s.utxoBatchSize
}

// getMaster reads a master record, asking every replica before it answers not found: one replica
// can miss a record that exists while the cluster migrates, and pages cleared on a miss get no
// lane position later.
func (s *Store) getMaster(policy *aerospike.BasePolicy, key *aerospike.Key, bins ...string) (*aerospike.Record, aerospike.Error) {
	get := s.client.Get
	if s.masterReadFn != nil {
		get = s.masterReadFn
	}

	rec, err := get(policy, key, bins...)
	if err != nil && isKeyNotFound(err) {
		policy.ReadModeAP = aerospike.ReadModeAPAll

		return get(policy, key, bins...)
	}

	return rec, err
}

// masterLanePosition is the lane position of the master record of txHash, lane.None when the
// record has none. A record that no replica holds is ErrTxNotFound. The finalize of a paginated
// record writes the position onto the pages it clears, so a page holds the position of its master
// before it can be spent. A read that fails is returned, so the finalize clears nothing and a
// repeat of it finishes the record: a clear of a record that is already final is filtered out, so
// no later finalize would give its pages the position.
//
// It reads nothing with the migration off and no lane position source, so the finalize of a
// paginated record costs what it did before lane positions. The source alone does not decide it: a
// pruner in a process of its own has none, and its sweep finalizes records that hold a position.
func (s *Store) masterLanePosition(ctx context.Context, txHash *chainhash.Hash) (uint64, error) {
	if !s.laneShadow() && !s.LanePositionsOn() {
		return lane.None, nil
	}

	key, keyErr := aerospike.NewKey(s.namespace, s.setName, uaerospike.CalculateKeySourceInternal(txHash, 0))
	if keyErr != nil {
		return lane.None, errors.NewProcessingError("[FinalizeTransaction][%s] failed to create the master key", txHash.String(), keyErr)
	}

	policy := util.GetAerospikeReadPolicy(s.settings)

	// A read that outlasts the item it is for is of no use to anyone. TotalTimeout 0 is no timeout
	// at all in the client, so it is replaced rather than compared, and a context with no time left
	// gets the smallest bound the clock can express rather than the policy's full timeout.
	if deadline, ok := ctx.Deadline(); ok {
		left := max(time.Until(deadline), time.Millisecond)
		if policy.TotalTimeout <= 0 || left < policy.TotalTimeout {
			policy.TotalTimeout = left
		}
	}

	rec, err := s.getMaster(policy, key, fields.LanePosition.String())
	if err != nil {
		if isKeyNotFound(err) {
			return lane.None, errors.NewTxNotFoundError("[FinalizeTransaction][%s] the master record was not found on any replica", txHash.String())
		}

		return lane.None, errors.NewStorageError("[FinalizeTransaction][%s] the lane position of the master could not be read, its records are left creating", txHash.String(), err)
	}

	if rec == nil {
		return lane.None, nil
	}

	if p, ok := rec.Bins[fields.LanePosition.String()].(int); ok {
		return lane.FromSigned(int64(p)), nil
	}

	return lane.None, nil
}

// removeUnminedSinceIfMinedOp returns the master-record write that removes unminedSince
// when the record has block IDs. A creating record created with mined block info carries
// unminedSince so the sweep can find it; once it is no longer creating it is an ordinary
// mined record and must not be reported as unmined. A record with no block IDs, or no
// unminedSince, is left alone: the unknown branch with ExpWriteFlagEvalNoFail makes the
// write a no-op.
func removeUnminedSinceIfMinedOp() *aerospike.Operation {
	return aerospike.ExpWriteOp(
		fields.UnminedSince.String(),
		aerospike.ExpCond(
			aerospike.ExpGreater(
				aerospike.ExpListSize(aerospike.ExpListBin(fields.BlockIDs.String())),
				aerospike.ExpIntVal(0),
			), aerospike.ExpNilValue(),
			aerospike.ExpUnknown(),
		),
		aerospike.ExpWriteFlagAllowDelete|aerospike.ExpWriteFlagEvalNoFail,
	)
}

// sendFinalizeBatch clears the creating bin for a batch of transactions. Single-record
// txs (the overwhelmingly common case) are cleared in one BatchOperate per deadline group;
// multi-record txs are handled inline via clearCreatingFlag, which already
// implements the children-first-then-master ordering and FILTERED_OUT idempotency, and which
// gets the context of the item so that its master write does not start after the deadline.
//
// An item whose caller has given up is completed with that error and is not sent. Without that, the
// write of a finalize that its caller abandoned would still land and clear the creating bin, and
// stamp the record with the lease of a caller that already returned an error: the record would be
// final, its inputs spent, and no caller would own the hand-off to block assembly. A write that is
// sent carries only the time its callers have left (see finalizeGroups), and so does each write of
// a paginated finalize (clearCreatingFlag), so none starts after the deadline of its caller. Every
// item has a deadline: FinalizeTransaction gives one to a caller that has none.
func (s *Store) sendFinalizeBatch(batch []*batchFinalize) {
	// go-batcher recovers panics in this fn; re-complete every item on panic so a
	// crash cannot orphan the waiting submitters (complete is CAS-guarded).
	defer func() {
		signalBatchPanic(recover(), batch, "sendFinalizeBatch", s.logger, func(it *batchFinalize, err error) {
			it.complete(err)
		})
	}()

	var (
		singles       []*batchFinalize
		singleRecords []aerospike.BatchRecordIfc // singleRecords[k] is the write of singles[k]
	)

	for _, item := range batch {
		if err := item.ctx.Err(); err != nil {
			item.complete(err)

			continue
		}

		numRecords := s.finalizeRecordCount(item.tx)

		if numRecords > 1 {
			// Multi-record: reuse the create-path phase-2 clearer (children first,
			// master last) so the master's creating flag stays the atomic completion
			// indicator, exactly as at create time.
			hash := item.tx.TxIDChainHash()

			pageLanePosition, err := s.masterLanePosition(item.ctx, hash)
			if err != nil {
				item.complete(err)

				continue
			}

			item.complete(s.clearCreatingFlag(item.ctx, hash, numRecords, pageLanePosition, item.attempt, item.lease))

			continue
		}

		keySource := uaerospike.CalculateKeySourceInternal(item.tx.TxIDChainHash(), 0)

		key, err := aerospike.NewKey(s.namespace, s.setName, keySource)
		if err != nil {
			item.complete(errors.NewProcessingError("[sendFinalizeBatch] failed to create key for %s", item.tx.TxIDChainHash().String(), err))
			continue
		}

		writePolicy := util.GetAerospikeBatchWritePolicy(s.settings)
		writePolicy.RecordExistsAction = aerospike.UPDATE_ONLY
		writePolicy.FilterExpression = finalizeFilter(item.attempt) // only touch records that still carry the creating bin and the token and are not rolling back

		singles = append(singles, item)
		singleRecords = append(singleRecords, aerospike.NewBatchWrite(writePolicy, key, finalizeMasterOps(item.attempt, item.lease)...))
	}

	for _, group := range finalizeGroups(singles) {
		s.sendFinalizeGroup(singles, singleRecords, group)
	}
}

// finalizeGroups splits single-record finalizes into groups that are sent apart: the items with no
// deadline, and the items with one, grouped by the second their deadline falls in. A write is
// bounded by the earliest deadline of its group, so no item is limited by a deadline more than a
// second shorter than its own, and a caller that is nearly out of time cannot shorten the budget of
// an unrelated one. Each group holds indexes into the items.
func finalizeGroups(items []*batchFinalize) [][]int {
	byBucket := make(map[time.Time][]int)

	var buckets []time.Time

	for i, item := range items {
		bucket := deadlineBucket(item.ctx)

		if _, seen := byBucket[bucket]; !seen {
			buckets = append(buckets, bucket)
		}

		byBucket[bucket] = append(byBucket[bucket], i)
	}

	groups := make([][]int, 0, len(buckets))

	for _, bucket := range buckets {
		groups = append(groups, byBucket[bucket])
	}

	return groups
}

// deadlineBucket is the second the deadline of ctx falls in, and the zero time for a context with
// none.
func deadlineBucket(ctx context.Context) time.Time {
	deadline, ok := ctx.Deadline()
	if !ok {
		return time.Time{}
	}

	return deadline.Truncate(time.Second)
}

// sendFinalizeGroup writes the finalizes of one group and completes their items.
func (s *Store) sendFinalizeGroup(items []*batchFinalize, records []aerospike.BatchRecordIfc, group []int) {
	groupRecords := make([]aerospike.BatchRecordIfc, len(group))

	var earliest time.Time

	for k, idx := range group {
		groupRecords[k] = records[idx]

		if deadline, ok := items[idx].ctx.Deadline(); ok && (earliest.IsZero() || deadline.Before(earliest)) {
			earliest = deadline
		}
	}

	writeCtx, cancel := context.Background(), context.CancelFunc(func() {})
	if !earliest.IsZero() {
		writeCtx, cancel = context.WithDeadline(context.Background(), earliest)
	}

	_, err := s.batchOperateWithin(writeCtx, util.GetAerospikeBatchPolicy(s.settings), groupRecords)

	cancel()

	if err != nil {
		// A write that failed is a fault of this node's store, and a raw Aerospike error has no code
		// of its own: the storage code keeps a block that holds the transaction for a retry.
		for _, idx := range group {
			items[idx].complete(errors.NewStorageError("[sendFinalizeBatch] BatchOperate failed", err))
		}

		return
	}

	for k, idx := range group {
		item := items[idx]

		recErr := groupRecords[k].BatchRec().Err
		if recErr == nil {
			item.complete(nil)
			continue
		}

		aErr, ok := recErr.(*aerospike.AerospikeError)
		switch {
		case ok && aErr.ResultCode == types.FILTERED_OUT:
			// Creating bin already absent → already finalized, idempotent success. A rolling
			// back record, or one owned by another attempt, is refused.
			item.complete(s.finalizeFilteredOutResult(item.tx.TxIDChainHash(), item.attempt, item.lease))
		case ok && aErr.ResultCode == types.KEY_NOT_FOUND_ERROR:
			// The record vanished between create and finalize — surface it so the
			// caller (validator roll-forward / sweeper) knows the state is broken.
			item.complete(errors.NewTxNotFoundError("[sendFinalizeBatch] record not found for tx %s", item.tx.TxIDChainHash().String()))
		default:
			item.complete(errors.NewStorageError("[sendFinalizeBatch] failed to finalize tx %s", item.tx.TxIDChainHash().String(), recErr))
		}
	}
}

// finalizeFilter selects a record a finalize of the attempt that carries the token may clear:
// still creating, not rolling back, and written by that attempt.
func finalizeFilter(attempt []byte) *aerospike.Expression {
	return aerospike.ExpAnd(
		aerospike.ExpBinExists(fields.Creating.String()),
		aerospike.ExpNot(aerospike.ExpBinExists(fields.RollingBack.String())),
		attemptFilter(attempt),
	)
}

// attemptFilter selects a record that carries the token. A record with no attempt bin, one that
// predates the token, matches a nil token only.
func attemptFilter(attempt []byte) *aerospike.Expression {
	if len(attempt) == 0 {
		return aerospike.ExpNot(aerospike.ExpBinExists(fields.Attempt.String()))
	}

	return aerospike.ExpAnd(
		aerospike.ExpBinExists(fields.Attempt.String()),
		aerospike.ExpEq(aerospike.ExpBlobBin(fields.Attempt.String()), aerospike.ExpBlobVal(attempt)),
	)
}

// finalizeMasterOps returns the writes of a finalize on the master record: the creating bin goes,
// unminedSince goes from a mined record, and the write records its caller. A caller that holds a
// lease puts it in the attempt bin, which no write filters on once the record is final, and takes
// only its own lease out of the spenders bin. A caller with no lease has none to take out, and
// the leases of the spenders of the record stay until they are released or stale.
func finalizeMasterOps(attempt, lease []byte) []*aerospike.Operation {
	ops := []*aerospike.Operation{
		// Clear by writing nil (bin absence == not creating).
		aerospike.PutOp(aerospike.NewBin(fields.Creating.String(), nil)),
	}

	if len(lease) > 0 {
		if !bytes.Equal(lease, attempt) {
			ops = append(ops, aerospike.PutOp(aerospike.NewBin(fields.Attempt.String(), lease)))
		}

		ops = append(ops, removeSpendLeaseOps(lease)...)
	}

	return append(ops, removeUnminedSinceIfMinedOp())
}

// markFinalizing sets the finalizing bin on the master record of a paginated create-first attempt,
// before the finalize clears the first pagination child. It is the point after which the attempt
// can only be completed: the write is filtered like the finalize itself, so it is refused for a
// record that is rolling back, and BeginCreateFirstRollback is refused for a record that carries
// the bin. Both are single-record writes on the master, so the server orders them. A child is
// therefore cleared only on a master that no rollback can claim, and the end of a rollback never
// deletes a page whose outputs were spendable.
//
// The bin says only what is already true: a finalize runs once every input of the attempt is
// spent. It names no caller and clears nothing, so a write that lands after its caller has gone
// changes no ownership, which is why it is not held to the deadline of ctx as the master write
// of clearCreatingFlag is. It is still not sent once ctx has ended, and it carries no more time
// than ctx has left.
//
// done reports that the record is already final under the lease of this call: an earlier send of
// its own finalize cleared it, and nothing is left to do. A record that is final under another
// lease, rolling back, gone or creating under another attempt returns the error of
// finalizeFilteredOutResult, and no child is touched.
func (s *Store) markFinalizing(ctx context.Context, txHash *chainhash.Hash, attempt, lease []byte) (done bool, err error) {
	key, keyErr := aerospike.NewKey(s.namespace, s.setName, txHash[:])
	if keyErr != nil {
		return false, errors.NewProcessingError("[clearCreatingFlag] failed to create the master key of %s", txHash.String(), keyErr)
	}

	writePolicy := util.GetAerospikeWritePolicy(s.settings, 0)
	writePolicy.RecordExistsAction = aerospike.UPDATE_ONLY
	writePolicy.FilterExpression = finalizeFilter(attempt)

	if boundErr := boundPolicyByContext(ctx, &writePolicy.BasePolicy); boundErr != nil {
		return false, boundErr
	}

	_, putErr := s.client.Operate(writePolicy, key, aerospike.PutOp(aerospike.NewBin(fields.Finalizing.String(), true)))
	if putErr == nil {
		return false, nil
	}

	if errors.Is(putErr, aerospike.ErrKeyNotFound) {
		return false, errors.NewTxNotFoundError("[clearCreatingFlag] record not found for tx %s", txHash.String())
	}

	if !isFilteredOut(putErr) {
		prometheusUtxoMapErrors.WithLabelValues("FinalizeTransaction", "error").Inc()

		return false, errors.NewStorageError("[clearCreatingFlag] failed to mark the master record of tx %s as finalizing", txHash.String(), putErr)
	}

	if filteredErr := s.finalizeFilteredOutResult(txHash, attempt, lease); filteredErr != nil {
		return false, filteredErr
	}

	return true, nil
}

// finalizeFilteredOutResult reads the master record after a finalize write was filtered out
// and returns the finalize result. A record that is final carries the lease of the caller whose
// write cleared the creating bin: when that is the lease of this call, an earlier send of its own
// write did it and the result is nil. Otherwise another actor did, and the result is an error
// marked with utxo.MarkAlreadyFinal. It is ErrTxNotFound when the record is rolling back, has
// vanished or is creating under another attempt.
func (s *Store) finalizeFilteredOutResult(txHash *chainhash.Hash, attempt, lease []byte) error {
	key, err := aerospike.NewKey(s.namespace, s.setName, txHash[:])
	if err != nil {
		return errors.NewProcessingError("[finalizeFilteredOutResult] failed to create key for %s", txHash.String(), err)
	}

	state, getErr := s.readCreatingState(key)
	if getErr != nil {
		return errors.NewStorageError("[sendFinalizeBatch] failed to read tx %s after the finalize was filtered out", txHash.String(), getErr)
	}

	switch {
	case state.absent:
		return errors.NewTxNotFoundError("[sendFinalizeBatch] record not found for tx %s", txHash.String())
	case state.rollingBack:
		return errors.NewTxNotFoundError("[sendFinalizeBatch] tx %s is rolling back", txHash.String())
	case !state.creating && len(lease) > 0 && bytes.Equal(state.attempt, lease):
		return nil
	case !state.creating:
		return utxo.MarkAlreadyFinal(errors.NewTxExistsError("[sendFinalizeBatch] tx %s is already final", txHash.String()))
	case !bytes.Equal(state.attempt, attempt):
		return errors.NewTxNotFoundError("[sendFinalizeBatch] tx %s is creating under another attempt", txHash.String())
	}

	// The record changed between the write and the read, so a repeat decides it: a storage error.
	return errors.NewStorageError("[sendFinalizeBatch] finalize of tx %s was filtered out but the record is still creating", txHash.String())
}
