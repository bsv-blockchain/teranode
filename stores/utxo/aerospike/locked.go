package aerospike

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-batcher/v2/completion"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
)

// batchLocked represents a batch operation to set the locked flag on a transaction
type batchLocked struct {
	ctx        context.Context
	txHash     chainhash.Hash
	childIndex uint32 // This will default to 0 which is the master record
	setValue   bool
	// unminedOnly locks the master record only while it carries the unminedSince bin, which a mine
	// on the longest chain removes; skipped reports one it did not lock, filtered out or not stored.
	// skipped is written before complete.
	unminedOnly bool
	skipped     bool
	group       *completion.Group
	completed   atomic.Bool
	result      error // written by the CAS winner, after the CAS and before group.Done(); see complete
	// onError, if set, is invoked with the result the first time this item
	// completes with a non-nil error. SetLocked uses it to fail-fast (cancel the
	// shared wait on the first failing hash); nil for callers that don't need it.
	onError func(error)
}

// complete writes err into the item's result slot and marks the shared
// group's completion counter. Idempotent: only the first call has any
// effect, so a panic-recovery sweep over an already-completed item (or the
// deferred child-record signal below) never double-signals or races a
// second write into result.
func (b *batchLocked) complete(err error) {
	if b.completed.CompareAndSwap(false, true) {
		b.result = err
		if err != nil && b.onError != nil {
			b.onError(err)
		}
		b.group.Done()
	}
}

func (s *Store) SetLocked(ctx context.Context, txHashes []chainhash.Hash, setValue bool) error {
	_, err := s.setLockedItems(ctx, txHashes, setValue, false)

	return err
}

// LockUnmined locks the master record of each transaction that carries the unminedSince bin and is
// not conflicting, deciding in the server with a filter expression on the same write, and returns
// them. setMined on the longest chain removes the bin and unlocks the master in one write, so
// whichever lands second sees the other. A record filtered out or not stored is skipped; a
// conflicting one is skipped because the lock would clear the deleteAtHeight it must keep. At lanes
// the lock keeps the master's deleteAtHeight, since no mined write stamps it again after the unlock;
// the pruner's lane rule keeps an unmined record whatever its stamp. Its pagination records are not
// locked. On an error it returns only once every write it sent has
// finished, or ctx or the batcher wait has ended.
//
// At lanes no ordinary record carries unminedSince (stopsMinedWrites), so the caller judges each hash
// by the lane index before the call, and every stored record that is not conflicting is locked.
//
// It reports which locked ones a fork block contains (forkMinedOf), from a second read. At lanes it
// reports none.
func (s *Store) LockUnmined(ctx context.Context, txHashes []chainhash.Hash) ([]chainhash.Hash, []chainhash.Hash, error) {
	items, err := s.setLockedItems(ctx, txHashes, true, true)
	if err != nil {
		return nil, nil, err
	}

	locked := make([]chainhash.Hash, 0, len(items))

	for _, item := range items {
		if !item.skipped {
			locked = append(locked, item.txHash)
		}
	}

	forkMined, err := s.forkMinedOf(ctx, locked)
	if err != nil {
		return nil, nil, err
	}

	return locked, forkMined, nil
}

// forkMinedReadKeys is how many masters one batch read of forkMinedOf asks for, under the server's
// 5,000-key batch limit.
const forkMinedReadKeys = 4_096

// forkMinedOf reads, after their lock, which of the locked masters a block contains while they still
// carry unminedSince: a block off the longest chain. It reads after the lock, so a fork block's mine
// that landed before the lock is seen. A mine on the longest chain between the two clears
// unminedSince, so that transaction is not reported.
func (s *Store) forkMinedOf(ctx context.Context, locked []chainhash.Hash) ([]chainhash.Hash, error) {
	// At lanes no ordinary record carries the mark this reads by, so there is nothing to read.
	if s.stopsMinedWrites() {
		return nil, nil
	}

	var forkMined []chainhash.Hash

	readPolicy := aerospike.NewBatchReadPolicy()
	bins := []string{fields.BlockIDs.String(), fields.UnminedSince.String()}

	for start := 0; start < len(locked); start += forkMinedReadKeys {
		chunk := locked[start:min(start+forkMinedReadKeys, len(locked))]
		records := make([]aerospike.BatchRecordIfc, len(chunk))

		for i := range chunk {
			key, err := aerospike.NewKey(s.namespace, s.setName, uaerospike.CalculateKeySourceInternal(&chunk[i], 0))
			if err != nil {
				return nil, errors.NewProcessingError("[LockUnmined] key for %s", chunk[i], err)
			}

			records[i] = aerospike.NewBatchRead(readPolicy, key, bins)
		}

		policy, err := s.deadlineBatchPolicy(ctx)
		if err != nil {
			return nil, errors.NewContextCanceledError("[LockUnmined] no time left to read %d locked records", len(chunk), err)
		}

		if err := s.batchOperate(policy, records); err != nil {
			return nil, errors.NewStorageError("[LockUnmined] reading the blocks of %d locked records", len(chunk), err)
		}

		for i, r := range records {
			rec := r.BatchRec()
			if rec.Err != nil {
				if isKeyNotFound(rec.Err) {
					continue
				}

				return nil, errors.NewStorageError("[LockUnmined] reading the blocks of %s", chunk[i], rec.Err)
			}

			if rec.Record == nil || rec.Record.Bins[fields.UnminedSince.String()] == nil {
				continue
			}

			if ids, ok := rec.Record.Bins[fields.BlockIDs.String()].([]interface{}); ok && len(ids) > 0 {
				forkMined = append(forkMined, chunk[i])
			}
		}
	}

	return forkMined, nil
}

// setLockedItems sends one batch item per hash through the locked batcher and waits for them.
func (s *Store) setLockedItems(ctx context.Context, txHashes []chainhash.Hash, setValue, unminedOnly bool) ([]*batchLocked, error) {
	items := make([]*batchLocked, len(txHashes))
	group := completion.NewGroup(int32(len(txHashes)))

	// SetLocked fails fast, as errgroup.WithContext did: the first failing hash
	// cancels the wait, so a partial failure returns at once instead of blocking
	// on the remaining in-flight hashes. Only the caller-side wait is cancelled —
	// waitCtx is never handed to the dispatcher, so in-flight Aerospike writes for
	// the other hashes are left to finish; it just stops waiting on them.
	// LockUnmined does not cancel: it waits for every hash until ctx or the
	// batcher wait ends. The first captured error is returned (matching
	// errgroup.Wait's "first non-nil error" contract).
	waitCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		mu       sync.Mutex
		firstErr error
	)

	// LockUnmined waits for every write it dispatched even after one fails: its caller undoes a
	// failed lock (subtreeprocessor.undoCapLock), and an unlock must not land before a late lock.
	failFast := func(err error) {
		mu.Lock()
		if firstErr == nil {
			firstErr = err

			if !unminedOnly {
				cancel()
			}
		}
		mu.Unlock()
	}

	for idx, txHash := range txHashes {
		items[idx] = &batchLocked{
			ctx:         ctx,
			txHash:      txHash,
			setValue:    setValue,
			unminedOnly: unminedOnly,
			group:       group,
			onError:     failFast,
		}
	}

	// Enqueue all hashes as one ordered group via a single PutBatchCtx, instead
	// of one PutCtx per hash — cutting the per-item channel-send and collector-
	// select overhead to a single operation for the whole set.
	// Guard the enqueue: Store.Close closes the locked batcher last, so a
	// SetLocked racing shutdown would otherwise panic. One send carries the whole
	// group, so a rejected send rejects every hash — completing each item also
	// trips its onError/failFast, which cancels waitCtx and captures firstErr.
	if enqueueErr := safeBatcherPutBatchCtx(s.lockedBatcher, ctx, items, "locked"); enqueueErr != nil {
		for _, item := range items {
			item.complete(enqueueErr)
		}
	}

	// s.batcherWait <= 0 means unbounded (ctx-only) — Group.Wait treats a
	// non-positive timeout the same way. waitCtx cancellation (from failFast on
	// the first failing hash, or from the parent ctx) also unblocks the wait.
	waitErr := group.Wait(waitCtx, s.batcherWait)

	// Parent-context cancellation takes precedence: surface the raw context
	// error, not a wrapped teranode error type (matches the previous behavior).
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, ctxErr
	}

	// Fail-fast: the first failing hash captured its error and cancelled the
	// wait. Every failing complete() runs failFast, so this also covers the
	// all-completed case where a hash failed.
	mu.Lock()
	fe := firstErr
	mu.Unlock()

	if fe != nil {
		return nil, fe
	}

	// No hash failed and the parent ctx is fine, so a non-nil waitErr is the
	// batcherWait timeout.
	if waitErr != nil {
		return nil, errors.NewServiceUnavailableError("set locked did not complete within %s", s.batcherWait)
	}

	return items, nil
}

// setLockedBatch sets the locked flag on the given transactions in a batch.
//
// Child/extra records of a multi-record (externalised) tx are written inline
// here rather than re-queued into the lockedBatcher. Re-enqueuing from inside
// the batcher's own callback panics ("send on closed channel") and deadlocks
// during a draining Close — the worker that would service the re-queued item is
// the very one shutting down. Handling children inline (one extra BatchOperate)
// mirrors how the create path writes a tx's extra/external records, and keeps
// the lockedBatcher free of self-referential edges so Close can drain it safely.
func (s *Store) setLockedBatch(batch []*batchLocked) {
	// go-batcher recovers panics in this fn; re-complete every item on panic so a
	// crash (e.g. in ParseLuaMapResponse) cannot orphan the waiting submitters.
	// complete is CAS-guarded, so this never double-signals an item some earlier
	// stage already completed.
	defer func() {
		signalBatchPanic(recover(), batch, "setLockedBatch", s.logger, func(it *batchLocked, err error) {
			it.complete(err)
		})
	}()

	var (
		batchUDFPolicy = aerospike.NewBatchUDFPolicy()
		batchRecords   = make([]aerospike.BatchRecordIfc, len(batch))
		handled        = make([]bool, len(batch))
	)

	// The unmined-only lock (LockUnmined) writes a master only while it carries unminedSince and is
	// not conflicting: below lanes the lock clears deleteAtHeight, which a conflicting record must keep.
	// At lanes the caller has judged unmined by the lane index, so any stored master passes: txid is on
	// every record.
	unminedBin := fields.UnminedSince
	if s.stopsMinedWrites() {
		unminedBin = fields.TxID
	}

	unminedOnlyPolicy := aerospike.NewBatchUDFPolicy()
	unminedOnlyPolicy.FilterExpression = aerospike.ExpAnd(
		aerospike.ExpBinExists(unminedBin.String()),
		aerospike.ExpNot(aerospike.ExpAnd(
			aerospike.ExpBinExists(fields.Conflicting.String()),
			aerospike.ExpEq(aerospike.ExpBoolBin(fields.Conflicting.String()), aerospike.ExpBoolVal(true)),
		)),
	)

	// Go through each batch item and set the tx to be locked
	for idx, batchItem := range batch {
		// We will do the master record first...
		keySource := uaerospike.CalculateKeySourceInternal(&batchItem.txHash, batchItem.childIndex)

		key, err := aerospike.NewKey(s.namespace, s.setName, keySource)
		if err != nil {
			// Previously this called os.Exit(1), turning a recoverable key error
			// into a process crash. Surface it to the caller and keep the batch
			// index aligned with a NOOP placeholder instead.
			var keyErr error = errors.NewProcessingError("[setLockedBatch] failed to create key", err)
			batchItem.complete(keyErr)

			handled[idx] = true
			batchRecords[idx] = aerospike.NewBatchRead(nil, placeholderKey, nil)

			continue
		}

		if batchItem.unminedOnly && s.lanesDAH() {
			// At lanes the cap's lock keeps the master's deleteAtHeight: no mined write stamps it
			// again after the unlock. It takes the Lua path, which reads the keep argument.
			batchRecords[idx] = s.teranodeBatchUDFRecord(unminedOnlyPolicy, LuaPackage, key, "setLocked", []any{batchItem.setValue, true})

			continue
		}

		policy := batchUDFPolicy
		if batchItem.unminedOnly {
			policy = unminedOnlyPolicy
		}

		batchRecords[idx] = s.teranodeBatchRecord(
			policy, LuaPackage, key, subOpSetLocked, "setLocked",
			batchItem.setValue,
		)
	}

	if err := s.batchOperate(util.GetAerospikeBatchPolicy(s.settings), batchRecords); err != nil {
		for idx, batchItem := range batch {
			if handled[idx] {
				continue
			}

			batchItem.complete(errors.NewProcessingError("[setLocked][%s] BatchOperate failed while setting locked=%t: %s", describeLockedBatchItem(batchItem), lockedBatchSetValue(batchItem), err.Error(), err))
		}

		return
	}

	// Process master results. Items reporting child/extra records defer their
	// completion to the inline child pass below (tracked via childErr, one
	// terminal result per item so each item is completed exactly once).
	childErr := make(map[int]error)

	var (
		childRecords []aerospike.BatchRecordIfc
		childOwner   []int // childRecords[k] belongs to batch[childOwner[k]]
		childIndex   []int // childRecords[k] is pagination record childIndex[k] of that tx
	)

	// A locked master loses its deleteAtHeight, and the setLocked of each page clears the page's own
	// without a version. The pages are cleared again with the master's version, so a page write for an
	// earlier stamp that is still in flight cannot restamp the pages of a locked master.
	lockClears := make(map[int]childDAHItem)

	for idx, batchRecord := range batchRecords {
		if handled[idx] {
			continue
		}

		batchItem := batch[idx]

		if batchRecord == nil {
			batchItem.complete(errors.NewProcessingError("[setLocked][%s] missing batch record while setting locked=%t; %s", describeLockedBatchItem(batchItem), lockedBatchSetValue(batchItem), describeAerospikeBatchRecord(batchRecord)))
			continue
		}

		batchRec := batchRecord.BatchRec()
		if batchRec == nil {
			batchItem.complete(errors.NewProcessingError("[setLocked][%s] missing batch record while setting locked=%t; %s", describeLockedBatchItem(batchItem), lockedBatchSetValue(batchItem), describeAerospikeBatchRecord(batchRecord)))
			continue
		}

		if batchRec.Err != nil && batchItem.unminedOnly && (isFilteredOut(batchRec.Err) || isKeyNotFound(batchRec.Err)) {
			batchItem.skipped = true
			batchItem.complete(nil)

			continue
		}

		if batchRec.Err != nil {
			s.demoteNativeOnUnsupported(batchRec.Err)

			// Native UPDATE_ONLY reports a missing record as KEY_NOT_FOUND;
			// map it to the TxNotFoundError the UDF path's TX_NOT_FOUND
			// status produces below.
			if isKeyNotFound(batchRec.Err) {
				batchItem.complete(errors.NewTxNotFoundError("transaction not found: %s", describeLockedBatchItem(batchItem), batchRec.Err))
				continue
			}

			batchItem.complete(errors.NewProcessingError("[setLocked][%s] batch record failed while setting locked=%t; %s: %s", describeLockedBatchItem(batchItem), lockedBatchSetValue(batchItem), describeAerospikeBatchRecord(batchRecord), batchRec.Err.Error(), batchRec.Err))
			continue
		}

		response := batchRec.Record
		if response == nil || response.Bins == nil || response.Bins[LuaSuccess.String()] == nil {
			batchItem.complete(errors.NewProcessingError("[setLocked][%s] missing expected response bin %q while setting locked=%t; %s", describeLockedBatchItem(batchItem), LuaSuccess.String(), lockedBatchSetValue(batchItem), describeAerospikeBatchRecord(batchRecord)))
			continue
		}

		rawResponse := response.Bins[LuaSuccess.String()]
		res, err := s.ParseLuaMapResponse(rawResponse)
		if err != nil {
			batchItem.complete(errors.NewProcessingError("[setLocked][%s] failed to parse response bin %q (value %s) while setting locked=%t; %s: %s", describeLockedBatchItem(batchItem), LuaSuccess.String(), describeAerospikeValue(rawResponse), lockedBatchSetValue(batchItem), describeAerospikeBatchRecord(batchRecord), err.Error(), err))
			continue
		}

		if res.Status != LuaStatusOK {
			if res.ErrorCode == LuaErrorCodeTxNotFound && batchItem.unminedOnly {
				batchItem.skipped = true
				batchItem.complete(nil)

				continue
			}

			if res.ErrorCode == LuaErrorCodeTxNotFound {
				batchItem.complete(errors.NewTxNotFoundError("transaction not found: %s", describeLockedBatchItem(batchItem)))
			} else {
				batchItem.complete(errors.NewProcessingError("[setLocked][%s] error from setLocked while setting locked=%t: %s", describeLockedBatchItem(batchItem), lockedBatchSetValue(batchItem), res.Message))
			}
			continue
		}

		// The unmined-only lock writes the master alone: a filter cannot see from a page whether the
		// master was mined, so a page lock landing after a mine would stay. A page's outputs therefore
		// stay spendable at the validator.
		extraRecords := res.ChildCount
		if extraRecords == 0 || batchItem.unminedOnly {
			batchItem.complete(nil)
			continue
		}

		if batchItem.setValue && res.HasDAHVersion {
			lockClears[idx] = childDAHItem{TxID: &batch[idx].txHash, ChildCount: extraRecords, Version: reportedDAHVersion(res)}
		}

		// Child/extra records are written inline by the pass below rather than
		// re-queued into the lockedBatcher: re-entry from inside the batcher
		// callback deadlocks a draining Close (see the function doc). Defer this
		// item's completion to that pass via childErr (one terminal result each).
		childErr[idx] = nil

		for i := 1; i <= extraRecords; i++ {
			keySource := uaerospike.CalculateKeySourceInternal(&batch[idx].txHash, uint32(i)) // nolint:gosec

			key, err := aerospike.NewKey(s.namespace, s.setName, keySource)
			if err != nil {
				childErr[idx] = errors.NewProcessingError("[setLocked][%s] could not create child key for locked flag", describeLockedBatchItem(batchItem), err)
				break
			}

			childRecords = append(childRecords, s.teranodeBatchRecord(
				batchUDFPolicy, LuaPackage, key, subOpSetLocked, "setLocked",
				batch[idx].setValue,
			))
			childOwner = append(childOwner, idx)
			childIndex = append(childIndex, i)
		}
	}

	// Write all collected child records inline (no batcher re-entry, so this is
	// safe to run while the batcher is draining on Close). batchOperate shares the
	// same retry/short-circuit handling as the master batch above.
	if len(childRecords) > 0 {
		if err := s.batchOperate(util.GetAerospikeBatchPolicy(s.settings), childRecords); err != nil {
			for idx := range childErr {
				if childErr[idx] == nil {
					childErr[idx] = errors.NewProcessingError("could not batch write locked child records", err)
				}
			}
		} else {
			for k, childRecord := range childRecords {
				idx := childOwner[k]
				if childErr[idx] != nil {
					continue // already errored for this item
				}

				if childRecord.BatchRec().Err != nil {
					s.demoteNativeOnUnsupported(childRecord.BatchRec().Err)
					childErr[idx] = errors.NewProcessingError("[setLocked][%s] could not write pagination child record %d", describeLockedBatchItem(batch[idx]), childIndex[k], childRecord.BatchRec().Err)
					continue
				}

				resp := childRecord.BatchRec().Record
				if resp == nil || resp.Bins == nil || resp.Bins[LuaSuccess.String()] == nil {
					continue
				}

				cres, perr := s.ParseLuaMapResponse(resp.Bins[LuaSuccess.String()])
				if perr != nil {
					childErr[idx] = errors.NewProcessingError("could not parse child response", perr)
				} else if cres.Status != LuaStatusOK {
					childErr[idx] = errors.NewProcessingError("[setLocked][%s] pagination child record %d rejected, so the record cannot be unlocked; if it is missing the record is incomplete and needs a complete delete: %s", describeLockedBatchItem(batch[idx]), childIndex[k], cres.Message)
				}
			}
		}
	}

	var (
		clearItems []childDAHItem
		clearOwner []int
	)

	for idx, item := range lockClears {
		if childErr[idx] == nil {
			clearItems = append(clearItems, item)
			clearOwner = append(clearOwner, idx)
		}
	}

	if len(clearItems) > 0 {
		if err := s.setDAHForChildRecordsMultiAt(clearItems); err != nil {
			for _, idx := range clearOwner {
				childErr[idx] = errors.NewProcessingError("[setLocked][%s] could not clear the deleteAtHeight of the pagination records of the locked tx", describeLockedBatchItem(batch[idx]), err)
			}
		}
	}

	// Complete each child-bearing item exactly once with its terminal result.
	for idx, e := range childErr {
		batch[idx].complete(e)
	}
}

func describeLockedBatchItem(batchItem *batchLocked) string {
	if batchItem == nil {
		return "<nil>"
	}
	return batchItem.txHash.String()
}

func lockedBatchSetValue(batchItem *batchLocked) bool {
	if batchItem == nil {
		return false
	}
	return batchItem.setValue
}
