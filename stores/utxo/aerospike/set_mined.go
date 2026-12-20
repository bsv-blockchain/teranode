// Package aerospike provides an Aerospike-based implementation of the UTXO store interface.
// It offers high performance, distributed storage capabilities with support for large-scale
// UTXO sets and complex operations like freezing, reassignment, and batch processing.
//
// # Architecture
//
// The implementation uses a combination of Aerospike Key-Value store and Lua scripts
// for atomic operations. Transactions are stored with the following structure:
//   - Main Record: Contains transaction metadata and up to utxostore_utxoBatchSize UTXOs (default 128)
//   - Pagination Records: Additional records for transactions with more outputs than utxostore_utxoBatchSize (default 128)
//   - External Storage: Optional blob storage for large transactions
//
// # Features
//
//   - Efficient UTXO lifecycle management (create, spend, unspend)
//   - Support for batched operations with LUA scripting
//   - Automatic cleanup of spent UTXOs through DAH
//   - Alert system integration for freezing/unfreezing UTXOs
//   - Metrics tracking via Prometheus
//   - Support for large transactions through external blob storage
//
// # Usage
//
//	store, err := aerospike.New(ctx, logger, settings, &url.URL{
//	    Scheme: "aerospike",
//	    Host:   "localhost:3000",
//	    Path:   "/test/utxos",
//	    RawQuery: "expiration=3600&set=txmeta",
//	})
//
// # Database Structure
//
// Normal Transaction:
//   - inputs: Transaction input data
//   - outputs: Transaction output data
//   - utxos: List of UTXO hashes
//   - totalUtxos: Total number of UTXOs in the transaction
//   - recordUtxos: Total number of UTXO in this record
//   - spentUtxos: Number of spent UTXOs in this record
//   - blockIDs: Block references
//   - isCoinbase: Coinbase flag
//   - spendingHeight: Coinbase maturity height
//   - frozen: Frozen status
//
// Large Transaction with External Storage:
//   - Same as normal but with external=true
//   - Transaction data stored in blob storage
//   - Multiple records when outputs exceed utxostore_utxoBatchSize
//
// # Thread Safety
//
// The implementation is fully thread-safe and supports concurrent access through:
//   - Atomic operations via Lua scripts
//   - Batched operations for better performance
//   - Lock-free reads with optimistic concurrency
package aerospike

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	safeconversion "github.com/bsv-blockchain/go-safe-conversion"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/tracing"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
)

// batchRecordsPool pools slices of aerospike.BatchRecordIfc to reduce allocations
// during SetMinedMulti batch processing.
var batchRecordsPool = sync.Pool{}

// getBatchRecordsSlice returns a slice from the pool or allocates a new one with the given capacity.
func getBatchRecordsSlice(capacity int) *[]aerospike.BatchRecordIfc {
	if v := batchRecordsPool.Get(); v != nil {
		s := v.(*[]aerospike.BatchRecordIfc)
		if cap(*s) >= capacity {
			*s = (*s)[:capacity] // set length to capacity, we'll overwrite all elements
			return s
		}
		// Capacity too small, discard and allocate new
	}
	s := make([]aerospike.BatchRecordIfc, capacity)
	return &s
}

// putBatchRecordsSlice returns a slice to the pool for reuse.
func putBatchRecordsSlice(s *[]aerospike.BatchRecordIfc) {
	if s == nil {
		return
	}
	// Clear the slice to allow GC of the BatchRecordIfc objects
	for i := range *s {
		(*s)[i] = nil
	}
	*s = (*s)[:0]
	batchRecordsPool.Put(s)
}

// getBatchKeysSlice returns a key slice from the Store's per-instance key pool,
// preserving the underlying *aerospike.Key entries so their namespace, setName,
// and digest backing array can be reused across batches. The pool is scoped to
// the Store so that a Key allocated for (ns, set) is never reused with a
// different (ns, set) — Key only exposes SetValue, which recomputes digest from
// the existing setName.
//
// Workload assumption: SetMinedMulti batch sizes are relatively uniform within
// a single Store's lifetime (Store lifetime == application lifetime, ~one Store
// per deployment). Under that assumption the pool's per-Store scoping is the
// right trade-off: a large batch seeds the pool with a large backing array
// that subsequent batches reuse, amortizing allocation. sync.Pool's per-GC
// drainage ages out the slice if the workload permanently shifts to small
// batches. If multi-tenant or highly variable batch sizes become common,
// switch to size-class bucketing.
//
// On return, the slice length equals `capacity`. Entries from a freshly allocated
// slice are nil; the caller must initialize each via aerospike.NewKey before use.
// Entries retained from a prior batch are non-nil and must be reset via SetValue.
func (s *Store) getBatchKeysSlice(capacity int) *[]*aerospike.Key {
	if v := s.batchKeysPool.Get(); v != nil {
		ks := v.(*[]*aerospike.Key)
		if cap(*ks) >= capacity {
			*ks = (*ks)[:capacity]
			return ks
		}
		// Capacity too small; let the old slice GC and allocate fresh.
	}
	ks := make([]*aerospike.Key, capacity)
	return &ks
}

// putBatchKeysSlice returns a key slice to the Store's per-instance pool.
// The Aerospike client has finished using the keys by the time the batch call
// returns, so it is safe to mutate them on the next get.
func (s *Store) putBatchKeysSlice(ks *[]*aerospike.Key) {
	if ks == nil {
		return
	}
	// Retain *Key entries so SetValue can mutate digest in place next time.
	*ks = (*ks)[:cap(*ks)]
	s.batchKeysPool.Put(ks)
}

// SetMinedMulti updates the block references for multiple transactions in batch.
// This operation marks transactions as mined in a specific block using Lua scripts
// for atomic updates.
//
// # Operation Details
//
// For each transaction:
//  1. Creates a batch UDF operation to update the block reference
//  2. Executes all updates in a single batch operation
//  3. Handles DAH settings for record expiration
//  4. Tracks metrics for successful and failed updates
//
// The operation is idempotent and handles cases where:
//   - Transaction doesn't exist (silently continues)
//   - Transaction is already mined in the block
//   - Partial batch failures occur
//
// # Error Handling
//
// The function aggregates errors across the batch and:
//   - Continues on KEY_NOT_FOUND errors (transaction deleted)
//   - Counts successful and failed updates
//   - Provides detailed error context per transaction
//   - Updates error metrics for monitoring
//
// # Performance
//
// Uses batch operations to optimize performance:
//   - Single network round trip for multiple updates
//   - Concurrent processing via Lua scripts
//   - No read-modify-write cycle required
//   - Efficient error handling without transaction rollback
//
// Parameters:
//   - ctx: Context for tracing and cancellation
//   - hashes: Array of transaction hashes to update
//   - blockID: Block height where transactions were mined
//
// Returns:
//   - error: Aggregated errors from batch operation or nil if successful
//
// Example:
//
//	hashes := []*chainhash.Hash{tx1Hash, tx2Hash, tx3Hash}
//	err := store.SetMinedMulti(ctx, hashes, blockHeight)
//	if err != nil {
//	    // Handle errors, some updates may have succeeded
//	}
//
// Metrics:
//   - prometheusTxMetaAerospikeMapSetMinedBatch: Batch operation count
//   - prometheusTxMetaAerospikeMapSetMinedBatchN: Successful updates
//   - prometheusTxMetaAerospikeMapSetMinedBatchErrN: Failed updates
func (s *Store) SetMinedMulti(ctx context.Context, hashes []*chainhash.Hash, minedBlockInfo utxo.MinedBlockInfo) (map[chainhash.Hash][]uint32, error) {
	_, _, deferFn := tracing.Tracer("aerospike").Start(ctx, "aerospike:SetMinedMulti2")
	defer deferFn()

	thisBlockHeight := s.GetBlockHeight() + 1

	// Roll forward any still-"creating" record being mined, on every call and whatever
	// UseCreateFirstOrder says: the consumer-side guards are unconditional, so turning the
	// flag off with creating records on disk must not strand them. The roll-forward spends the
	// inputs and clears the flag, so the outputs become spendable on the normal mined path.
	//
	// Correctness rests on this pre-flight, which fails closed, not on the write paths
	// preserving the creating bin. There are three of them: the Lua write, the filter-expression
	// write, and the native sub-op (subOpSetMined, dispatched to the out-of-tree server module
	// by useNativeForSubOp). The first two preserve the bin; how the native path treats it is
	// unknown from this repo, which is why the pre-flight runs before it on every call.
	// Block validation re-runs setMined for the block if the roll-forward cannot complete.
	//
	// blockHeight is the height of the block being marked mined (not the store's cached
	// tip+1), which is the correct input for the coinbase-maturity/DAH arithmetic in Spend
	// when the store's height lags during catchup.
	if !minedBlockInfo.UnsetMined {
		if err := s.rollForwardCreatingBeforeSetMined(ctx, hashes, minedBlockInfo); err != nil {
			return nil, err
		}
	}

	if !minedBlockInfo.UnsetMined && s.settings.Aerospike.EnableSetMinedFilterExpressions {
		return s.SetMinedMultiWithExpressions(ctx, hashes, minedBlockInfo)
	}

	// Get batch records slice from pool
	batchRecordsPtr := getBatchRecordsSlice(len(hashes))
	defer putBatchRecordsSlice(batchRecordsPtr)
	batchRecords := *batchRecordsPtr

	// Get the key slice from the per-Store pool. Entries may be nil (fresh slice)
	// or pre-initialized *Key from a previous batch (digest backing reused).
	batchKeysPtr := s.getBatchKeysSlice(len(hashes))
	defer s.putBatchKeysSlice(batchKeysPtr)
	batchKeys := *batchKeysPtr

	// Prepare batch records
	if err := s.prepareBatchRecordsForSetMined(batchRecords, batchKeys, hashes, minedBlockInfo, thisBlockHeight); err != nil {
		return nil, err
	}

	// Execute batch operation
	if err := s.executeBatchOperation(batchRecords); err != nil {
		return nil, err
	}

	// Process batch results
	blockIDs, work, err := s.processBatchResultsForSetMined(ctx, batchRecords, hashes, minedBlockInfo)

	// #1037: clear the lock on the pagination records of successfully-mined
	// external txs. Done here (not inside the result processor) so the processor
	// stays free of follow-up I/O. Runs even when err != nil so a tx mined
	// successfully is fully unlocked despite a sibling failure in the same batch.
	if clearErr := s.applyLockClearWork(ctx, work); clearErr != nil {
		// errors.Join(nil, clearErr) would flatten clearErr into a plain error and drop its code.
		if err == nil {
			err = clearErr
		} else {
			// The cleanup error goes first: Error() prints at most 20 links, and the
			// mined batch's own errors are not capped. On top, it also hides an only-missing
			// mark on err: a record may still hold a locked extra record.
			err = errors.Join(clearErr, err)
		}
	}

	return blockIDs, err
}

// prepareBatchRecordsForSetMined populates batch records for the setMined operation.
// Both batchRecords and batchKeys must have len(hashes) capacity. batchKeys may
// contain *Key entries from a previous batch (which are mutated in place via
// SetValue) or nil entries (which are initialized via aerospike.NewKey).
func (s *Store) prepareBatchRecordsForSetMined(batchRecords []aerospike.BatchRecordIfc, batchKeys []*aerospike.Key,
	hashes []*chainhash.Hash, minedBlockInfo utxo.MinedBlockInfo, thisBlockHeight uint32) error {
	batchUDFPolicy := aerospike.NewBatchUDFPolicy()

	usePackage := LuaPackage
	if s.settings.Aerospike.UseSeparateUDFMinedModule {
		usePackage = LuaPackageMined
	}

	// setMined uses currentBlockHeight only to stamp unmined_since. When a block is invalidated
	// (UnsetMined) the stamp is backdated like MarkTransactionsOnLongestChain(false) does (issue
	// 1768): the parent's deleteAtHeight keeps counting from the original spend, so the pruner's
	// parent-preservation scan must see this tx on its next cycle.
	currentBlockHeight := thisBlockHeight
	if minedBlockInfo.UnsetMined {
		currentBlockHeight = utxo.BackdatedUnminedSince(s.GetBlockHeight(), s.settings.UtxoStore.UnminedTxRetention)
	}

	// One argument list serves every record: the values do not depend on the transaction.
	args := []any{
		minedBlockInfo.BlockID,
		minedBlockInfo.BlockHeight,
		minedBlockInfo.SubtreeIdx,
		currentBlockHeight,
		s.settings.GetUtxoStoreSpentDeleteRetention(),
		minedBlockInfo.OnLongestChain,
		minedBlockInfo.UnsetMined,
	}

	if askMinedLanePositions(minedBlockInfo) {
		args = append(args, int64(setMinedLaneReplyOwn))
	}

	for idx, hash := range hashes {
		key := batchKeys[idx]
		if key == nil {
			newKey, err := aerospike.NewKey(s.namespace, s.setName, hash[:])
			if err != nil {
				return errors.NewProcessingError("aerospike NewKey error", err)
			}
			batchKeys[idx] = newKey
			key = newKey
		} else {
			// Reuse the previously allocated Key by re-setting its user value.
			// SetValue recomputes the digest in place using the stored setName,
			// avoiding allocation of a new Key struct + digest backing.
			if err := key.SetValue(aerospike.NewValue(hash[:])); err != nil {
				return errors.NewProcessingError("aerospike Key.SetValue error", err)
			}
		}

		batchRecords[idx] = s.teranodeBatchRecord(batchUDFPolicy, usePackage, key, subOpSetMined, "setMined", args...)
	}

	return nil
}

// setMinedLaneReplyOwn is setMined's laneReply bit asking for the record's own lane position (see
// setMined in teranode.lua). Bit 1 (2) is reserved for the record's copy of its parents' positions.
const setMinedLaneReplyOwn = 1

// askMinedLanePositions reports whether a mined write asks each record for its own lane position:
// only when the caller collects them, at utxostore_laneMigration shadow, and never when unmarking.
func askMinedLanePositions(info utxo.MinedBlockInfo) bool {
	return info.LanePositions != nil && !info.UnsetMined
}

// setMinedLaneRoute is the route setMined runs on, the native operate-path or the Lua UDF, for the
// lanes membership check's route label.
func (s *Store) setMinedLaneRoute() string {
	if s.useNativeForSubOp(subOpSetMined) {
		return utxo.MinedLaneRouteNative
	}

	return utxo.MinedLaneRouteLua
}

// answerMinedLanePosition records into b what one record's setMined reply said about the record's
// own lane position: a position, that it holds none (lanePos 0), or nothing, from a server that
// predates the laneReply argument or a value that is not a valid position.
func answerMinedLanePosition(b *utxo.MinedLaneBatch, res *LuaMapResponse) {
	switch {
	case res != nil && res.HasLanePosition:
		b.Position(res.LanePosition)
	case res != nil && res.NoLanePosition:
		b.NoPosition()
	default:
		b.Unanswered()
	}
}

// executeBatchOperation performs the batch operation and increments metrics
func (s *Store) executeBatchOperation(batchRecords []aerospike.BatchRecordIfc) error {
	batchPolicy := util.GetAerospikeBatchPolicy(s.settings)

	if err := s.client.BatchOperate(batchPolicy, batchRecords); err != nil {
		return errors.NewStorageError("aerospike BatchOperate error for setMined batch with %d records: %s", len(batchRecords), err.Error(), err)
	}

	prometheusTxMetaAerospikeMapSetMinedBatch.Inc()

	return nil
}

// processBatchResultsForSetMined processes the results of the batch operation.
// It returns the per-tx blockID map and the set of records whose `locked` flag
// must be cleared (#1037). The lock-clearing I/O is performed by the caller
// (SetMinedMulti) so this function stays free of follow-up writes for the
// lock-clear path — keeping it unit-testable without a live client.
func (s *Store) processBatchResultsForSetMined(ctx context.Context, batchRecords []aerospike.BatchRecordIfc,
	hashes []*chainhash.Hash, minedBlockInfo utxo.MinedBlockInfo) (map[chainhash.Hash][]uint32, lockClearWork, error) {
	var errs error
	okUpdates := 0
	nrErrors := 0
	// otherErrors counts the failures that are not a transaction with no record; with none, the
	// returned error is marked as reporting only missing records (utxo.MarkSetMinedOnlyMissing).
	otherErrors := 0
	blockIDs := make(map[chainhash.Hash][]uint32, len(hashes))

	// Collect follow-up actions to execute in batches after the loop
	extraRecords := make([]*chainhash.Hash, 0, len(hashes))
	// Child (pagination) record DAH follow-ups, last state per txid wins.
	var childDAH childDAHFollowUps
	// #1037: pagination/extra records of successfully-mined external txs whose
	// `locked` flag must be cleared (the master-keyed setMined only clears the
	// master). Populated from the setMined response's childCount (= totalExtraRecs).
	var work lockClearWork
	// DAH is relative to the height of the block the tx is mined into
	// (minedBlockInfo.BlockHeight), NOT the store's cached chain tip — the cached
	// tip lags behind the block being validated during catchup/sync, which would
	// stamp the DAH too low and let the pruner delete the record before the
	// retention window elapsed. Computed once for the batch (block height and
	// retention are fixed for the duration of SetMinedMulti). It is only the fallback
	// for the child/pagination records: the setMined UDF floors the master stamp at its
	// highest mined height, so the master's reported DAH is used when present.
	dahHeight, dahEnabled := s.deleteAtHeightFor(minedBlockInfo.BlockHeight)

	// Reuse a single LuaMapResponse across all per-record parses in this batch.
	// The struct's fields (status, signal, BlockIDs cap, Errors map buckets) are
	// preserved across iterations via Reset, eliminating per-record allocation.
	pooledRes := getLuaMapResponse()
	defer putLuaMapResponse(pooledRes)

	// At shadow, what each record's reply said about its own lane position (nil otherwise).
	var lanes *utxo.MinedLaneBatch
	if askMinedLanePositions(minedBlockInfo) {
		lanes = minedBlockInfo.LanePositions.Batch(s.setMinedLaneRoute())
		defer lanes.Flush()
	}

	for idx, batchRecord := range batchRecords {
		pooledRes.Reset()
		result, res, err := s.processSingleBatchRecordPooled(ctx, batchRecord, hashes[idx], minedBlockInfo, pooledRes)
		if err != nil {
			if errs == nil {
				errs = err
			} else {
				errs = errors.Join(errs, err)
			}

			nrErrors++

			if !errors.Is(err, errors.ErrTxNotFound) {
				otherErrors++
			}
		} else if result {
			okUpdates++

			answerMinedLanePosition(lanes, res)

			// #1037: a freshly-mined external tx may still have `locked` set on its
			// pagination records. Clear them (the master's lock is cleared by the
			// UDF itself). childCount == totalExtraRecs is surfaced by setMined on a
			// mine; UnsetMined never reaches here as a clear (childCount only on mine).
			//
			// The same write repairs the extra records' DAH from the master's (see pageDAH).
			if res != nil && hashes[idx] != nil && !minedBlockInfo.UnsetMined && res.ChildCount > 0 {
				work.items = append(work.items, mineLockClearItem(hashes[idx], res, dahEnabled))
			}
		}

		if res != nil && res.BlockIDs != nil {
			// The caller-owned map retains ownership of this slice across calls,
			// so a fresh allocation is required here.
			blockIDsUint32 := make([]uint32, len(res.BlockIDs))
			for i, bID := range res.BlockIDs {
				bID32, err := safeconversion.IntToUint32(bID)
				if err != nil {
					errs = errors.Join(errs, errors.NewProcessingError("aerospike SetMinedMulti blockID conversion error", err))
					nrErrors++
					otherErrors++
					continue
				}

				blockIDsUint32[i] = bID32
			}

			if hashes[idx] == nil {
				errs = errors.Join(errs, errors.NewProcessingError("aerospike SetMinedMulti returned blockIDs for nil hash at index %d", idx))
				nrErrors++
				otherErrors++

				continue
			}

			blockIDs[*hashes[idx]] = blockIDsUint32
		}

		// Aggregate signals for batched follow-up work
		if res != nil && res.Signal != "" {
			switch res.Signal {
			case LuaSignalAllSpent:
				extraRecords = append(extraRecords, hashes[idx])
			case LuaSignalDAHSet:
				// Only set DAH if retention is configured
				if dahEnabled {
					childDAHHeight := dahHeight
					if reported, ok := reportedDeleteAtHeight(res); ok {
						childDAHHeight = reported
					}

					childDAH.addSet(hashes[idx], res.ChildCount, childDAHHeight, reportedDAHVersion(res))
					// External store DAH is disabled - lifecycle managed by pruner service
				}
			case LuaSignalDAHUnset:
				childDAH.addUnset(hashes[idx], res.ChildCount, reportedDAHVersion(res))
				// External store DAH is disabled - lifecycle managed by pruner service
			}
		}
	}

	prometheusTxMetaAerospikeMapSetMinedBatchN.Add(float64(okUpdates))

	// Execute aggregated follow-ups in batches. These run BEFORE the sibling-error return
	// below: the records that did succeed have already been mined, and a retry would hit the
	// "block already present" no-op and queue none of them. On such a retry only the lock-clear
	// write's repair (see pageDAH) fixes a failed child-record DAH, where it can.
	var postErr error

	if len(extraRecords) > 0 {
		// Assigned, not joined: errors.Join(nil, err) would drop the error's storage code.
		postErr = s.IncrementSpentRecordsMulti(ctx, extraRecords, 1, minedBlockInfo.BlockHeight)
	}

	applied := s.applyChildDAHFollowUps(ctx, &childDAH)
	postErr = errors.JoinCapped(10, postErr, applied.unsetErr, applied.setErr)

	// External store DAH is disabled - lifecycle managed by pruner service
	// setDAHExternalTransactionMulti removed as it would no-op

	if errs != nil || nrErrors > 0 {
		if postErr != nil {
			errs = errors.Join(errs, postErr)
		}

		prometheusTxMetaAerospikeMapSetMinedBatchErrN.Add(float64(nrErrors))

		batchErr := errors.NewError("aerospike batchRecord errors", errs)
		if otherErrors == 0 && postErr == nil {
			// SetMinedMulti joins a failed lock clear on top, which hides this mark.
			return blockIDs, work, utxo.MarkSetMinedOnlyMissing(batchErr)
		}

		return blockIDs, work, batchErr
	}

	if postErr != nil {
		return blockIDs, work, errors.NewError("aerospike setMined follow-up batch errors", postErr)
	}

	return blockIDs, work, nil
}

// processSingleBatchRecord processes a single batch record result, allocating a
// fresh LuaMapResponse. Retained for callers outside the hot path; SetMinedMulti
// uses processSingleBatchRecordPooled to share a pooled response.
func (s *Store) processSingleBatchRecord(ctx context.Context, batchRecord aerospike.BatchRecordIfc, hash *chainhash.Hash,
	minedBlockInfo utxo.MinedBlockInfo) (bool, *LuaMapResponse, error) {
	res := &LuaMapResponse{}
	ok, returnedRes, err := s.processSingleBatchRecordPooled(ctx, batchRecord, hash, minedBlockInfo, res)
	if returnedRes == nil {
		return ok, nil, err
	}
	return ok, returnedRes, err
}

// processSingleBatchRecordPooled is the pool-friendly variant of
// processSingleBatchRecord. The caller supplies a freshly-reset *LuaMapResponse
// in `res`. The function returns either nil (parse not performed, e.g. on batch
// error) or `res` itself. Callers must not retain the returned *LuaMapResponse
// past the next Reset/Put of `res`.
func (s *Store) processSingleBatchRecordPooled(ctx context.Context, batchRecord aerospike.BatchRecordIfc, hash *chainhash.Hash,
	minedBlockInfo utxo.MinedBlockInfo, res *LuaMapResponse) (bool, *LuaMapResponse, error) {
	if batchRecord == nil {
		return false, nil, errors.NewError("missing setMined batch record for transaction %s; %s", describeChainHash(hash), describeAerospikeBatchRecord(batchRecord))
	}

	batchRec := batchRecord.BatchRec()
	if batchRec == nil {
		return false, nil, errors.NewError("missing setMined batch record for transaction %s; %s", describeChainHash(hash), describeAerospikeBatchRecord(batchRecord))
	}

	batchErr := batchRec.Err
	if batchErr != nil {
		return false, nil, s.handleBatchRecordError(batchRecord, batchErr, hash, minedBlockInfo.UnsetMined)
	}

	response := batchRec.Record
	if response == nil || response.Bins == nil || response.Bins[LuaSuccess.String()] == nil {
		return false, nil, errors.NewError("missing %q bin in aerospike setMined response for transaction %s; %s", LuaSuccess.String(), describeChainHash(hash), describeAerospikeBatchRecord(batchRecord))
	}

	rawResponse := response.Bins[LuaSuccess.String()]
	if parseErr := s.parseLuaMapResponseInto(rawResponse, res); parseErr != nil {
		return false, nil, errors.NewError("aerospike setMined batchRecord %s ParseLuaMapResponse error for bin %q (value %s); %s: %s", describeChainHash(hash), LuaSuccess.String(), describeAerospikeValue(rawResponse), describeAerospikeBatchRecord(batchRecord), parseErr.Error(), parseErr)
	}

	if res.Status != LuaStatusOK {
		if res.ErrorCode == LuaErrorCodeTxNotFound {
			if minedBlockInfo.UnsetMined {
				// This is not an error for us, just a no-op, if we are unsetting mined status on a tx that does not exist
				return true, res, nil
			}

			return false, res, errors.NewTxNotFoundError("transaction not found: %s", describeChainHash(hash))
		}

		return false, res, errors.NewError("aerospike batchRecord %s error: %s", describeChainHash(hash), res.Message)
	}

	return true, res, nil
}

// handleBatchRecordError handles errors from batch records.
// For unset-mined operations a missing record is a no-op (the tx is already gone).
// For normal set-mined a missing record is a hard error: the txmeta must exist and
// be tagged with the block ID, otherwise the mined-invariant is violated.
func (s *Store) handleBatchRecordError(batchRecord aerospike.BatchRecordIfc, err error, hash *chainhash.Hash, unsetMined bool) error {
	var aErr *aerospike.AerospikeError
	if errors.As(err, &aErr) && aErr != nil && aErr.ResultCode == types.KEY_NOT_FOUND_ERROR {
		if unsetMined {
			return nil
		}
		return errors.NewTxNotFoundError("transaction not found: %s", describeChainHash(hash))
	}
	s.demoteNativeOnUnsupported(err)
	return errors.NewStorageError("aerospike setMined batchRecord error for transaction %s; %s: %s", describeChainHash(hash), describeAerospikeBatchRecord(batchRecord), err.Error(), err)
}

// lockClearItem identifies a transaction whose pagination/extra records must
// have the `locked` flag and the `creating` bin cleared as part of marking the
// transaction mined. When the setMined UDF or expression write runs, it clears
// the master's `locked` itself. The pre-flight has already cleared `creating` on
// the extra records and then on the master (clearCreatingWithoutAttempt), which
// leaves the bin on the master when an extra record failed or is missing. An
// item whose master still has `creating` after the write sets master, and the
// master loses it here once its extra records are cleared. On the expression
// path's FILTERED_OUT branch the write is skipped and the item is built the same
// way; its `locked` is left to SetLocked(false).
//
// keepLocked leaves the `locked` flag of the extra records as it is. The
// pre-flight sets it, because the mined write has not run yet.
type lockClearItem struct {
	txID       *chainhash.Hash
	childCount int  // number of pagination/extra records, cleared at indices 1..childCount
	master     bool // also delete creating on the master record, index 0
	keepLocked bool // do not clear the locked flag of the extra records
	dah        pageDAH
}

// pageDAH is the master's delete-at height that the lock-clear write every mine makes to each extra
// record uses to repair that record. The signal-driven page write (applyChildDAHFollowUps) still sets
// and clears the extra records' DAH when the master's changes; this repair only fixes a record whose
// earlier page write failed, which a retry of the same block would otherwise never redo: a raise that
// left a lower DAH, or a clear that left one. It never lowers a DAH or gives one to a record that has
// none (see ops).
type pageDAH struct {
	carry   bool   // write the DAH at all; false leaves the extra records' DAH as it is
	height  uint32 // 0 clears the DAH
	version int64  // the master's DAH version, which orders the write
}

// masterPageDAH builds the pageDAH for an external master from its current DAH (nil when it has
// none) and version. A master with no version bin is at 0, as Lua counts it.
func masterPageDAH(external bool, dah *uint32, version dahVersion) pageDAH {
	if !external {
		return pageDAH{}
	}

	if dah == nil {
		return pageDAH{carry: true, version: version.value}
	}

	return pageDAH{carry: true, height: *dah, version: version.value}
}

// mineLockClearItem builds the lock-clear item of a mined transaction from its setMined reply, with
// the reply's page DAH when retention is on.
func mineLockClearItem(txID *chainhash.Hash, res *LuaMapResponse, dahEnabled bool) lockClearItem {
	item := lockClearItem{txID: txID, childCount: res.ChildCount}
	if dahEnabled {
		item.dah = luaPageDAH(res)
	}

	return item
}

// existingDAHBelow is true when the record has a DAH below height, or at or below it with orEqual.
// A record with no DAH is false, guarded so a missing bin is never read.
func existingDAHBelow(dahBin string, height *aerospike.Expression, orEqual bool) *aerospike.Expression {
	compare := aerospike.ExpLess(aerospike.ExpIntBin(dahBin), height)
	if orEqual {
		compare = aerospike.ExpLessEq(aerospike.ExpIntBin(dahBin), height)
	}

	return aerospike.ExpCond(aerospike.ExpBinExists(dahBin), compare, aerospike.ExpBoolVal(false))
}

// luaPageDAH builds the pageDAH of a setMined reply. The Lua package reports the master's DAH and
// version on every mine of an external master with extra records. A reply with no version (a
// native-op server that reports none) repairs nothing.
func luaPageDAH(res *LuaMapResponse) pageDAH {
	if !res.HasDAHVersion {
		return pageDAH{}
	}

	height, _ := reportedDeleteAtHeight(res)

	return pageDAH{carry: true, height: height, version: res.DAHVersion}
}

// ops returns the operations that repair one extra record's DAH. A set only raises a DAH the record
// already has, and a clear removes one, so the repair never makes a record deletable earlier than it
// was, whatever else wrote it: SetLocked(true) clears every record's DAH (as Lua or as the native
// sub-op), and a native write can raise one without advancing the record's version. Both operations
// also need the record to hold no version or a lower one, so a repair from an older master state does
// not clear a DAH that a newer versioned write set. A native write that leaves the version behind can
// still have its DAH cleared by such a repair, which only keeps the record longer. They are conditional
// per operation, so the rest of the write (the lock clear) still runs. The DAH operation comes first;
// the version operation then advances the record when the DAH was raised or cleared, or already
// equals the master's.
func (d pageDAH) ops() []*aerospike.Operation {
	if !d.carry {
		return nil
	}

	dahBin, versionBin := fields.DeleteAtHeight.String(), fields.DAHVersion.String()

	older := aerospike.ExpCond(
		aerospike.ExpBinExists(versionBin), aerospike.ExpLess(aerospike.ExpIntBin(versionBin), aerospike.ExpIntVal(d.version)),
		aerospike.ExpBoolVal(true),
	)

	dahAllowed, versionAllowed, dahValue := older, older, aerospike.ExpNilValue()
	if d.height > 0 {
		dahValue = aerospike.ExpIntVal(int64(d.height))
		// Only raise a DAH the record already has. A record whose DAH is gone or higher is left alone,
		// whatever wrote it, so the repair can never make a record deletable earlier. The version
		// operation runs after the raise, when the record's DAH equals the new one.
		dahAllowed = aerospike.ExpAnd(older, existingDAHBelow(dahBin, dahValue, false))
		versionAllowed = aerospike.ExpAnd(older, existingDAHBelow(dahBin, dahValue, true))
	}

	return []*aerospike.Operation{
		aerospike.ExpWriteOp(dahBin, aerospike.ExpCond(dahAllowed, dahValue, aerospike.ExpUnknown()), aerospike.ExpWriteFlagAllowDelete|aerospike.ExpWriteFlagEvalNoFail),
		aerospike.ExpWriteOp(versionBin, aerospike.ExpCond(versionAllowed, aerospike.ExpIntVal(d.version), aerospike.ExpUnknown()), aerospike.ExpWriteFlagEvalNoFail),
	}
}

// lockClearWork is the lock-clearing follow-up that a setMined result processor
// hands back to its public caller (#1037). The processors stay free of follow-up
// I/O so they remain unit-testable without a live client.
type lockClearWork struct {
	// items: pagination records to unlock directly (childCount known from the
	// setMined response / totalExtraRecs bin; the master is already unlocked).
	items []lockClearItem
	// fullUnlock: transactions whose record state is unknown from the batch (the
	// expression write was FILTERED_OUT, so the child count and even the master's
	// lock state were not returned). applyLockClearWork reads both and deletes
	// `creating` on every extra record. It deletes it on the master only when
	// every extra record was cleared. SetLocked(false) clears `locked` on every
	// record.
	fullUnlock []chainhash.Hash
}

// applyLockClearWork performs the lock-clearing follow-up I/O collected by a
// setMined result processor. Safe to call with empty work (no-op).
func (s *Store) applyLockClearWork(ctx context.Context, work lockClearWork) error {
	// Assign the first non-nil error directly rather than errors.Join(nil, err),
	// which would wrap it in a stdlib joinError and drop the rich *errors.Error type.
	var err error

	items := work.items

	// The mined write has already landed, so the clear ignores the cancellation and the deadline of
	// ctx: stopping would leave the extra records refusing spends until a retry that a cancelled
	// caller may never make.
	clearCtx := context.WithoutCancel(ctx)

	// SetLocked below clears `locked` on the fullUnlock transactions but never
	// touches `creating`, so their records also go through the clear here. The
	// FILTERED_OUT write returned neither the child count nor whether the master
	// still has `creating`, so read both. A transaction whose read fails gets no
	// item, and its master keeps `creating`.
	if len(work.fullUnlock) > 0 {
		extraItems, readErr := s.readExtraRecordCounts(clearCtx, work.fullUnlock)
		if readErr != nil {
			err = readErr
		}

		items = append(items, extraItems...)
	}

	if clearErr := s.clearLockedOnRecordsMulti(clearCtx, items); clearErr != nil {
		if err == nil {
			err = clearErr
		} else {
			// The clear error goes first: up to ten read errors, each with its cause,
			// already fill Error()'s 20 printed links, so after them it would not print.
			err = errors.Join(clearErr, err)
		}
	}

	if len(work.fullUnlock) > 0 {
		if unlockErr := s.SetLocked(ctx, work.fullUnlock, false); unlockErr != nil {
			// SetLocked reports a failed batch as a ProcessingError; here it is a cleanup fault of this
			// node's store, so give it the storage code that keeps the block for a retry.
			unlockErr = errors.NewStorageError("[applyLockClearWork] failed to unlock %d FILTERED_OUT txs", len(work.fullUnlock), unlockErr)

			if err == nil {
				err = unlockErr
			} else {
				err = errors.Join(err, unlockErr)
			}
		}
	}

	return err
}

// readExtraRecordCounts reads the extra record count and the `creating` bin from
// the master record of each transaction, and returns a lockClearItem for each one
// with extra records or with `creating` on its master. A master that no longer
// exists has nothing to clear. The read is sent in batches (batchOperateInChunks) and stops at the
// first batch that fails or when ctx ends, and then no transaction is returned.
func (s *Store) readExtraRecordCounts(ctx context.Context, txIDs []chainhash.Hash) ([]lockClearItem, error) {
	readPolicy := aerospike.NewBatchReadPolicy()
	records := make([]aerospike.BatchRecordIfc, 0, len(txIDs))
	ids := make([]*chainhash.Hash, 0, len(txIDs))

	for i := range txIDs {
		txID := &txIDs[i]

		key, err := aerospike.NewKey(s.namespace, s.setName, txID[:])
		if err != nil {
			return nil, errors.NewProcessingError("[readExtraRecordCounts][%s] failed to create key", txID.String(), err)
		}

		records = append(records, aerospike.NewBatchRead(readPolicy, key, []string{
			fields.TotalExtraRecs.String(), fields.Creating.String(),
			fields.External.String(), fields.DeleteAtHeight.String(), fields.DAHVersion.String(),
		}))
		ids = append(ids, txID)
	}

	if err := s.batchOperateInChunks(ctx, records, true); err != nil {
		return nil, errors.NewStorageError("[readExtraRecordCounts] failed to read the extra record count of %d txs", len(ids), err)
	}

	return extraRecordItems(records, ids, s.settings.GetUtxoStoreSpentDeleteRetention() > 0)
}

// extraRecordItems turns the batch read of readExtraRecordCounts into one
// lockClearItem per transaction with extra records or a `creating` master. A master that comes back
// KEY_NOT_FOUND is skipped. Any other read error, or a record that came back
// with neither data nor an error, is reported, so a transaction whose extra
// records were not cleared is never dropped silently.
func extraRecordItems(records []aerospike.BatchRecordIfc, ids []*chainhash.Hash, carryDAH bool) ([]lockClearItem, error) {
	var (
		items   []lockClearItem
		readErr []error
	)

	for i, rec := range records {
		br := rec.BatchRec()

		switch {
		case br.Err != nil && isKeyNotFound(br.Err):
			continue
		case br.Err != nil:
			readErr = append(readErr, errors.NewStorageError("[readExtraRecordCounts][%s] failed to read the extra record count", ids[i].String(), br.Err))
			continue
		case br.Record == nil:
			readErr = append(readErr, errors.NewStorageError("[readExtraRecordCounts][%s] no record and no error returned for the extra record count", ids[i].String()))
			continue
		}

		extraRecs, countOK := br.Record.Bins[fields.TotalExtraRecs.String()].(int)
		_, masterCreating := br.Record.Bins[fields.Creating.String()]

		// Without a count, clearing the master could mark a transaction complete
		// with extra records nobody checked.
		if masterCreating && !countOK {
			readErr = append(readErr, errors.NewStorageError("[readExtraRecordCounts][%s] the master has creating but no extra record count", ids[i].String()))
			continue
		}

		if extraRecs > 0 || masterCreating {
			item := lockClearItem{txID: ids[i], childCount: max(extraRecs, 0), master: masterCreating}

			if carryDAH {
				external, _ := br.Record.Bins[fields.External.String()].(bool)

				var dah *uint32
				if v, ok := br.Record.Bins[fields.DeleteAtHeight.String()].(int); ok && v > 0 {
					height := uint32(v) //nolint:gosec // a DAH is a block height
					dah = &height
				}

				item.dah = masterPageDAH(external, dah, parseDAHVersion(br.Record.Bins))
			}

			items = append(items, item)
		}
	}

	return items, errors.JoinCapped(10, readErr...)
}

// clearBatchKeys is the most keys one batch of the creating clear sends. Aerospike refuses a batch
// over its batch-max-requests, 5,000 keys by default, and one refused batch fails every key in it. The
// longest-chain mark reaches the clear with a whole reorg, and one transaction can have more than
// 5,000 extra records.
var clearBatchKeys = 4_000

// batchOperateInChunks sends records in batches of at most clearBatchKeys. No send starts after the
// deadline of ctx, the repeat of an overloaded batch included (batchOperateWithin). A cancel without a
// deadline stops the batches that are left, not the one in flight. It returns the first error. When
// ctx has ended it returns the error of an earlier batch if there is one, else the error of ctx. With
// stopOnFail it also sends no further batch after one fails, for a read whose result is dropped when
// any batch fails. Without it a failed batch does not stop the others, so a failed write does not
// stop the unlock of the rest.
func (s *Store) batchOperateInChunks(ctx context.Context, records []aerospike.BatchRecordIfc, stopOnFail bool) error {
	var first error

	for start := 0; start < len(records); start += clearBatchKeys {
		if err := ctx.Err(); err != nil {
			if first == nil {
				first = err
			}

			return first
		}

		chunk := records[start:min(start+clearBatchKeys, len(records))]

		if _, err := s.batchOperateWithin(ctx, util.GetAerospikeBatchPolicy(s.settings), chunk); err != nil {
			if first == nil {
				first = err
			}

			if stopOnFail {
				return first
			}
		}
	}

	return first
}

// clearLockedOnRecordsMulti clears the `locked` flag (unless the item sets keepLocked)
// and deletes the `creating` bin on the extra records of each item that no create-first
// attempt owns, then deletes `creating` on the master of each item that sets master.
//
// Why this exists (issue #1037): a transaction created WithLocked(true) — by the
// block-validation quick-validate pipeline (services/blockvalidation/quick_validate.go)
// or the validator's 2-phase commit — has the `locked` flag set on EVERY record:
// the master record AND every pagination/extra record of an external (paginated)
// transaction. The mined-status update (the setMined UDF and the expression batch)
// is keyed on the master record only, so it clears the master's lock but never the
// pagination records'. If the 2PC / quick-validate unlock then fails to run (its
// documented "locked UTXOs remain ... rolled back on error" path), the pagination
// records stay locked forever. Because mining a transaction makes ALL of its
// outputs spendable, SetMinedMulti must clear the lock on every record — otherwise
// a child spending an output that lives on a pagination record (vout >=
// utxoBatchSize) fails permanently with TX_LOCKED, wedging legacy sync.
//
// The `creating` bin has the same gap. Create sets it on every record and
// clearCreatingFlag clears the extra records in one batch and the master last,
// and skips the master if any extra record fails, which leaves `creating` on the
// master and on each extra record that failed. Every output on a stuck extra
// record is refused with CREATING. Deleting the bin here, in the same write as
// the lock clear, makes those outputs spendable. The setMined pre-flight and the
// longest-chain mark call this function for the master records with `creating`
// and no attempt token (clearCreatingWithoutAttempt), with keepLocked set. Create
// writes each record with its full data in one put and this write is
// UPDATE_ONLY, so a cleared extra record is never half-written. A record the
// create never wrote stays missing and comes back KEY_NOT_FOUND below; this clear
// does not repair it, and a repeat of Create does.
//
// A master without `creating` marks its transaction complete, so the master
// item follows clearCreatingFlag's order: it is written in a second batch, and
// only when every extra record of its transaction came back cleared. A failed or
// missing extra record leaves `creating` on the master.
//
// A KEY_NOT_FOUND is not an error here: a record that does not exist cannot be
// holding a lock. On an extra record it still withholds the master clear, and on
// the FILTERED_OUT path SetLocked then fails on the missing record, so
// SetMinedMulti returns an error.
//
// The reads and writes are sent in batches (batchOperateInChunks). A batch of page writes that fails,
// or ctx ending before the next one, leaves every master with `creating`, and the other page
// batches are still sent while ctx is live. A master batch that fails leaves only its own masters, and
// ctx ending between two master batches leaves the masters of the batches not sent.
func (s *Store) clearLockedOnRecordsMulti(ctx context.Context, items []lockClearItem) error {
	if !slices.ContainsFunc(items, func(it lockClearItem) bool { return it.childCount > 0 || it.master }) {
		return nil
	}

	batchWritePolicy := util.GetAerospikeBatchWritePolicy(s.settings)
	batchWritePolicy.RecordExistsAction = aerospike.UPDATE_ONLY
	clearLockedOp := aerospike.PutOp(aerospike.NewBin(fields.Locked.String(), false))
	// A nil value deletes the bin, matching clearCreatingFlag and setMined.
	clearCreatingOp := aerospike.PutOp(aerospike.NewBin(fields.Creating.String(), nil))

	recordKey := func(txID *chainhash.Hash, idx uint32) (*aerospike.Key, error) {
		key, err := aerospike.NewKey(s.namespace, s.setName, uaerospike.CalculateKeySourceInternal(txID, idx))
		if err != nil {
			return nil, errors.NewProcessingError("[clearLockedOnRecordsMulti][%s] failed to create key for record %d", txID.String(), idx, err)
		}

		return key, nil
	}

	// childRef names the item and record index of each extra record write, so a
	// failure is reported against them and withholds that item's master clear.
	type childRef struct {
		item int
		idx  uint32
	}

	var (
		childRecords []aerospike.BatchRecordIfc
		childRefs    []childRef
	)

	// The master decides whether a create-first attempt owns the transaction, not the page: a page
	// can carry the token of an attempt that failed while its master is final, or no token while
	// its master is owned.
	owned, pageTokens, ownedErr := s.readOwnership(ctx, items, recordKey)

	for n, it := range items {
		// Guard against a non-positive childCount: uint32(negative) would wrap to
		// ~4e9 and blow up the batch.
		if it.childCount <= 0 {
			continue
		}

		// The pages of an owned master are unlocked and keep `creating`: the attempt may not have
		// spent its inputs and its rollback deletes them, so only its roll-forward opens them. An
		// item that keeps the lock and is owned has nothing to write, and stays counted as incomplete
		// above, so its master keeps `creating`.
		var ops []*aerospike.Operation

		if !it.keepLocked {
			ops = append(ops, clearLockedOp)
		}

		if !owned[n] {
			ops = append(ops, clearCreatingOp)
		}

		ops = append(ops, it.dah.ops()...)

		if len(ops) == 0 {
			continue
		}

		for i := uint32(1); i <= uint32(it.childCount); i++ { // nolint:gosec
			key, err := recordKey(it.txID, i)
			if err != nil {
				return err
			}

			policy := batchWritePolicy
			if !owned[n] {
				// The page is opened only in the state the read saw: a page that an attempt wrote
				// since then comes back FILTERED_OUT and stays closed.
				policy = util.GetAerospikeBatchWritePolicy(s.settings)
				policy.RecordExistsAction = aerospike.UPDATE_ONLY
				policy.FilterExpression = attemptFilter(pageTokens[n][i-1])
			}

			childRecords = append(childRecords, aerospike.NewBatchWrite(policy, key, ops...))
			childRefs = append(childRefs, childRef{item: n, idx: i})
		}
	}

	var (
		failed    []failedClear
		otherErrs []error
	)

	incomplete := make([]bool, len(items))
	missing := make(map[int][]uint32)

	if ownedErr != nil {
		otherErrs = append(otherErrs, ownedErr)
	}

	var withheld []string

	for n := range items {
		if owned[n] && items[n].childCount > 0 {
			incomplete[n] = true

			withheld = append(withheld, items[n].txID.String())
		}
	}

	if len(withheld) > 0 {
		s.logger.Warnf("[clearLockedOnRecordsMulti] %d transactions keep creating on their extra records: a create-first attempt owns the master, or it could not be read: %v", len(withheld), withheld)
	}

	// Extra records missing under an item that carries a DAH, counted and warned as the DAH write does.
	var skipped missingPages

	if len(childRecords) > 0 {
		// A top-level error leaves the outcome of some records unknown, so no master
		// is cleared. Each record's own error is still read below: a batch of one
		// record runs as a single command, which returns that record's failure here
		// as well as on the record. A failed node can leave its records with no error.
		if err := s.batchOperateInChunks(ctx, childRecords, false); err != nil {
			otherErrs = append(otherErrs, errors.NewStorageError("[clearLockedOnRecordsMulti] failed to clear locked flag", err))

			for n := range incomplete {
				incomplete[n] = true
			}
		}

		for i, br := range childRecords {
			recErr := br.BatchRec().Err
			if recErr == nil {
				continue
			}

			ref := childRefs[i]
			incomplete[ref.item] = true

			if isKeyNotFound(recErr) {
				if items[ref.item].master {
					missing[ref.item] = append(missing[ref.item], ref.idx)
				}

				skipped.addCarried(items[ref.item])

				continue
			}

			// A page that an attempt wrote after the read comes back FILTERED_OUT and stays closed. It
			// is reported with the other failures, so the mine is retried and reads it again.
			failed = append(failed, failedClear{txID: items[ref.item].txID, idx: ref.idx, cause: recErr})
		}
	}

	s.warnMissingExtraRecords(items, missing)
	s.warnMissingPages("clearLockedOnRecordsMulti", skipped)

	// The master write deletes only `creating`, and only when the bin is there, so
	// a master without it is not rewritten and comes back FILTERED_OUT. So does a
	// master that carries an attempt token or is rolling back: a create-first
	// attempt owns it, its inputs may not be spent yet, and only a roll-forward
	// may open it.
	masterWritePolicy := util.GetAerospikeBatchWritePolicy(s.settings)
	masterWritePolicy.RecordExistsAction = aerospike.UPDATE_ONLY
	masterWritePolicy.FilterExpression = finalizeFilter(nil)

	var (
		masterRecords []aerospike.BatchRecordIfc
		masterItems   []int
	)

	for n, it := range items {
		if !it.master || incomplete[n] {
			continue
		}

		key, err := recordKey(it.txID, 0)
		if err != nil {
			otherErrs = append(otherErrs, err)
			continue
		}

		masterRecords = append(masterRecords, aerospike.NewBatchWrite(masterWritePolicy, key, clearCreatingOp))
		masterItems = append(masterItems, n)
	}

	if len(masterRecords) > 0 {
		if err := s.batchOperateInChunks(ctx, masterRecords, false); err != nil {
			otherErrs = append(otherErrs, errors.NewStorageError("[clearLockedOnRecordsMulti] failed to clear creating on %d master records", len(masterRecords), err))
		}

		for i, br := range masterRecords {
			recErr := br.BatchRec().Err

			// A FILTERED_OUT master has no `creating` bin to delete, or a create-first attempt owns it.
			var aErr *aerospike.AerospikeError
			if recErr == nil || (errors.As(recErr, &aErr) && aErr != nil && aErr.Matches(types.KEY_NOT_FOUND_ERROR, types.FILTERED_OUT)) {
				continue
			}

			failed = append(failed, failedClear{txID: items[masterItems[i]].txID, idx: 0, cause: recErr})
		}
	}

	errs := otherErrs
	if len(failed) > 0 {
		errs = append([]error{s.failedClearsError(failed)}, otherErrs...)
	}

	if len(errs) == 0 {
		return nil
	}

	return errors.Join(errs...)
}

// readOwnership reads the attempt token of each extra record of every item that has extra records,
// and then each item's master. It reports by item whether a create-first attempt owns the master:
// creating with an attempt token or a rollback mark. A master that is missing, or a master or extra
// record that cannot be read, counts as owned, so the pages stay closed; a failed read is returned.
// pageTokens holds, by item and page, the token each extra record held, nil for none: the write that
// opens a page is filtered on it (attemptFilter). The pages are read before the master, so a master
// read as not owned vouches for the pages as read: an attempt that wrote a page after its read owns
// the master by the time the master is read, or its page fails the filter of the write. The reads
// are sent in batches that stop at the first failure or when ctx ends, and then every item is owned.
func (s *Store) readOwnership(ctx context.Context, items []lockClearItem, recordKey func(*chainhash.Hash, uint32) (*aerospike.Key, error)) ([]bool, [][][]byte, error) {
	owned := make([]bool, len(items))
	pageTokens := make([][][]byte, len(items))

	type readRef struct {
		item int
		idx  uint32
	}

	var (
		pages, masters       []aerospike.BatchRecordIfc
		pageRefs, masterRefs []readRef
	)

	for n, it := range items {
		if it.childCount <= 0 {
			continue
		}

		pageTokens[n] = make([][]byte, it.childCount)

		for i := uint32(0); i <= uint32(it.childCount); i++ { // nolint:gosec
			key, err := recordKey(it.txID, i)
			if err != nil {
				for m := range owned {
					owned[m] = true
				}

				return owned, pageTokens, err
			}

			if i == 0 {
				masters = append(masters, aerospike.NewBatchRead(aerospike.NewBatchReadPolicy(), key,
					[]string{fields.Creating.String(), fields.Attempt.String(), fields.RollingBack.String()}))
				masterRefs = append(masterRefs, readRef{item: n})

				continue
			}

			pages = append(pages, aerospike.NewBatchRead(aerospike.NewBatchReadPolicy(), key, []string{fields.Attempt.String()}))
			pageRefs = append(pageRefs, readRef{item: n, idx: i})
		}
	}

	if len(masters) == 0 {
		return owned, pageTokens, nil
	}

	var (
		readFailed int
		firstErr   error
	)

	// read runs one batch and hands each record that came back to use; a record that failed marks
	// its item owned.
	read := func(records []aerospike.BatchRecordIfc, refs []readRef, use func(readRef, *aerospike.BatchRecord)) error {
		if err := s.batchOperateInChunks(ctx, records, true); err != nil {
			for m := range owned {
				owned[m] = true
			}

			return errors.NewStorageError("[clearLockedOnRecordsMulti] failed to read the masters and extra records of %d transactions", len(masters), err)
		}

		for i, record := range records {
			br := record.BatchRec()

			switch {
			case br.Err != nil && isKeyNotFound(br.Err), br.Err == nil && br.Record == nil:
				use(refs[i], nil)
			case br.Err != nil:
				owned[refs[i].item] = true

				readFailed++

				if firstErr == nil {
					firstErr = br.Err
				}
			default:
				use(refs[i], br)
			}
		}

		return nil
	}

	if len(pages) > 0 {
		// A missing page keeps no token, and its write comes back KEY_NOT_FOUND as before.
		if err := read(pages, pageRefs, func(ref readRef, br *aerospike.BatchRecord) {
			if br == nil {
				return
			}

			if token, _ := br.Record.Bins[fields.Attempt.String()].([]byte); len(token) > 0 {
				pageTokens[ref.item][ref.idx-1] = token
			}
		}); err != nil {
			return owned, pageTokens, err
		}
	}

	if err := read(masters, masterRefs, func(ref readRef, br *aerospike.BatchRecord) {
		// A missing master vouches for no page.
		if br == nil {
			owned[ref.item] = true

			return
		}

		bins := br.Record.Bins
		if bins[fields.Creating.String()] != nil && (bins[fields.Attempt.String()] != nil || bins[fields.RollingBack.String()] != nil) {
			owned[ref.item] = true
		}
	}); err != nil {
		return owned, pageTokens, err
	}

	if readFailed > 0 {
		// One error for all of them: the error of a setMined prints a bounded chain, and the
		// failures of the clear that follows must still show in it.
		return owned, pageTokens, errors.NewStorageError("[clearLockedOnRecordsMulti] failed to read %d masters and extra records, whose pages keep creating", readFailed, firstErr)
	}

	return owned, pageTokens, nil
}

// failedClear is one record whose clear came back with an error.
type failedClear struct {
	txID  *chainhash.Hash
	idx   uint32
	cause error
}

const (
	// maxClearRangesPerPiece bounds the record ranges one piece of a clear
	// error names, so a transaction with scattered failures is split up.
	maxClearRangesPerPiece = 50
	// maxClearErrorBytes bounds the record names a clear error, or one warning
	// line of its overflow, carries: pieces stop once the next would pass it.
	// The message's fixed text comes on top.
	maxClearErrorBytes = 16 << 10
)

// failedClearsError names the failed records in one message. Each piece names
// one transaction, up to maxClearRangesPerPiece record ranges and their result
// code. Error() prints at most 20 links of a chain, so a link per record would
// lose names once a caller joins other errors in front. The error carries
// pieces until the next would pass maxClearErrorBytes; the rest are logged as
// warnings in lines of the same budget, so every failed record is named somewhere.
func (s *Store) failedClearsError(failed []failedClear) error {
	type reasonIdxs struct {
		reason string
		idxs   []uint32
	}

	var order []*chainhash.Hash

	byTx := make(map[chainhash.Hash][]*reasonIdxs)

	for _, f := range failed {
		groups, seen := byTx[*f.txID]
		if !seen {
			order = append(order, f.txID)
		}

		reason := clearFailureReason(f.cause)

		var group *reasonIdxs

		for _, g := range groups {
			if g.reason == reason {
				group = g
				break
			}
		}

		if group == nil {
			group = &reasonIdxs{reason: reason}
			byTx[*f.txID] = append(groups, group)
		}

		group.idxs = append(group.idxs, f.idx)
	}

	var pieces []string

	for _, txID := range order {
		for _, g := range byTx[*txID] {
			ranges := indexRanges(g.idxs)
			for start := 0; start < len(ranges); start += maxClearRangesPerPiece {
				end := min(start+maxClearRangesPerPiece, len(ranges))
				pieces = append(pieces, txID.String()+" records "+strings.Join(ranges[start:end], ",")+" ("+g.reason+")")
			}
		}
	}

	// A transaction listed twice fails the same record twice; count it once.
	records := make(map[failedClearKey]struct{}, len(failed))
	for _, f := range failed {
		records[failedClearKey{txID: *f.txID, idx: f.idx}] = struct{}{}
	}

	named, rest := packClearPieces(pieces)
	if len(rest) == 0 {
		return errors.NewStorageError("[clearLockedOnRecordsMulti] failed to clear %d records: %s", len(records), named)
	}

	omitted := len(rest)

	for len(rest) > 0 {
		var line string

		line, rest = packClearPieces(rest)
		s.logger.Warnf("[clearLockedOnRecordsMulti] failed clears not named in the returned error: %s", line)
	}

	return errors.NewStorageError("[clearLockedOnRecordsMulti] failed to clear %d records: %s; and %d more pieces, logged as warnings", len(records), named, omitted)
}

// failedClearKey is one record of one transaction.
type failedClearKey struct {
	txID chainhash.Hash
	idx  uint32
}

// packClearPieces joins pieces until the next one would pass maxClearErrorBytes,
// always taking at least one, and returns the pieces it did not take.
func packClearPieces(pieces []string) (string, []string) {
	if len(pieces) == 0 {
		return "", nil
	}

	size := len(pieces[0])
	n := 1

	for n < len(pieces) && size+2+len(pieces[n]) <= maxClearErrorBytes {
		size += 2 + len(pieces[n])
		n++
	}

	return strings.Join(pieces[:n], "; "), pieces[n:]
}

// maxMissingWarnings bounds the per-transaction warning lines one clear logs
// for missing extra records; the rest share one more line.
const maxMissingWarnings = 10

// warnMissingExtraRecords logs one line for each of the first
// maxMissingWarnings transactions whose master keeps `creating` because extra
// records are missing, naming at most maxClearRangesPerPiece record ranges.
// Further transactions share one line that names txids up to
// maxClearErrorBytes and counts the rest.
func (s *Store) warnMissingExtraRecords(items []lockClearItem, missing map[int][]uint32) {
	logged := 0

	for n := range items {
		idxs, ok := missing[n]
		if !ok {
			continue
		}

		if logged == maxMissingWarnings {
			var rest []string

			for m := n; m < len(items); m++ {
				if _, ok := missing[m]; ok {
					rest = append(rest, items[m].txID.String())
				}
			}

			named, unnamed := packClearPieces(rest)
			s.logger.Warnf("[clearLockedOnRecordsMulti] %d more transactions have missing extra records and keep creating on their master: %s (and %d not named)", len(rest), named, len(unnamed))

			return
		}

		ranges := indexRanges(idxs)
		more := ""

		if len(ranges) > maxClearRangesPerPiece {
			more = " and " + strconv.Itoa(len(ranges)-maxClearRangesPerPiece) + " more ranges"
			ranges = ranges[:maxClearRangesPerPiece]
		}

		s.logger.Warnf("[clearLockedOnRecordsMulti][%s] extra records %s%s are missing, so the master keeps its creating bin", items[n].txID.String(), strings.Join(ranges, ","), more)
		logged++
	}
}

// indexRanges writes ascending record indexes as ranges: 1-3 and 5. A
// repeated index is named once.
func indexRanges(idxs []uint32) []string {
	sorted := slices.Clone(idxs)
	slices.Sort(sorted)
	sorted = slices.Compact(sorted)

	var ranges []string

	for i := 0; i < len(sorted); {
		j := i
		for j+1 < len(sorted) && sorted[j+1] == sorted[j]+1 {
			j++
		}

		r := strconv.FormatUint(uint64(sorted[i]), 10)
		if j > i {
			r += "-" + strconv.FormatUint(uint64(sorted[j]), 10)
		}

		ranges = append(ranges, r)
		i = j + 1
	}

	return ranges
}

// maxClearReasonBytes bounds the error text a piece carries for a failure that
// is not an Aerospike error.
const maxClearReasonBytes = 256

// clearFailureReason is the Aerospike result code of a failed clear, or the
// first maxClearReasonBytes of the error text when it is not an Aerospike error.
func clearFailureReason(err error) string {
	var aErr *aerospike.AerospikeError
	if errors.As(err, &aErr) && aErr != nil {
		return "ResultCode: " + aErr.ResultCode.String()
	}

	text := strings.ReplaceAll(err.Error(), "\n", " ")
	if len(text) > maxClearReasonBytes {
		// Drop a rune the cut splits, so the reason stays valid UTF-8.
		return strings.ToValidUTF8(text[:maxClearReasonBytes], "") + "..."
	}

	return text
}

// rollForwardCreatingBeforeSetMined completes any still-"creating" record among the
// to-be-mined hashes BEFORE setMined can clear the creating/unminedSince selectors the
// pruner sweeper relies on. setMined clears unminedSince on the longest chain, and the
// native write path's handling of the creating bin is unknown, so once a write has run a
// mid-flight record may never be found again — a tx whose inputs were never spent would be
// mined and finalized, its parents' outputs left permanently unspent (the #1214 shape). Running the roll-forward first, and FAILING CLOSED on any
// record it cannot complete, keeps every crash point safe: before finalize the selectors
// are intact and the sweeper still finds the record; after finalize the record is a
// correctly-finalized unmined tx and the next block-validation pass re-runs setMined.
//
// The pre-flight does per-tx work only for the few records that are actually mid-flight:
// creating records are rare and transient. Its fixed cost is one batch read of the creating
// state of every hash of the call, before the write. It pays that on every call, whatever
// utxostore_useCreateFirstOrder says, because the healers are not gated on the setting. The
// read is not negligible beside the mined write itself, most of all on the Lua write path;
// BenchmarkSetMinedMulti measures the whole call.
//
// The pre-flight clears `creating` of the records with no attempt token in order, on the extra
// records first and on the master last (clearCreatingWithoutAttempt), so a master without the bin
// is a complete transaction. If an extra record cannot be cleared the call returns a storage error
// before the mined write, and the retry repeats the clear. An extra record that is missing is not an
// error, because a retry of setMined never writes it: the master keeps the bin, the mined write goes
// on, and a repeat of Create writes the record and clears the bin.
func (s *Store) rollForwardCreatingBeforeSetMined(ctx context.Context, hashes []*chainhash.Hash, minedBlockInfo utxo.MinedBlockInfo) error {
	_, err := s.rollForwardCreatingRecords(ctx, hashes, minedBlockInfo.BlockHeight, false, minedBlockInfo.OnLongestChain)

	return err
}

// rollForwardCreatingRecords is the pre-flight rule for any write that clears unminedSince of a
// transaction that is mined: it completes the creating records among hashes. With tolerant false it
// stops at the first record it cannot complete and returns that error. With tolerant true it goes on,
// and returns the error of each record it could not complete, by hash, so the caller leaves those
// records as they are and still handles the rest. A record whose state could not be read is one of
// them: it is not known to be complete. An error that is not about one record, a failed clear of the
// tokenless records, is returned as the second result in both modes.
//
// The read of the creating state covers every hash, so it is as wide as the write it comes before.
// It runs in batches of utxostore_maxMinedBatchSize on up to utxostore_maxMinedRoutines workers, and
// reads three bins into records that are reused from batch to batch (readCreatingRecords). Only the
// records it finds creating, which are few, cost a read of their own.
//
// blockHeight is the height the caller names for the roll-forward: the height of the block that is
// being marked mined, or the tip of the store. It is the least a record is rolled forward at. A
// record that carries the height of a block it is in is rolled forward at that height when it is
// higher, so that a tip that lags the block does not make a mature coinbase parent look immature
// or stamp a parent for deletion too early.
//
// onLongestChain says that the caller is marking the transactions as mined on the longest chain. A
// creating record among them is then the record of a transaction that is in a best-chain block. It
// is stamped with the markOwed bin before it is rolled forward (stampMarkOwed), so that no rollback
// can claim it from then on and the sweep does not announce it to block assembly: a record that
// this call cannot complete is left for the sweep, and a rollback of it would free outputs that a
// mined transaction spent. A stamp that fails stops the call before any roll-forward: the error of
// the stamp is returned, or with tolerant true it is the error of every creating record. A
// roll-forward never completes a stamped record as conflicting (utxo.RollForwardCreating).
//
// The records with no attempt token are cleared on every record of the transaction, the extra
// records first and the master last (clearCreatingWithoutAttempt).
func (s *Store) rollForwardCreatingRecords(ctx context.Context, hashes []*chainhash.Hash, blockHeight uint32, tolerant, onLongestChain bool) (map[chainhash.Hash]error, error) {
	failed := make(map[chainhash.Hash]error)

	creating, unread := s.readCreatingRecords(ctx, hashes)

	for hash, readErr := range unread {
		// A read that failed is a fault of this node's store, so it gets the storage code that keeps
		// the block for a retry: a raw Aerospike error has no code of its own.
		wrapped := errors.NewStorageError("[setMined] create-first pre-flight: read of the creating state of %s failed", hash.String(), readErr)

		if !tolerant {
			return failed, wrapped
		}

		failed[hash] = wrapped
	}

	var (
		legacy    []*chainhash.Hash
		tentative []*creatingRecord
	)

	for i := range creating {
		rec := &creating[i]

		// A creating record with no attempt token was not written by a create-first attempt. It
		// is a record whose clearCreatingFlag failed, and the write that made it did not defer
		// the spend of its inputs. There is nothing to roll forward: mining clears the bin.
		if len(rec.attempt) == 0 && !rec.rollingBack {
			legacy = append(legacy, &rec.hash)

			continue
		}

		tentative = append(tentative, rec)
	}

	if onLongestChain {
		if stampErr := s.stampMarkOwed(tentative); stampErr != nil {
			// A record that is not stamped is open to a rollback, and a roll-forward that finds one
			// of its inputs taken would complete it as conflicting. Neither may happen to a
			// transaction of the longest chain, so no record is rolled forward without the stamp.
			s.logger.Errorf("[setMined] create-first pre-flight: the creating records of transactions on the longest chain could not be stamped, so they are not rolled forward: %v", stampErr)

			if !tolerant {
				return failed, stampErr
			}

			for _, rec := range tentative {
				failed[rec.hash] = stampErr
			}

			return failed, s.clearCreatingWithoutAttempt(ctx, legacy)
		}
	}

	for _, rec := range tentative {
		if rfErr := s.rollForwardCreatingRecord(ctx, rec, blockHeight); rfErr != nil {
			if !tolerant {
				return failed, rfErr
			}

			failed[rec.hash] = rfErr
		}
	}

	return failed, s.clearCreatingWithoutAttempt(ctx, legacy)
}

// creatingRecord is a master record that the pre-flight read found with the creating bin.
type creatingRecord struct {
	hash        chainhash.Hash
	attempt     []byte
	rollingBack bool
}

// creatingReadBins are the bins the pre-flight reads from every record.
var creatingReadBins = []string{fields.Creating.String(), fields.RollingBack.String(), fields.Attempt.String()}

// readCreatingRecords reads the creating state of every hash and returns the records that carry the
// creating bin, and the error of each hash whose state it could not read. A record that does not
// exist is neither: there is nothing to roll forward. A read that fails for one batch fails only the
// hashes of that batch, and the other batches are still read.
//
// The hashes are divided over the workers as the mark divides them, and each worker reads its share
// in sequential batches through one set of slots, so a transaction costs no key, batch record or
// metadata allocation of its own (see longestChainSlots).
func (s *Store) readCreatingRecords(ctx context.Context, hashes []*chainhash.Hash) ([]creatingRecord, map[chainhash.Hash]error) {
	if len(hashes) == 0 {
		return nil, nil
	}

	batchSize := max(s.settings.UtxoStore.MaxMinedBatchSize, 1)
	numChunks := (len(hashes) + batchSize - 1) / batchSize
	numWorkers := max(min(s.settings.UtxoStore.MaxMinedRoutines, numChunks), 1)
	rangeSize := (len(hashes) + numWorkers - 1) / numWorkers

	batchPolicy := util.GetAerospikeBatchPolicy(s.settings)
	readPolicy := aerospike.NewBatchReadPolicy()

	var (
		mu       sync.Mutex
		creating []creatingRecord
		unread   map[chainhash.Hash]error
		wg       sync.WaitGroup
	)

	noteUnread := func(batch []chainhash.Hash, err error) {
		mu.Lock()
		defer mu.Unlock()

		if unread == nil {
			unread = make(map[chainhash.Hash]error)
		}

		for _, h := range batch {
			unread[h] = err
		}
	}

	for w := 0; w < numWorkers && w*rangeSize < len(hashes); w++ {
		workerHashes := hashes[w*rangeSize : min((w+1)*rangeSize, len(hashes))]

		wg.Add(1)

		go func() {
			defer wg.Done()

			slots := newBatchReadSlots(min(batchSize, len(workerHashes)), readPolicy, creatingReadBins)

			for start := 0; start < len(workerHashes); start += batchSize {
				chunk := workerHashes[start:min(start+batchSize, len(workerHashes))]

				n := 0

				for _, h := range chunk {
					if h == nil {
						continue
					}

					if err := slots.set(n, h, s.namespace, s.setName); err != nil {
						noteUnread([]chainhash.Hash{*h}, err)

						continue
					}

					n++
				}

				if n == 0 {
					continue
				}

				// slots.hashes is overwritten by the next batch, so what leaves this one is copied.
				if err := ctx.Err(); err != nil {
					noteUnread(append([]chainhash.Hash(nil), slots.hashes[:n]...), err)

					continue
				}

				if err := s.batchOperate(batchPolicy, slots.records[:n]); err != nil {
					noteUnread(append([]chainhash.Hash(nil), slots.hashes[:n]...), err)

					continue
				}

				for j, record := range slots.records[:n] {
					br := record.BatchRec()

					if br.Err != nil {
						if !isKeyNotFound(br.Err) {
							noteUnread([]chainhash.Hash{slots.hashes[j]}, br.Err)
						}

						continue
					}

					if br.Record == nil {
						continue
					}

					if _, isCreating := br.Record.Bins[fields.Creating.String()]; !isCreating {
						continue
					}

					rec := creatingRecord{hash: slots.hashes[j]}
					rec.attempt, _ = br.Record.Bins[fields.Attempt.String()].([]byte)
					rec.rollingBack, _ = br.Record.Bins[fields.RollingBack.String()].(bool)

					mu.Lock()
					creating = append(creating, rec)
					mu.Unlock()
				}
			}
		}()
	}

	wg.Wait()

	return creating, unread
}

// rollForwardCreatingRecord completes one creating record that a create-first attempt wrote: it
// reads the transaction and rolls it forward (re-spend and finalize). It returns nil for a record
// that has been completed or is gone since the batch read, and for one that the roll-forward
// completed as conflicting (utxo.IsEndedConflicting): that record is final, and the write that
// follows applies to it as to any final record. The roll-forward completes no record as conflicting
// that carries the markOwed stamp or a block ID, so that answer comes only for a block off the
// longest chain. For a stamped record the roll-forward returns a retryable error and the record
// stays creating.
func (s *Store) rollForwardCreatingRecord(ctx context.Context, rec *creatingRecord, blockHeight uint32) error {
	md, err := s.Get(ctx, &rec.hash, fields.Tx, fields.Creating, fields.RollingBack, fields.Attempt, fields.BlockIDs, fields.BlockHeights)
	if err != nil {
		if errors.Is(err, errors.ErrTxNotFound) {
			return nil
		}

		// A get that failed is a fault of this node's store, as a failed read of the creating state is.
		return errors.NewStorageError("[setMined] create-first pre-flight: get tx %s failed", rec.hash.String(), err)
	}

	if !md.Creating {
		return nil // finalized between the batch read and this get
	}

	if md.RollingBack {
		// Its owner is undoing it, and the hold it leaves carries no transaction at all, so it
		// must not be completed or mined against. Fail closed: the block is retried once the
		// rollback completes or the hold expires, so the error is a storage error.
		return errors.NewStorageError("[setMined] create-first pre-flight: tx %s is rolling back", rec.hash.String())
	}

	if md.Tx == nil {
		// The same read says the record is creating, so it is not final: it holds no transaction to
		// complete it from. Fail closed, as for any creating record that cannot be rolled forward.
		return errors.NewStorageError("[setMined] create-first pre-flight: tx %s is creating and its record holds no transaction", rec.hash.String())
	}

	height := blockHeight

	for _, minedAt := range md.BlockHeights {
		height = max(height, minedAt)
	}

	// WithIgnoreLocked: a mined tx's parents may still be locked (e.g. their own
	// create-first tentative lock); the roll-forward completes an already-committed
	// spend, so a locked parent must not fail-close setMined for the whole block.
	if _, _, err := utxo.RollForwardCreating(ctx, s.logger, s, md.Tx, md.Attempt, height, utxo.WithIgnoreLocked(true)); err != nil && !utxo.IsEndedConflicting(err) {
		return errors.NewProcessingError("[setMined] create-first pre-flight: roll-forward of %s failed", rec.hash.String(), err)
	}

	return nil
}

// stampMarkOwed sets the markOwed bin on the creating records of transactions that are in a block of
// the longest chain, before the pre-flight rolls them forward. BeginCreateFirstRollback refuses a
// master that carries the bin, and both are single-record writes on the master, so the server
// orders them: from the stamp on no rollback begins. A record whose rollback began first is not
// stamped, because that rollback cannot be stopped, and neither is one that has been completed
// since the read. The bin is inert on a record that is no longer creating.
func (s *Store) stampMarkOwed(records []*creatingRecord) error {
	if len(records) == 0 {
		return nil
	}

	writePolicy := util.GetAerospikeBatchWritePolicy(s.settings)
	writePolicy.RecordExistsAction = aerospike.UPDATE_ONLY
	writePolicy.FilterExpression = aerospike.ExpAnd(
		aerospike.ExpBinExists(fields.Creating.String()),
		aerospike.ExpNot(aerospike.ExpBinExists(fields.RollingBack.String())),
	)

	stampOp := aerospike.PutOp(aerospike.NewBin(fields.MarkOwed.String(), true))
	batchPolicy := util.GetAerospikeBatchPolicy(s.settings)
	batchSize := max(s.settings.UtxoStore.MaxMinedBatchSize, 1)

	for start := 0; start < len(records); start += batchSize {
		chunk := records[start:min(start+batchSize, len(records))]
		writes := make([]aerospike.BatchRecordIfc, 0, len(chunk))

		for _, rec := range chunk {
			key, err := aerospike.NewKey(s.namespace, s.setName, rec.hash[:])
			if err != nil {
				return errors.NewProcessingError("[setMined] failed to create key for %s", rec.hash.String(), err)
			}

			writes = append(writes, aerospike.NewBatchWrite(writePolicy, key, stampOp))
		}

		if err := s.batchOperate(batchPolicy, writes); err != nil {
			return errors.NewStorageError("[setMined] failed to stamp %d creating records as owed the longest-chain mark", len(chunk), err)
		}

		for i, write := range writes {
			recErr := write.BatchRec().Err
			if recErr == nil || isKeyNotFound(recErr) || isFilteredOut(recErr) {
				continue
			}

			return errors.NewStorageError("[setMined] failed to stamp %s as owed the longest-chain mark", chunk[i].hash.String(), recErr)
		}
	}

	return nil
}

// clearCreatingWithoutAttempt deletes the creating bin from every record of the transactions whose
// master carries no attempt token and is not rolling back. The setMined writes cleared this bin on
// every master before create-first existed, and they no longer do, because they cannot tell such a
// record from a tentative one. A master without the bin marks its transaction complete, so the extra
// records are cleared first and the master last, and the master keeps the bin when an extra record
// failed or is missing (clearLockedOnRecordsMulti). The filter on the master tells the records
// apart on the server, so a record that a create-first attempt owns is never cleared here.
//
// The mined write has not run yet, and the longest-chain mark is not a mine, so this clear touches
// neither the locked flag nor the delete-at height of the extra records.
//
// A transaction whose master lost the bin since the pre-flight read goes through the clear too, when
// it still has extra records: a complete master with a creating extra record is the state this clear
// prevents. Its master is not written, and an extra record that a create-first attempt owns stays
// closed (readOwnership). With no hashes the call returns at once, so a call with nothing creating
// makes no round trip. A read error on one master does not stop the clear of the others, but when a
// whole read batch fails, or ctx ends, nothing is cleared after that point. Every error is a storage
// error, so the caller keeps the block for a retry.
func (s *Store) clearCreatingWithoutAttempt(ctx context.Context, hashes []*chainhash.Hash) error {
	if len(hashes) == 0 {
		return nil
	}

	txIDs := make([]chainhash.Hash, len(hashes))
	for i, h := range hashes {
		txIDs[i] = *h
	}

	items, err := s.readExtraRecordCounts(ctx, txIDs)

	for i := range items {
		items[i].keepLocked = true
		items[i].dah = pageDAH{}
	}

	if clearErr := s.clearLockedOnRecordsMulti(ctx, items); clearErr != nil {
		if err == nil {
			err = clearErr
		} else {
			// The clear error goes first, as in applyLockClearWork.
			err = errors.Join(clearErr, err)
		}
	}

	return err
}
