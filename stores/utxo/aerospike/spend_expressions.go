// Package aerospike provides an Aerospike-based implementation of the UTXO store interface.
package aerospike

import (
	"context"
	"encoding/binary"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/tracing"
)

// SpendState contains the state returned from spend operations.
type SpendState struct {
	// BlockIDs is the list of block IDs this transaction is mined in
	BlockIDs []uint32
	// TotalExtraRecs is the total number of extra (pagination) records, nil for non-master records
	TotalExtraRecs *int
	// External indicates if this is an external (large) transaction
	External bool
	// OldDeleteAtHeight is the block height before modifications, nil if not set
	OldDeleteAtHeight *uint32
	// NewDeleteAtHeight is the block height after modifications, nil if not set
	NewDeleteAtHeight *uint32
	// SpentUtxos is the number of spent UTXOs after the operation
	SpentUtxos int
	// RecordUtxos is the total number of UTXOs in this record
	RecordUtxos int
	// SpentExtraRecs is the number of spent extra records
	SpentExtraRecs *int
	// DAHVersion is the master's deleteAtHeight version after the write
	DAHVersion dahVersion
	// LanePosition is the record's own lane position (util/lane), read at shadow; 0 when the record
	// has none, or the value is not a valid position.
	LanePosition uint64
}

// parseSpendState extracts the SpendState from Aerospike bins.
func (s *Store) parseSpendState(bins aerospike.BinMap) (SpendState, error) {
	state := SpendState{DAHVersion: parseDAHVersion(bins)}

	// Parse blockIDs
	if blockIDs, ok := bins[fields.BlockIDs.String()]; ok && blockIDs != nil {
		switch v := blockIDs.(type) {
		case []interface{}:
			state.BlockIDs = s.parseBlockIDsFromSlice(v)
		case []uint32:
			state.BlockIDs = v
		}
	}

	if p, ok := bins[fields.LanePosition.String()].(int); ok {
		if position := lane.FromSigned(int64(p)); lane.CheckPosition(position) == nil {
			state.LanePosition = position
		}
	}

	// Parse totalExtraRecs
	if totalExtraRecs, ok := bins[fields.TotalExtraRecs.String()]; ok && totalExtraRecs != nil {
		if v, ok := totalExtraRecs.(int); ok {
			state.TotalExtraRecs = &v
		}
	}

	// Parse external
	if external, ok := bins[fields.External.String()]; ok && external != nil {
		if v, ok := external.(bool); ok {
			state.External = v
		}
	}

	// Parse spentUtxos
	if spentUtxos, ok := bins[fields.SpentUtxos.String()]; ok && spentUtxos != nil {
		if v, ok := spentUtxos.(int); ok {
			state.SpentUtxos = v
		}
	}

	// Parse recordUtxos
	if recordUtxos, ok := bins[fields.RecordUtxos.String()]; ok && recordUtxos != nil {
		if v, ok := recordUtxos.(int); ok {
			state.RecordUtxos = v
		}
	}

	// Parse spentExtraRecs
	if spentExtraRecs, ok := bins[fields.SpentExtraRecs.String()]; ok && spentExtraRecs != nil {
		if v, ok := spentExtraRecs.(int); ok {
			state.SpentExtraRecs = &v
		}
	}

	// Parse deleteAtHeight values (old and new)
	if deleteAtHeightResults, ok := bins[fields.DeleteAtHeight.String()]; ok && deleteAtHeightResults != nil {
		switch v := deleteAtHeightResults.(type) {
		case aerospike.OpResults:
			// Batch operations return the two DAH reads (before, after) as OpResults. The result
			// used to be parsed into a throwaway struct and dropped, so the old/new DAH stayed nil
			// and the child-record DAH follow-up never ran on this path.
			tempState := &SetMinedState{}
			s.parseDAHFromSlice([]interface{}(v), tempState)
			state.OldDeleteAtHeight = tempState.OldDeleteAtHeight
			state.NewDeleteAtHeight = tempState.NewDeleteAtHeight
		case []interface{}:
			// Create temporary SetMinedState to reuse parsing logic
			tempState := &SetMinedState{}
			s.parseDAHFromSlice(v, tempState)
			state.OldDeleteAtHeight = tempState.OldDeleteAtHeight
			state.NewDeleteAtHeight = tempState.NewDeleteAtHeight
		case int:
			s.debugBareDAH()
			dah := uint32(v)
			state.OldDeleteAtHeight = &dah
			state.NewDeleteAtHeight = &dah
		}
	}

	return state, nil
}

// buildSpendFilterExpression builds the filter expression that gates a spend write.
// The returned expression evaluates true only when every precondition holds; when it
// is false the record is FILTERED_OUT and re-evaluated through the Lua UDF. It always
// returns a non-nil expression.
func (s *Store) buildSpendFilterExpression(
	offset uint32,
	utxoHash []byte,
	ignoreConflicting bool,
	ignoreLocked bool,
	currentBlockHeight uint32,
) *aerospike.Expression {
	// Get bin references
	utxosBin := aerospike.ExpListBin(fields.Utxos.String())
	conflictingBin := aerospike.ExpBoolBin(fields.Conflicting.String())
	lockedBin := aerospike.ExpBoolBin(fields.Locked.String())
	creatingBin := aerospike.ExpBoolBin(fields.Creating.String())
	spendingHeightBin := aerospike.ExpIntBin(fields.SpendingHeight.String())
	// spendableInMapBin := aerospike.ExpMapBin(fields.UtxoSpendableIn.String())

	var filterConditions []*aerospike.Expression

	// Check if UTXOs bin exists
	filterConditions = append(filterConditions, aerospike.ExpBinExists(fields.Utxos.String()))

	// Check creating flag is not true
	filterConditions = append(filterConditions,
		aerospike.ExpOr(
			aerospike.ExpNot(aerospike.ExpBinExists(fields.Creating.String())),
			aerospike.ExpNot(aerospike.ExpEq(creatingBin, aerospike.ExpBoolVal(true))),
		),
	)

	// Check conflicting if not ignored
	if !ignoreConflicting {
		filterConditions = append(filterConditions,
			aerospike.ExpOr(
				aerospike.ExpNot(aerospike.ExpBinExists(fields.Conflicting.String())),
				aerospike.ExpNot(aerospike.ExpEq(conflictingBin, aerospike.ExpBoolVal(true))),
			),
		)
	}

	// Check locked if not ignored
	if !ignoreLocked {
		filterConditions = append(filterConditions,
			aerospike.ExpOr(
				aerospike.ExpNot(aerospike.ExpBinExists(fields.Locked.String())),
				aerospike.ExpNot(aerospike.ExpEq(lockedBin, aerospike.ExpBoolVal(true))),
			),
		)
	}

	// Check coinbase maturity (spendingHeight)
	filterConditions = append(filterConditions,
		aerospike.ExpOr(
			aerospike.ExpNot(aerospike.ExpBinExists(fields.SpendingHeight.String())),
			aerospike.ExpEq(spendingHeightBin, aerospike.ExpIntVal(0)),
			aerospike.ExpLessEq(spendingHeightBin, aerospike.ExpIntVal(int64(currentBlockHeight))),
		),
	)

	// Conservative guard: filter out any record that has UtxoSpendableIn set.
	//
	// Aerospike filter expressions cannot inspect specific map values, so we cannot
	// compare currentBlockHeight against spendableIn[offset] here — only check
	// whether the map exists at all. This is strictly stricter than the SQL store
	// and the Lua UDF, both of which compare per-offset.
	//
	// The guard stays in place as defense-in-depth: a record that needs the
	// per-offset comparison must never reach ListSetOp through the expression
	// path. Filter-outs caused by this guard are retried through the Lua UDF in
	// processSpendBatchResultsExpressions, which evaluates the boundary correctly.
	filterConditions = append(filterConditions,
		aerospike.ExpNot(aerospike.ExpBinExists(fields.UtxoSpendableIn.String())),
	)

	// Check UTXO exists at offset (list size > offset)
	filterConditions = append(filterConditions,
		aerospike.ExpGreater(
			aerospike.ExpListSize(utxosBin),
			aerospike.ExpIntVal(int64(offset)),
		),
	)

	// First-seen guard: the element at offset must be exactly the unspent
	// 32-byte UTXO hash. An unspent element is the bare 32-byte hash; once
	// spent it becomes 68 bytes (hash + 36-byte spendingData), so this
	// equality is false the moment the UTXO has been spent — including by a
	// different spender in an earlier batch. Without this clause ListSetOp
	// would overwrite an already-spent element unconditionally, letting a
	// second (double-spend) spender pass the filter and silently replace the
	// first-seen spender at the store level.
	//
	// Comparing against the expected hash also confirms the element at this
	// offset is the UTXO we mean to spend, guarding against a wrong-slot
	// ListSetOp on a hash mismatch.
	//
	// A failed match returns FILTERED_OUT, which processSpendBatchResultsExpressions
	// retries through the Lua UDF — the UDF inspects the element bytes and
	// returns the correctly classified rejection (ErrSpent for a real
	// double-spend, or an idempotent success for a re-spend by the same
	// spender, which crucially does NOT re-increment spentUtxos).
	filterConditions = append(filterConditions,
		aerospike.ExpEq(
			aerospike.ExpListGetByIndex(
				aerospike.ListReturnTypeValue,
				aerospike.ExpTypeBLOB,
				aerospike.ExpIntVal(int64(offset)),
				utxosBin,
			),
			aerospike.ExpBlobVal(utxoHash),
		),
	)

	// Combine all conditions with AND
	if len(filterConditions) == 1 {
		return filterConditions[0]
	}

	return aerospike.ExpAnd(filterConditions...)
}

// buildSpendOperations creates the operations for spending a single UTXO with expressions.
func (s *Store) buildSpendOperations(
	offset uint32,
	utxoHash []byte,
	spendingData []byte,
	currentBlockHeight uint32,
	blockHeightRetention uint32,
) []*aerospike.Operation {
	ops := []*aerospike.Operation{
		// Read old values before modifications
		aerospike.GetBinOp(fields.DeleteAtHeight.String()),
		aerospike.GetBinOp(fields.External.String()),
		aerospike.GetBinOp(fields.TotalExtraRecs.String()),
		aerospike.GetBinOp(fields.SpentExtraRecs.String()),
		aerospike.GetBinOp(fields.BlockIDs.String()),
	}

	// At shadow the spend reads the record's own lane position, so the spender gets it without a read
	// of its own, as the Lua and native spends report it.
	if s.laneShadow() {
		ops = append(ops, aerospike.GetBinOp(fields.LanePosition.String()))
	}

	// Create new UTXO bytes (32-byte hash + 36-byte spending data = 68 bytes)
	newUtxo := make([]byte, 68)
	copy(newUtxo[0:32], utxoHash)
	copy(newUtxo[32:68], spendingData)

	// Update the UTXO at the specified offset
	ops = append(ops,
		aerospike.ListSetOp(fields.Utxos.String(), int(offset), newUtxo),
	)

	// Record the spend's block height in the spendHeights bin, as teranode.lua's setSpendHeight
	// does: 4 little-endian bytes at offset*4, the bin grown to cover them. A spend written without
	// its height never counts as historical (utxo.IsHistoricalSpend), so a later replay of a
	// pruned transaction that matches it would be accepted instead of refused. A re-spend that names the same spender fails the first-seen filter and is answered
	// by the Lua spend, which reports the recorded height. The resize only grows the bin; NoFail
	// keeps a bin already long enough from failing the call.
	height := make([]byte, spendHeightSize)
	binary.LittleEndian.PutUint32(height, currentBlockHeight)

	ops = append(ops,
		aerospike.BitResizeOp(aerospike.NewBitPolicy(aerospike.BitWriteFlagsNoFail), fields.SpendHeights.String(),
			(int(offset)+1)*spendHeightSize, aerospike.BitResizeFlagsGrowOnly),
		aerospike.BitSetOp(aerospike.DefaultBitPolicy(), fields.SpendHeights.String(), int(offset)*spendHeightSize*8, spendHeightSize*8, height),
	)

	// Increment spentUtxos counter
	ops = append(ops,
		aerospike.AddOp(aerospike.NewBin(fields.SpentUtxos.String(), 1)),
	)

	// Add deleteAtHeight ops if retention is enabled. The bin is not nulled first: the
	// expressions read the existing DAH (raise, never lower; clear when ineligible; leave
	// pagination records alone), matching the Lua setDeleteAtHeight.
	if blockHeightRetention > 0 {
		ops = append(ops, s.buildDeleteAtHeightOps(currentBlockHeight, blockHeightRetention, false, s.lanesDAH())...)
	}

	// Read final values after modifications
	ops = append(ops,
		aerospike.GetBinOp(fields.SpentUtxos.String()),
		aerospike.GetBinOp(fields.RecordUtxos.String()),
		aerospike.GetBinOp(fields.DeleteAtHeight.String()),
	)

	return ops
}

// SpendMultiWithExpressions processes multiple spend requests using Aerospike expressions.
// Unlike the Lua-based spendMulti which handles multiple spends per transaction in a single UDF call,
// this creates individual batch operations for each spend but executes them in a single batch.
func (s *Store) SpendMultiWithExpressions(ctx context.Context, batch []*batchSpend) {
	start := time.Now()
	_, _, deferFn := tracing.Tracer("aerospike").Start(ctx, "SpendMultiWithExpressions",
		tracing.WithHistogram(prometheusUtxoSpendBatch),
	)
	defer func() {
		prometheusUtxoSpendBatchSize.Observe(float64(len(batch)))
		deferFn()
	}()

	batchID := s.batchID.Add(1)
	s.logSpendBatchStart(batchID, len(batch))

	// Create individual batch operations for each spend
	batchRecords := make([]aerospike.BatchRecordIfc, 0, len(batch))
	spendIndex := make(map[int]*batchSpend) // Map batch record index to original spend

	aeroKeyMap := make(map[string]*aerospike.Key)
	batchRecordIdx := 0

	for _, bItem := range batch {
		key, err := s.getOrCreateAerospikeKey(bItem, s.utxoBatchSize, aeroKeyMap)
		if err != nil {
			bItem.complete(err)
			continue
		}

		if err := s.validateSpendItem(bItem); err != nil {
			bItem.complete(err)
			continue
		}

		// Calculate offset
		offset := s.calculateOffsetForOutput(bItem.spend.Vout)

		// Create filter expression for this spend
		filterExp := s.buildSpendFilterExpression(
			offset,
			bItem.spend.UTXOHash[:],
			bItem.ignoreConflicting,
			bItem.ignoreLocked,
			bItem.blockHeight,
		)

		// Create batch write policy with filter
		batchWritePolicy := aerospike.NewBatchWritePolicy()
		batchWritePolicy.FilterExpression = filterExp
		batchWritePolicy.RecordExistsAction = aerospike.UPDATE_ONLY

		// Build operations
		blockHeightRetention := s.settings.GetUtxoStoreSpentDeleteRetention()
		ops := s.buildSpendOperations(
			offset,
			bItem.spend.UTXOHash[:],
			bItem.spend.SpendingData.Bytes(),
			bItem.blockHeight,
			blockHeightRetention,
		)

		// Create batch record
		batchRecords = append(batchRecords, aerospike.NewBatchWrite(batchWritePolicy, key, ops...))
		spendIndex[batchRecordIdx] = bItem
		batchRecordIdx++
	}

	// Execute batch operation
	if len(batchRecords) == 0 {
		return
	}

	writeCtx, cancelWrite := spendWriteContext(ctx, batch)
	answered, err := s.batchOperateWithin(writeCtx, util.GetAerospikeBatchPolicy(s.settings), batchRecords)

	cancelWrite()

	if err != nil {
		// complete is CAS-guarded: items already completed above (key-creation/
		// validation failures) are no-ops here, so this safely covers every
		// remaining item without racing or double-signalling.
		for _, bItem := range batch {
			bItem.complete(errors.NewStorageError("[SPEND_BATCH_EXP] failed to batch spend", err))
		}

		if answered {
			s.recordSpendOutcome(err, takeSlots(batch))
		} else {
			s.releaseSlots(takeSlots(batch))
		}

		return
	}

	// Process results
	s.processSpendBatchResultsExpressions(ctx, batchRecords, spendIndex, batchID, start)
}

// processSpendBatchResultsExpressions processes the results from expression-based spend operations.
//
// FILTERED_OUT records are not failed in place. The expression filter contains a
// conservative guard that rejects every record with UtxoSpendableIn set, regardless
// of the per-offset spendable-height value. SQL and the Lua UDF compare per-offset
// (the freeze window is closed at start, open at stop), so the expression path is
// strictly stricter and would otherwise reject valid spends. To restore parity we
// collect FILTERED_OUT records and re-issue them through the Lua UDF, which can
// inspect the map value and apply the correct boundary check.
func (s *Store) processSpendBatchResultsExpressions(
	ctx context.Context,
	batchRecords []aerospike.BatchRecordIfc,
	spendIndex map[int]*batchSpend,
	batchID uint64,
	start time.Time,
) {
	okCount := 0
	errCount := 0
	// infraErrCount tracks only true infrastructure errors so the circuit
	// breaker does not trip on data-state results like KEY_NOT_FOUND_ERROR
	// (missing parent during catch-up) or FILTERED_OUT — issue #953.
	infraErrCount := 0

	// Collect follow-up actions. Extra-record increments are grouped by the spend's
	// block height so each tx's delete-at-height is stamped from its own spend
	// height (a single batch may aggregate spends from different blocks).
	extraRecordsByHeight := make(map[uint32][]*chainhash.Hash)
	// Child (pagination) record DAH follow-ups, last state per txid wins.
	var childDAH childDAHFollowUps

	// Records filtered out by the expression — retried through Lua before
	// completing them, so each item is still completed exactly once.
	var retryThroughLua []*batchSpend

	// Breaker slots by outcome. An item retried through Lua keeps its slot, and
	// the Lua path accounts for it.
	var successSlots, failureSlots, answerSlots, releasedSlots []breakerSlot

	for idx, batchRecord := range batchRecords {
		bItem, ok := spendIndex[idx]
		if !ok {
			continue
		}

		batchRec := batchRecord.BatchRec()

		// Handle errors
		if batchRec.Err != nil {
			var aErr *aerospike.AerospikeError
			if errors.As(batchRec.Err, &aErr) {
				if aErr.ResultCode == types.KEY_NOT_FOUND_ERROR {
					bItem.complete(errors.NewTxNotFoundError("transaction not found: %s", bItem.spend.TxID.String()))
					errCount++
					answerSlots = append(answerSlots, takeSlot(bItem))

					continue
				}

				if aErr.ResultCode == types.FILTERED_OUT {
					// The expression can't disambiguate which filter clause rejected
					// the record. Retry every FILTERED_OUT through Lua so spends
					// blocked solely by the conservative UtxoSpendableIn guard get
					// a correct decision, while genuine rejections (already-spent,
					// conflicting, locked, frozen-until-X) still surface the right
					// classified error from the Lua UDF.
					retryThroughLua = append(retryThroughLua, bItem)
					continue
				}
			}

			bItem.complete(errors.NewStorageError("spend error for %s:%d", bItem.spend.TxID.String(), bItem.spend.Vout, batchRec.Err))
			errCount++

			switch {
			case isInfrastructureFailure(batchRec.Err):
				infraErrCount++
				failureSlots = append(failureSlots, takeSlot(bItem))
			case isServerAnswer(batchRec.Err):
				answerSlots = append(answerSlots, takeSlot(bItem))
			default:
				releasedSlots = append(releasedSlots, takeSlot(bItem))
			}

			continue
		}

		// Parse successful result
		if batchRec.Record == nil || batchRec.Record.Bins == nil {
			bItem.complete(nil)
			okCount++
			successSlots = append(successSlots, takeSlot(bItem))

			continue
		}

		state, err := s.parseSpendState(batchRec.Record.Bins)
		if err != nil {
			bItem.complete(errors.NewProcessingError("failed to parse spend state", err))
			errCount++
			releasedSlots = append(releasedSlots, takeSlot(bItem))

			continue
		}

		bItem.spend.ParentLanePosition = state.LanePosition
		// At shadow the operate reads the record's bin itself, so on a master record no position is
		// an answer; with lane positions off it does not read it.
		bItem.spend.ParentHasNoLanePosition = s.laneShadow() && state.LanePosition == lane.None && s.onMasterRecord(bItem.spend.Vout)

		// Check if all UTXOs are now spent (pagination record check)
		if state.TotalExtraRecs == nil {
			// Pagination record - check if all spent
			if state.RecordUtxos > 0 && state.SpentUtxos == state.RecordUtxos {
				extraRecordsByHeight[bItem.blockHeight] = append(extraRecordsByHeight[bItem.blockHeight], bItem.spend.TxID)
			}
		} else {
			// Master record: queue the child-record DAH follow-up if the master DAH changed
			childDAH.collect(bItem.spend.TxID, SetMinedState{
				External:          state.External,
				TotalExtraRecs:    state.TotalExtraRecs,
				OldDeleteAtHeight: state.OldDeleteAtHeight,
				NewDeleteAtHeight: state.NewDeleteAtHeight,
				DAHVersion:        state.DAHVersion,
			})
		}

		bItem.complete(nil)
		okCount++
		successSlots = append(successSlots, takeSlot(bItem))
	}

	// Record circuit-breaker outcome. Only count true infrastructure errors;
	// data-state errors (KEY_NOT_FOUND_ERROR, FILTERED_OUT) take their own
	// per-record branches above and are deliberately excluded from
	// infraErrCount — issue #953. A data-state answer still proves the server
	// answered, so a probe among those items counts as a success, and a probe
	// with no usable answer gives its slot back.
	if infraErrCount > 0 {
		// A closed-admission success resets earlier failures, but the failure
		// in this batch must remain counted. Probe successes must wait until
		// after the failure, or carried successes could close half-open first.
		for _, slot := range successSlots {
			if !slot.taken {
				s.spendCircuitBreaker.RecordSuccess(slot)
				break
			}
		}
		s.spendCircuitBreaker.RecordBatchFailure(failureSlots)
		for _, slot := range successSlots {
			if slot.taken {
				s.spendCircuitBreaker.RecordSuccess(slot)
			}
		}
	} else if okCount > 0 {
		s.recordSpendSuccess(successSlots)
	}

	s.recordServerAnswer(answerSlots)

	s.releaseSlots(releasedSlots)

	prometheusUtxoMapSpend.Add(float64(okCount))
	if errCount > 0 {
		prometheusUtxoMapErrors.WithLabelValues("SpendExpressions", "ValidationFailed").Add(float64(errCount))
	}

	// Execute follow-up actions
	var postErr error

	for bh, txids := range extraRecordsByHeight {
		if err := s.IncrementSpentRecordsMulti(ctx, txids, 1, bh); err != nil {
			postErr = errors.Join(postErr, err)
		}
	}

	applied := s.applyChildDAHFollowUps(ctx, &childDAH)
	postErr = errors.JoinCapped(10, postErr, applied.unsetErr, applied.setErr)

	if postErr != nil {
		// The spends were already completed, so the caller cannot see this; count it.
		if prometheusUtxoMapErrors != nil {
			prometheusUtxoMapErrors.WithLabelValues("SpendExpressions", "ChildDAHFollowUp").Inc()
		}
		s.logger.Errorf("[SPEND_BATCH_EXP] follow-up errors: %v", postErr)
	}

	if s.settings.UtxoStore.VerboseDebug {
		s.logger.Debugf("[SPEND_BATCH_EXP] batch %d of %d spends (ok=%d, err=%d, lua_retry=%d) completed in %v",
			batchID, len(spendIndex), okCount, errCount, len(retryThroughLua), time.Since(start))
	}

	// Dispatch FILTERED_OUT records to the Lua UDF for a correct decision. The Lua
	// path checks UtxoSpendableIn per-offset and returns the precise rejection
	// reason for records that genuinely cannot be spent. Each item is still
	// uncompleted at this point — Lua's dispatch completes it exactly once.
	//
	// This is a single additional batched Lua call per expression batch — its
	// cost is independent of how many records were filtered out, but it is only
	// paid when at least one record needed re-evaluation.
	if len(retryThroughLua) > 0 {
		prometheusUtxoSpendExpressionLuaRetry.Inc()
		prometheusUtxoSpendExpressionLuaRetryN.Add(float64(len(retryThroughLua)))

		s.executeLuaSpendBatch(retryThroughLua)
	}
}
