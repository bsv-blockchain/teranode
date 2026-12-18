package aerospike

import (
	"context"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
)

// PreserveTransactionsWithExpressions marks transactions to be preserved from deletion
// using Aerospike batch write operations instead of Lua UDFs.
// Missing records are treated as no-ops (not errors).
//
// Prune-eligibility gate: the FilterExpression restricts the write to records that already carry
// a deleteAtHeight stamp (eligible now) or are already being preserved (preserveUntil set, so
// renewal still works). A record with neither is not fully spent, so it is not at risk of pruning
// and needs no protection; gating server-side avoids pointless writes and keeps not-fully-spent
// txs out of the preservation/expiry path. Filtered records return FILTERED_OUT, which is treated
// as a benign skip below (mirrors the Lua path's no-op).
func (s *Store) PreserveTransactionsWithExpressions(ctx context.Context, txIDs []chainhash.Hash, preserveUntilHeight uint32) error {
	batchPolicy := util.GetAerospikeBatchPolicy(s.settings)

	batchWritePolicy := util.GetAerospikeBatchWritePolicy(s.settings)
	batchWritePolicy.RecordExistsAction = aerospike.UPDATE_ONLY
	batchWritePolicy.FilterExpression = aerospike.ExpOr(
		aerospike.ExpBinExists(fields.DeleteAtHeight.String()),
		aerospike.ExpBinExists(fields.PreserveUntil.String()),
	)

	ops := []*aerospike.Operation{
		aerospike.PutOp(aerospike.NewBin(fields.PreserveUntil.String(), int(preserveUntilHeight))),
		aerospike.PutOp(aerospike.NewBin(fields.DeleteAtHeight.String(), nil)),
		aerospike.AddOp(aerospike.NewBin(fields.DAHVersion.String(), 1)),
		aerospike.GetBinOp(fields.DAHVersion.String()),
		// read back, so an external master's pagination records can be followed up (below)
		aerospike.GetBinOp(fields.External.String()),
		aerospike.GetBinOp(fields.TotalExtraRecs.String()),
	}

	var (
		tally    expressionPreserveTally
		pagesErr error
	)

	err := forEachPreserveChunk(ctx, txIDs, utxo.PreserveChunkSize(s.settings), func(chunk []chainhash.Hash) error {
		chunkPagesErr, chunkErr := s.preserveChunkExpressions(ctx, chunk, batchPolicy, batchWritePolicy, ops, &tally)
		pagesErr = errors.JoinCapped(10, pagesErr, chunkPagesErr)

		return chunkErr
	})

	tally.log(s.logger, len(txIDs))

	if err != nil {
		return err
	}

	if pagesErr != nil {
		return errors.NewStorageError("[PreserveTransactions] failed to clear the deleteAtHeight of the pagination records of preserved txs", pagesErr)
	}

	return nil
}

// expressionPreserveTally adds up the expressions path's per-record outcomes across chunks, so the
// summary lines describe the whole call.
type expressionPreserveTally struct {
	preserved, keyErrors, otherErrors int
}

func (t *expressionPreserveTally) log(logger ulogger.Logger, total int) {
	if t.keyErrors > 0 {
		logger.Errorf("[PreserveTransactions] Failed to create keys for %d/%d transactions", t.keyErrors, total)
	}

	if t.otherErrors > 0 {
		logger.Errorf("[PreserveTransactions] %d errors processing %d transactions", t.otherErrors, total)
	}

	logger.Debugf("[PreserveTransactions] Successfully preserved %d out of %d transactions", t.preserved, total)
}

// preserveChunkExpressions preserves one chunk on the expressions path. err is the chunk's
// BatchOperate failure, or the records the server refused; pagesErr is a failed page follow-up for masters the chunk did preserve.
func (s *Store) preserveChunkExpressions(ctx context.Context, txIDs []chainhash.Hash, batchPolicy *aerospike.BatchPolicy,
	batchWritePolicy *aerospike.BatchWritePolicy, ops []*aerospike.Operation, tally *expressionPreserveTally) (pagesErr, err error) {
	batchRecords := make([]aerospike.BatchRecordIfc, 0, len(txIDs))
	validIndexes := make([]int, 0, len(txIDs))

	for i, txID := range txIDs {
		key, keyErr := aerospike.NewKey(s.namespace, s.setName, txID[:])
		if keyErr != nil {
			tally.keyErrors++
			continue
		}

		batchRecords = append(batchRecords, aerospike.NewBatchWrite(batchWritePolicy, key, ops...))
		validIndexes = append(validIndexes, i)
	}

	if len(batchRecords) == 0 {
		return nil, nil
	}

	if batchErr := s.batchOperate(batchPolicy, batchRecords); batchErr != nil {
		return nil, errors.NewStorageError("failed to preserve %d transactions", len(txIDs), batchErr)
	}

	var (
		aErr        *aerospike.AerospikeError
		childDAH    childDAHFollowUps
		refusedErrs []error
	)

	for j, record := range batchRecords {
		batchRec := record.BatchRec()
		if batchRec.Err != nil {
			// KEY_NOT_FOUND: missing record. FILTERED_OUT: no deleteAtHeight stamp, so not
			// prune-eligible — a deliberate skip by the eligibility gate, not an error.
			if errors.As(batchRec.Err, &aErr) &&
				(aErr.ResultCode == types.KEY_NOT_FOUND_ERROR || aErr.ResultCode == types.FILTERED_OUT) {
				continue
			}

			// A refused record is a failed preserve, as a failed batch is: the pruner skips its
			// deletion phase in every cycle whose preserve fails, so a refusal that keeps coming
			// back holds deletion back until it stops.
			s.logger.Warnf("[PreserveTransactions] Failed to preserve tx %s: %v", txIDs[validIndexes[j]].String(), batchRec.Err)
			tally.otherErrors++
			refusedErrs = append(refusedErrs, errors.NewStorageError("[PreserveTransactions][%s] the server refused the preserve", txIDs[validIndexes[j]].String(), batchRec.Err))

			continue
		}

		tally.preserved++

		state, parseErr := s.parseSetMinedState(batchRec.Record.Bins)
		if parseErr != nil {
			pagesErr = errors.JoinCapped(10, pagesErr, errors.NewProcessingError("[PreserveTransactions][%s] failed to parse the pagination record count", txIDs[validIndexes[j]].String(), parseErr))
			continue
		}

		childDAH.collectPreserved(&txIDs[validIndexes[j]], state)
	}

	// A failed page write is returned: the pruner skips its deletion phase when preservation
	// fails and selects pages by their own DAH, so a page left with its DAH would otherwise be
	// deleted in the same cycle. The follow-up is versioned and each preserve bumps the master's version, so the next run still heals it.
	applied := s.applyChildDAHFollowUps(ctx, &childDAH)

	return errors.JoinCapped(10, pagesErr, applied.unsetErr), errors.JoinCapped(10, refusedErrs...)
}
