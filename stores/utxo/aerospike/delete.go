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
//   - totalUtxos: Total number of UTXOs
//   - recordUtxos: Number of UTXOs in this record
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
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
)

// Delete removes a transaction and its associated UTXOs from the store.
// If the transaction doesn't exist, the operation is considered successful.
//
// The operation:
//   - Removes the main transaction record
//   - Does not cascade to external storage
//   - Does not affect pagination records
//
// Note: This is a partial deletion that only removes the main transaction record.
// For complete cleanup, additional steps may be needed:
//   - Remove external transaction data (.tx file)
//   - Remove external output data (.outputs file)
//   - Remove pagination records
//   - Clean up cross-references
//
// Parameters:
//   - ctx: Context for cancellation (currently unused)
//   - hash: Transaction hash to delete
//
// Returns:
//   - nil if deletion successful or record not found
//   - error if deletion fails for other reasons
//
// Examples:
//
//	// Delete a transaction
//	err := store.Delete(ctx, txHash)
//	if err != nil {
//	    if errors.Is(err, aerospike.ErrKeyNotFound) {
//	        // Handle not found case
//	    } else {
//	        // Handle other errors
//	    }
//	}
//
// Metrics:
//   - prometheusUtxoMapDelete: Incremented on successful deletion
//   - prometheusUtxoMapErrors: Incremented on deletion errors
func (s *Store) Delete(_ context.Context, hash *chainhash.Hash) error {
	policy := util.GetAerospikeWritePolicy(s.settings, 0)

	key, err := aerospike.NewKey(s.namespace, s.setName, hash[:])
	if err != nil {
		return errors.NewProcessingError("error in aerospike NewKey", err)
	}

	_, err = s.client.Delete(policy, key)
	if err != nil {
		// if the key is not found, we don't need to delete, it's not there anyway
		if errors.Is(err, aerospike.ErrKeyNotFound) {
			return nil
		}

		if e, ok := err.(*aerospike.AerospikeError); ok {
			prometheusUtxoMapErrors.WithLabelValues("Delete", e.ResultCode.String()).Inc()
		} else {
			prometheusUtxoMapErrors.WithLabelValues("Delete", "unknown").Inc()
		}

		return errors.NewStorageError("error in aerospike delete key", err)
	}

	prometheusUtxoMapDelete.Inc()

	return nil
}

// deleteCompleteChildAttempts and deleteCompleteChildBackoff bound the retry of
// the pagination-child pass. The master is already gone by then, so a failure
// here leaves orphan children that no later DeleteComplete can enumerate — the
// retry is the only in-band chance to finish the job. It shares the caller's
// budget (validator_shedUnwindTimeout on the shed path), so the wait selects on
// ctx.Done() rather than sleeping blind.
const (
	deleteCompleteChildAttempts = 2
	deleteCompleteChildBackoff  = 5 * time.Millisecond
)

// DeleteComplete removes a transaction and all of its associated records: the
// master record, every pagination (child) record counted by TotalExtraRecs, and
// any external blob(s) (.tx and .outputs). Delete only removes the master record
// (a partial deletion — see Delete), which leaves the pagination records of a
// paginated transaction behind with locked=true; a descendant spending a
// high-numbered output then addresses a surviving locked record and gets
// TX_LOCKED. On success DeleteComplete leaves nothing behind, so a descendant of
// any output gets the clean missing-parent answer instead. What a FAILED cascade
// can leave is described under the ordering section below.
//
// It is idempotent in the sense a caller needs: an absent master (ErrKeyNotFound),
// absent child records and absent blobs are all treated as success, so a retry
// never errors on work an earlier attempt already did. It is not a repair — once
// the master is gone the child count is gone with it, so a retry returns nil at
// the master read without reaching any orphan child or blob a failed cascade left
// behind.
//
// At utxostore_laneMigration lanes it refuses a transaction with a spent output,
// and leaves it in place (keepsSpentRecords). A spend of a pagination record's
// output that lands after that record is read and before the master delete is not
// seen.
//
// Ordering and failure semantics: the MASTER record is deleted FIRST, then the
// pagination children, then the blob(s). The master is the only record that can
// be read back by Get, enumerated by the unmined iterator or lifted into a mining
// template, so it is the first thing that must go — and it is the record
// verifyRecordDeleted reads, so a failure of this first step leaves the whole
// transaction intact (present, Locked, inputs spent), which the shed unwind then
// treats exactly as it always did: fail closed, unmined reload as the backstop.
//
// A failure AFTER the master is gone leaves orphan pagination children, and
// possibly an external blob. The CHILDREN are locked, therefore unspendable, and
// they are no longer enumerable, because the child count lived on the master —
// which is why the child pass is retried here (deleteCompleteChildAttempts)
// rather than left to a later DeleteComplete, whose master read would return nil
// immediately. A surviving BLOB is neither: it has no lock bin and carries no
// UTXO semantics, so it is inert residue either way (see step 3 below for what a
// later create does with it).
//
// That unspendability has a price, and it falls on the descendant rather than on
// this node's consensus view. A spend of an output that lived on an orphan
// addresses that orphan directly (CalculateKeySource over the vout and
// utxostore_utxoBatchSize) and is answered TX_LOCKED, which the validator
// classifies as retryable, so the descendant burns the whole
// validator_txlocked_maxRetries ladder — four validation attempts and 70ms of
// backoff at the default of 3 — before giving up. A spend of an output that lived
// on the master, which really is gone, gets the missing-parent answer at once. So
// after a failed cascade the same parent gives two different rejection reasons
// depending on which output is spent, until the orphans are adopted. That is the
// cost side of "unreachable residue over wrongly reachable residue", and it is
// bounded: both answers map to the same gRPC status, and the ladder is capped.
//
// A later create of the same txid adopts the CHILDREN: it writes every record
// CREATE_ONLY, so the master is recreated, the surviving children report
// KEY_EXISTS, and the unmined reload's SetLocked then clears their stale locked
// bin.
//
// The order children-first was rejected: every failure it can take leaves a
// master whose outputs live on records that no longer exist — a transaction this
// node will mine and then answer TX_NOT_FOUND for on every output above
// utxostore_utxoBatchSize, with nothing in the node to recreate a pagination
// child. Unreachable residue is preferred over wrongly reachable residue.
func (s *Store) DeleteComplete(ctx context.Context, hash *chainhash.Hash) error {
	return s.deleteComplete(ctx, hash)
}

// DeleteCompleteAndUnspend runs the delete and the reversal as separate writes
// (utxo.DeleteCompleteThenUnspend): no single Aerospike write covers the record and its parents.
func (s *Store) DeleteCompleteAndUnspend(ctx context.Context, hash *chainhash.Hash, spends []*utxo.Spend, created bool) error {
	return utxo.DeleteCompleteThenUnspend(ctx, s, hash, spends, created)
}

func (s *Store) deleteComplete(ctx context.Context, hash *chainhash.Hash) error {
	// The operator's reader policy, as every other record read in this store uses
	// (get.go) and as the child pass below already does for its batch policy. The Go
	// client does not observe ctx on this call, so the policy's timeout is the only
	// bound there is — pinning the library default would give up at 1s on a cluster
	// tuned for longer reads and send the shed unwind down the "master still present"
	// arm, leaving the transaction locked with its inputs spent.
	policy := util.GetAerospikeReadPolicy(s.settings)

	key, err := aerospike.NewKey(s.namespace, s.setName, hash[:])
	if err != nil {
		return errors.NewProcessingError("error in aerospike NewKey", err)
	}

	// Read TotalExtraRecs from the master to discover how many pagination children exist.
	masterRecord, aErr := s.client.Get(policy, key, fields.TotalExtraRecs.String())
	if aErr != nil {
		// Nothing addressable is left: the child count lived on the master, so an
		// absent master means the tx never existed, the cascade completed, or it
		// failed after step 1 and left orphans this call can no longer enumerate.
		// Returning nil keeps the cascade idempotent, and a failed READ leaves the
		// record intact, which is why it is separated from the not-found case.
		if errors.Is(aErr, aerospike.ErrKeyNotFound) {
			return nil
		}

		return errors.NewStorageError("error reading master record for complete delete", aErr)
	}

	childCount := 0

	if masterRecord != nil && masterRecord.Bins != nil {
		if v, ok := masterRecord.Bins[fields.TotalExtraRecs.String()].(int); ok {
			childCount = v
		}
	}

	// The pagination records count their own spends, which the master delete's filter cannot see.
	if childCount > 0 && s.keepsSpentRecords() {
		if err := s.refuseSpentPages(ctx, hash, childCount); err != nil {
			return err
		}
	}

	// 1. Delete the master record first, so any failure from here on leaves nothing
	// that can be read back, enumerated or mined.
	if err := s.deleteMasterWithNoSpender(key, hash); err != nil {
		return err
	}

	return s.deleteCompleteTail(ctx, hash, childCount)
}

// deleteMasterWithNoSpender deletes the master record of a complete delete, and refuses while a
// spend lease on it is live. A finalize removes only the lease of its caller, so a roll-forward
// that took a lease while the record was creating, and has not released it, may still spend the
// inputs of the transaction. A delete under it would be followed by an unspend, and the spend of
// that roll-forward would then name a transaction that no longer exists. The server evaluates the
// filter inside the delete, and no lease is granted on a record that is final, so no spender can
// start after it. A refusal is an error and leaves the record in place. With keepsSpentRecords the
// filter also refuses a master that counts a spent output or a wholly spent page.
func (s *Store) deleteMasterWithNoSpender(key *aerospike.Key, hash *chainhash.Hash) error {
	policy := util.GetAerospikeWritePolicy(s.settings, 0)
	policy.FilterExpression = s.noLiveSpendLease(time.Now().Unix())
	refusal := "a spender of the transaction holds a live spend lease"

	if s.keepsSpentRecords() {
		policy.FilterExpression = aerospike.ExpAnd(policy.FilterExpression, noSpentOutput())
		refusal = "a spender of the transaction holds a live spend lease, or an output of it is spent"
	}

	_, err := s.client.Delete(policy, key)
	if err == nil {
		prometheusUtxoMapDelete.Inc()

		return nil
	}

	if errors.Is(err, aerospike.ErrKeyNotFound) {
		return nil
	}

	if isFilteredOut(err) {
		return errors.NewProcessingError("complete delete of %s refused: %s, the record is left in place", hash.String(), refusal)
	}

	if e, ok := err.(*aerospike.AerospikeError); ok {
		prometheusUtxoMapErrors.WithLabelValues("DeleteComplete", e.ResultCode.String()).Inc()
	} else {
		prometheusUtxoMapErrors.WithLabelValues("DeleteComplete", "unknown").Inc()
	}

	return errors.NewStorageError("error in aerospike delete key", err)
}

// keepsSpentRecords reports whether a complete delete refuses a record with a spent output: at
// lanes, where a transaction created again takes a new lane position and its child keeps the old one.
func (s *Store) keepsSpentRecords() bool {
	return s.settings != nil && s.settings.UtxoStore.LaneMigration.StoresReorgFiles()
}

// noSpentOutput is a filter that passes a master record counting no spent output of its own and no
// wholly spent pagination record.
func noSpentOutput() *aerospike.Expression {
	zero := func(bin fields.FieldName) *aerospike.Expression {
		return aerospike.ExpOr(
			aerospike.ExpNot(aerospike.ExpBinExists(bin.String())),
			aerospike.ExpEq(aerospike.ExpIntBin(bin.String()), aerospike.ExpIntVal(0)),
		)
	}

	return aerospike.ExpAnd(zero(fields.SpentUtxos), zero(fields.SpentExtraRecs))
}

// refuseSpentPages reads the pagination records 1..childCount, in batches of at most maxBatchKeys
// keys under ctx, and returns an error if one of them counts a spent output or cannot be read. An
// absent record holds no spend.
func (s *Store) refuseSpentPages(ctx context.Context, hash *chainhash.Hash, childCount int) error {
	batchRecords := make([]aerospike.BatchRecordIfc, 0, childCount)
	readPolicy := util.GetAerospikeBatchReadPolicy(s.settings)

	for i := uint32(1); i <= uint32(childCount); i++ { // nolint: gosec // children start at 1
		key, err := aerospike.NewKey(s.namespace, s.setName, uaerospike.CalculateKeySourceInternal(hash, i))
		if err != nil {
			return errors.NewProcessingError("error creating pagination key %d for complete delete", i, err)
		}

		batchRecords = append(batchRecords, aerospike.NewBatchRead(readPolicy, key, []string{fields.SpentUtxos.String()}))
	}

	for start := 0; start < len(batchRecords); start += maxBatchKeys {
		policy, err := s.deadlineBatchPolicy(ctx)
		if err != nil {
			return errors.NewContextCanceledError("complete delete of %s refused: no time left to read its pagination records for a spent output", hash.String(), err)
		}

		if aErr := s.batchOperate(policy, batchRecords[start:min(start+maxBatchKeys, len(batchRecords))]); aErr != nil {
			return errors.NewStorageError("complete delete of %s refused: cannot read its pagination records for a spent output", hash.String(), aErr)
		}
	}

	for _, br := range batchRecords {
		rec := br.BatchRec()

		switch {
		case rec.Err != nil && rec.Err.Matches(types.KEY_NOT_FOUND_ERROR):
			continue
		case rec.Err != nil:
			return errors.NewStorageError("complete delete of %s refused: cannot read its pagination records for a spent output", hash.String(), rec.Err)
		case rec.Record == nil && rec.ResultCode == types.KEY_NOT_FOUND_ERROR:
			continue
		case rec.Record == nil:
			return errors.NewStorageError("complete delete of %s refused: no record and no error read for one of its pagination records (result %v)", hash.String(), rec.ResultCode)
		}

		if spent, _ := rec.Record.Bins[fields.SpentUtxos.String()].(int); spent > 0 {
			return errors.NewProcessingError("complete delete of %s refused: an output of the transaction is spent, the record is left in place", hash.String())
		}
	}

	return nil
}

// deleteCompleteTail removes the pagination children and external blob(s) of a
// transaction whose master record has already been deleted.
func (s *Store) deleteCompleteTail(ctx context.Context, hash *chainhash.Hash, childCount int) error {
	// 2. Delete pagination children (records 1..childCount).
	if childCount > 0 {
		if err := s.deleteChildRecordsWithRetry(ctx, hash, childCount, nil); err != nil {
			return errors.NewStorageError("complete delete removed the master record for %s but the pagination child pass did not complete; some of the %d child record(s) it covers may survive as locked, unspendable orphans until a create of the same transaction adopts them, so a manual repair must walk records 1..%d", hash.String(), childCount, childCount, err)
		}
	}

	// 3. Delete external blob(s).
	return s.deleteExternalBlobs(ctx, hash)
}

// deleteExternalBlobs deletes the external blob(s) of a transaction. Del treats a missing blob as
// success, so this is idempotent. One attempt only — an orphan blob carries no UTXO semantics, and
// a later create of the same transaction tolerates it rather than rewriting it: the external Set
// in create.go moves on when it gets ErrBlobAlreadyExists, so the surviving blob is kept. Same
// txid means same bytes, so keeping it is harmless.
func (s *Store) deleteExternalBlobs(ctx context.Context, hash *chainhash.Hash) error {
	if s.externalStore == nil {
		return nil
	}

	if err := s.externalStore.Del(ctx, hash[:], fileformat.FileTypeTx); err != nil {
		return errors.NewStorageError("error deleting external tx blob for complete delete", err)
	}

	if err := s.externalStore.Del(ctx, hash[:], fileformat.FileTypeOutputs); err != nil {
		return errors.NewStorageError("error deleting external outputs blob for complete delete", err)
	}

	return nil
}

// deleteChildRecordsWithRetry runs deleteChildRecords up to
// deleteCompleteChildAttempts times. With no filter the master is already gone,
// so this is the last point at which the children can be found by count; the
// wait between attempts selects on ctx.Done() so the caller's budget really cuts
// it short.
func (s *Store) deleteChildRecordsWithRetry(ctx context.Context, hash *chainhash.Hash, childCount int, filter *aerospike.Expression) error {
	var lastErr error

	for attempt := 0; attempt < deleteCompleteChildAttempts; attempt++ {
		if attempt > 0 {
			timer := time.NewTimer(deleteCompleteChildBackoff)

			select {
			case <-ctx.Done():
				timer.Stop()

				return ctx.Err()
			case <-timer.C:
			}
		}

		if err := s.deleteChildRecords(ctx, hash, childCount, filter); err != nil {
			lastErr = err
			continue
		}

		return nil
	}

	return lastErr
}

// deleteChildRecords deletes the pagination records 1..childCount for a
// transaction, in batches of at most maxBatchKeys keys. It follows the child-key walk precedent used by
// SetDAHForChildRecordsMulti (children start at index 1). A missing child record
// is not an error — the cascade is idempotent.
//
// A filter is passed only while the master is still there, rolling back: a retry finds every child by
// its count, so each batch must fit the time left on ctx. With no filter the master, which held the
// count, is gone, and every batch is sent with the configured policy whether or not ctx has ended.
func (s *Store) deleteChildRecords(ctx context.Context, hash *chainhash.Hash, childCount int, filter *aerospike.Expression) error {
	batchRecords := make([]aerospike.BatchRecordIfc, 0, childCount)
	deletePolicy := aerospike.NewBatchDeletePolicy()
	deletePolicy.FilterExpression = filter

	for i := uint32(1); i <= uint32(childCount); i++ { // nolint: gosec // children start at 1
		keySource := uaerospike.CalculateKeySourceInternal(hash, i)

		childKey, err := aerospike.NewKey(s.namespace, s.setName, keySource)
		if err != nil {
			return errors.NewProcessingError("error creating pagination key %d for complete delete", i, err)
		}

		batchRecords = append(batchRecords, aerospike.NewBatchDelete(deletePolicy, childKey))
	}

	for start := 0; start < len(batchRecords); start += maxBatchKeys {
		policy := util.GetAerospikeBatchPolicy(s.settings)

		if filter != nil {
			var err error
			if policy, err = s.deadlineBatchPolicy(ctx); err != nil {
				return errors.NewContextCanceledError("delete of the pagination records of %s stopped after %d of %d were sent", hash.String(), start, len(batchRecords), err)
			}
		}

		if err := s.batchOperate(policy, batchRecords[start:min(start+maxBatchKeys, len(batchRecords))]); err != nil {
			return errors.NewStorageError("error batch deleting pagination records for complete delete", err)
		}
	}

	var aggErr error

	for _, br := range batchRecords {
		if recErr := br.BatchRec().Err; recErr != nil {
			// A missing child is not an error — the cascade is idempotent. A child the
			// filter refused belongs to another attempt and is left alone.
			if errors.Is(recErr, aerospike.ErrKeyNotFound) || isFilteredOut(recErr) {
				continue
			}

			aggErr = errors.Join(aggErr, recErr)
		}
	}

	return aggErr
}
