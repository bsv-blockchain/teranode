// Package utxo provides store-agnostic cleanup functionality for unmined transactions.
//
// This file contains the store-agnostic implementation of unmined transaction cleanup
// that works with any Store implementation. It follows the same pattern as ProcessConflicting.
package utxo

import (
	"context"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/ulogger"
)

// BackdatedUnminedSince returns the unminedSince value to stamp on a transaction that goes
// from mined to unmined (a reorg or reset moved its block off the longest chain) and has no
// earlier unminedSince to keep.
//
// PreserveParentsOfOldUnminedTransactions only considers children with
// unminedSince <= blockHeight - unminedTxRetention, while the parent's deleteAtHeight was
// stamped when the child spent it and keeps counting through the reorg. Stamping the current
// height would start the child's protection clock unminedTxRetention blocks late, and a child
// that spent its parent long before it was mined would see the parent pruned before the scan
// ever looks at it (issue 1768). Backdating by unminedTxRetention makes the child eligible on
// the next pruner cycle, so its parents are preserved before their delete clock fires.
//
// The result is never below 1: 0/absent means "mined on the longest chain" to every reader.
func BackdatedUnminedSince(currentBlockHeight, unminedTxRetention uint32) uint32 {
	if currentBlockHeight <= unminedTxRetention {
		return 1
	}

	return currentBlockHeight - unminedTxRetention
}

// UnminedValidatedHeight returns the height an unmined transaction that is in no block was
// validated at, which block assembly keeps out of a block built under other rules than the
// transaction was validated under. It is the unminedSince of the record while that is a real
// height (above 1) inside the retention of the tip. A backdated unminedSince is the tip less the
// retention or 1, so it is outside that window and the height is unknown: 0.
func UnminedValidatedHeight(unminedSince, tip, unminedTxRetention uint32) uint32 {
	if unminedSince > 1 && (tip <= unminedTxRetention || unminedSince > tip-unminedTxRetention) {
		return unminedSince
	}

	return 0
}

// PreserveParentsOfOldUnminedTransactions protects parent transactions of old unmined transactions from deletion.
// This is a store-agnostic implementation that works with any Store implementation.
// It follows the same pattern as ProcessConflicting, using the Store interface methods.
//
// The preservation process:
// 1. Find unmined transactions older than blockHeight - UnminedTxRetention
// 2. For each unmined transaction:
//   - Get the transaction data to find parent transactions
//   - Preserve parent transactions by setting PreserveUntil flag
//   - Keep the unmined transaction intact (do NOT delete it)
//
// This ensures parent transactions remain available for future resubmissions of the unmined transactions.
// Returns the number of transactions whose parents were processed and any error encountered.
func PreserveParentsOfOldUnminedTransactions(ctx context.Context, s Store, blockHeight uint32, blockHashStr string, settings *settings.Settings, logger ulogger.Logger) (int, error) {
	// Input validation
	if s == nil {
		return 0, errors.NewProcessingError("store cannot be nil")
	}

	if settings == nil {
		return 0, errors.NewProcessingError("settings cannot be nil")
	}

	if logger == nil {
		return 0, errors.NewProcessingError("logger cannot be nil")
	}

	if blockHeight <= settings.UtxoStore.UnminedTxRetention {
		// Not enough blocks have passed to start cleanup
		return 0, nil
	}

	if settings.UtxoStore.ParentPreservationBlocks == 0 {
		// Preserve-until would be set to the current height (blockHeight + 0) and then expire in the
		// same pruner cycle (Phase 1b clears preserve_until <= currentHeight), so preservation would
		// protect nothing. Skip rather than do the work. This is a misconfiguration — the default is
		// 1440; use pruner_skipPreserveParents to disable preservation deliberately.
		logger.Warnf("[pruner][%s:%d] phase 1: skipped — utxostore_parentPreservationBlocks=0 gives no protection window", blockHashStr, blockHeight)
		return 0, nil
	}

	// Calculate cutoff block height
	cutoffBlockHeight := blockHeight - settings.UtxoStore.UnminedTxRetention

	logger.Infof("[pruner][%s:%d] phase 1: starting parent preservation (cutoff: %d)", blockHashStr, blockHeight, cutoffBlockHeight)

	// OPTIMIZATION: Use pruner-specific lightweight iterator that:
	// - Filters server-side: only unmined txs with unminedSince in [1, cutoffBlockHeight]
	// - Fetches minimal bins: txID, unminedSince, external, inputs (4 bins vs 9-11)
	// - Uses parallel partition queries for throughput
	// Result: 90-99%+ bandwidth reduction vs full iterator when mempool is large
	iterator, err := s.GetPrunableUnminedTxIterator(cutoffBlockHeight)
	if err != nil {
		return 0, errors.NewStorageError("failed to get unmined tx iterator", err)
	}
	defer func() {
		if closeErr := iterator.Close(); closeErr != nil {
			logger.Warnf("[pruner][%s:%d] phase 1: failed to close iterator: %v", blockHashStr, blockHeight, closeErr)
		}
	}()

	// Accumulate all parent hashes for old unmined transactions
	// Use map for automatic deduplication
	allParents := make(map[chainhash.Hash]struct{}, 10000)
	processedCount := 0

	for {
		unminedBatch, err := iterator.Next(ctx)
		if err != nil {
			return 0, errors.NewStorageError("failed to iterate unmined transactions", err)
		}
		// Length rather than nil. The interface says nil terminates, and a store that returns
		// an empty but non-nil slice instead turns this into an infinite loop that allocates
		// forever and reports nothing. One did, and it cost a node its entire reclaim. Testing
		// the length terminates on both spellings, so no future store can reintroduce it here.
		if len(unminedBatch) == 0 {
			break
		}

		// Process each transaction in the batch
		// Server-side filter already ensures UnminedSince is in [1, cutoffBlockHeight]
		for _, unminedTx := range unminedBatch {
			if unminedTx.Skip {
				continue
			}

			// TxInpoints already available from the iterator
			if unminedTx.TxInpoints != nil && len(unminedTx.TxInpoints.ParentTxHashes) > 0 {
				for _, parentHash := range unminedTx.TxInpoints.ParentTxHashes {
					allParents[parentHash] = struct{}{}
				}
				processedCount++
			}
		}
	}

	logger.Debugf("[pruner][%s:%d] phase 1: scanned %d unmined transactions, found %d unique parents",
		blockHashStr, blockHeight, processedCount, len(allParents))

	if len(allParents) == 0 {
		logger.Infof("[pruner][%s:%d] phase 1: no parents to preserve", blockHashStr, blockHeight)
		return processedCount, nil
	}

	// The parents go to the store in bounded calls straight from the map, never as one slice of
	// all of them: a store has a request limit of its own (the Aerospike client refuses a request over
	// its MaxBufferSize, a postgres message stops at 1 GiB), and the map already holds the only copy
	// we need. The map keeps each parent to one write per cycle, and a failed call stops the rest:
	// the caller skips the deletion phase on any error and the next cycle preserves them all again.
	preserveUntilHeight := blockHeight + settings.UtxoStore.ParentPreservationBlocks
	chunkSize := PreserveChunkSize(settings)
	chunk := make([]chainhash.Hash, 0, min(chunkSize, len(allParents)))
	preserved := 0

	flush := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}

		if err := s.PreserveTransactions(ctx, chunk, preserveUntilHeight); err != nil {
			return err
		}

		preserved += len(chunk)
		chunk = make([]chainhash.Hash, 0, min(chunkSize, len(allParents)-preserved))

		return nil
	}

	for hash := range allParents {
		chunk = append(chunk, hash)

		if len(chunk) == chunkSize {
			if err := flush(); err != nil {
				return 0, errors.NewStorageError("failed to preserve parent transactions (%d of %d preserved before the failure)", preserved, len(allParents), err)
			}
		}
	}

	if len(chunk) > 0 {
		if err := flush(); err != nil {
			return 0, errors.NewStorageError("failed to preserve parent transactions (%d of %d preserved before the failure)", preserved, len(allParents), err)
		}
	}

	logger.Infof("[pruner][%s:%d] phase 1: preserved %d unique parents for %d old unmined transactions",
		blockHashStr, blockHeight, preserved, processedCount)

	return processedCount, nil
}

// defaultPreserveChunkSize is the chunk used when pruner_utxoChunkSize is below 1. A value below 1
// must not mean "no chunking": that is the unbounded batch.
const defaultPreserveChunkSize = 1024

// maxPreserveChunkSize caps the chunk however large pruner_utxoChunkSize is set. The Aerospike
// client refuses any request over aerospike.MaxBufferSize (util/aerospike.go sets 512 MiB) before
// sending it. A Lua-path preserve record is about 132 bytes (one node's 648,158,330-byte share of
// 19.58M parents on 4 nodes), so a whole chunk at the cap is about 13 MB on one node.
const maxPreserveChunkSize = 100_000

// PreserveChunkSize is how many transactions one PreserveTransactions call from the pruner, and one
// Aerospike preserve batch, carries: pruner_utxoChunkSize, defaulted below 1 and capped above.
func PreserveChunkSize(tSettings *settings.Settings) int {
	n := tSettings.Pruner.UTXOChunkSize
	if n < 1 {
		return defaultPreserveChunkSize
	}

	return min(n, maxPreserveChunkSize)
}
