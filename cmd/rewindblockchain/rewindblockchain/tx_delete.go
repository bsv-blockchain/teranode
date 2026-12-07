package rewindblockchain

import (
	"context"
	"fmt"
	"strings"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	spendpkg "github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/util"
)

// isNotFound returns true if err is a NotFound-family error that repair
// tooling should silently tolerate. SQL raises ErrNotFound for missing
// output rows; Aerospike raises ErrTxNotFound for missing records.
func isNotFound(err error) bool {
	return errors.Is(err, errors.ErrTxNotFound) || errors.Is(err, errors.ErrNotFound)
}

// removalCollector accumulates cross-record cleanup work so we can flush via
// Aerospike batch APIs. Callers add (parent, child) tuples and (tx, blockIDs)
// trims across many txs in a phase, then invoke flushCollector once per batch.
type removalCollector struct {
	conflictingChildren []utxo.ConflictingChildRemoval
	blockIDTrims        []utxo.BlockIDsRemoval
}

func newRemovalCollector() *removalCollector {
	return &removalCollector{
		conflictingChildren: make([]utxo.ConflictingChildRemoval, 0, 64),
		blockIDTrims:        make([]utxo.BlockIDsRemoval, 0, 16),
	}
}

// flushCollector dispatches the accumulated batch writes and resets the
// collector for the next batch.
func (e *env) flushCollector(ctx context.Context, c *removalCollector) error {
	if len(c.blockIDTrims) > 0 {
		if err := e.utxoStore.RemoveBlockIDs(ctx, c.blockIDTrims); err != nil {
			return errors.NewStorageError("failed to flush block id trims", err)
		}
		e.stats.TxsBlockIDsTrimmed += len(c.blockIDTrims)
	}

	if len(c.conflictingChildren) > 0 {
		if err := e.utxoStore.RemoveFromConflictingChildren(ctx, c.conflictingChildren); err != nil {
			return errors.NewStorageError("failed to flush conflicting-child removals", err)
		}
		e.stats.ParentConflictsCleaned += len(c.conflictingChildren)
	}

	c.blockIDTrims = c.blockIDTrims[:0]
	c.conflictingChildren = c.conflictingChildren[:0]
	return nil
}

// partitionBlockIDs splits a transaction's block IDs into those the rewind deletes and those
// that survive it.
func (pf *preflightResult) partitionBlockIDs(blockIDs []uint32) (deleted, surviving []uint32) {
	for _, id := range blockIDs {
		if _, ok := pf.deleteByID[id]; ok {
			deleted = append(deleted, id)
		} else {
			surviving = append(surviving, id)
		}
	}

	return deleted, surviving
}

// maxUnrecordedInputsListed is how many of the refused transactions refuseUnrecordedInputs names.
const maxUnrecordedInputsListed = 5

// refuseUnrecordedInputs reads every transaction phase 2 would delete outright from a block at or
// below the highest hardcoded checkpoint, and refuses the rewind before anything is written when
// one of them has no recorded inputs. Phase 2 cannot unspend such a transaction's parents, and
// meeting it part-way through a block would leave the block half rewound. Only those heights are
// read: the aerospike store writes a record without its inputs (trimmed, or without its body) only
// there. A record seeded from a UTXO snapshot has none either; deleteTxWithParents still refuses it.
func (e *env) refuseUnrecordedInputs(ctx context.Context, pf *preflightResult) error {
	var (
		refused []string
		count   int
	)

	checkpoints := e.settings.ChainCfgParams.Checkpoints

	for _, bl := range pf.deleteList {
		if !model.BelowCheckpoint(checkpoints, bl.height) {
			continue
		}

		block, _, err := e.blockchainStore.GetBlock(ctx, bl.hash)
		if err != nil {
			return errors.NewStorageError("GetBlock", err)
		}

		// A block whose subtrees cannot be read fails phase 2 before it deletes any of its
		// transactions, as it did before this check; that error is phase 2's to report.
		subtrees, err := block.GetSubtrees(ctx, e.logger, e.subtreeStore, e.concurrency)
		if err != nil {
			e.logger.Warnf("could not read the subtrees of block %s (height %d) to check its transactions' recorded inputs: %v", bl.hash.String(), bl.height, err)
			continue
		}

		height := bl.height

		if err = forEachBlockTx(subtrees, func(hash *chainhash.Hash) error {
			meta, getErr := e.utxoStore.Get(ctx, hash, fields.Tx, fields.BlockIDs)
			if getErr != nil {
				if isNotFound(getErr) {
					return nil
				}

				return errors.NewStorageError("failed to Get tx %s", hash.String(), getErr)
			}

			if _, survivors := pf.partitionBlockIDs(meta.BlockIDs); len(survivors) > 0 {
				return nil
			}

			if meta.Tx != nil && utxo.RequireRecordedInputs(meta.Tx, hash) == nil {
				return nil
			}

			count++
			if len(refused) < maxUnrecordedInputsListed {
				refused = append(refused, fmt.Sprintf("%s (height %d)", hash.String(), height))
			}

			return nil
		}); err != nil {
			return err
		}
	}

	if count == 0 {
		return nil
	}

	return errors.NewProcessingError("%d transactions in the blocks to rewind have no recorded inputs, so the spends of their parents cannot be undone; nothing was changed. They were stored trimmed or without their body below the checkpoint, and only a resync of those heights removes them. First: %s",
		count, strings.Join(refused, ", "))
}

// deleteTxWithParents implements the full helper described in the plan:
//   - Fetches tx + metadata.
//   - If the tx is still referenced by a surviving block, trims only the
//     deleted block IDs (queued onto the collector).
//   - Otherwise: builds Spend structs from inputs, Unspends, Deletes, and
//     queues parent conflictingChildren cleanups for the collector.
//
// Returns (acted, err) where `acted` is true iff the tx was deleted or
// trimmed.
func (e *env) deleteTxWithParents(ctx context.Context, txHash *chainhash.Hash, pf *preflightResult, c *removalCollector) (bool, error) {
	meta, err := e.utxoStore.Get(ctx, txHash,
		fields.Tx,
		fields.BlockIDs,
		fields.Conflicting,
	)
	if err != nil {
		if isNotFound(err) {
			// Already gone — idempotent.
			return false, nil
		}
		return false, errors.NewStorageError("failed to Get tx %s", txHash.String(), err)
	}

	deletedHits, survivors := pf.partitionBlockIDs(meta.BlockIDs)

	if len(survivors) > 0 {
		// Tx is still on at least one surviving block. Trim BlockIDs rather
		// than deleting.
		if len(deletedHits) > 0 {
			c.blockIDTrims = append(c.blockIDTrims, utxo.BlockIDsRemoval{
				TxHash:   txHash,
				BlockIDs: deletedHits,
			})
		}
		return true, nil
	}

	// Proceed with full deletion.
	if meta.Tx == nil {
		return false, errors.NewProcessingError("tx %s: Get returned nil Tx — cannot unspend inputs", txHash.String())
	}

	if err = utxo.RequireRecordedInputs(meta.Tx, txHash); err != nil {
		return false, err
	}

	if err = e.utxoStore.PreviousOutputsDecorate(ctx, meta.Tx); err != nil {
		return false, errors.NewStorageError("PreviousOutputsDecorate %s", txHash.String(), err)
	}

	spends := make([]*utxo.Spend, 0, len(meta.Tx.Inputs))
	for i, input := range meta.Tx.Inputs {
		utxoHash, hErr := util.UTXOHashFromInput(input)
		if hErr != nil {
			return false, errors.NewProcessingError("UTXOHashFromInput tx %s idx %d", txHash.String(), i, hErr)
		}
		spends = append(spends, &utxo.Spend{
			TxID:         input.PreviousTxIDChainHash(),
			Vout:         input.PreviousTxOutIndex,
			UTXOHash:     utxoHash,
			SpendingData: spendpkg.NewSpendingData(meta.Tx.TxIDChainHash(), i),
		})
	}

	if len(spends) > 0 {
		if err = e.utxoStore.Unspend(ctx, spends); err != nil {
			// Tolerate NotFound: parent tx may have been DAH-reaped, already
			// deleted, or have had its outputs removed. SQL raises ErrNotFound
			// ("output X:Y not found") while Aerospike raises ErrTxNotFound.
			//
			// NOTE: tolerance is batch-wide. Aerospike short-circuits on the
			// first failing input (subsequent inputs are not unspent). SQL is
			// transactional and rolls back the entire batch on any failure —
			// no inputs are unspent. Acceptable here because the tolerated
			// outcome is "parent already gone": there is no UTXO row to
			// un-mark, so the no-op is correct. If a future store gains
			// per-input partial-success semantics, switch to single-input
			// calls and aggregate errors.
			if !isNotFound(err) {
				return false, errors.NewStorageError("Unspend tx %s", txHash.String(), err)
			}
		}
	}

	if err = e.utxoStore.Delete(ctx, txHash); err != nil {
		if !isNotFound(err) {
			return false, errors.NewStorageError("Delete tx %s", txHash.String(), err)
		}
	}

	// Parent conflictingChildren cleanup: only needed when the deleted tx was
	// marked conflicting (otherwise it was never appended to any parent's
	// list in the first place). We cannot cheaply tell which parents are
	// themselves slated for deletion; RemoveFromConflictingChildren is
	// idempotent on Aerospike/SQL, so we queue all of them and let the
	// batch API silently no-op on missing records.
	if meta.Conflicting {
		seen := make(map[chainhash.Hash]struct{}, len(meta.Tx.Inputs))
		for _, input := range meta.Tx.Inputs {
			parentHash := input.PreviousTxIDChainHash()
			if parentHash == nil {
				continue
			}
			if _, dup := seen[*parentHash]; dup {
				continue
			}
			seen[*parentHash] = struct{}{}

			c.conflictingChildren = append(c.conflictingChildren, utxo.ConflictingChildRemoval{
				ParentHash: parentHash,
				ChildHash:  txHash,
			})
		}
	}

	e.stats.TxsDeleted++
	return true, nil
}
