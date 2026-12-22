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
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/util/lanereader"
)

// isNotFound returns true if err is a NotFound-family error that repair
// tooling should silently tolerate. SQL raises ErrNotFound for missing
// output rows; Aerospike raises ErrTxNotFound for missing records.
func isNotFound(err error) bool {
	return errors.Is(err, errors.ErrTxNotFound) || errors.Is(err, errors.ErrNotFound)
}

// removalCollector accumulates the block ID trims of many txs in a phase so we
// can flush them via the Aerospike batch API, once per batch with flushCollector.
type removalCollector struct {
	blockIDTrims []utxo.BlockIDsRemoval
}

func newRemovalCollector() *removalCollector {
	return &removalCollector{
		blockIDTrims: make([]utxo.BlockIDsRemoval, 0, 16),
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

	c.blockIDTrims = c.blockIDTrims[:0]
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

// judgedField is the field of a record that survivesRewind reads.
func (pf *preflightResult) judgedField() fields.FieldName {
	if pf.judge != nil {
		return fields.LanePosition
	}

	return fields.BlockIDs
}

// survivesRewind reports whether a chain the rewind keeps mined the transaction. Below lanes a block
// ID the rewind does not delete says so, and trims are the IDs it does delete. At lanes a record
// mined since the switch lists no block, so the lane rows of the target's chain and of the surviving
// forks say. When none of them takes the position and one cannot judge it, that is an error.
func (e *env) survivesRewind(ctx context.Context, txHash *chainhash.Hash, data *meta.Data, pf *preflightResult) (survives bool, trims []uint32, err error) {
	if pf.judge == nil {
		deleted, surviving := pf.partitionBlockIDs(data.BlockIDs)

		return len(surviving) > 0, deleted, nil
	}

	var reason string

	// The target's judge first: a position it takes needs no fork's answer.
	for _, judge := range append([]*lanereader.ParentJudge{pf.judge}, pf.forkJudges...) {
		place := judge.PlaceWait(ctx, data.LanePosition)
		if place.Mined {
			return true, nil, nil
		}

		switch {
		case reason != "":
		case place.Unjudged != "":
			reason = place.Unjudged
		case place.Rowless:
			reason = "a block of the chain has no lane rows"
		}
	}

	if reason != "" {
		return false, nil, errors.NewProcessingError("the lane index cannot tell whether transaction %s at lane position %d is mined on a chain the rewind keeps (%s); the rewind stops rather than guess, and a rerun after the cause is fixed finishes it",
			txHash.String(), data.LanePosition, reason)
	}

	return false, nil, nil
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

		// Phase 2 needs the same subtrees and fails without them, after phases 0 and 1 have written.
		subtrees, err := block.GetSubtrees(ctx, e.logger, e.subtreeStore, e.concurrency)
		if err != nil {
			return errors.NewStorageError("could not read the subtrees of block %s (height %d) to check its transactions' recorded inputs; nothing was changed", bl.hash.String(), bl.height, err)
		}

		height := bl.height

		if err = forEachBlockTx(subtrees, func(hash *chainhash.Hash) error {
			data, getErr := e.utxoStore.Get(ctx, hash, fields.Tx, pf.judgedField())
			if getErr != nil {
				if isNotFound(getErr) {
					return nil
				}

				return errors.NewStorageError("failed to Get tx %s", hash.String(), getErr)
			}

			survives, _, judgeErr := e.survivesRewind(ctx, hash, data, pf)
			if judgeErr != nil || survives {
				return judgeErr
			}

			if data.Tx != nil && utxo.RequireRecordedInputs(data.Tx, hash) == nil {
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
//     deleted block IDs (queued onto the collector). At lanes a surviving tx
//     is left as it is.
//   - At lanes a coinbase is left as it is; phase 2 (deleteCoinbase) deletes
//     those of the blocks it rewinds.
//   - Otherwise: unspends its inputs and removes it from its parents'
//     conflictingChildren lists (utxo.ClearParentRefsOf), then deletes it.
//
// Returns (acted, err) where `acted` is true iff the tx was deleted or,
// below lanes, kept for a surviving block.
func (e *env) deleteTxWithParents(ctx context.Context, txHash *chainhash.Hash, pf *preflightResult, c *removalCollector) (bool, error) {
	want := []fields.FieldName{fields.Tx, pf.judgedField(), fields.Conflicting}
	if pf.judge != nil {
		want = append(want, fields.IsCoinbase)
	}

	data, err := e.utxoStore.Get(ctx, txHash, want...)
	if err != nil {
		if isNotFound(err) {
			// Already gone — idempotent.
			return false, nil
		}
		return false, errors.NewStorageError("failed to Get tx %s", txHash.String(), err)
	}

	// The record's own flag covers a coinbase stored without its body.
	if pf.judge != nil && (data.IsCoinbase || (data.Tx != nil && data.Tx.IsCoinbase())) {
		return false, nil
	}

	survives, deletedHits, err := e.survivesRewind(ctx, txHash, data, pf)
	if err != nil {
		return false, err
	}

	if survives {
		if pf.judge != nil {
			return false, nil
		}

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

	// Proceed with full deletion. The inputs are unspent, one spend at a time if a parent is gone, and
	// the conflictingChildren entries are removed before the record goes, so a stop between them leaves
	// the transaction present and a re-run finishes it. A UTXO hash mismatch stops the rewind, as on
	// main, rather than leaving that output spent by a deleted transaction.
	removed, err := utxo.ClearParentRefsOf(ctx, e.utxoStore, txHash, data.Tx, data.Conflicting, utxo.UnspendTolerantOfNotFound)
	if err != nil {
		return false, err
	}

	e.stats.ParentConflictsCleaned += removed

	if err = e.utxoStore.Delete(ctx, txHash); err != nil {
		if !isNotFound(err) {
			return false, errors.NewStorageError("Delete tx %s", txHash.String(), err)
		}
	}

	e.stats.TxsDeleted++
	return true, nil
}
