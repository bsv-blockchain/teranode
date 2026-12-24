package rewindblockchain

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/bsv-blockchain/go-bt/v2"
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

// maxBlockIDTrimsPerCall bounds one RemoveBlockIDs call: the Aerospike store sends a call as one
// batch, and Aerospike refuses a batch of more than 5,000 keys a node.
const maxBlockIDTrimsPerCall = 1_000

// flushCollector dispatches the accumulated batch writes, at most maxBlockIDTrimsPerCall to a call,
// and resets the collector for the next batch. A trim is safe to repeat, so a rerun after a failed
// call redoes the ones before it.
func (e *env) flushCollector(ctx context.Context, c *removalCollector) error {
	for chunk := range slices.Chunk(c.blockIDTrims, maxBlockIDTrimsPerCall) {
		if err := e.utxoStore.RemoveBlockIDs(ctx, chunk); err != nil {
			return errors.NewStorageError("failed to flush block id trims", err)
		}
		e.stats.TxsBlockIDsTrimmed += len(chunk)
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
//     deleted block IDs (queued onto the collector). At lanes too a surviving
//     tx has only its deleted block IDs trimmed.
//   - At lanes a coinbase is left as it is; phase 2 (deleteCoinbase) deletes
//     those of the blocks it rewinds.
//   - Otherwise: unspends its inputs, removes it from its parents'
//     conflictingChildren lists and deletes it (utxo.DeleteAndClearParentRefs).
//
// On a store with utxo.ParentRefsDeleter the transactions that spend it are deleted first. Delete
// removes the undo rows of the deleted transaction's outputs, so a child deleted later could not be
// told from one whose undo rows expired. A conflicting transaction, txHash or one that spends it,
// whose spent coin cannot be accounted for stays stored. For txHash the deleted block IDs are
// trimmed from it and it is marked unmined, and countKept adds it to ConflictingKept.
//
// It returns how many transactions it deleted, those deleted before an error included, or 1 for a
// txHash that a surviving block holds; at lanes that is 1 only if a trim was queued, and 0
// otherwise. A kept txHash is not counted. At lanes the record is judged by its lane position, and
// its block IDs are read only to trim the deleted ones, from a surviving or a kept txHash.
func (e *env) deleteTxWithParents(ctx context.Context, txHash *chainhash.Hash, pf *preflightResult, c *removalCollector, countKept bool) (int, error) {
	want := []fields.FieldName{fields.Tx, pf.judgedField(), fields.Conflicting}
	if pf.judge != nil {
		want = append(want, fields.IsCoinbase, fields.BlockIDs)
	}

	data, err := e.utxoStore.Get(ctx, txHash, want...)
	if err != nil {
		if isNotFound(err) {
			// Already gone — idempotent.
			return 0, nil
		}
		return 0, errors.NewStorageError("failed to Get tx %s", txHash.String(), err)
	}

	// The record's own flag covers a coinbase stored without its body.
	if pf.judge != nil && (data.IsCoinbase || (data.Tx != nil && data.Tx.IsCoinbase())) {
		return 0, nil
	}

	survives, deletedHits, err := e.survivesRewind(ctx, txHash, data, pf)
	if err != nil {
		return 0, err
	}

	// At lanes survivesRewind returns no trims, and a record mined before the switch can still name a
	// block this rewind deletes.
	if pf.judge != nil {
		deletedHits, _ = pf.partitionBlockIDs(data.BlockIDs)
	}

	if survives {
		// Tx is still on at least one surviving block. Trim BlockIDs rather
		// than deleting.
		if len(deletedHits) > 0 {
			c.blockIDTrims = append(c.blockIDTrims, utxo.BlockIDsRemoval{
				TxHash:   txHash,
				BlockIDs: deletedHits,
			})
		} else if pf.judge != nil {
			return 0, nil
		}

		return 1, nil
	}

	deleted := 0

	if _, ok := utxo.As[utxo.ParentRefsDeleter](e.utxoStore); ok {
		spenders, err := e.spendersChildrenFirst(ctx, txHash, pf)
		if err != nil {
			return 0, err
		}

		for i := range spenders {
			spender, err := e.utxoStore.Get(ctx, &spenders[i], fields.Tx, fields.Conflicting)
			if err != nil {
				if isNotFound(err) {
					continue
				}

				return deleted, errors.NewStorageError("failed to Get tx %s", spenders[i].String(), err)
			}

			if err = e.deleteAndClearParents(ctx, &spenders[i], spender.Tx, spender.Conflicting); err != nil {
				if shortLoser(spender.Conflicting, err) {
					e.logger.Warnf("keeping conflicting tx %s, which spends tx %s, a coin it wanted to spend is not accounted for: %v", spenders[i].String(), txHash.String(), err)

					continue
				}

				return deleted, errors.NewProcessingError("deleting tx %s, which spends tx %s", spenders[i].String(), txHash.String(), err)
			}

			deleted++
		}
	}

	if err = e.deleteAndClearParents(ctx, txHash, data.Tx, data.Conflicting); err != nil {
		if shortLoser(data.Conflicting, err) {
			e.logger.Warnf("keeping conflicting tx %s, a coin it wanted to spend is not accounted for: %v", txHash.String(), err)

			if len(deletedHits) > 0 {
				// In no block and not marked unmined, it would lose its body to the pruner, and the
				// next rewind would stop on it. Marked first, so a stop in between leaves it in a block.
				if err = e.utxoStore.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*txHash}, false); err != nil && !isNotFound(err) {
					return deleted, errors.NewStorageError("marking kept tx %s unmined", txHash.String(), err)
				}

				// A deleted ID left on the record can later read as a main-chain block.
				c.blockIDTrims = append(c.blockIDTrims, utxo.BlockIDsRemoval{TxHash: txHash, BlockIDs: deletedHits})
			}

			if countKept {
				e.stats.ConflictingKept++
			}

			return deleted, nil
		}

		return deleted, err
	}

	return deleted + 1, nil
}

// shortLoser reports whether err is a conflicting transaction's delete failing because a coin it
// spent cannot be accounted for.
func shortLoser(conflicting bool, err error) bool {
	var shortfall *utxo.SpendRestoreShortfallError

	return conflicting && errors.As(err, &shortfall)
}

// deleteAndClearParents deletes one transaction that no surviving block holds. A conflictingChildren
// entry goes no later than the record, so a re-run finishes what a stop left. On a store without
// utxo.ParentRefsDeleter the inputs are unspent one spend at a time if a parent is gone, and a UTXO
// hash mismatch stops the rewind, as on main, rather than leaving that output spent by a deleted
// transaction.
func (e *env) deleteAndClearParents(ctx context.Context, txHash *chainhash.Hash, tx *bt.Tx, conflicting bool) error {
	removed, err := utxo.DeleteAndClearParentRefs(ctx, e.utxoStore, txHash, tx, conflicting, utxo.UnspendTolerantOfNotFound,
		func(err error) error {
			return errors.NewStorageError("Delete tx %s", txHash.String(), err)
		})
	e.stats.ParentConflictsCleaned += removed

	if err != nil {
		return err
	}

	e.stats.TxsDeleted++

	return nil
}

// spendersChildrenFirst returns the stored transactions that spend txHash, directly or through one
// another, each after its own spenders. It only reads. A spender that a surviving block holds is an
// error, since no surviving block holds txHash, and so is one survivesRewind cannot judge. The walk
// keeps its own stack: a chain of unmined transactions can be very long.
func (e *env) spendersChildrenFirst(ctx context.Context, txHash *chainhash.Hash, pf *preflightResult) ([]chainhash.Hash, error) {
	// A frame with walked set is met again once everything that spends it has been listed.
	type frame struct {
		hash, parent chainhash.Hash
		walked       bool
	}

	var ordered []chainhash.Hash

	expanded := make(map[chainhash.Hash]struct{})
	stack := []frame{{hash: *txHash}}

	for len(stack) > 0 {
		next := stack[len(stack)-1]
		stack = stack[:len(stack)-1]

		if next.walked {
			if next.hash != *txHash {
				ordered = append(ordered, next.hash)
			}

			continue
		}

		if _, ok := expanded[next.hash]; ok {
			continue
		}

		expanded[next.hash] = struct{}{}

		data, err := e.utxoStore.Get(ctx, &next.hash, pf.judgedField(), fields.Utxos, fields.ConflictingChildren)
		if err != nil {
			if isNotFound(err) {
				continue
			}

			return nil, errors.NewStorageError("failed to Get tx %s", next.hash.String(), err)
		}

		if next.hash != *txHash {
			survives, _, err := e.survivesRewind(ctx, &next.hash, data, pf)
			if err != nil {
				return nil, err
			}

			if survives {
				return nil, errors.NewProcessingError("tx %s is in a block the rewind keeps and spends tx %s, which is in none", next.hash.String(), next.parent.String())
			}
		}

		stack = append(stack, frame{hash: next.hash, walked: true})

		for _, spender := range utxo.KnownSpenders(data) {
			if _, ok := expanded[spender]; !ok {
				stack = append(stack, frame{hash: spender, parent: next.hash})
			}
		}
	}

	return ordered, nil
}
