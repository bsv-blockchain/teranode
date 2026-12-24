package aerospike

import (
	"context"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	safeconversion "github.com/bsv-blockchain/go-safe-conversion"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	spendpkg "github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/tracing"
	"golang.org/x/sync/errgroup"
)

func (s *Store) GetCounterConflicting(ctx context.Context, txHash chainhash.Hash) ([]chainhash.Hash, error) {
	ctx, _, _ = tracing.Tracer("aerospike").Start(ctx, "GetCounterConflicting",
		tracing.WithHistogram(prometheusTxMetaAerospikeMapGetCounterConflicting),
	)

	// unbounded: this is the conflict-demotion path (ProcessConflicting), which
	// must always walk the full descendant set to completion — a budget failure
	// here would wedge block assembly on the block forever (issue 1391)
	return utxo.GetCounterConflictingTxHashes(ctx, s, txHash, 0)
}

// GetConflictingChildren returns the conflicting transactions for the given transaction hash
func (s *Store) GetConflictingChildren(ctx context.Context, hash chainhash.Hash) ([]chainhash.Hash, error) {
	ctx, _, _ = tracing.Tracer("aerospike").Start(ctx, "GetConflicting",
		tracing.WithHistogram(prometheusTxMetaAerospikeMapGetConflicting),
	)

	return utxo.GetConflictingChildren(ctx, s, hash, s.settings.UtxoStore.ConflictingChildrenMaxNodes)
}

// SetConflicting sets the conflicting flag on the given transactions
// the flag should always be stored and read on the main record
func (s *Store) SetConflicting(ctx context.Context, txHashes []chainhash.Hash, setValue bool) ([]*utxo.Spend, []chainhash.Hash, error) {
	var (
		batchRecords   = make([]aerospike.BatchRecordIfc, 0, len(txHashes))
		batchTxHashes  = make([]*chainhash.Hash, 0, len(txHashes))
		batchUDFPolicy = aerospike.NewBatchUDFPolicy()
		txs            = make([]*bt.Tx, len(txHashes))
		g, gCtx        = errgroup.WithContext(ctx)
	)

	// first get all the tx data in parallel
	for idx, txHash := range txHashes {
		idx := idx
		txHash := txHash

		if txHash.Equal(subtree.CoinbasePlaceholderHashValue) {
			// skip coinbase placeholder
			continue
		}

		g.Go(func() error {
			txMeta, err := s.get(gCtx, &txHash, []fields.FieldName{fields.Tx, fields.ConflictingChildren, fields.Utxos})
			if err != nil {
				return err
			}

			// A record without its body (below the checkpoint with utxostore_skipTxBodyBelowCheckpoint
			// on) names no parents, so they cannot be updated; refuse it rather than mark half of it.
			if txMeta.Tx == nil {
				return errors.NewProcessingError("[SetConflicting][%s] the store holds no body for this transaction, so its parents cannot be updated", txHash.String())
			}

			txs[idx] = txMeta.Tx

			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return nil, nil, err
	}

	// A trimmed record's transaction has no inputs: its txid cannot be recomputed and the parent
	// spends to release are not known, so it is refused before anything is written. A record created
	// without parent outputs gets them now, before anything is written, so its spends hash correctly.
	for idx, tx := range txs {
		if tx != nil {
			if err := utxo.RequireRecordedInputs(tx, &txHashes[idx]); err != nil {
				return nil, nil, err
			}

			if err := s.decorateMissingParents(ctx, tx); err != nil {
				return nil, nil, err
			}
		}
	}

	// The spends and spending children of each transaction are kept apart, so the spends of a
	// transaction whose parent update failed, or whose flag write the server refused, can be left out
	// while its children are still returned.
	var (
		txSpends         [][]*utxo.Spend
		txChildren       [][]chainhash.Hash
		unmarkedChildren []chainhash.Hash
		recordErrs       []error
	)

	for _, tx := range txs {
		if tx == nil {
			continue
		}

		// The parent updates are one batch per transaction and do not watch ctx.
		if err := ctx.Err(); err != nil {
			stopErr := errors.NewContextCanceledError("[SetConflicting] stopped before marking the rest of the batch", err)

			return nil, nil, errors.JoinCapped(10, append([]error{stopErr}, recordErrs...)...)
		}

		// The parents record this transaction before it is marked. A parent update that fails
		// leaves the transaction unmarked: it is reported and the rest of the batch goes on. A
		// parent that will always refuse is counted and does not block the mark on its own.
		// A batch that failed as a whole (a timeout, a node down) stops the call, as later ones
		// would most likely fail the same way. The error that stops the call is joined first, here and
		// above, so the cap drops refusals and never the reason for stopping.
		recordErr, batchErr := s.updateParentConflictingChildren(tx)
		if batchErr != nil {
			return nil, nil, errors.JoinCapped(10, append([]error{batchErr}, recordErrs...)...)
		}

		if recordErr != nil {
			recordErrs = append(recordErrs, recordErr)

			// The transaction stays unmarked, but its children are returned, so a cascade still
			// marks its descendants.
			children, childErr := s.spendingChildren(ctx, tx)
			if childErr != nil {
				return nil, nil, childErr
			}

			unmarkedChildren = append(unmarkedChildren, children...)

			continue
		}

		key, err := aerospike.NewKey(s.namespace, s.setName, tx.TxIDChainHash().CloneBytes())
		if err != nil {
			return nil, nil, errors.NewProcessingError("could not create aerospike key", err)
		}

		batchTxHashes = append(batchTxHashes, tx.TxIDChainHash())

		// set the conflicting flag using a lua script in the batch
		batchRecords = append(batchRecords, s.teranodeBatchRecord(
			batchUDFPolicy, LuaPackage, key, subOpSetConflicting, "setConflicting",
			s.withLanesDAH(
				setValue,
				int(s.GetBlockHeight()),
				s.settings.GetUtxoStoreSpentDeleteRetention(),
			)...,
		))

		spends := make([]*utxo.Spend, 0, len(tx.Inputs))

		for i, input := range tx.Inputs {
			utxoHash, err := util.UTXOHashFromInput(input)
			if err != nil {
				return nil, nil, err
			}

			spends = append(spends, &utxo.Spend{
				TxID:         input.PreviousTxIDChainHash(),
				Vout:         input.PreviousTxOutIndex,
				UTXOHash:     utxoHash,
				SpendingData: spendpkg.NewSpendingData(tx.TxIDChainHash(), i),
			})
		}

		children, childErr := s.spendingChildren(ctx, tx)
		if childErr != nil {
			return nil, nil, childErr
		}

		txSpends = append(txSpends, spends)
		txChildren = append(txChildren, children)
	}

	if len(batchRecords) > 0 {
		if err := s.batchOperate(util.GetAerospikeBatchPolicy(s.settings), batchRecords); err != nil {
			return nil, nil, errors.NewProcessingError("could not batch write conflicting flag", err)
		}
	}

	affectedParentSpends := make([]*utxo.Spend, 0, len(txHashes))
	spendingTxHashes := append(make([]chainhash.Hash, 0, len(txHashes)), unmarkedChildren...)

	// The client reports a record the server rejected on the record, not in the batch error.
	// A missing record is not a refusal: its spends and children, read before the write, are kept,
	// as the Lua path's TX_NOT_FOUND status is below. A refused record keeps only its children, so
	// a cascade still marks its descendants; its spends are left out, as its own flag was not written.
	for i, record := range batchRecords {
		if recErr := record.BatchRec().Err; recErr != nil {
			s.demoteNativeOnUnsupported(recErr)

			if !isKeyNotFound(recErr) {
				recordErrs = append(recordErrs, errors.NewStorageError("could not write the conflicting flag of %s", batchTxHashes[i].String(), recErr))
				spendingTxHashes = append(spendingTxHashes, txChildren[i]...)

				continue
			}
		}

		affectedParentSpends = append(affectedParentSpends, txSpends[i]...)
		spendingTxHashes = append(spendingTxHashes, txChildren[i]...)
	}

	if err := s.propagateConflictingDAHSignals(batchRecords, batchTxHashes, s.GetBlockHeight()); err != nil {
		recordErrs = append(recordErrs, err)
	}

	// With the error, every transaction still returns its children, and its spends too when its
	// parents were updated and its flag write was not refused, so a cascade can go on past a refused record
	// (utxo.MarkConflictingRecursively). errors.Join
	// keeps the first error's code only when that error is not nil, so the errors are joined once,
	// and capped, since a wide level can refuse many records.
	if len(recordErrs) > 0 {
		return affectedParentSpends, spendingTxHashes, errors.JoinCapped(10, recordErrs...)
	}

	return affectedParentSpends, spendingTxHashes, nil
}

// spendingChildren returns the transactions that spend an output of tx.
func (s *Store) spendingChildren(ctx context.Context, tx *bt.Tx) ([]chainhash.Hash, error) {
	var children []chainhash.Hash

	for vOut, output := range tx.Outputs {
		vOutUint32, err := safeconversion.IntToUint32(vOut)
		if err != nil {
			return nil, err
		}

		utxoHash, err := util.UTXOHashFromOutput(tx.TxIDChainHash(), output, vOutUint32)
		if err != nil {
			return nil, err
		}

		spend := &utxo.Spend{
			TxID:     tx.TxIDChainHash(),
			Vout:     vOutUint32,
			UTXOHash: utxoHash,
		}

		// optimize to get all in 1 query
		spendResponse, err := s.GetSpend(ctx, spend)
		if err != nil {
			return nil, err
		}

		if spendResponse.SpendingData != nil && spendResponse.SpendingData.TxID != nil {
			children = append(children, *spendResponse.SpendingData.TxID)
		}
	}

	return children, nil
}

// propagateConflictingDAHSignals brings the child pages of each record in line with the master's
// stamp reported by its setConflicting response. It writes the pages on every response, so a retry
// repairs pages whose write failed or whose response was lost after the master already committed.
// See reconcileChildDAH.
func (s *Store) propagateConflictingDAHSignals(batchRecords []aerospike.BatchRecordIfc, txHashes []*chainhash.Hash, blockHeight uint32) error {
	// Collected and joined once: errors.Join drops the error code when its first argument is nil.
	var errs []error

	for i, record := range batchRecords {
		batchRec := record.BatchRec()
		if batchRec == nil || batchRec.Err != nil || batchRec.Record == nil || batchRec.Record.Bins == nil {
			continue
		}

		raw := batchRec.Record.Bins[LuaSuccess.String()]
		if raw == nil {
			continue
		}

		res, err := s.ParseLuaMapResponse(raw)
		if err != nil || res.Status != LuaStatusOK {
			continue
		}

		if err := s.reconcileChildDAH(txHashes[i], res, blockHeight); err != nil {
			errs = append(errs, err)
		}
	}

	return errors.JoinCapped(10, errs...)
}

// updateParentConflictingChildren adds tx to the conflictingChildren list of each of its parents.
// recordErr is a parent that refused the append; batchErr is a batch that failed as a whole.
func (s *Store) updateParentConflictingChildren(tx *bt.Tx) (recordErr, batchErr error) {
	updateParentTxHashes := make(map[chainhash.Hash]struct{})
	for _, input := range tx.Inputs {
		updateParentTxHashes[*input.PreviousTxIDChainHash()] = struct{}{}
	}

	var (
		batchWritePolicy = aerospike.NewBatchWritePolicy()
		batchRecords     = make([]aerospike.BatchRecordIfc, 0, len(updateParentTxHashes))
		parentHashes     = make([]chainhash.Hash, 0, len(updateParentTxHashes))
		listPolicy       = aerospike.NewListPolicy(aerospike.ListOrderUnordered, aerospike.ListWriteFlagsAddUnique|aerospike.ListWriteFlagsNoFail)
	)

	// only allow updates to existing records
	batchWritePolicy.RecordExistsAction = aerospike.UPDATE_ONLY

	for parentTxHash := range updateParentTxHashes {
		// create the aerospike key on the main records
		key, err := aerospike.NewKey(s.namespace, s.setName, parentTxHash.CloneBytes())
		if err != nil {
			return nil, errors.NewProcessingError("could not create aerospike key", err)
		}

		// update the conflictingChildren bin with the tx ID of this parent making sure it is unique in the list
		op := aerospike.ListAppendWithPolicyOp(listPolicy, fields.ConflictingChildren.String(), tx.TxIDChainHash().CloneBytes())

		batchRecords = append(batchRecords, aerospike.NewBatchWrite(batchWritePolicy, key, op))
		parentHashes = append(parentHashes, parentTxHash)
	}

	// A parent that will refuse the append on every retry is reported and left without the edge,
	// so it cannot block the mark. Every record's result is read for these, also when the batch
	// failed as a whole, so none goes unreported behind another failure.
	reportPermanent := func(i int, recErr error) bool {
		if !isPermanentListRefusal(recErr) {
			return false
		}

		prometheusTxMetaAerospikeConflictingChildrenRefused.Inc()
		s.logger.Warnf("[updateParentConflictingChildren] parent %s refused child %s in its conflicting children; this refusal alone does not stop the mark: %v", parentHashes[i].String(), tx.TxIDChainHash().String(), recErr)

		return true
	}

	if err := s.batchOperate(util.GetAerospikeBatchPolicy(s.settings), batchRecords); err != nil {
		for i, record := range batchRecords {
			if recErr := record.BatchRec().Err; recErr != nil {
				reportPermanent(i, recErr)
			}
		}

		return nil, errors.NewStorageError("could not update parent conflicting children", err)
	}

	// The client reports a record the server rejected on the record, not in the batch error.
	// A parent that is gone (UPDATE_ONLY) has no list to update.
	var refusalErr error

	for i, record := range batchRecords {
		recErr := record.BatchRec().Err
		if recErr == nil || isKeyNotFound(recErr) || reportPermanent(i, recErr) {
			continue
		}

		if refusalErr == nil {
			refusalErr = errors.NewStorageError("could not update the conflicting children of parent %s", parentHashes[i].String(), recErr)
		}
	}

	return refusalErr, nil
}

// isPermanentListRefusal reports a refusal of the conflictingChildren append that a retry gets
// again: the record is at the server's size limit (RECORD_TOO_BIG), or the bin holds something
// other than a list (BIN_TYPE_ERROR).
func isPermanentListRefusal(err error) bool {
	return hasResultCode(err, types.RECORD_TOO_BIG) || hasResultCode(err, types.BIN_TYPE_ERROR)
}

// SpendsMadeBy returns the coins this transaction consumed, as records Unspend can restore.
//
// This store keeps transactions in extended form, meaning each input carries the amount and
// locking script of the output it spends, so the answer comes off the transaction through the
// shared helper. A record created without parent outputs gets them first (decorateMissingParents).
// That helper is the same loop SetConflicting above runs, and the
// same one the conflict undo used to run inline, so the records are identical to what the undo
// built for itself before it started asking the store.
func (s *Store) SpendsMadeBy(ctx context.Context, txHash chainhash.Hash) ([]*utxo.Spend, error) {
	txMeta, err := s.Get(ctx, &txHash, fields.Tx)
	if err != nil {
		return nil, err
	}

	if txMeta == nil {
		return nil, errors.NewTxNotFoundError("[SpendsMadeBy][%s] no transaction", txHash.String())
	}

	if txMeta.Tx == nil {
		// Present, but stored without its body (utxostore_skipTxBodyBelowCheckpoint): its spends
		// are unknown, which is not the same answer as a transaction that is not there.
		return nil, errors.NewProcessingError("[SpendsMadeBy][%s] the store holds no body for this transaction, so its spends cannot be listed", txHash.String())
	}

	if err := s.decorateMissingParents(ctx, txMeta.Tx); err != nil {
		return nil, err
	}

	return utxo.SpendsForTx(txMeta.Tx)
}

// decorateMissingParents fills in the parent outputs of a transaction read back from a record
// created without them (binNoParentOutputs), so its inputs can be hashed. Any other transaction
// this store returns already carries them, and is left alone.
func (s *Store) decorateMissingParents(ctx context.Context, tx *bt.Tx) error {
	if tx.IsExtended() {
		return nil
	}

	return s.PreviousOutputsDecorate(ctx, tx)
}
