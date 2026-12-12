package aerospike

import (
	"context"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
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
// the flag should always be stored and read on the main record.
//
// A record CreateUnfinished left unfinished still owns its spends, and a plain mark would leave it
// conflicting with those outputs spent. Setting the flag on one settles it instead
// (SettleUnfinished), which gives its spends back before it stamps the delete height.
func (s *Store) SetConflicting(ctx context.Context, txHashes []chainhash.Hash, setValue bool) ([]*utxo.Spend, []chainhash.Hash, error) {
	return s.setConflicting(ctx, txHashes, setValue, 1)
}

// conflictingMarkAttempts is how many times SetConflicting reads and marks a record that another writer
// deletes and creates again, unfinished, between its read and its mark.
const conflictingMarkAttempts = 3

// setConflicting is SetConflicting's attempt number attempt. The mark of a record read without the
// creating bin, or settled, is filtered on the record still having no creating bin, so one deleted and
// created again unfinished meanwhile is not marked without its settle; it is read and marked again.
func (s *Store) setConflicting(ctx context.Context, txHashes []chainhash.Hash, setValue bool, attempt int) ([]*utxo.Spend, []chainhash.Hash, error) {
	var (
		batchRecords   = make([]aerospike.BatchRecordIfc, 0, len(txHashes))
		batchTxHashes  = make([]*chainhash.Hash, 0, len(txHashes))
		batchUDFPolicy = aerospike.NewBatchUDFPolicy()
		txs            = make([]*bt.Tx, len(txHashes))
		creating       = make([]bool, len(txHashes))
		heldByCreate   = make([]bool, len(txHashes))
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
			txMeta, err := s.get(gCtx, &txHash, []fields.FieldName{fields.Tx, fields.ConflictingChildren, fields.Utxos, fields.Creating})
			if err != nil {
				return err
			}

			// A record without its body (below the checkpoint with utxostore_skipTxBodyBelowCheckpoint
			// on) names no parents, so they cannot be updated; refuse it rather than mark half of it.
			if txMeta.Tx == nil {
				return errors.NewProcessingError("[SetConflicting][%s] the store holds no body for this transaction, so its parents cannot be updated", txHash.String())
			}

			txs[idx] = txMeta.Tx
			creating[idx] = txMeta.Creating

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

	if setValue {
		for idx, tx := range txs {
			if tx == nil || !creating[idx] {
				continue
			}

			// Another kind of create holding the bin (ErrTxCreating) is marked as before.
			_, err := s.SettleUnfinished(ctx, tx, txHashes[idx], s.GetBlockHeight())

			switch {
			case errors.Is(err, errors.ErrTxCreating):
				heldByCreate[idx] = true
			case err != nil:
				return nil, nil, err
			}
		}
	}

	affectedParentSpends := make([]*utxo.Spend, 0, len(txHashes))
	spendingTxHashes := make([]chainhash.Hash, 0, len(txHashes))

	markPolicy := aerospike.NewBatchUDFPolicy()
	markPolicy.FilterExpression = aerospike.ExpNot(aerospike.ExpBinExists(fields.Creating.String()))

	for idx, tx := range txs {
		// first make sure the parents have been updated that this transaction is conflicting
		// if this fails, the transaction will not be marked as conflicting and the function will return an error
		if err := s.updateParentConflictingChildren(ctx, tx); err != nil {
			return nil, nil, err
		}

		key, err := aerospike.NewKey(s.namespace, s.setName, tx.TxIDChainHash().CloneBytes())
		if err != nil {
			return nil, nil, errors.NewProcessingError("could not create aerospike key", err)
		}

		batchTxHashes = append(batchTxHashes, tx.TxIDChainHash())

		policy := batchUDFPolicy
		if setValue && !heldByCreate[idx] {
			policy = markPolicy
		}

		// set the conflicting flag using a lua script in the batch
		batchRecords = append(batchRecords, s.teranodeBatchRecord(
			policy, LuaPackage, key, subOpSetConflicting, "setConflicting",
			setValue,
			int(s.GetBlockHeight()),
			s.settings.GetUtxoStoreSpentDeleteRetention(),
		))

		for i, input := range tx.Inputs {
			utxoHash, err := util.UTXOHashFromInput(input)
			if err != nil {
				return nil, nil, err
			}

			spend := &utxo.Spend{
				TxID:         input.PreviousTxIDChainHash(),
				Vout:         input.PreviousTxOutIndex,
				UTXOHash:     utxoHash,
				SpendingData: spendpkg.NewSpendingData(tx.TxIDChainHash(), i),
			}

			affectedParentSpends = append(affectedParentSpends, spend)
		}

		for vOut, output := range tx.Outputs {
			vOutUint32, err := safeconversion.IntToUint32(vOut)
			if err != nil {
				return nil, nil, err
			}

			utxoHash, err := util.UTXOHashFromOutput(tx.TxIDChainHash(), output, vOutUint32)
			if err != nil {
				return nil, nil, err
			}

			spend := &utxo.Spend{
				TxID:     tx.TxIDChainHash(),
				Vout:     vOutUint32,
				UTXOHash: utxoHash,
			}

			// optimize to get all in 1 query
			spendResponse, err := s.GetSpend(ctx, spend)
			if err != nil {
				return nil, nil, err
			}

			if spendResponse.SpendingData != nil && spendResponse.SpendingData.TxID != nil {
				spendingTxHashes = append(spendingTxHashes, *spendResponse.SpendingData.TxID)
			}
		}
	}

	if s.conflictingBeforeMark != nil {
		s.conflictingBeforeMark()
	}

	if err := s.batchOperate(util.GetAerospikeBatchPolicy(s.settings), batchRecords); err != nil {
		return nil, nil, errors.NewProcessingError("could not batch write conflicting flag", err)
	}

	if err := s.propagateConflictingDAHSignals(batchRecords, batchTxHashes, s.GetBlockHeight()); err != nil {
		return nil, nil, err
	}

	var changed []chainhash.Hash

	for i, record := range batchRecords {
		if batchRec := record.BatchRec(); batchRec != nil && isFilteredOut(batchRec.Err) {
			changed = append(changed, *batchTxHashes[i])
		}
	}

	if len(changed) == 0 {
		return affectedParentSpends, spendingTxHashes, nil
	}

	if attempt == conflictingMarkAttempts {
		return nil, nil, errors.NewProcessingError("[SetConflicting] %d records were created again unfinished before each of %d marks, first %s", len(changed), conflictingMarkAttempts, changed[0])
	}

	moreSpends, moreSpenders, err := s.setConflicting(ctx, changed, setValue, attempt+1)
	if err != nil {
		return nil, nil, err
	}

	return append(affectedParentSpends, moreSpends...), append(spendingTxHashes, moreSpenders...), nil
}

// propagateConflictingDAHSignals brings the child pages of each record in line with the master's
// stamp reported by its setConflicting response. It writes the pages on every response, so a retry
// repairs pages whose write failed or whose response was lost after the master already committed.
// See reconcileChildDAH.
func (s *Store) propagateConflictingDAHSignals(batchRecords []aerospike.BatchRecordIfc, txHashes []*chainhash.Hash, blockHeight uint32) error {
	var aggErr error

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
			aggErr = errors.Join(aggErr, err)
		}
	}

	return aggErr
}

// Its batch's timeouts are cut to what is left of ctx's deadline, if it has one (boundedBatchPolicy).
func (s *Store) updateParentConflictingChildren(ctx context.Context, tx *bt.Tx) error {
	updateParentTxHashes := make(map[chainhash.Hash]struct{})
	for _, input := range tx.Inputs {
		updateParentTxHashes[*input.PreviousTxIDChainHash()] = struct{}{}
	}

	var (
		batchWritePolicy = aerospike.NewBatchWritePolicy()
		batchRecords     = make([]aerospike.BatchRecordIfc, 0, len(updateParentTxHashes))
		listPolicy       = aerospike.NewListPolicy(aerospike.ListOrderUnordered, aerospike.ListWriteFlagsAddUnique|aerospike.ListWriteFlagsNoFail)
	)

	// only allow updates to existing records
	batchWritePolicy.RecordExistsAction = aerospike.UPDATE_ONLY

	for parentTxHash := range updateParentTxHashes {
		// create the aerospike key on the main records
		key, err := aerospike.NewKey(s.namespace, s.setName, parentTxHash.CloneBytes())
		if err != nil {
			return errors.NewProcessingError("could not create aerospike key", err)
		}

		// update the conflictingChildren bin with the tx ID of this parent making sure it is unique in the list
		op := aerospike.ListAppendWithPolicyOp(listPolicy, fields.ConflictingChildren.String(), tx.TxIDChainHash().CloneBytes())

		batchRecords = append(batchRecords, aerospike.NewBatchWrite(batchWritePolicy, key, op))
	}

	if err := s.client.BatchOperate(boundedBatchPolicy(ctx, util.GetAerospikeBatchPolicy(s.settings)), batchRecords); err != nil {
		return errors.NewStorageError("could not update parent conflicting children", err)
	}

	return nil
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
