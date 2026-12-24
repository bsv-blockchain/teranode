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
	"github.com/bsv-blockchain/teranode/util/uaerospike"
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
//
// At utxostore_laneMigration lanes the flag write is refused on a record that is rolling back, and
// after it each master takes the loser delete height, pagination records take the flag and that
// height (markConflictingRecords), and who spent the outputs is read after those writes.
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

	affectedParentSpends := make([]*utxo.Spend, 0, len(txHashes))
	spendingTxHashes := make([]chainhash.Hash, 0, len(txHashes))
	lanes := s.lanesDAH()

	if lanes {
		// A record claimed for removal is not flagged or unflagged under its finisher.
		batchUDFPolicy.FilterExpression = aerospike.ExpNot(aerospike.ExpBinExists(fields.RollingBack.String()))
	}

	for _, tx := range txs {
		// first make sure the parents have been updated that this transaction is conflicting
		// if this fails, the transaction will not be marked as conflicting and the function will return an error
		if err := s.updateParentConflictingChildren(tx); err != nil {
			return nil, nil, err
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

		if !lanes {
			var err error

			if spendingTxHashes, err = s.appendOutputSpenders(ctx, spendingTxHashes, tx); err != nil {
				return nil, nil, err
			}
		}
	}

	if err := s.batchOperate(util.GetAerospikeBatchPolicy(s.settings), batchRecords); err != nil {
		return nil, nil, errors.NewProcessingError("could not batch write conflicting flag", err)
	}

	if err := s.propagateConflictingDAHSignals(batchRecords, batchTxHashes, s.GetBlockHeight()); err != nil {
		return nil, nil, err
	}

	if lanes {
		if err := s.markConflictingRecords(batchRecords, batchTxHashes, setValue); err != nil {
			return nil, nil, err
		}

		// Read after the flag writes, so a spend of an output is either seen here or refused.
		for _, tx := range txs {
			var err error

			if spendingTxHashes, err = s.appendOutputSpenders(ctx, spendingTxHashes, tx); err != nil {
				return nil, nil, err
			}
		}
	}

	return affectedParentSpends, spendingTxHashes, nil
}

// appendOutputSpenders appends to spenders the transaction that spent each spent output of tx.
func (s *Store) appendOutputSpenders(ctx context.Context, spenders []chainhash.Hash, tx *bt.Tx) ([]chainhash.Hash, error) {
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
			spenders = append(spenders, *spendResponse.SpendingData.TxID)
		}
	}

	return spenders, nil
}

// conflictingPageRestarts is how many times markConflictingRecords starts again after a pagination
// record refused its write and does not hold the master's flag.
const conflictingPageRestarts = 3

// markConflictingRecords is what SetConflicting adds at lanes once the flag is on the masters in
// batchRecords. A record that refused the flag because it is rolling back makes the call fail with a
// storage error, after the others are done. For value true each master's delete height is raised to
// the loser delete height (conflictingDeleteAtHeight). Each paged master takes a new dahVer and its
// pages take its flag, delete height and that version.
func (s *Store) markConflictingRecords(batchRecords []aerospike.BatchRecordIfc, txHashes []*chainhash.Hash, value bool) error {
	var (
		pending []*chainhash.Hash
		refused error
	)

	for i, record := range batchRecords {
		if recordErr := record.BatchRec().Err; recordErr != nil {
			if isFilteredOut(recordErr) {
				refused = errors.NewStorageError("[SetConflicting][%s] the record is being removed, try again", txHashes[i].String(), recordErr)
			}

			continue
		}

		if value {
			pending = append(pending, txHashes[i])
			continue
		}

		// Winning again changes no delete height here, so only a paged master has more to write.
		res, err := s.teranodeBatchRecordResponse("[SetConflicting]", record)
		if err == nil && res.ChildCount > 0 {
			pending = append(pending, txHashes[i])
		}
	}

	var raiseTo uint32

	if value {
		raiseTo, _ = s.conflictingDeleteAtHeight(s.GetBlockHeight())
	}

	for attempt := 0; len(pending) > 0; attempt++ {
		if attempt > conflictingPageRestarts {
			return errors.NewStorageError("[SetConflicting][%s] a pagination record kept refusing the flag, try again", pending[0].String())
		}

		keys := make([]*aerospike.Key, len(pending))

		for i, hash := range pending {
			key, err := aerospike.NewKey(s.namespace, s.setName, hash[:])
			if err != nil {
				return errors.NewProcessingError("could not create aerospike key", err)
			}

			keys[i] = key
		}

		masters, err := s.writeConflictingMasters(keys, value, raiseTo)
		if err != nil {
			return err
		}

		writes := make([]conflictingPageWrite, 0, len(pending))

		for i, master := range masters {
			if !master.gone && master.pages > 0 {
				writes = append(writes, conflictingPageWrite{hash: pending[i], master: master})
			}
		}

		if pending, err = s.writeConflictingPages(writes); err != nil {
			return err
		}
	}

	return refused
}

// conflictingMaster is a master record as writeConflictingMasters left it.
type conflictingMaster struct {
	gone, conflicting bool
	pages, version    int
	// deleteAtHeight is the bin's value, nil when the record has none.
	deleteAtHeight interface{}
}

// writeConflictingMasters raises the delete height of each master to raiseTo where it is lower or
// absent and the record is not preserved (none when raiseTo is 0), adds 1 to the dahVer of a paged
// one, and reads back what its pages need. value only names the change in errors. A rolling-back
// record refuses the write, which is a storage error.
func (s *Store) writeConflictingMasters(keys []*aerospike.Key, value bool, raiseTo uint32) ([]conflictingMaster, error) {
	dahBin, versionBin := fields.DeleteAtHeight.String(), fields.DAHVersion.String()

	policy := util.GetAerospikeBatchWritePolicy(s.settings)
	policy.RecordExistsAction = aerospike.UPDATE_ONLY
	policy.Expiration = aerospike.TTLDontUpdate
	policy.FilterExpression = aerospike.ExpNot(aerospike.ExpBinExists(fields.RollingBack.String()))

	var ops []*aerospike.Operation

	if raiseTo > 0 {
		height := aerospike.ExpIntVal(int64(raiseTo))

		ops = append(ops, aerospike.ExpWriteOp(dahBin, aerospike.ExpCond(
			aerospike.ExpAnd(
				aerospike.ExpNot(aerospike.ExpBinExists(fields.PreserveUntil.String())),
				aerospike.ExpOr(aerospike.ExpNot(aerospike.ExpBinExists(dahBin)), aerospike.ExpLess(aerospike.ExpIntBin(dahBin), height)),
			),
			height,
			aerospike.ExpUnknown(),
		), aerospike.ExpWriteFlagEvalNoFail))
	}

	ops = append(ops,
		aerospike.ExpWriteOp(versionBin, s.buildDAHVersionBumpExpression(), aerospike.ExpWriteFlagEvalNoFail),
		aerospike.ExpReadOp("cVersion", aerospike.ExpIntBin(versionBin), aerospike.ExpReadFlagEvalNoFail),
		aerospike.ExpReadOp("cDAH", aerospike.ExpIntBin(dahBin), aerospike.ExpReadFlagEvalNoFail),
		aerospike.ExpReadOp("cFlag", aerospike.ExpBoolBin(fields.Conflicting.String()), aerospike.ExpReadFlagEvalNoFail),
		aerospike.ExpReadOp("cPages", aerospike.ExpIntBin(fields.TotalExtraRecs.String()), aerospike.ExpReadFlagEvalNoFail),
	)

	records := make([]aerospike.BatchRecordIfc, len(keys))

	for i, key := range keys {
		records[i] = aerospike.NewBatchWrite(policy, key, ops...)
	}

	if err := s.batchOperateInChunks(records); err != nil {
		return nil, errors.NewStorageError("could not write the delete height of records flagged conflicting=%t", value, err)
	}

	masters := make([]conflictingMaster, len(keys))

	for i, record := range records {
		batchRec := record.BatchRec()

		switch {
		case isKeyNotFound(batchRec.Err):
			masters[i].gone = true
		case batchRec.Err != nil:
			return nil, errors.NewStorageError("could not write the delete height of a record flagged conflicting=%t", value, batchRec.Err)
		default:
			bins := batchRec.Record.Bins
			masters[i].conflicting, _ = bins["cFlag"].(bool)
			masters[i].pages, _ = bins["cPages"].(int)
			masters[i].version, _ = bins["cVersion"].(int)
			masters[i].deleteAtHeight = bins["cDAH"]
		}
	}

	return masters, nil
}

// conflictingPageWrite is the master whose flag, delete height and dahVer its pages take.
type conflictingPageWrite struct {
	hash   *chainhash.Hash
	master conflictingMaster
}

// writeConflictingPages writes each master's flag, delete height and dahVer to its pages, a page
// that holds that version or a later one refusing. It returns the hashes of the masters with a page
// that refused and does not hold the master's flag as read now.
func (s *Store) writeConflictingPages(writes []conflictingPageWrite) ([]*chainhash.Hash, error) {
	base := util.GetAerospikeBatchWritePolicy(s.settings)
	base.RecordExistsAction = aerospike.UPDATE_ONLY

	var (
		records []aerospike.BatchRecordIfc
		hashes  []*chainhash.Hash
	)

	for _, write := range writes {
		policy := versionedPagePolicy(base, int64(write.master.version))

		for num := 1; num <= write.master.pages; num++ {
			key, err := aerospike.NewKey(s.namespace, s.setName, uaerospike.CalculateKeySourceInternal(write.hash, uint32(num))) //nolint:gosec // a page number is small
			if err != nil {
				return nil, errors.NewProcessingError("could not create aerospike key", err)
			}

			records = append(records, aerospike.NewBatchWrite(policy, key,
				aerospike.PutOp(aerospike.NewBin(fields.Conflicting.String(), write.master.conflicting)),
				aerospike.PutOp(aerospike.NewBin(fields.DeleteAtHeight.String(), write.master.deleteAtHeight)),
				aerospike.PutOp(aerospike.NewBin(fields.DAHVersion.String(), write.master.version)),
			))
			hashes = append(hashes, write.hash)
		}
	}

	if len(records) == 0 {
		return nil, nil
	}

	if err := s.batchOperateInChunks(records); err != nil {
		return nil, errors.NewStorageError("could not write the flag to pagination records", err)
	}

	var (
		reads    []aerospike.BatchRecordIfc
		refusing []*chainhash.Hash
	)

	flag := []string{fields.Conflicting.String()}

	for i, record := range records {
		recordErr := record.BatchRec().Err

		switch {
		case recordErr == nil || isKeyNotFound(recordErr):
		case isFilteredOut(recordErr):
			master, err := aerospike.NewKey(s.namespace, s.setName, hashes[i][:])
			if err != nil {
				return nil, errors.NewProcessingError("could not create aerospike key", err)
			}

			reads = append(reads, aerospike.NewBatchRead(nil, record.BatchRec().Key, flag), aerospike.NewBatchRead(nil, master, flag))
			refusing = append(refusing, hashes[i])
		default:
			return nil, errors.NewStorageError("[%s] could not write the flag to a pagination record", hashes[i].String(), recordErr)
		}
	}

	if len(reads) == 0 {
		return nil, nil
	}

	if err := s.batchOperateInChunks(reads); err != nil {
		return nil, errors.NewStorageError("could not read pagination records back", err)
	}

	var differ []*chainhash.Hash

	seen := make(map[chainhash.Hash]struct{})

	for i, hash := range refusing {
		page, master := reads[2*i].BatchRec(), reads[2*i+1].BatchRec()
		if isKeyNotFound(page.Err) || isKeyNotFound(master.Err) {
			continue
		}

		if page.Err != nil || master.Err != nil {
			return nil, errors.NewStorageError("[%s] could not read a pagination record back", hash.String(), errors.Join(page.Err, master.Err))
		}

		pageFlag, _ := page.Record.Bins[fields.Conflicting.String()].(bool)
		masterFlag, _ := master.Record.Bins[fields.Conflicting.String()].(bool)

		if _, ok := seen[*hash]; !ok && pageFlag != masterFlag {
			seen[*hash] = struct{}{}
			differ = append(differ, hash)
		}
	}

	return differ, nil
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

func (s *Store) updateParentConflictingChildren(tx *bt.Tx) error {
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

	if err := s.batchOperate(util.GetAerospikeBatchPolicy(s.settings), batchRecords); err != nil {
		return errors.NewStorageError("could not update parent conflicting children", err)
	}

	for _, record := range batchRecords {
		// A parent that is gone takes no name.
		if recordErr := record.BatchRec().Err; recordErr != nil && !isKeyNotFound(recordErr) {
			return errors.NewStorageError("could not update parent conflicting children", recordErr)
		}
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
