package aerospike

import (
	"context"
	"time"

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
	"github.com/bsv-blockchain/teranode/util/lane"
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

// conflictingChildrenFullSize is the record size from which a name write marks a parent
// childrenFull: half of the server's default record limit of 1 MiB.
var conflictingChildrenFullSize int64 = 512 * 1024

// conflictingChildNameOps is the ops of a write that puts name on a parent's conflictingChildren
// list. At lanes the same write sets childrenFull on a parent whose record is
// conflictingChildrenFullSize or larger.
func (s *Store) conflictingChildNameOps(listPolicy *aerospike.ListPolicy, name []byte) []*aerospike.Operation {
	ops := []*aerospike.Operation{aerospike.ListAppendWithPolicyOp(listPolicy, fields.ConflictingChildren.String(), name)}

	if s.lanesDAH() {
		ops = append(ops, aerospike.ExpWriteOp(fields.ConflictingChildrenFull.String(), aerospike.ExpCond(
			aerospike.ExpGreaterEq(aerospike.ExpRecordSize(), aerospike.ExpIntVal(conflictingChildrenFullSize)),
			aerospike.ExpIntVal(1),
			aerospike.ExpUnknown(),
		), aerospike.ExpWriteFlagEvalNoFail))
	}

	return ops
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
		ops := s.conflictingChildNameOps(listPolicy, tx.TxIDChainHash().CloneBytes())

		batchRecords = append(batchRecords, aerospike.NewBatchWrite(batchWritePolicy, key, ops...))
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

// finishConflictingCreate ends the create of a conflicting record that was stored unfinished: it
// puts the record's name on its parents' lists and finalizes it. copies is the lane position the
// record holds for each distinct parent, nil for none. A parent that does not take the name rolls
// the record back, and the caller is to validate the transaction again. Every error is retryable and
// none is a verdict on the transaction. A record this leaves unfinished is rolled back by a block
// that brings the transaction or by the pruner's creating sweep.
//
// The name write ends by leaseBy, which is no later than the time the creator's lease holds. As for
// a spend, the lease is kept when the outcome of that write is unknown: a rollback, which takes the
// name off, then waits until the lease is stale, which is after the write can have been applied.
func (s *Store) finishConflictingCreate(ctx context.Context, tx *bt.Tx, copies []uint64, attempt []byte, leaseBy time.Time) error {
	hash := tx.TxIDChainHash()

	// release gives up the creator's lease, so that a rollback of the record need not wait for it.
	release := func() {
		if err := s.ReleaseSpendLease(ctx, hash, attempt, attempt); err != nil {
			s.logger.Warnf("[Create][%s] the lease of the unfinished conflicting record was not released: %v", hash.String(), err)
		}
	}

	nameCtx, cancel := context.WithDeadline(context.WithoutCancel(ctx), leaseBy)
	defer cancel()

	refused, mayLand, err := s.nameConflictingChild(nameCtx, tx, copies)
	if err != nil {
		if !mayLand {
			release()
		}

		return err
	}

	if refused != nil {
		release()

		if rbErr := utxo.RollBackCreating(ctx, s.logger, s, tx, attempt); rbErr != nil {
			s.logger.Warnf("[Create][%s] the unfinished conflicting record was not rolled back, it is left for the sweep: %v", hash.String(), rbErr)
		}

		return errors.NewStorageError("[Create][%s] parent %s of the conflicting transaction did not take its name: it is gone, unfinished or not at the position read, so validate the transaction again", hash.String(), refused.String())
	}

	if err = s.FinalizeTransaction(context.WithoutCancel(ctx), tx, attempt, attempt); err != nil && !utxo.IsAlreadyFinal(err) {
		release()

		// Only the text of the finalize's error: a record found rolling back is no verdict.
		return errors.NewStorageError("[Create][%s] the conflicting record could not be finalized, retry: %s", hash.String(), err.Error())
	}

	return nil
}

// NameConflictingChild puts a stored conflicting record on its parents' lists at lanes, by
// nameConflictingChild with the parent positions the record holds. Below lanes the create named the
// record before it stored it, and this does nothing. The error of a name write whose outcome is
// unknown is marked with utxo.MarkCreateOutcomeUnknown: the caller keeps its lease then.
func (s *Store) NameConflictingChild(ctx context.Context, tx *bt.Tx) error {
	if !s.lanesDAH() {
		return nil
	}

	key, err := aerospike.NewKey(s.namespace, s.setName, tx.TxIDChainHash().CloneBytes())
	if err != nil {
		return errors.NewProcessingError("could not create aerospike key", err)
	}

	rec, getErr := s.client.Get(util.GetAerospikeReadPolicy(s.settings), key, fields.ParentLanePositions.String())
	if getErr != nil {
		return errors.NewStorageError("could not read the parent positions of %s", tx.TxIDChainHash().String(), getErr)
	}

	refused, mayLand, nameErr := s.nameConflictingChild(ctx, tx, anyLaneList(rec.Bins[fields.ParentLanePositions.String()]))
	if nameErr != nil {
		if mayLand {
			return utxo.MarkCreateOutcomeUnknown(errors.NewStorageError("the names of %s may still be written: %s", tx.TxIDChainHash().String(), nameErr.Error()))
		}

		return nameErr
	}

	if refused != nil {
		return errors.NewStorageError("parent %s of %s did not take its name", refused.String(), tx.TxIDChainHash().String())
	}

	return nil
}

// nameConflictingChild puts the txid of tx on the conflictingChildren list of each of its parents,
// with one filtered write per parent, and returns a parent that did not take it: one that is gone,
// that is unfinished or rolling back, or whose lane position is not the one copies holds for it.
// copies is the position of each distinct parent in TxInpoints order, and nil, or a list of another
// length, leaves the position unchecked. A parent whose list can never take the name
// (listCannotTakeName) is logged and counts as named. One at the size limit is first marked
// childrenFull, under the same filter, and one that does not take the mark did not take the name.
// The writes are safe to repeat. A store that honours it starts none after the deadline of ctx.
// With an error, mayLand reports whether a name may still be written (nameMayLand).
func (s *Store) nameConflictingChild(ctx context.Context, tx *bt.Tx, copies []uint64) (refused *chainhash.Hash, mayLand bool, err error) {
	var (
		parents    []chainhash.Hash
		seen       = make(map[chainhash.Hash]struct{}, len(tx.Inputs))
		listPolicy = aerospike.NewListPolicy(aerospike.ListOrderUnordered, aerospike.ListWriteFlagsAddUnique|aerospike.ListWriteFlagsNoFail)
	)

	for _, input := range tx.Inputs {
		parent := *input.PreviousTxIDChainHash()
		if _, ok := seen[parent]; !ok {
			seen[parent] = struct{}{}
			parents = append(parents, parent)
		}
	}

	records := make([]aerospike.BatchRecordIfc, len(parents))
	filters := make([]*aerospike.Expression, len(parents))

	for i := range parents {
		key, err := aerospike.NewKey(s.namespace, s.setName, parents[i].CloneBytes())
		if err != nil {
			return nil, false, errors.NewProcessingError("could not create aerospike key", err)
		}

		conditions := []*aerospike.Expression{
			aerospike.ExpNot(aerospike.ExpBinExists(fields.RollingBack.String())),
			aerospike.ExpNot(aerospike.ExpBinExists(fields.Creating.String())),
		}

		if len(copies) == len(parents) {
			conditions = append(conditions, aerospike.ExpEq(aerospike.ExpIntBin(fields.LanePosition.String()), aerospike.ExpIntVal(lane.ToSigned(copies[i]))))
		}

		filters[i] = aerospike.ExpAnd(conditions...)

		policy := aerospike.NewBatchWritePolicy()
		policy.RecordExistsAction = aerospike.UPDATE_ONLY
		policy.FilterExpression = filters[i]

		records[i] = aerospike.NewBatchWrite(policy, key, s.conflictingChildNameOps(listPolicy, tx.TxIDChainHash().CloneBytes())...)
	}

	for start := 0; start < len(records); start += maxBatchKeys {
		chunk := records[start:min(start+maxBatchKeys, len(records))]

		// Only the text of the error: a deadline that left no time to send is no reason for a
		// caller to read its own context as ended.
		answered, batchErr := s.batchOperateWithin(ctx, util.GetAerospikeBatchPolicy(s.settings), chunk)

		// The client returns the refusal of a batch of one record as the error of the call, so it is
		// read off the record below, as in a larger batch.
		if batchErr != nil && (len(chunk) != 1 || !listCannotTakeName(chunk[0].BatchRec().Err)) {
			return nil, nameMayLand(answered, batchErr, chunk), errors.NewStorageError("could not add %s to the lists of its parents: %s", tx.TxIDChainHash().String(), batchErr.Error())
		}
	}

	for i, record := range records {
		switch recordErr := record.BatchRec().Err; {
		case recordErr == nil:
		case isKeyNotFound(recordErr), isFilteredOut(recordErr):
			refused = &parents[i]
		case listCannotTakeName(recordErr):
			if hasResultCode(recordErr, types.RECORD_TOO_BIG) {
				taken, markErr := s.markConflictingChildrenFull(ctx, record.BatchRec().Key, filters[i])
				if markErr != nil {
					// The mark names nothing, so only the name writes can still land.
					return nil, nameMayLand(true, nil, records), errors.NewStorageError("could not mark parent %s, which cannot take the name of %s: %s",
						parents[i].String(), tx.TxIDChainHash().String(), markErr.Error())
				}

				if !taken {
					refused = &parents[i]

					continue
				}
			}

			s.logger.Warnf("[nameConflictingChild][%s] parent %s cannot take the name on its conflictingChildren list, going on without it: %v",
				tx.TxIDChainHash().String(), parents[i].String(), recordErr)
		default:
			return nil, nameMayLand(true, nil, records), errors.NewStorageError("could not add %s to the list of parent %s", tx.TxIDChainHash().String(), parents[i].String(), recordErr)
		}
	}

	return refused, false, nil
}

// markConflictingChildrenFull sets childrenFull on the parent at key, whose record is too large to
// take a child's name, under filter. When not even the mark fits, the same write takes the last name
// off the list to make room. The mark guards that child from the parent's removal, and the conflict
// walks miss it as they miss a child whose name was refused.
// taken is false when the parent is gone or filter refuses it.
// Below lanes it writes nothing. A store that honours it starts no write after the deadline of ctx.
func (s *Store) markConflictingChildrenFull(ctx context.Context, key *aerospike.Key, filter *aerospike.Expression) (taken bool, err error) {
	if !s.lanesDAH() {
		return true, nil
	}

	policy := aerospike.NewBatchWritePolicy()
	policy.RecordExistsAction = aerospike.UPDATE_ONLY
	policy.FilterExpression = filter

	mark := aerospike.PutOp(aerospike.NewBin(fields.ConflictingChildrenFull.String(), 1))

	write := func(ops ...*aerospike.Operation) (recordErr, batchErr error) {
		record := aerospike.NewBatchWrite(policy, key, ops...)

		if _, err := s.batchOperateWithin(ctx, util.GetAerospikeBatchPolicy(s.settings), []aerospike.BatchRecordIfc{record}); err != nil {
			batchErr = err
		}

		if err := record.BatchRec().Err; err != nil {
			recordErr = err
		}

		return recordErr, batchErr
	}

	recordErr, batchErr := write(mark)
	if hasResultCode(recordErr, types.RECORD_TOO_BIG) {
		recordErr, batchErr = write(aerospike.ListRemoveByIndexOp(fields.ConflictingChildren.String(), -1, aerospike.ListReturnTypeNone), mark)
	}

	switch {
	case isKeyNotFound(recordErr), isFilteredOut(recordErr):
		return false, nil
	case batchErr != nil:
		return false, batchErr
	case recordErr != nil:
		return false, recordErr
	}

	return true, nil
}

// listCannotTakeName reports whether a parent refused a name in a way a repeat cannot change: its
// record is at the server's size limit, or its conflictingChildren bin is not a list. A loser's
// removal keeps the first by its childrenFull mark, and its claim refuses the second.
func listCannotTakeName(err error) bool {
	return hasResultCode(err, types.RECORD_TOO_BIG) || hasResultCode(err, types.BIN_TYPE_ERROR)
}

// nameMayLand reports whether a name write that failed may still be applied: some of it was sent,
// and the call or one of its records ended without the server's answer. That is a timeout, a
// connection error or a record in doubt (isInDoubt, the test a create uses), or a record with no
// answer at all. A write that was never sent cannot land, and nor can one whose every record the
// server answered.
func nameMayLand(answered bool, err error, records []aerospike.BatchRecordIfc) bool {
	sent, unknown := answered, isInDoubt(err)

	for _, record := range records {
		rec := record.BatchRec()
		unanswered := rec.ResultCode == types.NO_RESPONSE

		sent = sent || !unanswered || rec.Err != nil
		unknown = unknown || unanswered || rec.InDoubt || isInDoubt(rec.Err)
	}

	return sent && unknown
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
