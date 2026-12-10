package aerospike

import (
	"context"
	"encoding/binary"
	"slices"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"golang.org/x/sync/errgroup"
)

// An unfinished record (utxo.UnfinishedListWriter) is a single record with the creating bin set,
// the bin a multi-record create holds until its last page is written. The Lua spend and the native
// spend refuse any spend of a record with it, whatever the caller's flags, the subtree pre-check
// reads such a record as missing, and setMined clears it. A single-record create never sets it
// otherwise, so a single record that holds it is an unfinished one.

var _ utxo.UnfinishedListWriter = (*Store)(nil)

// unfinishedBatchSize bounds the records one batch call of FinishUnfinished or UnwindUnfinished
// writes or reads, and unfinishedWidth how many such calls run at once.
const (
	unfinishedBatchSize = 2048
	unfinishedWidth     = 32
)

// unfinishedCreate marks a create as an unfinished one.
type unfinishedCreate struct{}

// unfinishedCreate is the item's unfinished create, nil for a plain create.
func (b *BatchStoreItem) unfinishedCreate() *unfinishedCreate {
	if b.lanes == nil {
		return nil
	}

	return b.lanes.unfinished
}

// NetsAboveCheckpoint implements utxo.UnfinishedListWriter: utxostore_nettedListWrite.
func (s *Store) NetsAboveCheckpoint() bool {
	return s.settings != nil && s.settings.UtxoStore.NettedListWrite
}

// UnfinishedRecordFits implements utxo.UnfinishedListWriter: tx has at least one output, every
// output fits the master record, and its body is stored inline (storesExternally).
// A transaction this large in bytes can still come back from the server as too big for one record,
// and its unfinished create then fails.
func (s *Store) UnfinishedRecordFits(tx *bt.Tx) bool {
	return len(tx.Outputs) > 0 && len(tx.Outputs) <= s.utxoBatchSize && !s.storesExternally(tx)
}

// storesExternally reports whether sendStoreBatch keeps tx's body in the blob store, as it decides it.
func (s *Store) storesExternally(tx *bt.Tx) bool {
	return s.settings.UtxoStore.ExternalizeAllTransactions || extendedTxSize(tx) > MaxTxSizeInStoreInBytes
}

// CreateUnfinished implements utxo.UnfinishedListWriter.
func (s *Store) CreateUnfinished(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) (*meta.Data, error) {
	if !s.UnfinishedRecordFits(tx) {
		return nil, errors.NewProcessingError("[CreateUnfinished] %s cannot be written unfinished (UnfinishedRecordFits)", tx.TxIDChainHash())
	}

	return s.create(ctx, tx, blockHeight, &unfinishedCreate{}, opts...)
}

// withUnfinished turns the bins of a plain create into those of an unfinished one: the creating bin
// set on its only record.
func withUnfinished(bins [][]*aerospike.Bin, unfinished *unfinishedCreate) ([][]*aerospike.Bin, error) {
	if unfinished == nil {
		return bins, nil
	}

	if len(bins) != 1 {
		return nil, errors.NewProcessingError("an unfinished create needs one record, this one needs %d", len(bins))
	}

	record := make([]*aerospike.Bin, 0, len(bins[0])+1)

	for _, bin := range bins[0] {
		if bin.Name != fields.Creating.String() {
			record = append(record, bin)
		}
	}

	record = append(record, aerospike.NewBin(fields.Creating.String(), true))

	return [][]*aerospike.Bin{record}, nil
}

// unfinishedFilter matches a record CreateUnfinished leaves: the creating bin on a single inline
// record. A multi-record or external create also holds the bin until its own create clears it, and
// is never matched, whatever the settings are when the record is found.
func unfinishedFilter() *aerospike.Expression {
	extra, external := fields.TotalExtraRecs.String(), fields.External.String()

	return aerospike.ExpAnd(
		aerospike.ExpBinExists(fields.Creating.String()),
		aerospike.ExpOr(aerospike.ExpNot(aerospike.ExpBinExists(extra)), aerospike.ExpEq(aerospike.ExpIntBin(extra), aerospike.ExpIntVal(0))),
		aerospike.ExpOr(aerospike.ExpNot(aerospike.ExpBinExists(external)), aerospike.ExpEq(aerospike.ExpBoolBin(external), aerospike.ExpBoolVal(false))),
	)
}

// WriteClaims implements utxo.UnfinishedListWriter. One write per parent sets each claimed output
// spent as the Lua spend writes it (the utxos entry with the spending data appended, spentUtxos, the
// spend height and the spender's lane position), on condition that the record is still unfinished and
// every claimed output still holds its bare unspent entry, and the parent is not conflicting, nor
// locked unless ignoreLocked is set, as the Lua spend checks. A finished, conflicting or such a
// locked parent, a frozen output or a claim a retry already landed fails that condition, so nothing
// is written twice, over a freeze or past a lock, and the parent answers ErrTxExists. Its
// children then spend those outputs as ordinary spends, which a still-unfinished parent refuses as
// creating.
func (s *Store) WriteClaims(ctx context.Context, parents []*bt.Tx, claims [][]utxo.PrefilledSpend, blockHeight uint32, ignoreLocked bool) []error {
	errs := make([]error, len(parents))
	if len(claims) != len(parents) {
		for k := range errs {
			errs[k] = errors.NewProcessingError("[WriteClaims] %d claim sets for %d parents", len(claims), len(parents))
		}

		return errs
	}

	s.forUnfinishedChunks(ctx, len(parents), errs, func(start, end int) {
		records := make([]aerospike.BatchRecordIfc, 0, end-start)
		policy := util.GetAerospikeBatchWritePolicy(s.settings)
		policy.RecordExistsAction = aerospike.UPDATE_ONLY
		// A conflicting record is being settled (SettleUnfinished): it is never finished as valid.
		policy.FilterExpression = aerospike.ExpAnd(unfinishedFilter(), binNotTrue(fields.Conflicting))

		for k := start; k < end; k++ {
			ops, key, unspent, err := s.claimOps(parents[k], claims[k], blockHeight)
			if err != nil {
				errs[k] = err
				records = append(records, aerospike.NewBatchRead(nil, placeholderKey, nil))

				continue
			}

			conditions := []*aerospike.Expression{unfinishedFilter(), binNotTrue(fields.Conflicting)}
			if !ignoreLocked {
				conditions = append(conditions, binNotTrue(fields.Locked))
			}

			recordPolicy := *policy
			recordPolicy.FilterExpression = aerospike.ExpAnd(append(conditions, unspent...)...)

			records = append(records, aerospike.NewBatchWrite(&recordPolicy, key, ops...))
		}

		batchErr := s.batchOperate(boundedBatchPolicy(ctx, util.GetAerospikeBatchPolicy(s.settings)), records)

		for n, record := range records {
			k := start + n
			if errs[k] != nil {
				continue
			}

			switch recErr := record.BatchRec().Err; {
			case recErr == nil && batchErr == nil:
			case recErr != nil && recErr.Matches(types.FILTERED_OUT):
				errs[k] = errors.NewTxExistsError("[WriteClaims] %s is finished, conflicting, locked, or a claimed output is no longer unspent", parents[k].TxIDChainHash())
			case recErr != nil:
				errs[k] = errors.NewStorageError("[WriteClaims] writing the claims on %s failed", parents[k].TxIDChainHash(), recErr)
			default:
				errs[k] = errors.NewStorageError("[WriteClaims] writing the claims on %s failed", parents[k].TxIDChainHash(), batchErr)
			}
		}
	})

	return errs
}

// binNotTrue matches a record whose boolean bin is absent or not true.
func binNotTrue(bin fields.FieldName) *aerospike.Expression {
	return aerospike.ExpOr(
		aerospike.ExpNot(aerospike.ExpBinExists(bin.String())),
		aerospike.ExpNot(aerospike.ExpEq(aerospike.ExpBoolBin(bin.String()), aerospike.ExpBoolVal(true))),
	)
}

// claimOps is the write of one parent's claims, and for each claimed output the condition that its
// utxos entry is still the bare unspent hash.
func (s *Store) claimOps(parent *bt.Tx, claims []utxo.PrefilledSpend, blockHeight uint32) ([]*aerospike.Operation, *aerospike.Key, []*aerospike.Expression, error) {
	txid := parent.TxIDChainHash()

	if !s.UnfinishedRecordFits(parent) {
		return nil, nil, nil, errors.NewProcessingError("[WriteClaims] %s cannot be written unfinished (UnfinishedRecordFits)", txid)
	}

	key, err := aerospike.NewKey(s.namespace, s.setName, txid[:])
	if err != nil {
		return nil, nil, nil, errors.NewProcessingError("[WriteClaims] key for %s", txid, err)
	}

	ops := make([]*aerospike.Operation, 0, len(claims)+3)
	unspent := make([]*aerospike.Expression, 0, len(claims))
	maxSpent, maxLane := -1, -1
	seen := make(map[uint32]bool, len(claims))

	for _, c := range claims {
		offset := int(c.Vout)

		if offset >= len(parent.Outputs) || seen[c.Vout] || c.SpendingData == nil {
			return nil, nil, nil, errors.NewProcessingError("[WriteClaims] %s output %d cannot be claimed", txid, c.Vout)
		}

		seen[c.Vout] = true

		hash, err := util.UTXOHashFromOutput(txid, parent.Outputs[offset], c.Vout)
		if err != nil {
			return nil, nil, nil, errors.NewProcessingError("[WriteClaims] %s output %d", txid, c.Vout, err)
		}

		if c.UTXOHash != nil && *c.UTXOHash != *hash {
			return nil, nil, nil, errors.NewUtxoHashMismatchError("[WriteClaims] %s output %d does not match the spender's input", txid, c.Vout)
		}

		unspent = append(unspent, aerospike.ExpEq(
			aerospike.ExpListGetByIndex(aerospike.ListReturnTypeValue, aerospike.ExpTypeBLOB, aerospike.ExpIntVal(int64(offset)), aerospike.ExpListBin(fields.Utxos.String())),
			aerospike.ExpBlobVal(hash[:]),
		))

		entry := make([]byte, 0, 32+36)
		entry = append(entry, hash[:]...)
		entry = append(entry, c.SpendingData.Bytes()...)

		ops = append(ops, aerospike.ListSetOp(fields.Utxos.String(), offset, aerospike.NewBytesValue(entry)))

		maxSpent = max(maxSpent, offset)

		if c.SpenderLanePosition != lane.None {
			maxLane = max(maxLane, offset)
		}
	}

	ops = append(ops, aerospike.AddOp(aerospike.NewBin(fields.SpentUtxos.String(), len(claims))))

	if maxSpent >= 0 {
		heights := make([]byte, (maxSpent+1)*4)
		for _, c := range claims {
			binary.LittleEndian.PutUint32(heights[int(c.Vout)*4:], blockHeight)
		}

		ops = append(ops, aerospike.PutOp(aerospike.NewBin(fields.SpendHeights.String(), heights)))
	}

	if maxLane >= 0 {
		slots := make([]byte, (maxLane+1)*8)
		for _, c := range claims {
			if c.SpenderLanePosition != lane.None {
				binary.LittleEndian.PutUint64(slots[int(c.Vout)*8:], c.SpenderLanePosition)
			}
		}

		ops = append(ops, aerospike.PutOp(aerospike.NewBin(fields.SpendingLanePositions.String(), slots)))
	}

	return ops, key, unspent, nil
}

// boundedBatchPolicy is a copy of policy with its timeouts cut to what is left of ctx's deadline, so
// a batch does not outlive the call that waits for it.
func boundedBatchPolicy(ctx context.Context, policy *aerospike.BatchPolicy) *aerospike.BatchPolicy {
	bounded := *policy
	boundTimeouts(ctx, &bounded.BasePolicy)

	return &bounded
}

// boundTimeouts cuts policy's total and socket timeouts to what is left of ctx's deadline.
func boundTimeouts(ctx context.Context, policy *aerospike.BasePolicy) {
	deadline, ok := ctx.Deadline()
	if !ok {
		return
	}

	left := max(time.Until(deadline), time.Millisecond)

	if policy.TotalTimeout == 0 || policy.TotalTimeout > left {
		policy.TotalTimeout = left
	}

	if policy.SocketTimeout == 0 || policy.SocketTimeout > left {
		policy.SocketTimeout = left
	}
}

// SpendInputs implements utxo.UnfinishedListWriter.
func (s *Store) SpendInputs(ctx context.Context, tx *bt.Tx, blockHeight uint32, lanePos uint64, inputs []bool,
	flags utxo.IgnoreFlags) (spends []*utxo.Spend, err error) {
	defer func() {
		handleSpendPanic(recover(), &err, s.logger)
	}()

	call, err := s.prepareSpendCallInputs(tx, blockHeight, lanePos, inputs, flags)
	if err != nil {
		return nil, err
	}

	s.enqueueSpendItems(ctx, call.toEnqueue)

	spends, err = s.finishSpendCall(ctx, call)
	if err == nil {
		s.countSpendLanes(spends, lanePos)
	}

	return spends, err
}

// FinishUnfinished implements utxo.UnfinishedListWriter: it deletes the creating bin of each record
// unfinishedFilter matches, a single inline record holding it. Any other record is not written.
func (s *Store) FinishUnfinished(ctx context.Context, txids []chainhash.Hash) []error {
	errs := make([]error, len(txids))

	s.forUnfinishedChunks(ctx, len(txids), errs, func(start, end int) {
		records := make([]aerospike.BatchRecordIfc, 0, end-start)
		policy := util.GetAerospikeBatchWritePolicy(s.settings)
		policy.RecordExistsAction = aerospike.UPDATE_ONLY
		// A conflicting record is being settled (SettleUnfinished): it is never finished as valid.
		policy.FilterExpression = aerospike.ExpAnd(unfinishedFilter(), binNotTrue(fields.Conflicting))

		for k := start; k < end; k++ {
			key, err := aerospike.NewKey(s.namespace, s.setName, txids[k][:])
			if err != nil {
				errs[k] = errors.NewProcessingError("[FinishUnfinished] key for %s", txids[k], err)
				records = append(records, aerospike.NewBatchRead(nil, placeholderKey, nil))

				continue
			}

			records = append(records, aerospike.NewBatchWrite(policy, key, aerospike.PutOp(aerospike.NewBin(fields.Creating.String(), nil))))
		}

		batchErr := s.batchOperate(boundedBatchPolicy(ctx, util.GetAerospikeBatchPolicy(s.settings)), records)

		for n, record := range records {
			k := start + n
			if errs[k] != nil {
				continue
			}

			switch recErr := record.BatchRec().Err; {
			case recErr == nil && batchErr == nil:
			case recErr != nil && recErr.Matches(types.FILTERED_OUT):
				// Already finished, or conflicting and being settled.
				if _, conflicting, readErr := s.readSettleState(txids[k]); readErr != nil {
					errs[k] = readErr
				} else if conflicting {
					errs[k] = errors.NewTxConflictingError("[FinishUnfinished] %s is conflicting", txids[k])
				}
			case recErr != nil && recErr.Matches(types.KEY_NOT_FOUND_ERROR):
				errs[k] = errors.NewTxNotFoundError("[FinishUnfinished] %s has no record", txids[k])
			case recErr != nil:
				errs[k] = errors.NewStorageError("[FinishUnfinished] finishing %s failed", txids[k], recErr)
			default:
				errs[k] = errors.NewStorageError("[FinishUnfinished] finishing %s failed", txids[k], batchErr)
			}
		}
	})

	return errs
}

// UnwindUnfinished implements utxo.UnfinishedListWriter. It reads which records are still unfinished
// (the shape unfinishedFilter matches), reverses every input's spend those transactions own (the
// ownership check of the unspend leaves an output another transaction spent as it is, and a parent
// that has no record is skipped), the claims their parents hold for them included, and only then
// deletes each record, if it is still unfinished. A record holding a claim of a transaction whose
// record stays (finished, in txs or not, or itself left whole) is left whole, so that transaction
// keeps the output it spent. A failure leaves the rest for a repeat, which finds the same records
// unfinished.
func (s *Store) UnwindUnfinished(ctx context.Context, txs []*bt.Tx, txids []chainhash.Hash) ([]bool, error) {
	if len(txs) != len(txids) {
		return nil, errors.NewProcessingError("[UnwindUnfinished] %d transactions for %d txids", len(txs), len(txids))
	}

	unfinished := make([]bool, len(txids))
	exists := make([]bool, len(txids))
	readErrs := make([]error, len(txids))
	claimants := make([][]chainhash.Hash, len(txids))

	index := make(map[chainhash.Hash]int, len(txids))
	for k, id := range txids {
		index[id] = k
	}

	s.forUnfinishedChunks(ctx, len(txids), readErrs, func(start, end int) {
		records := make([]aerospike.BatchRecordIfc, 0, end-start)
		policy := aerospike.NewBatchReadPolicy()

		for k := start; k < end; k++ {
			key, err := aerospike.NewKey(s.namespace, s.setName, txids[k][:])
			if err != nil {
				readErrs[k] = err
				records = append(records, aerospike.NewBatchRead(nil, placeholderKey, nil))

				continue
			}

			records = append(records, aerospike.NewBatchRead(policy, key, []string{
				fields.Creating.String(), fields.TotalExtraRecs.String(), fields.External.String(), fields.Utxos.String(),
			}))
		}

		batchErr := s.batchOperate(boundedBatchPolicy(ctx, util.GetAerospikeBatchPolicy(s.settings)), records)

		for n, record := range records {
			k := start + n
			if readErrs[k] != nil {
				continue
			}

			rec := record.BatchRec()

			switch {
			case rec.Err != nil && rec.Err.Matches(types.KEY_NOT_FOUND_ERROR):
			case rec.Err != nil:
				readErrs[k] = rec.Err
			case batchErr != nil && rec.Record == nil:
				readErrs[k] = batchErr
			case rec.Record != nil:
				exists[k] = true
				unfinished[k] = unfinishedShape(rec.Record.Bins)
				if unfinished[k] {
					claimants[k] = claimantsOf(rec.Record.Bins, txids[k])
				}
			}
		}
	})

	for k, err := range readErrs {
		if err != nil {
			return nil, errors.NewStorageError("[UnwindUnfinished] reading %s failed", txids[k], err)
		}
	}

	// A claimant outside txs stays when its record is finished.
	for k := range txids {
		for _, claimant := range claimants[k] {
			if _, in := index[claimant]; in {
				continue
			}

			// An Aerospike read takes no context, so the loop checks it.
			if err := ctx.Err(); err != nil {
				return nil, errors.NewStorageError("[UnwindUnfinished] reading the claimants of %s stopped", txids[k], err)
			}

			finished, err := s.RecordFinished(ctx, claimant)
			if err != nil {
				return nil, errors.NewStorageError("[UnwindUnfinished] reading %s, a claimant of %s, failed", claimant, txids[k], err)
			}

			if finished {
				unfinished[k] = false
				break
			}
		}
	}

	// A claimant in txs stays when its record exists and is not unwound, so a record it claims
	// from stays too, and so on up its ancestors.
	for changed := true; changed; {
		changed = false

		for k := range txids {
			if !unfinished[k] {
				continue
			}

			for _, claimant := range claimants[k] {
				if c, in := index[claimant]; in && exists[c] && !unfinished[c] {
					unfinished[k] = false
					changed = true

					break
				}
			}
		}
	}

	var g errgroup.Group

	g.SetLimit(unfinishedWidth)

	for k := range txs {
		if !unfinished[k] {
			continue
		}

		g.Go(func() error {
			// A server proven at start-up to skip the hash check reverses by outpoint, under the
			// ownership check alone, so the previous outputs this caller carries do not decide: an earlier
			// writer may have spent an input with other ones, or this caller may have none (the
			// outpoint-only path below the checkpoint). The refusal that makes a record dead holds for every
			// writer, so no writer can finish it meanwhile. Any other server reverses with the hash.
			spendsOf := utxo.GetSpends
			if s.OutpointOnlySpendReady() {
				spendsOf = utxo.GetSpendsOutpointOnly
			}

			spends, err := spendsOf(txs[k])
			if err != nil {
				return err
			}

			for _, sp := range spends {
				// Each reversal is bounded by its own write policy; none starts after the deadline.
				if err := ctx.Err(); err != nil {
					return errors.NewStorageError("[UnwindUnfinished] reversing %s's spends stopped", txids[k], err)
				}

				if err := s.unspendLua(ctx, sp); err != nil && !errors.Is(err, errors.ErrNotFound) && !errors.Is(err, errors.ErrTxNotFound) {
					return errors.NewStorageError("[UnwindUnfinished] reversing %s's spend of %s:%d failed", txids[k], sp.TxID, sp.Vout, err)
				}
			}

			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return nil, err
	}

	gone := make([]bool, len(txids))
	for k := range txids {
		gone[k] = !exists[k]
	}

	for k := range txs {
		if !unfinished[k] {
			continue
		}

		g.Go(func() error {
			key, err := aerospike.NewKey(s.namespace, s.setName, txids[k][:])
			if err != nil {
				return err
			}

			if err := ctx.Err(); err != nil {
				return errors.NewStorageError("[UnwindUnfinished] deleting %s stopped", txids[k], err)
			}

			policy := util.GetAerospikeWritePolicy(s.settings, 0)
			policy.FilterExpression = unfinishedFilter()
			boundTimeouts(ctx, &policy.BasePolicy)

			_, aErr := s.client.Delete(policy, key)

			switch {
			case aErr == nil || aErr.Matches(types.KEY_NOT_FOUND_ERROR):
				gone[k] = true
			case aErr.Matches(types.FILTERED_OUT):
				// Finished meanwhile: the record stays.
			default:
				return errors.NewStorageError("[UnwindUnfinished] deleting %s failed", txids[k], aErr)
			}

			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return nil, err
	}

	return gone, nil
}

// unfinishedShape reports whether bins, a record's creating, extra-record and external bins, are those
// of a record CreateUnfinished leaves, as unfinishedFilter matches it.
func unfinishedShape(bins aerospike.BinMap) bool {
	creating, _ := bins[fields.Creating.String()].(bool)
	extra, _ := bins[fields.TotalExtraRecs.String()].(int)
	external, _ := bins[fields.External.String()].(bool)

	return creating && extra == 0 && !external
}

// claimantsOf returns the spenders named in bins' utxos entries, the record's own txid left out.
// Every spent output of an unfinished record is a claim, since a spend refuses the record.
func claimantsOf(bins aerospike.BinMap, self chainhash.Hash) []chainhash.Hash {
	utxos, _ := bins[fields.Utxos.String()].([]interface{})

	var spenders []chainhash.Hash

	for _, u := range utxos {
		entry, _ := u.([]byte)
		if len(entry) < 32+32 {
			continue
		}

		var spender chainhash.Hash

		copy(spender[:], entry[32:64])

		if spender != self && !slices.Contains(spenders, spender) {
			spenders = append(spenders, spender)
		}
	}

	return spenders
}

// RecordFinished implements utxo.UnfinishedListWriter.
func (s *Store) RecordFinished(ctx context.Context, txid chainhash.Hash) (bool, error) {
	md, err := s.Get(ctx, &txid, fields.Creating)

	switch {
	case errors.Is(err, errors.ErrTxNotFound):
		return false, nil
	case err != nil:
		return false, err
	default:
		return !md.Creating, nil
	}
}

// readUnfinished reads whether txid's master record exists and whether it is one CreateUnfinished
// left unfinished (unfinishedShape). Another kind of create still running holds the creating bin too,
// and reads as an existing record.
func (s *Store) readUnfinished(ctx context.Context, txid *chainhash.Hash) (exists, unfinished bool, err error) {
	if err := ctx.Err(); err != nil {
		return false, false, err
	}

	key, err := aerospike.NewKey(s.namespace, s.setName, uaerospike.CalculateKeySource(txid, 0, s.utxoBatchSize))
	if err != nil {
		return false, false, err
	}

	policy := util.GetAerospikeReadPolicy(s.settings)
	boundTimeouts(ctx, policy)

	rec, aErr := s.client.Get(policy, key, fields.Creating.String(), fields.TotalExtraRecs.String(), fields.External.String())
	if aErr != nil {
		if aErr.Matches(types.KEY_NOT_FOUND_ERROR) {
			return false, false, nil
		}

		return false, false, aErr
	}

	return true, unfinishedShape(rec.Bins), nil
}

// FinishFoundUnfinished implements utxo.UnfinishedListWriter. A spend refuses an unfinished record,
// so every output it holds spent is a claim WriteClaims wrote after its spender's record was created.
// Only an unwind deletes that spender, and it reverses the claim first, so every claim is kept.
func (s *Store) FinishFoundUnfinished(ctx context.Context, _ *bt.Tx, txid chainhash.Hash) error {
	// A conflicting record is left for the caller to read: it is settled, or being settled.
	if errs := s.FinishUnfinished(ctx, []chainhash.Hash{txid}); errs[0] != nil && !errors.Is(errs[0], errors.ErrTxConflicting) {
		return errs[0]
	}

	return nil
}

// SettleUnfinished implements utxo.UnfinishedListWriter. It settles tx's unfinished record as
// conflicting, as main creates a block's double spend, in three writes. Each leaves a state the next
// call carries on from:
//  1. the setConflicting script, filtered to apply only while the record is still unfinished. It
//     also stamps the delete height. A finish refuses a conflicting record, so from here the record
//     is never finished as valid. The parents then list tx as a conflicting child, as SetConflicting
//     does; a settle carried on repeats that;
//  2. the reversal of every spend tx owns, under the unspend's ownership check, so the conflicting
//     record owns no output, as on main;
//  3. the clear of the creating bin, filtered on the conflicting flag.
//
// settled is false when the record is finished and not conflicting: another writer finished it
// first. A record another kind of create holds (UnfinishedRecordFits) is not settled either.
func (s *Store) SettleUnfinished(ctx context.Context, tx *bt.Tx, txid chainhash.Hash) (settled bool, err error) {
	creating, conflicting, err := s.readSettleState(txid)
	if err != nil {
		return false, err
	}

	if !creating {
		return conflicting, nil
	}

	if !conflicting {
		marked, err := s.markUnfinishedConflicting(ctx, txid)
		if err != nil {
			return false, err
		}

		if !marked {
			if creating, conflicting, err = s.readSettleState(txid); err != nil {
				return false, err
			}

			if !creating {
				return conflicting, nil
			}

			if !conflicting {
				return false, errors.NewProcessingError("[SettleUnfinished] %s holds the creating bin of another kind of create", txid)
			}
		}
	}

	if err := s.settleStep(txid, 1); err != nil {
		return false, err
	}

	// A settle carried on after a stop repeats the parents' update, which adds T only once.
	if err := s.updateParentConflictingChildren(tx); err != nil {
		return false, err
	}

	if err := s.giveBackSpends(ctx, tx, txid); err != nil {
		return false, err
	}

	if err := s.settleStep(txid, 2); err != nil {
		return false, err
	}

	if err := s.clearSettledCreating(ctx, txid); err != nil {
		return false, err
	}

	return true, nil
}

// readSettleState reads whether txid's record holds the creating bin and the conflicting flag.
func (s *Store) readSettleState(txid chainhash.Hash) (creating, conflicting bool, err error) {
	key, aErr := aerospike.NewKey(s.namespace, s.setName, txid[:])
	if aErr != nil {
		return false, false, errors.NewProcessingError("[SettleUnfinished] key for %s", txid, aErr)
	}

	rec, aErr := s.client.Get(util.GetAerospikeReadPolicy(s.settings), key, fields.Creating.String(), fields.Conflicting.String())
	if aErr != nil {
		if aErr.Matches(types.KEY_NOT_FOUND_ERROR) {
			return false, false, errors.NewTxNotFoundError("[SettleUnfinished] %s has no record", txid)
		}

		return false, false, errors.NewStorageError("[SettleUnfinished] reading %s failed", txid, aErr)
	}

	creating, _ = rec.Bins[fields.Creating.String()].(bool)
	conflicting, _ = rec.Bins[fields.Conflicting.String()].(bool)

	return creating, conflicting, nil
}

// markUnfinishedConflicting is step 1 of SettleUnfinished: SetConflicting's script for one record,
// filtered on the record still being unfinished. marked is false when the filter left it.
func (s *Store) markUnfinishedConflicting(ctx context.Context, txid chainhash.Hash) (marked bool, err error) {
	key, aErr := aerospike.NewKey(s.namespace, s.setName, txid[:])
	if aErr != nil {
		return false, errors.NewProcessingError("[SettleUnfinished] key for %s", txid, aErr)
	}

	policy := aerospike.NewBatchUDFPolicy()
	policy.FilterExpression = unfinishedFilter()

	record := s.teranodeBatchRecord(policy, LuaPackage, key, subOpSetConflicting, "setConflicting",
		true,
		int(s.GetBlockHeight()),
		s.settings.GetUtxoStoreSpentDeleteRetention(),
	)

	batchErr := s.batchOperate(boundedBatchPolicy(ctx, util.GetAerospikeBatchPolicy(s.settings)), []aerospike.BatchRecordIfc{record})

	if br := record.BatchRec(); br != nil && br.Err != nil && br.Err.Matches(types.FILTERED_OUT) {
		return false, nil
	}

	res, err := s.teranodeBatchRecordResponse("[SettleUnfinished] marking "+txid.String(), record)
	if err != nil {
		return false, err
	}

	if res.Status != LuaStatusOK {
		return false, errors.NewStorageError("[SettleUnfinished] marking %s conflicting failed: %s", txid, res.Message)
	}

	if batchErr != nil {
		return false, errors.NewStorageError("[SettleUnfinished] marking %s conflicting failed", txid, batchErr)
	}

	if err := s.propagateConflictingDAHSignals([]aerospike.BatchRecordIfc{record}, []*chainhash.Hash{&txid}, s.GetBlockHeight()); err != nil {
		return false, err
	}

	return true, nil
}

// giveBackSpends is step 2 of SettleUnfinished: it reverses every spend tx owns. The unspend leaves an
// output another transaction spent as it is, and skips a parent that has no record.
func (s *Store) giveBackSpends(ctx context.Context, tx *bt.Tx, txid chainhash.Hash) error {
	// A server proven at start-up to skip the hash check reverses by outpoint, under the ownership
	// check alone, as UnwindUnfinished does. Any other server reverses with the hash.
	spendsOf := utxo.GetSpends
	if s.OutpointOnlySpendReady() {
		spendsOf = utxo.GetSpendsOutpointOnly
	}

	spends, err := spendsOf(tx)
	if err != nil {
		return err
	}

	for _, sp := range spends {
		// An Aerospike write takes no context, so the loop checks it.
		if err := ctx.Err(); err != nil {
			return errors.NewStorageError("[SettleUnfinished] giving back %s's spends stopped", txid, err)
		}

		if err := s.unspendLua(ctx, sp); err != nil && !errors.Is(err, errors.ErrNotFound) && !errors.Is(err, errors.ErrTxNotFound) {
			return errors.NewStorageError("[SettleUnfinished] giving back %s's spend of %s:%d failed", txid, sp.TxID, sp.Vout, err)
		}
	}

	return nil
}

// clearSettledCreating is step 3 of SettleUnfinished: it clears the creating bin of a conflicting
// record. A record whose bin is already clear is left as it is.
func (s *Store) clearSettledCreating(ctx context.Context, txid chainhash.Hash) error {
	key, aErr := aerospike.NewKey(s.namespace, s.setName, txid[:])
	if aErr != nil {
		return errors.NewProcessingError("[SettleUnfinished] key for %s", txid, aErr)
	}

	policy := util.GetAerospikeWritePolicy(s.settings, 0)
	policy.RecordExistsAction = aerospike.UPDATE_ONLY
	policy.FilterExpression = aerospike.ExpAnd(
		aerospike.ExpBinExists(fields.Creating.String()),
		aerospike.ExpEq(aerospike.ExpBoolBin(fields.Conflicting.String()), aerospike.ExpBoolVal(true)),
	)
	boundTimeouts(ctx, &policy.BasePolicy)

	aErr = s.client.PutBins(policy, key, aerospike.NewBin(fields.Creating.String(), nil))

	switch {
	case aErr == nil:
		return nil
	case aErr.Matches(types.FILTERED_OUT):
		creating, conflicting, err := s.readSettleState(txid)
		if err != nil {
			return err
		}

		if creating || !conflicting {
			return errors.NewProcessingError("[SettleUnfinished] %s changed while it was settled", txid)
		}

		return nil
	case aErr.Matches(types.KEY_NOT_FOUND_ERROR):
		return errors.NewTxNotFoundError("[SettleUnfinished] %s has no record", txid)
	default:
		return errors.NewStorageError("[SettleUnfinished] clearing %s's creating bin failed", txid, aErr)
	}
}

// settleStep runs the test-only hook after step of SettleUnfinished, which stops the settle there
// when it answers true.
func (s *Store) settleStep(txid chainhash.Hash, step int) error {
	if s.settleAfterStep != nil && s.settleAfterStep(step) {
		return errors.NewProcessingError("[SettleUnfinished] %s stopped after step %d", txid, step)
	}

	return nil
}

// forUnfinishedChunks runs call over [0, n) in chunks of unfinishedBatchSize, unfinishedWidth at a
// time. A chunk that does not start because ctx ended has its errs set.
func (s *Store) forUnfinishedChunks(ctx context.Context, n int, errs []error, call func(start, end int)) {
	var g errgroup.Group

	g.SetLimit(unfinishedWidth)

	for start := 0; start < n; start += unfinishedBatchSize {
		end := min(start+unfinishedBatchSize, n)

		g.Go(func() error {
			if err := ctx.Err(); err != nil {
				for k := start; k < end; k++ {
					errs[k] = err
				}

				return nil
			}

			call(start, end)

			return nil
		})
	}

	_ = g.Wait()
}
