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
	spendpkg "github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"golang.org/x/sync/errgroup"
)

// An unfinished record (utxo.UnfinishedListWriter) is a single record with the creating bin set,
// the bin a multi-record create holds until its last page is written. The Lua spend and the native
// spend refuse any spend of a record with it, whatever the caller's flags, the subtree pre-check
// reads such a record as missing, and setMined clears it. An external create also holds the bin
// until it finishes, even on one record, so an unfinished record is a single inline record that
// holds it and is not external (unfinishedFilter, unfinishedShape).

var _ utxo.UnfinishedListWriter = (*Store)(nil)

// unfinishedBatchSize bounds the records one batch call of FinishUnfinished writes, and
// unfinishedWidth how many such calls run at once.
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

		for k := start; k < end; k++ {
			ops, key, unspent, err := s.claimOps(parents[k], claims[k], blockHeight)
			if err != nil {
				errs[k] = err
				records = append(records, aerospike.NewBatchRead(nil, placeholderKey, nil))

				continue
			}

			// A conflicting record is being settled (SettleUnfinished): it is never finished as valid.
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

	// Each claimed output's height and lane position is set at its own offset, the bins grown to cover
	// it, as a spend sets its height: another write's claims on this record keep theirs.
	if maxSpent >= 0 {
		height := make([]byte, spendHeightSize)
		binary.LittleEndian.PutUint32(height, blockHeight)

		ops = append(ops, aerospike.BitResizeOp(aerospike.NewBitPolicy(aerospike.BitWriteFlagsNoFail), fields.SpendHeights.String(),
			(maxSpent+1)*spendHeightSize, aerospike.BitResizeFlagsGrowOnly))

		for _, c := range claims {
			ops = append(ops, aerospike.BitSetOp(aerospike.DefaultBitPolicy(), fields.SpendHeights.String(),
				int(c.Vout)*spendHeightSize*8, spendHeightSize*8, height))
		}
	}

	if maxLane >= 0 {
		ops = append(ops, aerospike.BitResizeOp(aerospike.NewBitPolicy(aerospike.BitWriteFlagsNoFail), fields.SpendingLanePositions.String(),
			(maxLane+1)*slotLanePositionSize, aerospike.BitResizeFlagsGrowOnly))

		for _, c := range claims {
			if c.SpenderLanePosition != lane.None {
				ops = append(ops, aerospike.BitSetOp(aerospike.DefaultBitPolicy(), fields.SpendingLanePositions.String(),
					int(c.Vout)*slotLanePositionSize*8, slotLanePositionSize*8, slotLaneBytes(c.SpenderLanePosition)))
			}
		}
	}

	return ops, key, unspent, nil
}

// boundedBatchPolicy is a copy of policy with its timeouts cut to what is left of ctx's deadline, so
// each attempt of a batch ends by then. The client wrapper's overload retry can still re-send a batch
// the server refused for overload past the deadline, for up to its overload budget (two minutes by
// default), as it does for every store call; the call waits for it, so no write lands after it returns.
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

// PermitRetryBudget is how long one combined SpendAndCreate's finish of a found record, and the probe
// after it, may go on starting repeats of the calls the client refused for a connection permit
// (utxo.WithPermitRetryUntil): the permit wait of one batch call under the configured batch policy
// (uaerospike.PermitWait), which that call's own spend and create could each already take.
func (s *Store) PermitRetryBudget() time.Duration {
	if s.permitRetryBudgetOverride > 0 {
		return s.permitRetryBudgetOverride
	}

	return uaerospike.PermitWait(util.GetAerospikeBatchPolicy(s.settings).TotalTimeout)
}

// Pauses between the attempts of permitRetryErr: the first, doubled after each refusal up to the most.
const (
	permitRetryFirstPause = 10 * time.Millisecond
	permitRetryMaxPause   = time.Second
)

// permitRetryErr runs send, and runs it again while the client refuses it for a connection permit
// (uaerospike.PermitTimeoutError), which sends nothing. No repeat starts after ctx's deadline, or
// after the bound utxo.WithPermitRetryUntil put on ctx when that comes first; the last refusal is
// answered then. The first attempt always runs. Each attempt waits for its permit under its own
// policy, so the bound limits when a repeat starts, not how long it waits. A ctx with neither runs send
// once. send builds its policy itself, so each attempt's timeouts are cut to what is left when it
// starts.
func (s *Store) permitRetryErr(ctx context.Context, send func() error) error {
	until, bounded := ctx.Deadline()
	if bound, ok := utxo.PermitRetryUntil(ctx); ok && (!bounded || bound.Before(until)) {
		until, bounded = bound, true
	}

	pause := permitRetryFirstPause

	var err error

	for attempt := 0; ; attempt++ {
		if attempt > 0 && (ctx.Err() != nil || !time.Now().Before(until)) {
			return err
		}

		err = send()

		var refusal *uaerospike.PermitTimeoutError
		if !bounded || !errors.As(err, &refusal) {
			return err
		}

		timer := time.NewTimer(min(pause, max(time.Until(until), 0)))

		select {
		case <-ctx.Done():
			timer.Stop()

			return err
		case <-timer.C:
		}

		pause = min(2*pause, permitRetryMaxPause)
	}
}

// Calls the test-only permitRefused hook names: a client call permitRetry sends, and a give-back's
// unspend.
const (
	permitCallStore   = "store"
	permitCallUnspend = "unspend"
)

// refusedForTest reports whether the test-only permitRefused hook refuses call as the client does
// when no connection permit comes.
func (s *Store) refusedForTest(call string) bool {
	return s.permitRefused != nil && s.permitRefused(call)
}

// permitRetry is permitRetryErr for a client call.
func (s *Store) permitRetry(ctx context.Context, send func() aerospike.Error) aerospike.Error {
	err := s.permitRetryErr(ctx, func() error {
		if s.refusedForTest(permitCallStore) {
			return uaerospike.NewPermitTimeoutError()
		}

		if aErr := send(); aErr != nil {
			return aErr
		}

		return nil
	})

	aErr, _ := err.(aerospike.Error)

	return aErr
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

		batchErr := s.permitRetry(ctx, func() aerospike.Error {
			return s.batchOperate(boundedBatchPolicy(ctx, util.GetAerospikeBatchPolicy(s.settings)), records)
		})

		for n, record := range records {
			k := start + n
			if errs[k] != nil {
				continue
			}

			switch recErr := record.BatchRec().Err; {
			case recErr == nil && batchErr == nil:
			case recErr != nil && recErr.Matches(types.FILTERED_OUT):
				// Already finished, or conflicting and being settled. Past the deadline no read starts.
				// A record that holds the creating bin and is not marked at the read was deleted by a
				// release and created again by another writer after the filter refused it: not finished.
				if ctxErr := ctx.Err(); ctxErr != nil {
					errs[k] = errors.NewStorageError("[FinishUnfinished] no time left to read %s", txids[k], ctxErr)

					continue
				}

				if s.finishFilteredBeforeRead != nil {
					s.finishFilteredBeforeRead()
				}

				if state, readErr := s.readSettleState(ctx, txids[k]); readErr != nil {
					errs[k] = readErr
				} else if state.conflicting {
					errs[k] = errors.NewTxConflictingError("[FinishUnfinished] %s is conflicting", txids[k])
				} else if state.creating && state.listShape {
					errs[k] = errors.NewProcessingError("[FinishUnfinished] %s was released and created again, unfinished, by another writer", txids[k])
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

// unfinishedShape reports whether bins, a record's creating, extra-record and external bins, are those
// of a record CreateUnfinished leaves, as unfinishedFilter matches it.
func unfinishedShape(bins aerospike.BinMap) bool {
	creating, _ := bins[fields.Creating.String()].(bool)
	extra, _ := bins[fields.TotalExtraRecs.String()].(int)
	external, _ := bins[fields.External.String()].(bool)

	return creating && extra == 0 && !external
}

// readSpenderRecord reads, for the replay probe, whether txid's master record exists, whether it is
// unfinished (unfinishedShape) and the height it was written at.
func (s *Store) readSpenderRecord(ctx context.Context, txid *chainhash.Hash) (spenderRecord, error) {
	if err := ctx.Err(); err != nil {
		return spenderRecord{}, err
	}

	key, err := aerospike.NewKey(s.namespace, s.setName, uaerospike.CalculateKeySource(txid, 0, s.utxoBatchSize))
	if err != nil {
		return spenderRecord{}, err
	}

	policy := util.GetAerospikeReadPolicy(s.settings)
	boundTimeouts(ctx, policy)

	rec, aErr := s.client.Get(policy, key, fields.Creating.String(), fields.TotalExtraRecs.String(), fields.External.String(),
		fields.UnminedSince.String(), fields.BlockHeights.String())
	if aErr != nil {
		if aErr.Matches(types.KEY_NOT_FOUND_ERROR) {
			return spenderRecord{}, nil
		}

		return spenderRecord{}, aErr
	}

	return spenderRecord{exists: true, unfinished: unfinishedShape(rec.Bins), writtenAt: writtenAt(rec.Bins)}, nil
}

// FinishFoundUnfinished implements utxo.UnfinishedListWriter. A spend refuses an unfinished record,
// so every output it holds spent is a claim WriteClaims wrote after its spender's record was created.
// A settle of that spender gives the claim back itself, so every claim is kept.
func (s *Store) FinishFoundUnfinished(ctx context.Context, _ *bt.Tx, txid chainhash.Hash) error {
	err := s.FinishUnfinished(ctx, []chainhash.Hash{txid})[0]
	if err == nil || !errors.Is(err, errors.ErrTxConflicting) {
		return err
	}

	if s.foundFinishBeforeRead != nil {
		s.foundFinishBeforeRead()
	}

	// FinishUnfinished answers ErrTxConflicting for a finished conflicting record too, which is left as
	// it is. Only a record still marked by a settle or a release keeps the answer. An unfinished record
	// that is not marked was created again by another writer after a release deleted the one the
	// finish found; that release may have given this call's spends back, so it is not finished here.
	state, readErr := s.readSettleState(ctx, txid)

	switch {
	case readErr != nil:
		return readErr
	case !state.creating, !state.conflicting && !state.listShape:
		// Finished, or held by another kind of create, which finishes its own record.
		return nil
	case !state.conflicting:
		return errors.NewProcessingError("%s was released and created again, unfinished, by another writer", txid)
	default:
		return err
	}
}

// ReportUncheckedReleases implements utxo.UnfinishedListWriter. It counts txids as indeterminate
// rollbacks, the outcome of a rollback whose existence probe did not complete, and logs them, as
// unspendRollback logs spends left dangling. A record whose release failed is counted the same way.
func (s *Store) ReportUncheckedReleases(txids []chainhash.Hash) {
	if len(txids) == 0 {
		return
	}

	if prometheusUtxoPartialSpendRollbacks != nil {
		prometheusUtxoPartialSpendRollbacks.WithLabelValues(utxo.RollbackOutcomeIndeterminate).Add(float64(len(txids)))
	}

	shown := txids[:min(len(txids), 10)]

	s.logger.Errorf("[SpendAndCreateMulti] %d transaction(s) the list could not check or clear for a release, so a write the list made for any of them a release deleted may be left dangling, or a record whose release failed keeps its spends, the first %d: %v", len(txids), len(shown), shown)
}

// ReverseMissing implements utxo.UnfinishedListWriter. Like the rollback of a failed spend, it probes for
// tx's record and, when there is none, gives back every spend tx owns under the unspend's ownership
// check and the age rule (giveBackSpends). A second attempt of tx that spends between the probe and the
// give-back, then creates tx, keeps tx with those inputs unspent: the window the rollback of a failed
// spend has on main.
func (s *Store) ReverseMissing(ctx context.Context, tx *bt.Tx, txid chainhash.Hash, blockHeight uint32) (bool, error) {
	if _, err := s.readSettleState(ctx, txid); err == nil {
		return false, nil
	} else if !errors.Is(err, errors.ErrTxNotFound) {
		return false, err
	}

	spends, err := s.settleSpends(tx)
	if err != nil {
		return false, err
	}

	if s.reverseAfterProbe != nil && s.reverseAfterProbe(txid) {
		return false, errors.NewProcessingError("[ReverseMissing] stopped after the probe for %s", txid)
	}

	// A record that appears during the give-back is a later writer's: its spends are left to it.
	if held, err := s.giveBackSpends(ctx, spends, txid, blockHeight, s.recordMissing); err != nil || !held {
		return false, err
	}

	return true, nil
}

// SettleUnfinished implements utxo.UnfinishedListWriter. It settles tx's unfinished record as
// conflicting, as main creates a block's double spend, in four writes. Each leaves a state the next
// call carries on from:
//  1. the setConflicting script, filtered to apply only while the record is still unfinished. A
//     finish refuses a conflicting record, so from here the record is never finished as valid. The
//     parents then list tx as a conflicting child, as SetConflicting does; a settle carried on
//     repeats that;
//  2. the reversal of every spend tx owns, under the unspend's ownership check, so the conflicting
//     record owns no output, as on main;
//  3. the delete height, stamped by the same script filtered on the record being unfinished and
//     conflicting. The pruner deletes on the stamp once step 4 clears the bin (it leaves a record
//     that holds it), so the record owns no spend by then;
//  4. the clear of the creating bin, filtered on the record being unfinished and conflicting.
//
// settled is false when the record is finished and not conflicting: another writer finished it
// first. A record another kind of create holds answers ErrTxCreating and is left as it is.
func (s *Store) SettleUnfinished(ctx context.Context, tx *bt.Tx, txid chainhash.Hash, blockHeight uint32) (settled bool, err error) {
	state, err := s.readSettleState(ctx, txid)
	if err != nil {
		return false, err
	}

	if !state.creating {
		return state.conflicting, nil
	}

	if !state.listShape {
		return false, errNotListRecord(txid)
	}

	// The spends to give back are built first, so a transaction they cannot be built for is never marked.
	spends, err := s.settleSpends(tx)
	if err != nil {
		return false, err
	}

	held, conflicting, err := s.fenceUnfinished(ctx, txid, state)
	if err != nil || !held {
		return conflicting, err
	}

	if err := s.settleStep(txid, 1); err != nil {
		return false, err
	}

	// A settle carried on after a stop repeats the parents' update, which adds T only once.
	if err := s.updateParentConflictingChildren(ctx, tx); err != nil {
		return false, err
	}

	if held, err := s.giveBackSpends(ctx, spends, txid, state.earliestWrite(blockHeight), s.fenceHeld); err != nil {
		return false, err
	} else if !held {
		return false, errors.NewProcessingError("[SettleUnfinished] %s changed while it was settled", txid)
	}

	if err := s.settleStep(txid, 2); err != nil {
		return false, err
	}

	if stamped, err := s.stampSettled(ctx, txid); err != nil {
		return false, err
	} else if !stamped {
		return s.settledElsewhere(ctx, txid)
	}

	if err := s.settleStep(txid, 3); err != nil {
		return false, err
	}

	if err := s.clearSettledCreating(ctx, txid); err != nil {
		return false, err
	}

	return true, nil
}

// ReleaseUnfinished implements utxo.UnfinishedListWriter. It ends where main ends for a refused
// transaction, with no record and no spends, in five writes. Each leaves a state the next call
// carries on from:
//  1. the conflicting mark, filtered on the record still being unfinished, as SettleUnfinished's
//     first write. A finish refuses the record from here;
//  2. the release of every unfinished record that spends one of its outputs (a claim);
//  3. the reversal of every spend tx owns, under the unspend's ownership check;
//  4. the removal of tx from its parents' conflicting children, where a settle carried on may have
//     added it;
//  5. the delete, filtered on the record being unfinished and conflicting.
//
// Before step 2 a release from the root marks every unfinished record that spends tx's outputs, at
// any depth (fenceTree), so no finish lands on one while the walk runs. If one of those spenders is
// already finished (a finish that landed for a child and not its parent, then a crash), nothing is
// released: the walk takes the marks off again (unfenceTree), which also clears a mark a stopped walk
// left, and answers released false, so a later write of tx finishes it. A record that is not the
// stored spender of every one of its inputs keeps its mark, whether a settle gave a spend back or the
// spend never landed, and a later write of that transaction carries the mark on.
//
// released is false when the record is finished: another writer finished it first, or a settle
// did; or, as above, when a spender of it is finished. A record another kind of create holds answers
// ErrTxCreating and is left as it is.
func (s *Store) ReleaseUnfinished(ctx context.Context, tx *bt.Tx, txid chainhash.Hash, blockHeight uint32) (released bool, err error) {
	return s.releaseUnfinished(ctx, tx, txid, nil, blockHeight)
}

// releaseUnfinished is ReleaseUnfinished for txid, a child of the record parent is releasing, when
// parent is set. Its claims on parent are not given back: they go with parent's record, and until
// then they are how a release carried on after a stop finds txid again.
func (s *Store) releaseUnfinished(ctx context.Context, tx *bt.Tx, txid chainhash.Hash, parent *chainhash.Hash, blockHeight uint32) (released bool, err error) {
	state, err := s.readSettleState(ctx, txid)

	switch {
	case errors.Is(err, errors.ErrTxNotFound):
		return true, nil
	case err != nil:
		return false, err
	case !state.creating:
		return false, nil
	case !state.listShape:
		return false, errNotListRecord(txid)
	}

	spends, err := s.settleSpends(tx)
	if err != nil {
		return false, err
	}

	if parent != nil {
		spends = slices.DeleteFunc(spends, func(sp *utxo.Spend) bool { return sp.TxID.IsEqual(parent) })
	}

	// From the fence on, a record gone means another release of it finished first.
	held, _, err := s.fenceUnfinished(ctx, txid, state)
	if errors.Is(err, errors.ErrTxNotFound) {
		return true, nil
	}

	if err != nil || !held {
		return false, err
	}

	if err := s.settleStep(txid, 1); err != nil {
		return false, err
	}

	if parent == nil {
		tree, finished, err := s.fenceTree(ctx, txid)
		if err != nil {
			return false, err
		}

		if finished {
			return false, s.unfenceTree(ctx, tx, txid, tree)
		}
	}

	if err := s.releaseChildren(ctx, txid, blockHeight); err != nil {
		return false, err
	}

	if err := s.settleStep(txid, 2); err != nil {
		return false, err
	}

	if held, err := s.giveBackSpends(ctx, spends, txid, state.earliestWrite(blockHeight), s.fenceHeld); errors.Is(err, errors.ErrTxNotFound) {
		return true, nil
	} else if err != nil {
		return false, err
	} else if !held {
		return false, errors.NewProcessingError("[ReleaseUnfinished] %s changed while it was released", txid)
	}

	if err := s.settleStep(txid, 3); err != nil {
		return false, err
	}

	if err := s.RemoveFromConflictingChildren(ctx, parentRemovals(tx, &txid)); err != nil {
		return false, err
	}

	if err := s.settleStep(txid, 4); err != nil {
		return false, err
	}

	if err := s.deleteReleased(ctx, txid); err != nil {
		return false, err
	}

	return true, nil
}

// errNotListRecord is the answer for a record whose creating bin another kind of create holds: a
// multi-record or external create, never written unfinished.
func errNotListRecord(txid chainhash.Hash) error {
	return errors.NewTxCreatingError("[SettleUnfinished] %s holds the creating bin of another kind of create", txid)
}

// fenceUnfinished marks txid's unfinished record conflicting unless it already is, so no finish
// lands from here. held is false when another writer finished the record first; conflicting then
// says whether it is conflicting.
func (s *Store) fenceUnfinished(ctx context.Context, txid chainhash.Hash, state settleState) (held, conflicting bool, err error) {
	if state.conflicting {
		return true, true, nil
	}

	marked, err := s.markUnfinishedConflicting(ctx, txid)
	if err != nil {
		return false, false, err
	}

	if marked {
		return true, true, nil
	}

	if state, err = s.readSettleState(ctx, txid); err != nil {
		return false, false, err
	}

	if !state.creating {
		return false, state.conflicting, nil
	}

	return false, false, errors.NewProcessingError("[SettleUnfinished] %s changed while it was settled", txid)
}

// fenceTree marks conflicting every unfinished record that spends an output of txid's record, and
// every one that spends theirs, and returns them. finished is true, and the walk stops, at the first
// spender found finished; a record another kind of create holds answers ErrTxCreating.
func (s *Store) fenceTree(ctx context.Context, txid chainhash.Hash) (tree []chainhash.Hash, finished bool, err error) {
	seen := map[chainhash.Hash]struct{}{txid: {}}

	for queue := []chainhash.Hash{txid}; len(queue) > 0; queue = queue[1:] {
		record, err := s.Get(ctx, &queue[0], fields.Utxos)
		if errors.Is(err, errors.ErrTxNotFound) {
			continue
		}

		if err != nil {
			return tree, false, errors.NewStorageError("[ReleaseUnfinished] reading the spenders of %s failed", queue[0], err)
		}

		for _, sd := range record.SpendingDatas {
			if sd == nil || sd.TxID == nil {
				continue
			}

			if _, ok := seen[*sd.TxID]; ok {
				continue
			}

			seen[*sd.TxID] = struct{}{}

			state, err := s.readSettleState(ctx, *sd.TxID)

			switch {
			case errors.Is(err, errors.ErrTxNotFound):
				continue
			case err != nil:
				return tree, false, err
			case !state.creating:
				return tree, true, nil
			case !state.listShape:
				return tree, false, errNotListRecord(*sd.TxID)
			}

			held, _, err := s.fenceUnfinished(ctx, *sd.TxID, state)
			if errors.Is(err, errors.ErrTxNotFound) {
				continue
			}

			if err != nil {
				return tree, false, err
			}

			if !held {
				// Finished by another writer between the read and the mark.
				return tree, true, nil
			}

			tree = append(tree, *sd.TxID)
			queue = append(queue, *sd.TxID)
		}
	}

	return tree, false, nil
}

// unfenceTree takes the conflicting mark off each record of tree and then off tx's, each only while it
// is the stored spender of every one of its inputs (holdsSpends) and, filtered, is unfinished and marked
// with no delete height. Any other record keeps its mark, this walk's own included: a settle gave a
// spend back, the spend never landed, or a settle stamped it. A later write carries that mark on.
func (s *Store) unfenceTree(ctx context.Context, tx *bt.Tx, txid chainhash.Hash, tree []chainhash.Hash) error {
	filter := aerospike.ExpAnd(settledFilter(), aerospike.ExpNot(aerospike.ExpBinExists(fields.DeleteAtHeight.String())))

	unfence := func(body *bt.Tx, id chainhash.Hash) error {
		held, err := s.holdsSpends(ctx, body, id)
		if err != nil || !held {
			return err
		}

		_, err = s.setConflictingFiltered(ctx, id, filter, 0, false)

		return err
	}

	for _, id := range tree {
		record, err := s.Get(ctx, &id, fields.Tx)
		if errors.Is(err, errors.ErrTxNotFound) {
			continue
		}

		if err != nil {
			return errors.NewStorageError("[ReleaseUnfinished] reading %s to take its mark off failed", id, err)
		}

		if record.Tx == nil {
			return errors.NewProcessingError("[ReleaseUnfinished] %s has no body", id)
		}

		if err := unfence(record.Tx, id); err != nil {
			return err
		}
	}

	return unfence(tx, txid)
}

// holdsSpends reports whether txid is still the spender of every input of tx, so no settle or release
// has given one back. An input whose parent has no record counts as held, as a give-back skips it too.
// Past the deadline it starts no read and answers no, so the caller starts no clear either.
func (s *Store) holdsSpends(ctx context.Context, tx *bt.Tx, txid chainhash.Hash) (bool, error) {
	for vin := 0; ; vin++ {
		if err := ctx.Err(); err != nil {
			return false, errors.NewStorageError("[ReleaseUnfinished] checking the spends of %s stopped", txid, err)
		}

		if vin == len(tx.Inputs) {
			return true, nil
		}

		input := tx.Inputs[vin]
		parent := input.PreviousTxIDChainHash()

		key, keyErr := aerospike.NewKey(s.namespace, s.setName, uaerospike.CalculateKeySource(parent, input.PreviousTxOutIndex, s.utxoBatchSize))
		if keyErr != nil {
			return false, errors.NewProcessingError("[ReleaseUnfinished] key for %s:%d", parent, input.PreviousTxOutIndex, keyErr)
		}

		var rec *aerospike.Record

		getErr := s.permitRetry(ctx, func() (aErr aerospike.Error) {
			policy := *util.GetAerospikeReadPolicy(s.settings)
			boundTimeouts(ctx, &policy)

			rec, aErr = s.client.Get(&policy, key, fields.Utxos.String())

			return aErr
		})
		if getErr != nil {
			if getErr.Matches(types.KEY_NOT_FOUND_ERROR) {
				continue
			}

			return false, errors.NewStorageError("[ReleaseUnfinished] reading %s:%d failed", parent, input.PreviousTxOutIndex, getErr)
		}

		utxos, _ := rec.Bins[fields.Utxos.String()].([]interface{})
		offset := int(s.calculateOffsetForOutput(input.PreviousTxOutIndex))

		if offset >= len(utxos) {
			return false, nil
		}

		entry, _ := utxos[offset].([]byte)
		if len(entry) <= chainhash.HashSize {
			return false, nil
		}

		spender, err := spendpkg.NewSpendingDataFromBytes(entry[chainhash.HashSize:])
		if err != nil {
			return false, errors.NewProcessingError("[ReleaseUnfinished] spending data of %s:%d", parent, input.PreviousTxOutIndex, err)
		}

		if spender.TxID == nil || !spender.TxID.IsEqual(&txid) || spender.Vin != vin {
			return false, nil
		}
	}
}

// releaseChildren is step 2 of ReleaseUnfinished: it releases each record that spends an output of
// txid's record. A spend refuses an unfinished record, so each is a list child's claim, and the child
// is unfinished too; a finished one stops the release.
func (s *Store) releaseChildren(ctx context.Context, txid chainhash.Hash, blockHeight uint32) error {
	parent, err := s.Get(ctx, &txid, fields.Utxos)
	if errors.Is(err, errors.ErrTxNotFound) {
		// Another release of txid finished first, children included.
		return nil
	}

	if err != nil {
		return errors.NewStorageError("[ReleaseUnfinished] reading the spenders of %s failed", txid, err)
	}

	seen := make(map[chainhash.Hash]struct{})

	for _, sd := range parent.SpendingDatas {
		if sd == nil || sd.TxID == nil {
			continue
		}

		if _, ok := seen[*sd.TxID]; ok {
			continue
		}

		seen[*sd.TxID] = struct{}{}

		child, err := s.Get(ctx, sd.TxID, fields.Tx)
		if errors.Is(err, errors.ErrTxNotFound) {
			continue
		}

		if err != nil {
			return errors.NewStorageError("[ReleaseUnfinished] reading %s, a spender of %s, failed", sd.TxID, txid, err)
		}

		if child.Tx == nil {
			return errors.NewProcessingError("[ReleaseUnfinished] %s, a spender of %s, has no body", sd.TxID, txid)
		}

		released, err := s.releaseUnfinished(ctx, child.Tx, *sd.TxID, &txid, blockHeight)
		if err != nil {
			return err
		}

		if !released {
			return errors.NewProcessingError("[ReleaseUnfinished] %s is spent by %s, which is finished", txid, sd.TxID)
		}
	}

	return nil
}

// parentRemovals lists txid's entry in the conflicting children of each of tx's parents.
func parentRemovals(tx *bt.Tx, txid *chainhash.Hash) []utxo.ConflictingChildRemoval {
	seen := make(map[chainhash.Hash]struct{}, len(tx.Inputs))
	removals := make([]utxo.ConflictingChildRemoval, 0, len(tx.Inputs))

	for _, input := range tx.Inputs {
		parent := *input.PreviousTxIDChainHash()
		if _, ok := seen[parent]; ok {
			continue
		}

		seen[parent] = struct{}{}
		removals = append(removals, utxo.ConflictingChildRemoval{ParentHash: &parent, ChildHash: txid})
	}

	return removals
}

// deleteReleased is step 5 of ReleaseUnfinished: the delete of txid's record, filtered on it being
// unfinished and conflicting. A record already gone is done.
func (s *Store) deleteReleased(ctx context.Context, txid chainhash.Hash) error {
	// An Aerospike write takes no context, so the deadline is checked here.
	if err := ctx.Err(); err != nil {
		return errors.NewStorageError("[ReleaseUnfinished] deleting %s stopped", txid, err)
	}

	key, aErr := aerospike.NewKey(s.namespace, s.setName, txid[:])
	if aErr != nil {
		return errors.NewProcessingError("[ReleaseUnfinished] key for %s", txid, aErr)
	}

	aErr = s.permitRetry(ctx, func() aerospike.Error {
		policy := util.GetAerospikeWritePolicy(s.settings, 0)
		policy.FilterExpression = settledFilter()
		boundTimeouts(ctx, &policy.BasePolicy)

		_, delErr := s.client.Delete(policy, key)

		return delErr
	})

	switch {
	case aErr == nil, aErr.Matches(types.KEY_NOT_FOUND_ERROR):
		return nil
	case aErr.Matches(types.FILTERED_OUT):
		return errors.NewProcessingError("[ReleaseUnfinished] %s changed while it was released", txid)
	default:
		return errors.NewStorageError("[ReleaseUnfinished] deleting %s failed", txid, aErr)
	}
}

// settledFilter matches an unfinished record (unfinishedFilter) marked conflicting.
func settledFilter() *aerospike.Expression {
	return aerospike.ExpAnd(unfinishedFilter(), aerospike.ExpEq(aerospike.ExpBoolBin(fields.Conflicting.String()), aerospike.ExpBoolVal(true)))
}

// settleState is what a settle reads of a record before it writes.
type settleState struct {
	creating, conflicting bool
	// listShape: a single inline record, the only kind CreateUnfinished writes (unfinishedShape).
	listShape bool
	// writtenAt: the height the record was created at, its unmined-since height or its lowest block
	// height; 0 when it has neither. A list writes an unfinished record's spends at that height or later.
	writtenAt uint32
}

// earliestWrite is the lower of the record's creation height and blockHeight, the height of the
// attempt reading it: each attempt of a transaction writes its spends at its own height, and a spend
// recorded long before both is a historical match, not one of theirs.
func (state settleState) earliestWrite(blockHeight uint32) uint32 {
	if state.writtenAt == 0 {
		return blockHeight
	}

	return min(state.writtenAt, blockHeight)
}

// readSettleState reads txid's creating bin, conflicting flag, record shape and creation height.
func (s *Store) readSettleState(ctx context.Context, txid chainhash.Hash) (settleState, error) {
	key, aErr := aerospike.NewKey(s.namespace, s.setName, txid[:])
	if aErr != nil {
		return settleState{}, errors.NewProcessingError("[SettleUnfinished] key for %s", txid, aErr)
	}

	var rec *aerospike.Record

	aErr = s.permitRetry(ctx, func() (getErr aerospike.Error) {
		policy := *util.GetAerospikeReadPolicy(s.settings)
		boundTimeouts(ctx, &policy)

		rec, getErr = s.client.Get(&policy, key, fields.Creating.String(), fields.Conflicting.String(),
			fields.TotalExtraRecs.String(), fields.External.String(), fields.UnminedSince.String(), fields.BlockHeights.String())

		return getErr
	})
	if aErr != nil {
		if aErr.Matches(types.KEY_NOT_FOUND_ERROR) {
			return settleState{}, errors.NewTxNotFoundError("[SettleUnfinished] %s has no record", txid)
		}

		return settleState{}, errors.NewStorageError("[SettleUnfinished] reading %s failed", txid, aErr)
	}

	var state settleState

	state.creating, _ = rec.Bins[fields.Creating.String()].(bool)
	state.conflicting, _ = rec.Bins[fields.Conflicting.String()].(bool)
	state.listShape = unfinishedShape(rec.Bins)

	state.writtenAt = writtenAt(rec.Bins)

	return state, nil
}

// writtenAt is a record's creation height: its unmined-since height, else its lowest block height, else 0.
func writtenAt(bins aerospike.BinMap) uint32 {
	if unminedSince, ok := bins[fields.UnminedSince.String()].(int); ok && unminedSince > 0 {
		return uint32(unminedSince) //nolint:gosec // a block height
	}

	if heights, err := processBlockHeights(bins); err == nil && len(heights) > 0 {
		return slices.Min(heights)
	}

	return 0
}

// markUnfinishedConflicting is step 1 of SettleUnfinished: SetConflicting's script for one record,
// filtered on the record still being unfinished. It stamps no delete height, as the record may still
// own spends: a settle stamps it once they are given back (stampSettled), and a release deletes the
// record instead. marked is false when the filter left it.
func (s *Store) markUnfinishedConflicting(ctx context.Context, txid chainhash.Hash) (marked bool, err error) {
	return s.setConflictingFiltered(ctx, txid, unfinishedFilter(), 0, true)
}

// stampSettled is step 3 of SettleUnfinished: SetConflicting's script again, now with the delete
// height, filtered on the record being unfinished and conflicting. stamped is false when the filter
// left it.
func (s *Store) stampSettled(ctx context.Context, txid chainhash.Hash) (stamped bool, err error) {
	return s.setConflictingFiltered(ctx, txid, settledFilter(), s.settings.GetUtxoStoreSpentDeleteRetention(), true)
}

// settledElsewhere answers a settle whose filtered write found txid's record changed: settled when
// another settle finished it first, an error otherwise.
func (s *Store) settledElsewhere(ctx context.Context, txid chainhash.Hash) (bool, error) {
	state, err := s.readSettleState(ctx, txid)
	if err != nil {
		return false, err
	}

	if state.creating || !state.conflicting {
		return false, errors.NewProcessingError("[SettleUnfinished] %s changed while it was settled", txid)
	}

	return true, nil
}

// setConflictingFiltered runs SetConflicting's script on txid's record under filter, setting its
// conflicting flag to value. A retention of 0 stamps no delete height. done is false when the filter
// left the record or it is gone. Past the deadline it writes nothing and answers an error.
func (s *Store) setConflictingFiltered(ctx context.Context, txid chainhash.Hash, filter *aerospike.Expression, retention uint32, value bool) (done bool, err error) {
	// The batch policy is cut to the deadline but never refuses a call, so the deadline is checked here.
	if ctxErr := ctx.Err(); ctxErr != nil {
		return false, errors.NewStorageError("[SettleUnfinished] writing the conflicting flag of %s stopped", txid, ctxErr)
	}

	key, aErr := aerospike.NewKey(s.namespace, s.setName, txid[:])
	if aErr != nil {
		return false, errors.NewProcessingError("[SettleUnfinished] key for %s", txid, aErr)
	}

	policy := aerospike.NewBatchUDFPolicy()
	policy.FilterExpression = filter

	record := s.teranodeBatchRecord(policy, LuaPackage, key, subOpSetConflicting, "setConflicting",
		value,
		int(s.GetBlockHeight()),
		retention,
	)

	batchErr := s.permitRetry(ctx, func() aerospike.Error {
		return s.batchOperate(boundedBatchPolicy(ctx, util.GetAerospikeBatchPolicy(s.settings)), []aerospike.BatchRecordIfc{record})
	})

	// Filtered out, or gone: fenceUnfinished reads which.
	if br := record.BatchRec(); br != nil && br.Err != nil && (br.Err.Matches(types.FILTERED_OUT) || br.Err.Matches(types.KEY_NOT_FOUND_ERROR)) {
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

// settleSpends builds the spends SettleUnfinished gives back, one per input of tx. A server proven at
// start-up to skip the hash check reverses by outpoint, under the ownership check alone. Any other
// server reverses with the hash.
func (s *Store) settleSpends(tx *bt.Tx) ([]*utxo.Spend, error) {
	if s.OutpointOnlySpendReady() {
		return utxo.GetSpendsOutpointOnly(tx)
	}

	return utxo.GetSpends(tx)
}

// giveBackSpends is step 2 of SettleUnfinished: it reverses every spend the record owns. The unspend
// leaves an output another transaction spent as it is, and skips a parent that has no record. A spend
// recorded long before writtenAt (utxo.IsHistoricalSpend), the earliest height txid is known to have
// been written at, is left too, as the rollback of a failed spend never reverses a historical match:
// it may be the confirmed spend of a transaction the pruner removed.
//
// Before each unspend, held re-reads txid's record: the unspend checks only that txid owns the spend,
// and a writer that replaced the record since (a later valid txid) owns the same spends. held false
// stops the give-back with held false; an error from it is returned as it is.
//
// An unspend refused for a hash mismatch (the previous outputs this attempt gave differ from the stored
// output) is repeated with the hash the output stores, so a spend another writer of tx made with the
// right previous outputs is still given back; the ownership check leaves an output tx does not own.
//
// Each unspend is sent with no client or overload retry (unspendGiveBack), after a re-read and a wait
// for a connection permit (a fraction of what is left of ctx's deadline, at least 100 ms, so the send
// can start up to 100 ms past the deadline). An unspend the client refuses for a permit sent nothing,
// and is sent again after a fresh re-read until the deadline (permitRetryErr). A mismatched input's
// retry with the stored hash reads the output first and re-reads the record after it (unspendStored).
// An overload answer fails the give-back.
func (s *Store) giveBackSpends(ctx context.Context, spends []*utxo.Spend, txid chainhash.Hash, writtenAt uint32,
	held func(context.Context, chainhash.Hash) (bool, error)) (bool, error) {
	for _, sp := range spends {
		// An Aerospike write takes no context, so the loop checks it.
		if err := ctx.Err(); err != nil {
			return false, errors.NewStorageError("[SettleUnfinished] giving back %s's spends stopped", txid, err)
		}

		historical, err := s.historicalSpend(ctx, sp, writtenAt)
		if err != nil {
			return false, errors.NewStorageError("[SettleUnfinished] reading the spend height of %s:%d failed", sp.TxID, sp.Vout, err)
		}

		if historical {
			continue
		}

		// The re-read and the unspend are sent again together, so an unspend refused for a permit is
		// never sent later than a fresh re-read.
		var stop bool

		err = s.permitRetryErr(ctx, func() error {
			ok, heldErr := held(ctx, txid)
			if heldErr != nil || !ok {
				stop = true

				return heldErr
			}

			return s.unspendGiveBack(ctx, sp)
		})

		if stop {
			return false, err
		}
		if errors.Is(err, errors.ErrUtxoHashMismatch) {
			var stillHeld bool
			if stillHeld, err = s.unspendStored(ctx, sp, txid, held); !stillHeld {
				return false, err
			}
		}

		if err != nil && !errors.Is(err, errors.ErrNotFound) && !errors.Is(err, errors.ErrTxNotFound) {
			return false, errors.NewStorageError("[SettleUnfinished] giving back %s's spend of %s:%d failed", txid, sp.TxID, sp.Vout, err)
		}
	}

	return true, nil
}

// unspendGiveBack is a give-back's unspend: one send under giveBackWritePolicy, without the client's
// overload retry (uaerospike.Client.ExecuteOnce). Unspend always runs as the UDF (useNativeForSubOp),
// so this is the path executeTeranodeOp takes for it.
//
// A send the client refused for a connection permit is answered as that refusal itself
// (uaerospike.PermitTimeoutError), so permitRetryErr sends it again: the store's error wrap keeps
// only the message.
func (s *Store) unspendGiveBack(ctx context.Context, sp *utxo.Spend) error {
	var refusal *uaerospike.PermitTimeoutError

	err := s.unspendLuaWith(ctx, sp, giveBackWritePolicy(ctx, util.GetAerospikeWritePolicy(s.settings, 0)), func(policy *aerospike.WritePolicy, key *aerospike.Key, args []any) (any, aerospike.Error) {
		if s.refusedForTest(permitCallUnspend) {
			refusal = uaerospike.NewPermitTimeoutError()

			return nil, refusal
		}

		ret, aErr := s.client.ExecuteOnce(policy, key, LuaPackage, "unspend", udfValues(args)...)
		if refused, ok := aErr.(*uaerospike.PermitTimeoutError); ok {
			refusal = refused
		}

		return ret, aErr
	})

	if refusal != nil {
		return refusal
	}

	return err
}

// giveBackWritePolicy is the write policy of a give-back's unspend: one send, with its timeouts cut to
// what is left of ctx's deadline when the policy is built. The wait for a connection permit can still
// start the send after that deadline (giveBackSpends). The give-back re-reads the record before each
// unspend, and a client retry of the unspend could land long after that read, once another writer has
// replaced the record.
func giveBackWritePolicy(ctx context.Context, configured *aerospike.WritePolicy) *aerospike.WritePolicy {
	policy := *configured
	policy.MaxRetries = 0
	boundTimeouts(ctx, &policy.BasePolicy)

	return &policy
}

// fenceHeld reports whether txid's record is still unfinished and marked conflicting, as a settle or a
// release leaves it. A record that is gone answers ErrTxNotFound.
func (s *Store) fenceHeld(ctx context.Context, txid chainhash.Hash) (bool, error) {
	state, err := s.readSettleState(ctx, txid)
	if err != nil {
		return false, err
	}

	return state.creating && state.conflicting, nil
}

// recordMissing reports whether txid still has no record, as ReverseMissing found it.
func (s *Store) recordMissing(ctx context.Context, txid chainhash.Hash) (bool, error) {
	_, err := s.readSettleState(ctx, txid)

	switch {
	case errors.Is(err, errors.ErrTxNotFound):
		return true, nil
	case err != nil:
		return false, err
	default:
		return false, nil
	}
}

// unspendStored reverses sp under the utxo hash its output stores, in place of the hash sp carries. An
// output with no record is left as it is. The read of the output can wait out an overload for
// minutes, so the record is re-read after it (held), right before the one send, and the send is
// skipped once the give-back's time is up. held false, or an error from that re-read or the stop,
// comes back as stillHeld false, and the give-back stops there.
func (s *Store) unspendStored(ctx context.Context, sp *utxo.Spend, txid chainhash.Hash,
	held func(context.Context, chainhash.Hash) (bool, error)) (stillHeld bool, err error) {
	key, err := aerospike.NewKey(s.namespace, s.setName, uaerospike.CalculateKeySource(sp.TxID, sp.Vout, s.utxoBatchSize))
	if err != nil {
		return true, errors.NewProcessingError("[SettleUnfinished] key for %s:%d", sp.TxID, sp.Vout, err)
	}

	var rec *aerospike.Record

	aErr := s.permitRetry(ctx, func() (getErr aerospike.Error) {
		policy := *util.GetAerospikeReadPolicy(s.settings)
		boundTimeouts(ctx, &policy)

		rec, getErr = s.client.Get(&policy, key, fields.Utxos.String())

		return getErr
	})
	if aErr != nil {
		if aErr.Matches(types.KEY_NOT_FOUND_ERROR) {
			return true, nil
		}

		return true, errors.NewStorageError("[SettleUnfinished] reading %s:%d failed", sp.TxID, sp.Vout, aErr)
	}

	utxos, _ := rec.Bins[fields.Utxos.String()].([]interface{})
	offset := int(s.calculateOffsetForOutput(sp.Vout))

	if offset >= len(utxos) {
		return true, nil
	}

	entry, _ := utxos[offset].([]byte)
	if len(entry) < chainhash.HashSize {
		return true, nil
	}

	stored, hashErr := chainhash.NewHash(entry[:chainhash.HashSize])
	if hashErr != nil {
		return true, errors.NewProcessingError("[SettleUnfinished] utxo hash of %s:%d", sp.TxID, sp.Vout, hashErr)
	}

	withStored := *sp
	withStored.UTXOHash = stored

	if s.giveBackBeforeRetry != nil {
		s.giveBackBeforeRetry()
	}

	if ctxErr := ctx.Err(); ctxErr != nil {
		return false, errors.NewStorageError("[SettleUnfinished] giving back %s's spend of %s:%d stopped", txid, sp.TxID, sp.Vout, ctxErr)
	}

	// As in giveBackSpends, the re-read and the unspend are sent again together after a permit refusal.
	var stop bool

	err = s.permitRetryErr(ctx, func() error {
		ok, heldErr := held(ctx, txid)
		if heldErr != nil || !ok {
			stop = true

			return heldErr
		}

		return s.unspendGiveBack(ctx, &withStored)
	})

	if stop {
		return false, err
	}

	return true, err
}

// historicalSpend reports whether sp's output records a spend at least utxo.HistoricalSpendAge blocks
// older than writtenAt, as the rollback of a failed spend judges against the incoming spend's height.
// An output with no record or no recorded height is not.
func (s *Store) historicalSpend(ctx context.Context, sp *utxo.Spend, writtenAt uint32) (bool, error) {
	key, err := aerospike.NewKey(s.namespace, s.setName, uaerospike.CalculateKeySource(sp.TxID, sp.Vout, s.utxoBatchSize))
	if err != nil {
		return false, errors.NewProcessingError("[SettleUnfinished] key for %s:%d", sp.TxID, sp.Vout, err)
	}

	var rec *aerospike.Record

	aErr := s.permitRetry(ctx, func() (getErr aerospike.Error) {
		policy := *util.GetAerospikeReadPolicy(s.settings)
		boundTimeouts(ctx, &policy)

		rec, getErr = s.client.Get(&policy, key, fields.SpendHeights.String())

		return getErr
	})
	if aErr != nil {
		if aErr.Matches(types.KEY_NOT_FOUND_ERROR) {
			return false, nil
		}

		return false, aErr
	}

	heights, _ := rec.Bins[fields.SpendHeights.String()].([]byte)
	offset := int(s.calculateOffsetForOutput(sp.Vout)) * spendHeightSize

	if len(heights) < offset+spendHeightSize {
		return false, nil
	}

	recorded := binary.LittleEndian.Uint32(heights[offset : offset+spendHeightSize])

	return utxo.IsHistoricalSpend(recorded, recorded != 0, writtenAt, s.settings.GetUtxoStoreBlockHeightRetention()), nil
}

// clearSettledCreating is step 4 of SettleUnfinished: it clears the creating bin of a conflicting
// record. A record whose bin is already clear is left as it is.
func (s *Store) clearSettledCreating(ctx context.Context, txid chainhash.Hash) error {
	// An Aerospike write takes no context, so the deadline is checked here.
	if err := ctx.Err(); err != nil {
		return errors.NewStorageError("[SettleUnfinished] clearing %s's creating bin stopped", txid, err)
	}

	key, aErr := aerospike.NewKey(s.namespace, s.setName, txid[:])
	if aErr != nil {
		return errors.NewProcessingError("[SettleUnfinished] key for %s", txid, aErr)
	}

	aErr = s.permitRetry(ctx, func() aerospike.Error {
		policy := util.GetAerospikeWritePolicy(s.settings, 0)
		policy.RecordExistsAction = aerospike.UPDATE_ONLY
		policy.FilterExpression = settledFilter()
		boundTimeouts(ctx, &policy.BasePolicy)

		return s.client.PutBins(policy, key, aerospike.NewBin(fields.Creating.String(), nil))
	})

	switch {
	case aErr == nil:
		return nil
	case aErr.Matches(types.FILTERED_OUT):
		state, err := s.readSettleState(ctx, txid)
		if err != nil {
			return err
		}

		if state.creating || !state.conflicting {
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
