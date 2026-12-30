package aerospike

import (
	"bytes"
	"context"
	"slices"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	aeropruner "github.com/bsv-blockchain/teranode/stores/utxo/aerospike/pruner"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	spendpkg "github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
)

// maxShedInputsPerSecond is how many inputs a shed rollback takes on for each second of its claim.
// One claim has to cover freeing every input, one call each, and no progress is saved, so a
// transaction with more inputs than that is not claimed. It is an allowance of 10 ms for an input,
// not a measurement. The removal of a loser makes two calls for an input and takes on half as many.
const maxShedInputsPerSecond = 100

// The take-back of a transaction block assembly refused keeps its record, claimed and rolling back,
// until the inputs are free, so no create of the transaction can land in between. The pruner removes
// a due conflict loser at utxostore_laneMigration lanes the same way (removeLoser).
//
// DeleteCompleteAndUnspend claims a stored record with one conditional write (claimShedRecord), and
// removeLoser with its own (claimLoserRecord); each gives it a shed token. They and
// FinishShedRollback, which takes over an abandoned claim, then run the same steps. Every claim writes a holdUntil strictly greater than the one it found, so that value
// names its holder: each later write and the release are filtered on the busy bin and on that value.
// Writes that free an input or remove a file carry no token, so each is sent once. So is every write of
// the record. No write, and no removal of the files, starts at or after the end of the claim or the
// caller's deadline, or once the caller's context is done (shedDeadline). The counter and
// delete-at-height updates on a parent with pagination records, which follow an unspend, keep their
// own retries and waits. A failure keeps the claim, which another actor can take once it is stale (notBusyOrStale).

// HoldsLosers implements utxo.LoserHolder: the pruner removes conflict losers at
// utxostore_laneMigration lanes, so a caller that works on one holds it first with MarkBlockSeen.
func (s *Store) HoldsLosers() bool {
	return s.lanesDAH()
}

// MarkBlockSeen sets the blockSeen bin of each master record, which the claim of a shed rollback
// refuses. A record that is absent, or carries the creating bin, as every record that is rolling back
// does, is reported missing. The write is idempotent and leaves the expiry of the record as it is.
//
// At utxostore_laneMigration lanes the same write holds a conflict loser from the pruner: it raises
// the delete height of a conflicting record that is not preserved to the loser delete height at the
// store's height, never lowering it, and adds 1 to the dahVer of a paged one it raised.
//
// Aerospike refuses a batch over its batch-max-requests, so the records go in batches of at most
// maxBatchKeys, each sent with batchOperateWithin, and none once ctx has ended.
func (s *Store) MarkBlockSeen(ctx context.Context, hashes []chainhash.Hash) ([]bool, error) {
	missing := make([]bool, len(hashes))

	policy := util.GetAerospikeBatchWritePolicy(s.settings)
	policy.RecordExistsAction = aerospike.UPDATE_ONLY
	policy.Expiration = aerospike.TTLDontUpdate
	policy.FilterExpression = aerospike.ExpNot(aerospike.ExpBinExists(fields.Creating.String()))

	ops := []*aerospike.Operation{aerospike.PutOp(aerospike.NewBin(fields.BlockSeen.String(), true))}

	if s.lanesDAH() {
		if deleteAt, ok := s.conflictingDeleteAtHeight(s.GetBlockHeight()); ok {
			ops = append(ops, s.holdLoserOps(deleteAt)...)
		}
	}

	for start := 0; start < len(hashes); start += maxBatchKeys {
		end := min(start+maxBatchKeys, len(hashes))

		if err := ctx.Err(); err != nil {
			return nil, errors.NewContextCanceledError("[MarkBlockSeen] stopped after %d of %d records", start, len(hashes), err)
		}

		if err := s.markBlockSeenBatch(ctx, policy, ops, hashes[start:end], missing[start:end]); err != nil {
			return nil, err
		}
	}

	return missing, nil
}

// markBlockSeenBatch is one batch of MarkBlockSeen. It sets missing for each of hashes.
func (s *Store) markBlockSeenBatch(ctx context.Context, policy *aerospike.BatchWritePolicy, ops []*aerospike.Operation, hashes []chainhash.Hash, missing []bool) error {
	records := make([]aerospike.BatchRecordIfc, len(hashes))

	for i := range hashes {
		key, err := aerospike.NewKey(s.namespace, s.setName, hashes[i][:])
		if err != nil {
			return errors.NewProcessingError("[MarkBlockSeen][%s] error in aerospike NewKey", hashes[i].String(), err)
		}

		records[i] = aerospike.NewBatchWrite(policy, key, ops...)
	}

	if _, err := s.batchOperateWithin(ctx, util.GetAerospikeBatchPolicy(s.settings), records); err != nil {
		return errors.NewStorageError("[MarkBlockSeen] batch write of %d records failed", len(records), err)
	}

	for i, record := range records {
		recordErr := record.BatchRec().Err

		switch {
		case recordErr == nil:
		case isKeyNotFound(recordErr) || isFilteredOut(recordErr):
			missing[i] = true
		default:
			prometheusUtxoMapErrors.WithLabelValues("MarkBlockSeen", "error").Inc()

			return errors.NewStorageError("[MarkBlockSeen][%s] write failed", hashes[i].String(), recordErr)
		}
	}

	return nil
}

// holdLoserOps raises the delete height of a conflicting record that is not preserved to deleteAt
// where it is lower or absent, and adds 1 to the dahVer of a paged one it raises. They change no
// other record.
func (s *Store) holdLoserOps(deleteAt uint32) []*aerospike.Operation {
	dahBin, conflicting := fields.DeleteAtHeight.String(), fields.Conflicting.String()
	height := aerospike.ExpIntVal(int64(deleteAt))

	raises := []*aerospike.Expression{
		aerospike.ExpBinExists(conflicting),
		aerospike.ExpEq(aerospike.ExpBoolBin(conflicting), aerospike.ExpBoolVal(true)),
		aerospike.ExpNot(aerospike.ExpBinExists(fields.PreserveUntil.String())),
		aerospike.ExpOr(aerospike.ExpNot(aerospike.ExpBinExists(dahBin)), aerospike.ExpLess(aerospike.ExpIntBin(dahBin), height)),
	}

	paged := append([]*aerospike.Expression{aerospike.ExpBinExists(fields.TotalExtraRecs.String())}, raises...)

	return []*aerospike.Operation{
		// before the height is raised, since its condition reads the old one
		aerospike.ExpWriteOp(fields.DAHVersion.String(), aerospike.ExpCond(
			aerospike.ExpAnd(paged...), s.buildDAHVersionBumpExpression(), aerospike.ExpUnknown(),
		), aerospike.ExpWriteFlagEvalNoFail),
		aerospike.ExpWriteOp(dahBin, aerospike.ExpCond(aerospike.ExpAnd(raises...), height, aerospike.ExpUnknown()), aerospike.ExpWriteFlagEvalNoFail),
	}
}

// unwindShed is DeleteCompleteAndUnspend for a transaction this submission created: it claims the
// record and then frees spends, removes the files of the record and leaves a hold. With more spends
// than one claim can free (maxShedInputsPerSecond) it claims nothing.
func (s *Store) unwindShed(ctx context.Context, hash *chainhash.Hash, spends []*utxo.Spend) error {
	key, attempt, err := s.newShedClaim(ctx, hash)
	if err != nil {
		return &utxo.UnwindError{Outcome: utxo.UnwindDeleteFailed, DeleteErr: err, Err: err}
	}

	if int64(len(spends)) > s.holdSeconds()*maxShedInputsPerSecond {
		return s.shedClaimRefused(key, hash, true, len(spends))
	}

	holdUntil := time.Now().Unix() + s.holdSeconds()

	if claimErr := s.claimShedRecord(ctx, key, attempt, holdUntil); claimErr != nil {
		switch {
		case errors.Is(claimErr, aerospike.ErrKeyNotFound):
			return &utxo.UnwindError{Outcome: utxo.UnwindDeleteUnverified,
				Err: errors.NewProcessingError("[DeleteCompleteAndUnspend][%s] no record to claim, its inputs are left as they are", hash.String(), claimErr)}
		case isFilteredOut(claimErr):
			return s.shedClaimRefused(key, hash, false, len(spends))
		}

		// The answer is lost. The record carrying the token of this call is the proof that the write
		// landed; anything else stops here, writing nothing more, as a caller whose context ended
		// does. A write that lands later leaves an unfinished rollback, which a sweep or a later
		// create of the transaction finishes.
		landed := false

		if ctx.Err() == nil {
			state, readErr := s.readCreatingState(key)
			landed = readErr == nil && bytes.Equal(state.attempt, attempt)
		}

		if !landed {
			return &utxo.UnwindError{Outcome: utxo.UnwindDeleteUnverified,
				Err: errors.NewStorageError("[DeleteCompleteAndUnspend][%s] the claim of the record did not answer and is not known to be on it", hash.String(), claimErr)}
		}
	}

	if _, err = s.finishOpenShedRollback(ctx, key, hash, attempt, holdUntil, spends, nil); err != nil {
		return &utxo.UnwindError{Outcome: utxo.UnwindUnspendFailed,
			Err: errors.NewStorageError("[DeleteCompleteAndUnspend][%s] the record stays rolling back and claimed, a sweep or a block will finish it", hash.String(), err)}
	}

	return nil
}

// newShedClaim returns the master key and the token of a new shed rollback.
func (s *Store) newShedClaim(ctx context.Context, hash *chainhash.Hash) (*aerospike.Key, []byte, error) {
	if hash == nil {
		return nil, nil, errors.NewProcessingError("[DeleteCompleteAndUnspend] nil hash")
	}

	if err := ctx.Err(); err != nil {
		return nil, nil, errors.NewContextCanceledError("[DeleteCompleteAndUnspend][%s] not started", hash.String(), err)
	}

	key, keyErr := aerospike.NewKey(s.namespace, s.setName, hash[:])
	if keyErr != nil {
		return nil, nil, errors.NewProcessingError("[DeleteCompleteAndUnspend][%s] error in aerospike NewKey", hash.String(), keyErr)
	}

	attempt, err := utxo.NewShedAttempt()
	if err != nil {
		return nil, nil, err
	}

	return key, attempt, nil
}

// claimShedRecord is the one write that takes a shed transaction back. It is filtered on the record
// still being the locked transaction the submission created: not marked by a block check, not
// creating, rolling back or conflicting, in no block, with no pagination record, no spent output and
// no live spend lease. It makes the record rolling back under the token, claimed until holdUntil. It is sent once:
// a repeat could arrive after a block had stored the transaction again.
func (s *Store) claimShedRecord(ctx context.Context, key *aerospike.Key, attempt []byte, holdUntil int64) aerospike.Error {
	policy := s.shedWritePolicy()
	policy.FilterExpression = aerospike.ExpAnd(
		aerospike.ExpBinExists(fields.Locked.String()),
		aerospike.ExpEq(aerospike.ExpBoolBin(fields.Locked.String()), aerospike.ExpBoolVal(true)),
		aerospike.ExpNot(aerospike.ExpBinExists(fields.BlockSeen.String())),
		aerospike.ExpNot(aerospike.ExpBinExists(fields.Creating.String())),
		aerospike.ExpNot(aerospike.ExpBinExists(fields.RollingBack.String())),
		aerospike.ExpOr(
			aerospike.ExpNot(aerospike.ExpBinExists(fields.Conflicting.String())),
			aerospike.ExpEq(aerospike.ExpBoolBin(fields.Conflicting.String()), aerospike.ExpBoolVal(false)),
		),
		aerospike.ExpOr(
			aerospike.ExpNot(aerospike.ExpBinExists(fields.BlockIDs.String())),
			aerospike.ExpEq(aerospike.ExpListSize(aerospike.ExpListBin(fields.BlockIDs.String())), aerospike.ExpIntVal(0)),
		),
		aerospike.ExpOr(
			aerospike.ExpNot(aerospike.ExpBinExists(fields.TotalExtraRecs.String())),
			aerospike.ExpEq(aerospike.ExpIntBin(fields.TotalExtraRecs.String()), aerospike.ExpIntVal(0)),
		),
		aerospike.ExpEq(aerospike.ExpIntBin(fields.SpentUtxos.String()), aerospike.ExpIntVal(0)),
		s.noLiveSpendLease(time.Now().Unix()),
	)

	return s.shedWrite("claim", func() aerospike.Error {
		_, err := s.client.OperateOnceBefore(shedDeadline(ctx, holdUntil), policy, key,
			aerospike.PutOp(aerospike.NewBin(fields.Creating.String(), true)),
			aerospike.PutOp(aerospike.NewBin(fields.RollingBack.String(), true)),
			aerospike.PutOp(aerospike.NewBin(fields.Attempt.String(), attempt)),
			aerospike.PutOp(aerospike.NewBin(fields.Busy.String(), true)),
			aerospike.PutOp(aerospike.NewBin(fields.HoldUntil.String(), int(holdUntil))),
		)

		return err
	})
}

// shedClaimRefused names why the claim was filtered out, or was not tried because the transaction
// has more inputs than one claim can free (tooWide). A record with pagination records, which no one
// write can check, or of a transaction that is tooWide, is kept large when it is locked, in no block,
// not marked by a block check, not creating, rolling back or conflicting, and no output of its master
// record has been spent. Anything else is refused. It reads even when the caller's time is up: the two
// answers are treated differently by the validator, and a read changes nothing.
func (s *Store) shedClaimRefused(key *aerospike.Key, hash *chainhash.Hash, tooWide bool, inputs int) error {
	rec, getErr := s.client.Get(util.GetAerospikeReadPolicy(s.settings), key,
		fields.TotalExtraRecs.String(), fields.BlockSeen.String(), fields.SpentUtxos.String(), fields.Locked.String(),
		fields.BlockIDs.String(), fields.Conflicting.String(), fields.Creating.String(), fields.RollingBack.String())
	if getErr == nil && rec != nil {
		extraRecs, _ := rec.Bins[fields.TotalExtraRecs.String()].(int)
		spent, _ := rec.Bins[fields.SpentUtxos.String()].(int)
		seen, _ := rec.Bins[fields.BlockSeen.String()].(bool)
		locked, _ := rec.Bins[fields.Locked.String()].(bool)
		conflicting, _ := rec.Bins[fields.Conflicting.String()].(bool)
		blockIDs, _ := rec.Bins[fields.BlockIDs.String()].([]interface{})
		changing := rec.Bins[fields.Creating.String()] != nil || rec.Bins[fields.RollingBack.String()] != nil

		if (extraRecs > 0 || tooWide) && locked && len(blockIDs) == 0 && !seen && !conflicting && !changing && spent == 0 {
			kept := errors.NewProcessingError("[DeleteCompleteAndUnspend][%s] kept: the record has %d pagination records", hash.String(), extraRecs)
			if tooWide {
				kept = errors.NewProcessingError("[DeleteCompleteAndUnspend][%s] kept: its %d inputs are more than one claim can free", hash.String(), inputs)
			}

			return &utxo.UnwindError{Outcome: utxo.UnwindKeptLarge, Err: kept}
		}
	}

	refused := errors.NewProcessingError("[DeleteCompleteAndUnspend][%s] refused: a block check marked it, a child spent an output, or it is no longer locked and unmined", hash.String())
	if getErr != nil {
		refused = errors.NewStorageError("[DeleteCompleteAndUnspend][%s] refused, and the record could not be read to say why", hash.String(), getErr)
	}

	return &utxo.UnwindError{Outcome: utxo.UnwindRefused, Err: refused}
}

// loserClaim is what the finisher of a conflict loser's removal takes from the claimed record.
type loserClaim struct {
	position uint64
	// owed is the input indexes whose slot moves the record lists as owed.
	owed []uint32
	// height is the height the parents it releases are judged due at.
	height uint32
	pages  int
}

// loserClaimOf is the loserClaim of a claimed record read as state, or nil when the claim is not a
// loser's (it carries no loserSince).
func (s *Store) loserClaimOf(state creatingState) *loserClaim {
	if !state.hasLoserSince {
		return nil
	}

	return &loserClaim{position: state.lanePosition, owed: state.slotMovesOwed, height: s.GetBlockHeight(), pages: state.childCount}
}

// removeLoser is aeropruner.Options.RemoveLoser: it removes the conflict loser hash, whose lane
// position the lane rule lets go, for a pass pruning at height, and leaves the hold a taken back
// transaction leaves. It reads the record with its body, and keeps it while a conflicting child it
// lists has a record, while it is marked childrenFull, while one of its outputs is spent or while a
// spend of its txid has an empty slot that it does not owe. Else it claims it with one filtered
// write and runs the steps of a shed rollback: free the inputs, take its name off its parents'
// lists, delete its pages and files, leave the hold. A stop after the claim leaves a rolling-back
// record that the pruner's creating sweep, or a block that brings the transaction, finishes.
func (s *Store) removeLoser(ctx context.Context, hash *chainhash.Hash, position uint64, height uint32) (aeropruner.LoserResult, error) {
	result := func(outcome aeropruner.LoserOutcome) (aeropruner.LoserResult, error) {
		return aeropruner.LoserResult{Outcome: outcome}, nil
	}

	key, attempt, err := s.newShedClaim(ctx, hash)
	if err != nil {
		return aeropruner.LoserResult{}, err
	}

	rec, getErr := s.client.Get(util.GetAerospikeReadPolicy(s.settings), key)
	if getErr != nil {
		if errors.Is(getErr, aerospike.ErrKeyNotFound) {
			return result(aeropruner.LoserGone)
		}

		return aeropruner.LoserResult{}, errors.NewStorageError("error reading the record", getErr)
	}

	state := creatingStateFromBins(rec.Bins)
	conflicting, _ := rec.Bins[fields.Conflicting.String()].(bool)

	switch {
	case state.hold || state.rollingBack || !conflicting:
		return result(aeropruner.LoserGone)
	case state.creating:
		return result(aeropruner.LoserUnjudged)
	}

	tx, err := s.loserTx(ctx, hash, rec.Bins)
	if err != nil {
		return aeropruner.LoserResult{}, err
	}

	if tx == nil {
		return result(aeropruner.LoserNoBody)
	}

	// A body stored without its parents' outputs names each spend by outpoint alone, which a store
	// authorises by the spender, so no parent is read.
	spendsOf := utxo.SpendsForTx
	if !tx.IsExtended() {
		spendsOf = utxo.GetSpendsOutpointOnly
	}

	spends, err := spendsOf(tx)
	if err != nil {
		return aeropruner.LoserResult{}, err
	}

	// The finisher sends one call to free an input and one to take the name off its parent. A retry
	// starts again from the first, so a loser that one claim cannot finish would stay half removed.
	if 2*int64(len(spends)) > s.holdSeconds()*maxShedInputsPerSecond {
		return result(aeropruner.LoserTooWide)
	}

	if outcome, goOn, err := s.checkLoserChildren(key, rec); err != nil || !goOn {
		return aeropruner.LoserResult{Outcome: outcome}, err
	}

	version, _ := rec.Bins[fields.DAHVersion.String()].(int)
	pages := state.childCount

	if pages > 0 {
		var (
			outcome aeropruner.LoserOutcome
			goOn    bool
		)

		if version, outcome, goOn, err = s.flagLoserPages(key, hash, pages, version); err != nil || !goOn {
			return aeropruner.LoserResult{Outcome: outcome}, err
		}
	}

	spenders, held, err := s.loserSpenders(hash, rec.Bins, pages)
	if err != nil {
		return aeropruner.LoserResult{}, err
	}

	if held {
		holder, err := s.nonLoser(spenders)
		if err != nil {
			return aeropruner.LoserResult{}, err
		}

		return aeropruner.LoserResult{Outcome: aeropruner.LoserHeldOutput, Holder: holder}, nil
	}

	claim := &loserClaim{position: position, owed: state.slotMovesOwed, height: height, pages: pages}

	// Nothing says whether this record, or an earlier one of the same txid, made a spend of its txid
	// with an empty slot that it does not owe, so the loser is not claimed.
	if _, _, unslotted, err := s.splitOwnSpends(spends, claim); err != nil {
		return aeropruner.LoserResult{}, err
	} else if len(unslotted) > 0 {
		return result(aeropruner.LoserNoSlot)
	}

	holdUntil := time.Now().Unix() + s.holdSeconds()

	if claimErr := s.claimLoserRecord(ctx, key, attempt, holdUntil, height, position, pages, version); claimErr != nil {
		switch {
		case errors.Is(claimErr, aerospike.ErrKeyNotFound):
			return result(aeropruner.LoserGone)
		case isFilteredOut(claimErr):
			return result(aeropruner.LoserUnjudged)
		}

		// As in unwindShed: the record carrying the token of this call is the proof that a write whose
		// answer is lost landed.
		landed := false

		if ctx.Err() == nil {
			claimed, readErr := s.readCreatingState(key)
			landed = readErr == nil && bytes.Equal(claimed.attempt, attempt)
		}

		if !landed {
			return aeropruner.LoserResult{}, errors.NewStorageError("the claim of the record did not answer and is not known to be on it", claimErr)
		}
	}

	released, err := s.finishOpenShedRollback(ctx, key, hash, attempt, holdUntil, spends, claim)
	if err != nil {
		return aeropruner.LoserResult{}, errors.NewStorageError("the record stays rolling back and claimed, a sweep or a block will finish it", err)
	}

	return aeropruner.LoserResult{Outcome: aeropruner.LoserRemoved, Released: released}, nil
}

// loserTx is the transaction of the loser hash, read from the bins of its master record or from the
// external store, with the parent outputs that body carries. It is nil when the store holds no body
// that names its inputs.
func (s *Store) loserTx(ctx context.Context, hash *chainhash.Hash, bins aerospike.BinMap) (*bt.Tx, error) {
	var (
		tx  *bt.Tx
		err error
	)

	if external, _ := bins[fields.External.String()].(bool); external {
		if tx, err = s.getExternalTransaction(ctx, *hash); err != nil {
			if errors.Is(err, errors.ErrNotFound) {
				return nil, nil
			}

			return nil, err
		}
	} else {
		if bodyNotRetained(bins) || bins[fields.Inputs.String()] == nil {
			return nil, nil
		}

		if tx, err = s.getTxFromBins(bins); err != nil {
			return nil, err
		}
	}

	if tx == nil || len(tx.Inputs) == 0 {
		return nil, nil
	}

	return withoutParentOutputs(bins, tx), nil
}

// checkLoserChildren looks at the records the conflictingChildren list of the loser rec names. A
// loser marked childrenFull may have a child the list does not name, and the outcome is has_child.
// A hold or an absent record is a stale name; any other record is a child, and the outcome is
// has_child. With no child it takes the stale names off with one write, filtered on the generation
// of rec, and a refusal is has_child too. goOn says the removal goes on; when it is false, outcome
// says why.
func (s *Store) checkLoserChildren(key *aerospike.Key, rec *aerospike.Record) (outcome aeropruner.LoserOutcome, goOn bool, err error) {
	if _, full := rec.Bins[fields.ConflictingChildrenFull.String()]; full {
		return aeropruner.LoserHasChild, false, nil
	}

	names, _ := rec.Bins[fields.ConflictingChildren.String()].([]interface{})
	if len(names) == 0 {
		return "", true, nil
	}

	records := make([]aerospike.BatchRecordIfc, len(names))

	for i, name := range names {
		txID, _ := name.([]byte)

		childKey, err := aerospike.NewKey(s.namespace, s.setName, txID)
		if err != nil {
			return "", false, errors.NewProcessingError("error in aerospike NewKey", err)
		}

		records[i] = aerospike.NewBatchRead(nil, childKey, []string{fields.Hold.String()})
	}

	if err := s.batchOperateInChunks(records); err != nil {
		return "", false, errors.NewStorageError("error reading the conflicting children", err)
	}

	for _, record := range records {
		batchRec := record.BatchRec()

		switch {
		case isKeyNotFound(batchRec.Err):
		case batchRec.Err != nil:
			return "", false, errors.NewStorageError("error reading a conflicting child", batchRec.Err)
		default:
			if hold, _ := batchRec.Record.Bins[fields.Hold.String()].(bool); !hold {
				return aeropruner.LoserHasChild, false, nil
			}
		}
	}

	policy := s.shedWritePolicy()
	policy.GenerationPolicy = aerospike.EXPECT_GEN_EQUAL
	policy.Generation = rec.Generation

	writeErr := s.shedWrite("name", func() aerospike.Error {
		_, err := s.client.Operate(policy, key, aerospike.ListRemoveByValueListOp(fields.ConflictingChildren.String(), names, aerospike.ListReturnTypeNone))
		return err
	})
	if writeErr != nil {
		switch {
		case writeErr.Matches(types.GENERATION_ERROR):
			return aeropruner.LoserHasChild, false, nil
		case errors.Is(writeErr, aerospike.ErrKeyNotFound):
			return aeropruner.LoserGone, false, nil
		}

		return "", false, errors.NewStorageError("error removing the stale names", writeErr)
	}

	return "", true, nil
}

// flagLoserPages sets the conflicting flag on the pages of a loser that lack it (a mark made by an
// older build), with the page write SetConflicting uses. It returns the master's dahVer, which the
// claim is filtered on; goOn says the removal goes on, and outcome why it does not.
func (s *Store) flagLoserPages(key *aerospike.Key, hash *chainhash.Hash, pages, version int) (current int, outcome aeropruner.LoserOutcome, goOn bool, err error) {
	bins, err := s.readLoserPages(hash, pages)
	if err != nil {
		return 0, "", false, err
	}

	flagged := true

	for _, page := range bins {
		if flag, _ := page[fields.Conflicting.String()].(bool); page != nil && !flag {
			flagged = false
		}
	}

	if flagged {
		return version, "", true, nil
	}

	masters, err := s.writeConflictingMasters([]*aerospike.Key{key}, true, 0)
	if err != nil {
		return 0, "", false, err
	}

	master := masters[0]
	if master.gone || !master.conflicting {
		return 0, aeropruner.LoserUnjudged, false, nil
	}

	differ, err := s.writeConflictingPages([]conflictingPageWrite{{hash: hash, master: master}})
	if err != nil {
		return 0, "", false, err
	}

	if len(differ) > 0 {
		return 0, aeropruner.LoserUnjudged, false, nil
	}

	return master.version, "", true, nil
}

// readLoserPages reads what a removal needs of pagination records 1 to pages of hash, one bin map
// per page, nil for a page that is gone.
func (s *Store) readLoserPages(hash *chainhash.Hash, pages int) ([]aerospike.BinMap, error) {
	records := make([]aerospike.BatchRecordIfc, pages)

	for i := range records {
		key, err := aerospike.NewKey(s.namespace, s.setName, uaerospike.CalculateKeySourceInternal(hash, uint32(i+1))) //nolint:gosec // a page number is small
		if err != nil {
			return nil, errors.NewProcessingError("error in aerospike NewKey", err)
		}

		records[i] = aerospike.NewBatchRead(nil, key, []string{fields.Conflicting.String(), fields.SpentUtxos.String(), fields.Utxos.String()})
	}

	if err := s.batchOperateInChunks(records); err != nil {
		return nil, errors.NewStorageError("error reading the pagination records", err)
	}

	bins := make([]aerospike.BinMap, pages)

	for i, record := range records {
		batchRec := record.BatchRec()

		switch {
		case isKeyNotFound(batchRec.Err):
		case batchRec.Err != nil:
			return nil, errors.NewStorageError("error reading a pagination record", batchRec.Err)
		default:
			bins[i] = batchRec.Record.Bins
		}
	}

	return bins, nil
}

// loserSpenders reads which outputs of the loser hash are spent, on its master record, as read in
// bins, and on each of its pages. It returns the distinct spenders found and whether an output is
// spent.
func (s *Store) loserSpenders(hash *chainhash.Hash, bins aerospike.BinMap, pages int) ([]chainhash.Hash, bool, error) {
	records := []aerospike.BinMap{bins}

	if pages > 0 {
		pageBins, err := s.readLoserPages(hash, pages)
		if err != nil {
			return nil, false, err
		}

		records = append(records, pageBins...)
	}

	var spenders []chainhash.Hash

	spentPages, _ := bins[fields.SpentExtraRecs.String()].(int)
	held := spentPages > 0
	seen := make(map[chainhash.Hash]struct{})

	for _, record := range records {
		if spent, _ := record[fields.SpentUtxos.String()].(int); spent > 0 {
			held = true
		}

		utxos, _ := record[fields.Utxos.String()].([]interface{})

		for _, entry := range utxos {
			b, _ := entry.([]byte)
			if len(b) != 68 || bytes.Equal(b[32:], frozenUTXOBytes) {
				continue
			}

			held = true

			spender := chainhash.Hash(b[32:64])
			if _, ok := seen[spender]; !ok {
				seen[spender] = struct{}{}
				spenders = append(spenders, spender)
			}
		}
	}

	return spenders, held, nil
}

// nonLoser is one of spenders whose record is not conflicting, or nil when every one is.
func (s *Store) nonLoser(spenders []chainhash.Hash) (*chainhash.Hash, error) {
	if len(spenders) == 0 {
		return nil, nil
	}

	records := make([]aerospike.BatchRecordIfc, len(spenders))

	for i := range spenders {
		key, err := aerospike.NewKey(s.namespace, s.setName, spenders[i][:])
		if err != nil {
			return nil, errors.NewProcessingError("error in aerospike NewKey", err)
		}

		records[i] = aerospike.NewBatchRead(nil, key, []string{fields.Conflicting.String()})
	}

	if err := s.batchOperateInChunks(records); err != nil {
		return nil, errors.NewStorageError("error reading the spenders", err)
	}

	for i, record := range records {
		batchRec := record.BatchRec()

		switch {
		case isKeyNotFound(batchRec.Err):
			return &spenders[i], nil
		case batchRec.Err != nil:
			return nil, errors.NewStorageError("error reading a spender", batchRec.Err)
		}

		if conflicting, _ := batchRec.Record.Bins[fields.Conflicting.String()].(bool); !conflicting {
			return &spenders[i], nil
		}
	}

	return nil, nil
}

// claimLoserRecord is the one write that takes a conflict loser for removal. It is filtered on the
// record still being a loser that is due at height, with no spent output or page, no listed child,
// not marked childrenFull, creating, rolling back or preserved, at the lane position judged, with no
// live spend lease, and, when paged, at the dahVer read when its pages were. It makes the record
// rolling back under the token, claimed until holdUntil, sets loserSince and unminedSince to height,
// the height of the claim, and removes the delete height and the parents' lane positions. It needs
// no unminedSince on the record it claims: the slots and the owed list say which spends are its
// own. The blockSeen bin does not refuse it: a mark holds a loser through its delete height
// (MarkBlockSeen). It is sent once.
func (s *Store) claimLoserRecord(ctx context.Context, key *aerospike.Key, attempt []byte, holdUntil int64, height uint32, position uint64, pages, version int) aerospike.Error {
	dahBin := fields.DeleteAtHeight.String()
	listBin := fields.ConflictingChildren.String()

	conditions := []*aerospike.Expression{
		aerospike.ExpBinExists(fields.Conflicting.String()),
		aerospike.ExpEq(aerospike.ExpBoolBin(fields.Conflicting.String()), aerospike.ExpBoolVal(true)),
		aerospike.ExpBinExists(dahBin),
		aerospike.ExpLessEq(aerospike.ExpIntBin(dahBin), aerospike.ExpIntVal(int64(height))),
		aerospike.ExpEq(aerospike.ExpIntBin(fields.SpentUtxos.String()), aerospike.ExpIntVal(0)),
		aerospike.ExpOr(
			aerospike.ExpNot(aerospike.ExpBinExists(fields.SpentExtraRecs.String())),
			aerospike.ExpEq(aerospike.ExpIntBin(fields.SpentExtraRecs.String()), aerospike.ExpIntVal(0)),
		),
		aerospike.ExpOr(
			aerospike.ExpNot(aerospike.ExpBinExists(listBin)),
			aerospike.ExpEq(aerospike.ExpListSize(aerospike.ExpListBin(listBin)), aerospike.ExpIntVal(0)),
		),
		aerospike.ExpNot(aerospike.ExpBinExists(fields.Creating.String())),
		aerospike.ExpNot(aerospike.ExpBinExists(fields.RollingBack.String())),
		aerospike.ExpNot(aerospike.ExpBinExists(fields.PreserveUntil.String())),
		// the mark may have landed since checkLoserChildren read the record
		aerospike.ExpNot(aerospike.ExpBinExists(fields.ConflictingChildrenFull.String())),
		aerospike.ExpBinExists(fields.LanePosition.String()),
		aerospike.ExpEq(aerospike.ExpIntBin(fields.LanePosition.String()), aerospike.ExpIntVal(lane.ToSigned(position))),
		s.noLiveSpendLease(time.Now().Unix()),
	}

	if pages > 0 {
		versionBin := fields.DAHVersion.String()
		conditions = append(conditions, aerospike.ExpEq(
			aerospike.ExpCond(aerospike.ExpBinExists(versionBin), aerospike.ExpIntBin(versionBin), aerospike.ExpIntVal(0)),
			aerospike.ExpIntVal(int64(version)),
		))
	}

	policy := s.shedWritePolicy()
	policy.FilterExpression = aerospike.ExpAnd(conditions...)

	return s.shedWrite("claim", func() aerospike.Error {
		_, err := s.client.OperateOnceBefore(shedDeadline(ctx, holdUntil), policy, key,
			aerospike.PutOp(aerospike.NewBin(fields.LoserSince.String(), int(height))),
			aerospike.PutOp(aerospike.NewBin(fields.Creating.String(), true)),
			aerospike.PutOp(aerospike.NewBin(fields.RollingBack.String(), true)),
			aerospike.PutOp(aerospike.NewBin(fields.Attempt.String(), attempt)),
			aerospike.PutOp(aerospike.NewBin(fields.Busy.String(), true)),
			aerospike.PutOp(aerospike.NewBin(fields.HoldUntil.String(), int(holdUntil))),
			aerospike.PutOp(aerospike.NewBin(fields.UnminedSince.String(), int(height))),
			aerospike.PutOp(aerospike.NewBin(fields.ParentLanePositions.String(), nil)),
			aerospike.ExpWriteOp(fields.DAHVersion.String(), s.buildDAHVersionBumpExpression(), aerospike.ExpWriteFlagEvalNoFail),
			aerospike.PutOp(aerospike.NewBin(dahBin, nil)),
		)

		return err
	})
}

// splitOwnSpends reads, once per parent record, the slot and the recorded spender of each output
// spends names, and returns apart the spends this record's transaction made (those whose slot holds
// the loser's position, and those of an input the record lists as owing its slot move), the others,
// and those the parent records under the txid of the transaction with an empty slot and no owed
// move. A spend of a parent record that is gone is in none.
func (s *Store) splitOwnSpends(spends []*utxo.Spend, loser *loserClaim) (own, others, unslotted []*utxo.Spend, err error) {
	var (
		records []aerospike.BatchRecordIfc
		index   = make([]int, len(spends))
		seen    = make(map[string]int)
	)

	for i, spend := range spends {
		keySource := uaerospike.CalculateKeySource(spend.TxID, spend.Vout, s.utxoBatchSize)

		n, ok := seen[string(keySource)]
		if !ok {
			key, err := aerospike.NewKey(s.namespace, s.setName, keySource)
			if err != nil {
				return nil, nil, nil, errors.NewProcessingError("error in aerospike NewKey", err)
			}

			n = len(records)
			seen[string(keySource)] = n
			records = append(records, aerospike.NewBatchRead(nil, key, []string{fields.SpendingLanePositions.String(), fields.Utxos.String()}))
		}

		index[i] = n
	}

	if err := s.batchOperateInChunks(records); err != nil {
		return nil, nil, nil, errors.NewStorageError("error reading the slots of the parents", err)
	}

	for i, spend := range spends {
		batchRec := records[index[i]].BatchRec()

		if isKeyNotFound(batchRec.Err) {
			continue
		}

		if batchRec.Err != nil || batchRec.Record == nil {
			return nil, nil, nil, errors.NewStorageError("error reading the slots of parent %s", spend.TxID.String(), batchRec.Err)
		}

		offset := int(s.calculateOffsetForOutput(spend.Vout))
		slot := slotAt(batchRec.Record.Bins[fields.SpendingLanePositions.String()], offset)
		owed := slices.Contains(loser.owed, uint32(spend.SpendingData.Vin)) //nolint:gosec // an input index

		switch {
		case owed || (lane.Valid(loser.position) && slot == loser.position):
			own = append(own, spend)
		case slot == lane.None && spentBy(batchRec.Record.Bins[fields.Utxos.String()], offset, spend.SpendingData.TxID):
			unslotted = append(unslotted, spend)
		default:
			others = append(others, spend)
		}
	}

	return own, others, unslotted, nil
}

// spentBy reports whether the output at offset of the utxos bin v records a spend by txID.
func spentBy(v interface{}, offset int, txID *chainhash.Hash) bool {
	utxos, _ := v.([]interface{})
	if offset >= len(utxos) {
		return false
	}

	entry, _ := utxos[offset].([]byte)
	if len(entry) != 68 {
		return false
	}

	data, err := spendpkg.NewSpendingDataFromBytes(entry[32:])

	return err == nil && data.TxID.IsEqual(txID)
}

// unlistLoser takes hash off the conflictingChildren list of the parent of each of spends, one
// write per parent, sent once before the claim's deadline, and returns the parents the write
// answers as released at height. A parent that is gone, or whose list bin is no list and so holds no
// name, is done. With an error, mayLand reports that
// the removal that failed may still be applied.
func (s *Store) unlistLoser(ctx context.Context, hash *chainhash.Hash, holdUntil int64, spends []*utxo.Spend, height uint32) (released []aeropruner.LoserParent, mayLand bool, err error) {
	done := make(map[chainhash.Hash]struct{})
	listBin := fields.ConflictingChildren.String()

	read := func(name string, bin fields.FieldName) *aerospike.Operation {
		return aerospike.ExpReadOp(name, aerospike.ExpIntBin(bin.String()), aerospike.ExpReadFlagEvalNoFail)
	}

	for _, spend := range spends {
		parent := *spend.TxID
		if _, ok := done[parent]; ok {
			continue
		}

		done[parent] = struct{}{}

		key, err := aerospike.NewKey(s.namespace, s.setName, parent[:])
		if err != nil {
			return nil, false, errors.NewProcessingError("error in aerospike NewKey", err)
		}

		var rec *aerospike.Record

		writeErr := s.shedWrite("name", func() aerospike.Error {
			var opErr aerospike.Error

			rec, opErr = s.client.OperateOnceBefore(shedDeadline(ctx, holdUntil), s.shedWritePolicy(), key,
				aerospike.ListRemoveByValueOp(listBin, hash.CloneBytes(), aerospike.ListReturnTypeNone),
				aerospike.ExpReadOp("pConflicting", aerospike.ExpBoolBin(fields.Conflicting.String()), aerospike.ExpReadFlagEvalNoFail),
				aerospike.ExpReadOp("pCreating", aerospike.ExpBinExists(fields.Creating.String()), aerospike.ExpReadFlagDefault),
				aerospike.ExpReadOp("pNames", aerospike.ExpCond(
					aerospike.ExpBinExists(listBin), aerospike.ExpListSize(aerospike.ExpListBin(listBin)), aerospike.ExpIntVal(0),
				), aerospike.ExpReadFlagDefault),
				read("pDAH", fields.DeleteAtHeight),
				read("pSpent", fields.SpentUtxos),
				read("pSpentPages", fields.SpentExtraRecs),
				read("pPosition", fields.LanePosition),
				read("pVersion", fields.DAHVersion),
				read("pPages", fields.TotalExtraRecs),
			)

			return opErr
		})
		if writeErr != nil {
			if errors.Is(writeErr, aerospike.ErrKeyNotFound) || hasResultCode(writeErr, types.BIN_TYPE_ERROR) {
				continue
			}

			return nil, isInDoubt(writeErr), errors.NewStorageError("error taking %s off the list of %s", hash.String(), parent.String(), writeErr)
		}

		if rec == nil {
			continue
		}

		conflicting, _ := rec.Bins["pConflicting"].(bool)
		creating, _ := rec.Bins["pCreating"].(bool)
		names, _ := rec.Bins["pNames"].(int)
		spent, _ := rec.Bins["pSpent"].(int)
		spentPages, _ := rec.Bins["pSpentPages"].(int)
		dah, due := rec.Bins["pDAH"].(int)

		if !conflicting || creating || !due || int64(dah) > int64(height) || spent != 0 || spentPages != 0 || names != 0 {
			continue
		}

		loser := aeropruner.LoserParent{TxID: parent}

		if position, ok := rec.Bins["pPosition"].(int); ok {
			loser.LanePosition = lane.FromSigned(int64(position))
		}

		if version, ok := rec.Bins["pVersion"].(int); ok {
			loser.DAHVersion = int64(version)
		}

		loser.ExtraRecords, loser.Master = rec.Bins["pPages"].(int)
		released = append(released, loser)
	}

	return released, false, nil
}

// deleteLoserPages deletes pagination records 1 to pages of a claimed loser, one request per batch,
// with no retry and none sent at or after the claim's deadline. A page that is gone is done.
func (s *Store) deleteLoserPages(ctx context.Context, hash *chainhash.Hash, holdUntil int64, pages int) error {
	deletePolicy := aerospike.NewBatchDeletePolicy()

	for start := 1; start <= pages; start += maxBatchKeys {
		end := min(start+maxBatchKeys-1, pages)
		records := make([]aerospike.BatchRecordIfc, 0, end-start+1)

		for num := start; num <= end; num++ {
			key, err := aerospike.NewKey(s.namespace, s.setName, uaerospike.CalculateKeySourceInternal(hash, uint32(num))) //nolint:gosec // a page number is small
			if err != nil {
				return errors.NewProcessingError("error in aerospike NewKey", err)
			}

			records = append(records, aerospike.NewBatchDelete(deletePolicy, key))
		}

		policy := util.GetAerospikeBatchPolicy(s.settings)
		policy.MaxRetries = 0

		if err := s.shedWrite("page", func() aerospike.Error {
			// A zero deadline, which shedDeadline gives a done context, sends nothing.
			_, err := s.client.BatchOperateBefore(shedDeadline(ctx, holdUntil), policy, records)
			return err
		}); err != nil {
			return errors.NewStorageError("error deleting the pagination records of %s", hash.String(), err)
		}

		for _, record := range records {
			if recordErr := record.BatchRec().Err; recordErr != nil && !isKeyNotFound(recordErr) {
				return errors.NewStorageError("error deleting a pagination record of %s", hash.String(), recordErr)
			}
		}
	}

	return nil
}

// shedWritePolicy is the policy of a write of a shed rollback that is sent once and leaves the expiry
// of the record as it is.
func (s *Store) shedWritePolicy() *aerospike.WritePolicy {
	policy := util.GetAerospikeWritePolicy(s.settings, 0)
	policy.RecordExistsAction = aerospike.UPDATE_ONLY
	policy.Expiration = aerospike.TTLDontUpdate
	policy.MaxRetries = 0

	return policy
}

// FinishShedRollback continues the rollback of the shed transaction whose record carries the token.
// It takes the claim, which fails while a live holder has it, and then does what the record still
// needs: an open rollback has spends freed, its files removed and is left as a hold; a reversed one
// given no spends has its files removed and is left as a hold; a hold has spends freed under the
// claim, which is then released. A reversed one given spends is opened again by the claiming write and
// goes the way of an open one: a submission may have spent an input again since the reversal. An open
// or reversed rollback given spends therefore needs every spend of the transaction's inputs, since it
// is recorded as reversed once the ones given are freed. A failure keeps the claim.
//
// A rollback that is a conflict loser's removal (the record carries loserSince) also takes the loser's
// name off the lists of its parents after the frees, and deletes its page records before its files.
//
// The pruner sweep gives the inputs of an open rollback from the transaction it reads. Where the
// external transaction file is already gone it has none to give, so it cannot finish a rollback that
// was opened again; a block or a resubmission, which brings the transaction, does.
func (s *Store) FinishShedRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte, spends []*utxo.Spend) (utxo.ShedRollbackStep, error) {
	if !utxo.IsShedAttempt(attempt) {
		return utxo.ShedRollbackBusy, errors.NewProcessingError("[FinishShedRollback][%s] not the token of a shed rollback", hash.String())
	}

	key, keyErr := aerospike.NewKey(s.namespace, s.setName, hash[:])
	if keyErr != nil {
		return utxo.ShedRollbackBusy, errors.NewProcessingError("[FinishShedRollback][%s] error in aerospike NewKey", hash.String(), keyErr)
	}

	if err := ctx.Err(); err != nil {
		return utxo.ShedRollbackBusy, errors.NewContextCanceledError("[FinishShedRollback][%s] not started", hash.String(), err)
	}

	state, readErr := s.readCreatingState(key)
	if readErr != nil {
		return utxo.ShedRollbackBusy, errors.NewStorageError("[FinishShedRollback][%s] error reading the record", hash.String(), readErr)
	}

	if state.absent || !state.rollingBack || !bytes.Equal(state.attempt, attempt) {
		return utxo.ShedRollbackBusy, nil
	}

	step := utxo.ShedRollbackReversed

	switch {
	case state.hold:
		step = utxo.ShedRollbackFreed
	case state.reversed && len(spends) == 0:
		step = utxo.ShedRollbackCleaned
	case len(spends) == 0:
		// A storage error, so a caller that spent nothing retries: the rollback was opened again after
		// it read the record.
		return utxo.ShedRollbackBusy, errors.NewStorageError("[FinishShedRollback][%s] the rollback is open and no spends were given to reverse", hash.String())
	}

	holdUntil, took, err := s.takeShedClaim(ctx, key, attempt, state, step)
	if err != nil {
		return utxo.ShedRollbackBusy, errors.NewStorageError("[FinishShedRollback][%s] error claiming the rollback", hash.String(), err)
	}

	if !took {
		return utxo.ShedRollbackBusy, nil
	}

	switch step {
	case utxo.ShedRollbackReversed:
		_, err = s.finishOpenShedRollback(ctx, key, hash, attempt, holdUntil, spends, s.loserClaimOf(state))
	case utxo.ShedRollbackCleaned:
		err = s.cleanShedRollback(ctx, key, hash, attempt, holdUntil, s.loserClaimOf(state))
	default:
		if err = s.freeShedSpends(ctx, hash, holdUntil, spends, nil); err == nil {
			err = s.releaseShedClaim(ctx, key, hash, attempt, holdUntil)
		}
	}

	if err != nil {
		prometheusUtxoMapErrors.WithLabelValues("FinishShedRollback", "error").Inc()

		return utxo.ShedRollbackBusy, errors.NewStorageError("[FinishShedRollback][%s] the record stays claimed", hash.String(), err)
	}

	return step, nil
}

// takeShedClaim claims the rollback for one step: filtered on the record rolling back under the
// token in the state that was read, on no live holder, and on the stored holdUntil being older than
// the one it writes. A claim of a reversed record for ShedRollbackReversed opens it again. It returns
// the holdUntil it wrote, which names this holder. It is sent once, and an answer that is lost is an
// error: the claim is not read back.
func (s *Store) takeShedClaim(ctx context.Context, key *aerospike.Key, attempt []byte, state creatingState, step utxo.ShedRollbackStep) (int64, bool, error) {
	now := time.Now().Unix()
	holdUntil := max(now+s.holdSeconds(), state.holdUntil+1)

	reversed := aerospike.ExpBinExists(fields.Reversed.String())
	hold := aerospike.ExpBinExists(fields.Hold.String())

	conditions := []*aerospike.Expression{
		aerospike.ExpBinExists(fields.RollingBack.String()),
		attemptFilter(attempt),
		s.notBusyOrStale(now),
		aerospike.ExpLess(aerospike.ExpIntBin(fields.HoldUntil.String()), aerospike.ExpIntVal(holdUntil)),
	}

	switch {
	case step == utxo.ShedRollbackFreed:
		conditions = append(conditions, hold)
	case state.reversed:
		conditions = append(conditions, reversed, aerospike.ExpNot(hold))
	default:
		conditions = append(conditions, aerospike.ExpNot(reversed), aerospike.ExpNot(hold))
	}

	policy := s.shedWritePolicy()
	policy.FilterExpression = aerospike.ExpAnd(conditions...)

	// A hold has a time to live, which the take renews for twice the bound of the reversal it covers,
	// as takeHold does.
	if step == utxo.ShedRollbackFreed {
		policy.Expiration = uint32(2 * s.holdSeconds()) // #nosec G115 -- a timeout in seconds
	}

	ops := []*aerospike.Operation{
		aerospike.PutOp(aerospike.NewBin(fields.Busy.String(), true)),
		aerospike.PutOp(aerospike.NewBin(fields.HoldUntil.String(), int(holdUntil))),
	}

	if step == utxo.ShedRollbackReversed && state.reversed {
		ops = append(ops, aerospike.PutOp(aerospike.NewBin(fields.Reversed.String(), nil)))
	}

	take := func() aerospike.Error {
		_, err := s.client.OperateOnceBefore(shedDeadline(ctx, holdUntil), policy, key, ops...)
		return err
	}

	putErr := s.shedWrite("take", take)
	if putErr != nil && putErr.Matches(types.FAIL_FORBIDDEN) && step == utxo.ShedRollbackFreed {
		policy.Expiration = aerospike.TTLDontUpdate
		putErr = s.shedWrite("take", take)
	}

	if putErr != nil {
		if errors.Is(putErr, aerospike.ErrKeyNotFound) || isFilteredOut(putErr) {
			return 0, false, nil
		}

		return 0, false, putErr
	}

	return holdUntil, true, nil
}

// finishOpenShedRollback takes a claimed, open rollback to its hold: it frees spends, records that
// they are free, and removes the files of the record. For a conflict loser (loser not nil) it also
// takes the loser's name off the lists of its parents after freeing, and returns the parents that
// releases.
func (s *Store) finishOpenShedRollback(ctx context.Context, key *aerospike.Key, hash *chainhash.Hash, attempt []byte, holdUntil int64, spends []*utxo.Spend,
	loser *loserClaim) ([]aeropruner.LoserParent, error) {
	if err := s.freeShedSpends(ctx, hash, holdUntil, spends, loser); err != nil {
		return nil, err
	}

	var released []aeropruner.LoserParent

	if loser != nil {
		var err error

		// The claim is kept whatever the failure, so whether the removal may still land is not asked.
		if released, _, err = s.unlistLoser(ctx, hash, holdUntil, spends, loser.height); err != nil {
			return nil, err
		}
	}

	holdUntil, err := s.markShedReversed(ctx, key, hash, attempt, holdUntil)
	if err != nil {
		return nil, err
	}

	if err = s.cleanShedRollback(ctx, key, hash, attempt, holdUntil, loser); err != nil {
		return nil, err
	}

	return released, nil
}

// freeShedSpends reverses spends under the claim that holdUntil names in one pass, each write sent
// once, skipping an input the transaction can never have spent. Any other failure is returned. No write
// of an input starts at or after shedDeadline. A spend recorded before the record and historical
// stays (reversalOf), except that a conflict loser (loser not nil) frees at any age a spend
// that is its own by its slot or its owed slot moves (splitOwnSpends). The age rule decides the rest.
func (s *Store) freeShedSpends(ctx context.Context, hash *chainhash.Hash, holdUntil int64, spends []*utxo.Spend, loser *loserClaim) error {
	if len(spends) == 0 {
		return nil
	}

	ctx = withSendOnceBefore(utxo.WithReversedRecord(ctx, hash), shedDeadline(ctx, holdUntil))

	if loser == nil {
		return s.Unspend(ctx, spends)
	}

	ctx = withLoserUnspend(ctx)

	own, others, unslotted, err := s.splitOwnSpends(spends, loser)
	if err != nil {
		return err
	}

	others = append(others, unslotted...)

	if len(own) > 0 {
		// A guard with no record keeps no spend; the unspend still checks the spender.
		if err = s.Unspend(utxo.WithReversedRecord(ctx, nil), own); err != nil {
			return err
		}
	}

	if len(others) == 0 {
		return nil
	}

	return s.Unspend(ctx, others)
}

// markShedReversed records that every input of the rollback is free and renews the claim in the same
// write. It returns the new holdUntil, which names the holder from then on.
func (s *Store) markShedReversed(ctx context.Context, key *aerospike.Key, hash *chainhash.Hash, attempt []byte, holdUntil int64) (int64, error) {
	renewed := max(time.Now().Unix()+s.holdSeconds(), holdUntil+1)

	policy := s.shedWritePolicy()
	policy.FilterExpression = aerospike.ExpAnd(
		aerospike.ExpBinExists(fields.RollingBack.String()),
		aerospike.ExpNot(aerospike.ExpBinExists(fields.Hold.String())),
		ownShedClaim(attempt, holdUntil),
	)

	err := s.shedWrite("reversed", func() aerospike.Error {
		_, err := s.client.OperateOnceBefore(shedDeadline(ctx, holdUntil), policy, key,
			aerospike.PutOp(aerospike.NewBin(fields.Reversed.String(), true)),
			aerospike.PutOp(aerospike.NewBin(fields.HoldUntil.String(), int(renewed))),
		)

		return err
	})
	if err != nil {
		return 0, errors.NewStorageError("error marking %s as reversed", hash.String(), err)
	}

	return renewed, nil
}

// cleanShedRollback removes the files of a reversed rollback, each with one request, and turns the
// record into a hold, under the claim that holdUntil names. The claim of a shed record refused one
// with pagination records; a conflict loser (loser not nil) may have them, and they are deleted
// first, while the master still counts them.
func (s *Store) cleanShedRollback(ctx context.Context, key *aerospike.Key, hash *chainhash.Hash, attempt []byte, holdUntil int64, loser *loserClaim) error {
	cleanupCtx, cancel := context.WithDeadline(ctx, time.Unix(holdUntil, 0))
	defer cancel()

	if loser != nil && loser.pages > 0 {
		if err := s.deleteLoserPages(ctx, hash, holdUntil, loser.pages); err != nil {
			return err
		}
	}

	if err := s.deleteExternalBlobs(cleanupCtx, hash, options.WithSingleAttempt()); err != nil {
		return err
	}

	state, err := s.readCreatingState(key)
	if err != nil {
		return errors.NewStorageError("error reading %s to turn it into a hold", hash.String(), err)
	}

	if state.absent || state.hold || !state.rollingBack || !bytes.Equal(state.attempt, attempt) {
		return errors.NewStorageError("%s changed under the claim, it was not turned into a hold", hash.String())
	}

	// convertToHold reads a zero time as no deadline, with the retries of the client.
	writeBy := shedDeadline(ctx, holdUntil)
	if writeBy.IsZero() {
		return errors.NewContextCanceledError("%s was not turned into a hold", hash.String(), ctx.Err())
	}

	return s.convertToHold(key, hash, state, attempt, writeBy, ownShedClaim(attempt, holdUntil))
}

// releaseShedClaim clears the busy bin of the claim that holdUntil names. A claim that is no longer
// this one is left alone.
func (s *Store) releaseShedClaim(ctx context.Context, key *aerospike.Key, hash *chainhash.Hash, attempt []byte, holdUntil int64) error {
	policy := s.shedWritePolicy()
	policy.FilterExpression = ownShedClaim(attempt, holdUntil)

	err := s.shedWrite("release", func() aerospike.Error {
		_, err := s.client.OperateOnceBefore(shedDeadline(ctx, holdUntil), policy, key, aerospike.PutOp(aerospike.NewBin(fields.Busy.String(), nil)))
		return err
	})
	if err == nil || errors.Is(err, aerospike.ErrKeyNotFound) || isFilteredOut(err) {
		return nil
	}

	return errors.NewStorageError("error releasing the claim on %s", hash.String(), err)
}

// shedDeadline is the time by which a write or removal under the claim that holdUntil names must end:
// the end of the claim, or the caller's deadline when that is earlier. Once ctx is done it is the zero
// time, with which a write sent once is not sent.
func shedDeadline(ctx context.Context, holdUntil int64) time.Time {
	if ctx.Err() != nil {
		return time.Time{}
	}

	deadline := time.Unix(holdUntil, 0)

	if callerDeadline, ok := ctx.Deadline(); ok && callerDeadline.Before(deadline) {
		return callerDeadline
	}

	return deadline
}

// shedWrite runs one write of a shed rollback, honouring the test-only shedWriteFn wrapper.
func (s *Store) shedWrite(step string, write func() aerospike.Error) aerospike.Error {
	if s.shedWriteFn != nil {
		return s.shedWriteFn(step, write)
	}

	return write()
}

// ownShedClaim selects a record whose claim is still the one that wrote holdUntil under the token.
func ownShedClaim(attempt []byte, holdUntil int64) *aerospike.Expression {
	return aerospike.ExpAnd(
		attemptFilter(attempt),
		aerospike.ExpBinExists(fields.Busy.String()),
		aerospike.ExpEq(aerospike.ExpIntBin(fields.HoldUntil.String()), aerospike.ExpIntVal(holdUntil)),
	)
}
