package aerospike

import (
	"bytes"
	"context"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util"
)

// maxShedInputsPerSecond is how many inputs a shed rollback takes on for each second of its claim.
// One claim has to cover freeing every input, one call each, and no progress is saved, so a
// transaction with more inputs than that is not claimed. It is an allowance of 10 ms for an input,
// not a measurement.
const maxShedInputsPerSecond = 100

// The take-back of a transaction block assembly refused keeps its record, claimed and rolling back,
// until the inputs are free, so no create of the transaction can land in between.
//
// DeleteCompleteAndUnspend claims a stored record with one conditional write (claimShedRecord), which
// also gives it a shed token. It and FinishShedRollback, which takes over an abandoned claim, then run
// the same steps. Every claim writes a holdUntil strictly greater than the one it found, so that value
// names its holder: each later write and the release are filtered on the busy bin and on that value.
// Writes that free an input or remove a file carry no token, so each is sent once. So is every write of
// the record. No write, and no removal of the files, starts at or after the end of the claim or the
// caller's deadline, or once the caller's context is done (shedDeadline). The counter and
// delete-at-height updates on a parent with pagination records, which follow an unspend, keep their
// own retries and waits. A failure keeps the claim, which another actor can take once it is stale (notBusyOrStale).

// MarkBlockSeen sets the blockSeen bin of each master record, which the claim of a shed rollback
// refuses. A record that is absent, or carries the creating bin, as every record that is rolling back
// does, is reported missing. The write is idempotent and leaves the expiry of the record as it is.
//
// Aerospike refuses a batch over its batch-max-requests, so the records go in batches of at most
// maxBatchKeys, each sent with batchOperateWithin, and none once ctx has ended.
func (s *Store) MarkBlockSeen(ctx context.Context, hashes []chainhash.Hash) ([]bool, error) {
	missing := make([]bool, len(hashes))

	policy := util.GetAerospikeBatchWritePolicy(s.settings)
	policy.RecordExistsAction = aerospike.UPDATE_ONLY
	policy.Expiration = aerospike.TTLDontUpdate
	policy.FilterExpression = aerospike.ExpNot(aerospike.ExpBinExists(fields.Creating.String()))

	for start := 0; start < len(hashes); start += maxBatchKeys {
		end := min(start+maxBatchKeys, len(hashes))

		if err := ctx.Err(); err != nil {
			return nil, errors.NewContextCanceledError("[MarkBlockSeen] stopped after %d of %d records", start, len(hashes), err)
		}

		if err := s.markBlockSeenBatch(ctx, policy, hashes[start:end], missing[start:end]); err != nil {
			return nil, err
		}
	}

	return missing, nil
}

// markBlockSeenBatch is one batch of MarkBlockSeen. It sets missing for each of hashes.
func (s *Store) markBlockSeenBatch(ctx context.Context, policy *aerospike.BatchWritePolicy, hashes []chainhash.Hash, missing []bool) error {
	records := make([]aerospike.BatchRecordIfc, len(hashes))

	for i := range hashes {
		key, err := aerospike.NewKey(s.namespace, s.setName, hashes[i][:])
		if err != nil {
			return errors.NewProcessingError("[MarkBlockSeen][%s] error in aerospike NewKey", hashes[i].String(), err)
		}

		records[i] = aerospike.NewBatchWrite(policy, key, aerospike.PutOp(aerospike.NewBin(fields.BlockSeen.String(), true)))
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

	if err = s.finishOpenShedRollback(ctx, key, hash, attempt, holdUntil, spends); err != nil {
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
		err = s.finishOpenShedRollback(ctx, key, hash, attempt, holdUntil, spends)
	case utxo.ShedRollbackCleaned:
		err = s.cleanShedRollback(ctx, key, hash, attempt, holdUntil)
	default:
		if err = s.freeShedSpends(ctx, hash, holdUntil, spends); err == nil {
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
// they are free, and removes the files of the record.
func (s *Store) finishOpenShedRollback(ctx context.Context, key *aerospike.Key, hash *chainhash.Hash, attempt []byte, holdUntil int64, spends []*utxo.Spend) error {
	if err := s.freeShedSpends(ctx, hash, holdUntil, spends); err != nil {
		return err
	}

	holdUntil, err := s.markShedReversed(ctx, key, hash, attempt, holdUntil)
	if err != nil {
		return err
	}

	return s.cleanShedRollback(ctx, key, hash, attempt, holdUntil)
}

// freeShedSpends reverses spends under the claim that holdUntil names in one pass, each write sent
// once, skipping an input the transaction can never have spent. Any other failure is returned. No write
// of an input starts at or after shedDeadline.
func (s *Store) freeShedSpends(ctx context.Context, hash *chainhash.Hash, holdUntil int64, spends []*utxo.Spend) error {
	if len(spends) == 0 {
		return nil
	}

	ctx = withSendOnceBefore(utxo.WithReversedRecord(ctx, hash), shedDeadline(ctx, holdUntil))

	return s.Unspend(ctx, spends)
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
// record into a hold, under the claim that holdUntil names. The claim of the record refused one with
// pagination records, so there are none to remove.
func (s *Store) cleanShedRollback(ctx context.Context, key *aerospike.Key, hash *chainhash.Hash, attempt []byte, holdUntil int64) error {
	cleanupCtx, cancel := context.WithDeadline(ctx, time.Unix(holdUntil, 0))
	defer cancel()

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
