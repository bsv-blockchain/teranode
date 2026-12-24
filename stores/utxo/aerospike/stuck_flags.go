package aerospike

import (
	"context"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
)

// The store side of utxo.CheckAndClearStuckFlags (stores/utxo/stuck_flags.go).
//
// A multi-record transaction has a master record (index 0) and pages (1 to totalExtraRecs). A spend
// checks the flags of the record it addresses, so a page can refuse a spend while its master does
// not. The clear writes each flagged record on its own, pages first and the master last, as
// clearCreatingFlag does. Each write expects the generation the decision was read at and, on the
// master, the bins judged (masterDecisionFence); a write that finds either different fails, and the
// check runs again. A record read clean is not written.
//
// A create of more than one record holds the transaction's creation lock record while it writes; a
// single-record create takes none. The clear takes the same lock before it reads and judges and keeps
// it until the last write, so a multi-record create already running makes the clear refuse, and one
// that starts later cannot take the lock until the clear is done. The lock
// expires with its TTL, or never when aerospike_useDefaultPolicies is on. Either way the clear stops
// writing stuckFlagLockMargin before the TTL would end, and each write's total timeout ends by then. A pause longer than the margin between that check and a
// write can still let the write land after the lock expired: nothing in Aerospike makes a write to
// one record conditional on another.

// stuckFlagLockMargin is how long before its creation lock expires the clear stops writing.
var stuckFlagLockMargin = 5 * time.Second

// stuckFlagLockTTL is the creation lock's TTL in seconds for a transaction of n records, as
// acquireLock sets it. Tests shorten it.
var stuckFlagLockTTL = calculateLockTTL

// stuckFlagMasterBins are the master bins the check reads.
var stuckFlagMasterBins = []string{
	fields.Locked.String(),
	fields.Creating.String(),
	fields.TotalExtraRecs.String(),
	fields.BlockIDs.String(),
	fields.LanePosition.String(),
	fields.External.String(),
	fields.Attempt.String(),
	fields.RollingBack.String(),
}

// ReadStuckFlags implements utxo.StuckFlagClearer.
func (s *Store) ReadStuckFlags(ctx context.Context, hash chainhash.Hash) (*utxo.StuckFlagState, error) {
	state, _, err := s.readStuckFlags(ctx, hash, true)

	return state, err
}

// ClearStuckFlags implements utxo.StuckFlagClearer.
func (s *Store) ClearStuckFlags(ctx context.Context, hash chainhash.Hash, decide utxo.StuckFlagDecision) (*utxo.StuckFlagState, []utxo.StuckFlagRecord, error) {
	// A first read without the lock, so a transaction with nothing stuck costs no write.
	state, _, err := s.readStuckFlags(ctx, hash, true)
	if err != nil {
		return nil, nil, err
	}

	if !state.Stuck() || state.CreationLockHeld {
		return state, nil, decide(ctx, state)
	}

	// Judged once before the lock, so a transaction the check refuses never takes it: a create of more
	// than one record that finds the lock held fails. The judgement is made again under the lock.
	if err = decide(ctx, state); err != nil {
		return state, nil, err
	}

	// Taken before the lock is sent, so the lock expires no earlier than this plus its TTL.
	lockExpiry := time.Now().Add(time.Duration(stuckFlagLockTTL(len(state.Records))) * time.Second)

	lockKey, token, err := s.acquireLock(&hash, len(state.Records))
	if err != nil {
		if errors.Is(err, errors.ErrTxExists) {
			state.CreationLockHeld = true

			return state, nil, decide(ctx, state)
		}

		return state, nil, err
	}

	defer func() {
		if releaseErr := s.releaseLock(lockKey, token); releaseErr != nil {
			s.logger.Warnf("[StuckFlags][%s] releasing the creation lock failed; it expires with its TTL, or never when aerospike_useDefaultPolicies is on: %v", hash.String(), releaseErr)
		}
	}()

	// The records as no create of more than one record can change them while the lock is held. A
	// single-record create takes no creation lock, and a record deleted and created again starts at
	// generation 1 again, so the master's write also checks the bins the judgement read.
	state, fence, err := s.readStuckFlags(ctx, hash, false)
	if err != nil {
		return nil, nil, err
	}

	if err = decide(ctx, state); err != nil {
		return state, nil, err
	}

	var cleared []utxo.StuckFlagRecord

	// Pages first, the master last: the master's creating is the mark that every record is complete.
	for i := len(state.Records) - 1; i >= 0; i-- {
		record := state.Records[i]
		if !record.Stuck() {
			continue
		}

		// The master's recheck first, bounded by the margin, so the margin check below also covers the
		// time the recheck took.
		if record.Index != 0 {
			if err = s.checkStuckMasterFence(ctx, hash, fence, lockExpiry.Add(-stuckFlagLockMargin)); err != nil {
				return state, cleared, err
			}
		}

		if time.Until(lockExpiry) < stuckFlagLockMargin {
			return state, cleared, errors.NewProcessingError("[StuckFlags][%s] the creation lock expires before record %d could be cleared", hash.String(), record.Index)
		}

		var recordFence *aerospike.Expression
		if record.Index == 0 {
			recordFence = fence
		}

		if err = s.clearStuckRecord(hash, record, lockExpiry, recordFence, state.LanePosition); err != nil {
			return state, cleared, err
		}

		cleared = append(cleared, record)
	}

	return state, cleared, nil
}

// checkStuckMasterFence revalidates the mined basis before each page write: only the master's own
// write applies the decision fence, and it comes after the pages.
func (s *Store) checkStuckMasterFence(ctx context.Context, hash chainhash.Hash, fence *aerospike.Expression, lockExpiry time.Time) error {
	key, err := aerospike.NewKey(s.namespace, s.setName, uaerospike.CalculateKeySourceInternal(&hash, 0))
	if err != nil {
		return errors.NewProcessingError("[StuckFlags][%s] master key", hash.String(), err)
	}

	policy, policyErr := s.stuckMasterRecheckPolicy(ctx, hash, fence, lockExpiry)
	if policyErr != nil {
		return policyErr
	}

	get := s.client.Get
	if s.stuckFlagRecheckFn != nil {
		get = s.stuckFlagRecheckFn
	}

	_, aErr := get(policy, key, fields.BlockIDs.String(), fields.LanePosition.String())
	if aErr != nil {
		if aErr.Matches(types.KEY_NOT_FOUND_ERROR, types.FILTERED_OUT) {
			return &utxo.StuckFlagsChangedError{TxHash: hash, Index: 0}
		}

		return errors.NewStorageError("[StuckFlags][%s] rechecking the master record", hash.String(), aErr)
	}

	return nil
}

// stuckMasterRecheckPolicy is checkStuckMasterFence's read policy: the fence as its filter, and a total
// timeout that ends by lockExpiry (the caller passes the expiry less stuckFlagLockMargin) or the
// caller's deadline, whichever comes first. A read with no time
// left is refused, since a zero timeout would turn the client's deadline off.
func (s *Store) stuckMasterRecheckPolicy(ctx context.Context, hash chainhash.Hash, fence *aerospike.Expression, lockExpiry time.Time) (*aerospike.BasePolicy, error) {
	remaining := time.Until(lockExpiry)
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < remaining {
		remaining = time.Until(deadline)
	}

	if remaining <= 0 {
		return nil, errors.NewProcessingError("[StuckFlags][%s] no time left to recheck the master before a page write", hash.String())
	}

	policy := util.GetAerospikeReadPolicy(s.settings)
	policy.FilterExpression = fence
	policy.TotalTimeout = boundedWriteTimeout(policy.TotalTimeout, remaining)

	return policy, nil
}

// readStuckFlags reads the master, then each page it counts, the creation lock when checkLock is set
// (the clear holding that lock itself sets it false) and, for an external transaction, whether the
// blob store holds its raw data. It also returns the master's decision fence (masterDecisionFence).
func (s *Store) readStuckFlags(ctx context.Context, hash chainhash.Hash, checkLock bool) (*utxo.StuckFlagState, *aerospike.Expression, error) {
	masterKey, keyErr := aerospike.NewKey(s.namespace, s.setName, uaerospike.CalculateKeySourceInternal(&hash, 0))
	if keyErr != nil {
		return nil, nil, errors.NewProcessingError("[StuckFlags][%s] master key", hash.String(), keyErr)
	}

	master, aErr := s.client.Get(util.GetAerospikeReadPolicy(s.settings), masterKey, stuckFlagMasterBins...)
	if aErr != nil {
		if aErr.Matches(types.KEY_NOT_FOUND_ERROR) {
			return nil, nil, errors.NewTxNotFoundError("[StuckFlags][%s] no master record", hash.String())
		}

		return nil, nil, errors.NewStorageError("[StuckFlags][%s] reading the master record", hash.String(), aErr)
	}

	blockIDs, err := processBlockIDs(master.Bins)
	if err != nil {
		return nil, nil, errors.NewStorageError("[StuckFlags][%s] reading the master's block list", hash.String(), err)
	}

	state := &utxo.StuckFlagState{
		TxHash:       hash,
		BlockIDs:     blockIDs,
		LanePosition: stuckFlagLanePosition(master.Bins[fields.LanePosition.String()]),
		Records: []utxo.StuckFlagRecord{{
			Index:    0,
			Locked:   binIsTrue(master.Bins[fields.Locked.String()]),
			Creating: binIsTrue(master.Bins[fields.Creating.String()]),
			Version:  master.Generation,
		}},
	}

	state.CreateFirst = createFirstOpen(master.Bins)

	pages, counted := master.Bins[fields.TotalExtraRecs.String()].(int)
	if !counted && state.Records[0].Creating {
		// As the mined write's follow-up (readExtraRecordCounts) refuses it: without a count, clearing
		// the master could mark a transaction complete with pages nobody checked.
		return nil, nil, errors.NewStorageError("[StuckFlags][%s] the master has creating but no extra record count", hash.String())
	}

	if pages < 0 {
		return nil, nil, errors.NewStorageError("[StuckFlags][%s] the master has a negative extra record count %d", hash.String(), pages)
	}

	if pages > 0 {
		if err = s.readStuckPages(hash, pages, state); err != nil {
			return nil, nil, err
		}
	}

	if checkLock {
		if state.CreationLockHeld, err = s.creationLockHeld(hash); err != nil {
			return nil, nil, err
		}
	}

	if binIsTrue(master.Bins[fields.External.String()]) {
		missing, probeErr := s.rawDataMissing(ctx, hash)
		if probeErr != nil {
			s.logger.Warnf("[StuckFlags][%s] raw data diagnostic failed: %v", hash.String(), probeErr)
		} else {
			state.RawDataMissing = missing
		}
	}

	fence, err := masterDecisionFence(master.Bins)
	if err != nil {
		return nil, nil, errors.NewStorageError("[StuckFlags][%s] reading the master's decision bins", hash.String(), err)
	}

	return state, fence, nil
}

// createFirstOpen reports whether a master's bins are those of a create-first attempt that has not
// ended: creating with an attempt token, or rolling back. A final record can keep an attempt bin,
// which holds the lease of the call that finalized it, so the token alone does not say so.
func createFirstOpen(bins aerospike.BinMap) bool {
	if bins[fields.RollingBack.String()] != nil {
		return true
	}

	return bins[fields.Creating.String()] != nil && bins[fields.Attempt.String()] != nil
}

// masterDecisionFence matches a master whose block list and lane position, the bins a judgement reads,
// are as they were read, and that is not the record of a create-first attempt that has not ended
// (createFirstOpen), which the check refuses. A master that matches gets the same judgement,
// whatever happened to it since.
func masterDecisionFence(bins aerospike.BinMap) (*aerospike.Expression, error) {
	blockIDs, err := binUnchanged(bins, fields.BlockIDs.String())
	if err != nil {
		return nil, err
	}

	position, err := binUnchanged(bins, fields.LanePosition.String())
	if err != nil {
		return nil, err
	}

	notCreateFirst := aerospike.ExpAnd(
		aerospike.ExpNot(aerospike.ExpBinExists(fields.RollingBack.String())),
		aerospike.ExpOr(
			aerospike.ExpNot(aerospike.ExpBinExists(fields.Creating.String())),
			aerospike.ExpNot(aerospike.ExpBinExists(fields.Attempt.String())),
		),
	)

	return aerospike.ExpAnd(blockIDs, position, notCreateFirst), nil
}

// binUnchanged matches a record whose bin name holds what bins holds for it, or is absent as there.
func binUnchanged(bins aerospike.BinMap, name string) (*aerospike.Expression, error) {
	switch value := bins[name].(type) {
	case nil:
		return aerospike.ExpNot(aerospike.ExpBinExists(name)), nil
	case []interface{}:
		items := make([]aerospike.Value, len(value))
		for i, item := range value {
			items[i] = aerospike.NewValue(item)
		}

		return aerospike.ExpEq(aerospike.ExpListBin(name), aerospike.ExpListVal(items...)), nil
	case int:
		return aerospike.ExpEq(aerospike.ExpIntBin(name), aerospike.ExpIntVal(int64(value))), nil
	default:
		return nil, errors.NewProcessingError("bin %s holds a %T", name, value)
	}
}

// readStuckPages reads the flags and generation of pages 1 to pages into state; a page that does not
// exist is recorded as missing.
func (s *Store) readStuckPages(hash chainhash.Hash, pages int, state *utxo.StuckFlagState) error {
	readPolicy := util.GetAerospikeBatchReadPolicy(s.settings)
	records := make([]aerospike.BatchRecordIfc, 0, pages)

	for i := 1; i <= pages; i++ {
		key, err := aerospike.NewKey(s.namespace, s.setName, uaerospike.CalculateKeySourceInternal(&hash, uint32(i))) // nolint:gosec
		if err != nil {
			return errors.NewProcessingError("[StuckFlags][%s] page %d key", hash.String(), i, err)
		}

		records = append(records, aerospike.NewBatchRead(readPolicy, key, []string{fields.Locked.String(), fields.Creating.String()}))
	}

	if err := s.batchOperate(util.GetAerospikeBatchPolicy(s.settings), records); err != nil {
		return errors.NewStorageError("[StuckFlags][%s] reading the pages", hash.String(), err)
	}

	for i, record := range records {
		page := utxo.StuckFlagRecord{Index: uint32(i + 1)} // nolint:gosec

		rec := record.BatchRec()
		switch {
		case rec.Err != nil && isKeyNotFound(rec.Err):
			page.Missing = true
		case rec.Err != nil:
			return errors.NewStorageError("[StuckFlags][%s] reading page %d", hash.String(), page.Index, rec.Err)
		case rec.Record == nil:
			page.Missing = true
		default:
			page.Locked = binIsTrue(rec.Record.Bins[fields.Locked.String()])
			page.Creating = binIsTrue(rec.Record.Bins[fields.Creating.String()])
			page.Version = rec.Record.Generation
		}

		state.Records = append(state.Records, page)
	}

	return nil
}

// creationLockHeld reports whether the transaction's creation lock record exists. It expires with its
// TTL, so a lock left by a process that died stops counting as held once the TTL has passed; with
// aerospike_useDefaultPolicies on it never expires.
func (s *Store) creationLockHeld(hash chainhash.Hash) (bool, error) {
	lockKey, err := aerospike.NewKey(s.namespace, s.setName, calculateLockKey(&hash))
	if err != nil {
		return false, errors.NewProcessingError("[StuckFlags][%s] creation lock key", hash.String(), err)
	}

	exists, aErr := s.client.Exists(util.GetAerospikeReadPolicy(s.settings), lockKey)
	if aErr != nil {
		return false, errors.NewStorageError("[StuckFlags][%s] reading the creation lock", hash.String(), aErr)
	}

	return exists, nil
}

// rawDataMissing reports whether the blob store holds neither the transaction file nor the outputs
// file of an externally stored transaction.
func (s *Store) rawDataMissing(ctx context.Context, hash chainhash.Hash) (bool, error) {
	if s.externalStore == nil {
		return false, nil
	}

	for _, fileType := range []fileformat.FileType{fileformat.FileTypeTx, fileformat.FileTypeOutputs} {
		exists, err := s.externalStore.Exists(ctx, hash[:], fileType)
		if err != nil {
			return false, errors.NewStorageError("[StuckFlags][%s] checking the raw data", hash.String(), err)
		}

		if exists {
			return false, nil
		}
	}

	return true, nil
}

// clearStuckRecord clears the flags record had when read: locked is set false, as SetLocked(false)
// leaves it, and creating is deleted, as clearCreatingFlag does. The write expects the generation of
// that read and, when fence is set, a record it matches; a write that finds another generation, a
// record the fence rejects or no record returns *utxo.StuckFlagsChangedError. The write gives up by lockExpiry, when the creation lock may be gone.
// A page whose creating is cleared also takes the master's lane position, as clearCreatingFlag gives it.
func (s *Store) clearStuckRecord(hash chainhash.Hash, record utxo.StuckFlagRecord, lockExpiry time.Time, fence *aerospike.Expression, masterPosition uint64) error {
	key, err := aerospike.NewKey(s.namespace, s.setName, uaerospike.CalculateKeySourceInternal(&hash, record.Index))
	if err != nil {
		return errors.NewProcessingError("[StuckFlags][%s] record %d key", hash.String(), record.Index, err)
	}

	policy, policyErr := s.stuckRecordWritePolicy(hash, record, lockExpiry)
	if policyErr != nil {
		return policyErr
	}

	policy.FilterExpression = fence

	ops := make([]*aerospike.Operation, 0, 3)
	if record.Locked {
		ops = append(ops, aerospike.PutOp(aerospike.NewBin(fields.Locked.String(), false)))
	}

	if record.Creating {
		ops = append(ops, aerospike.PutOp(aerospike.NewBin(fields.Creating.String(), nil)))

		if record.Index > 0 && masterPosition != lane.None {
			ops = append(ops, aerospike.PutOp(aerospike.NewBin(fields.LanePosition.String(), aerospike.NewIntegerValue(int(lane.ToSigned(masterPosition))))))
		}
	}

	operate := s.client.Operate
	if s.stuckFlagOperateFn != nil {
		operate = s.stuckFlagOperateFn
	}

	if _, aErr := operate(policy, key, ops...); aErr != nil {
		if aErr.Matches(types.GENERATION_ERROR, types.KEY_NOT_FOUND_ERROR, types.FILTERED_OUT) {
			return &utxo.StuckFlagsChangedError{TxHash: hash, Index: record.Index}
		}

		return errors.NewStorageError("[StuckFlags][%s] clearing record %d", hash.String(), record.Index, aErr)
	}

	return nil
}

// stuckRecordWritePolicy is the policy of clearStuckRecord's write: the generation read, an existing
// record only, its TTL kept, no retry, and a total timeout that ends by lockExpiry. A retry of a write
// that landed but whose reply was lost would find the generation moved and report the record changed. A lock already expired is
// refused, since a zero or negative timeout would turn the client's deadline off.
func (s *Store) stuckRecordWritePolicy(hash chainhash.Hash, record utxo.StuckFlagRecord, lockExpiry time.Time) (*aerospike.WritePolicy, error) {
	remaining := time.Until(lockExpiry)
	if remaining <= 0 {
		return nil, errors.NewProcessingError("[StuckFlags][%s] the creation lock expired before record %d could be cleared", hash.String(), record.Index)
	}

	policy := util.GetAerospikeWritePolicy(s.settings, record.Version)
	policy.GenerationPolicy = aerospike.EXPECT_GEN_EQUAL
	policy.RecordExistsAction = aerospike.UPDATE_ONLY
	policy.Expiration = aerospike.TTLDontUpdate
	policy.MaxRetries = 0

	policy.TotalTimeout = boundedWriteTimeout(policy.TotalTimeout, remaining)

	return policy, nil
}

// boundedWriteTimeout is configured, cut to remaining; a configured zero or less is no limit, so it
// becomes remaining.
func boundedWriteTimeout(configured, remaining time.Duration) time.Duration {
	if configured <= 0 || configured > remaining {
		return remaining
	}

	return configured
}

// binIsTrue reports whether a flag bin holds true; an absent bin is false.
func binIsTrue(value interface{}) bool {
	b, ok := value.(bool)

	return ok && b
}

// stuckFlagLanePosition decodes the lane position bin, lane.None when absent.
func stuckFlagLanePosition(value interface{}) uint64 {
	switch v := value.(type) {
	case int:
		return lane.FromSigned(int64(v))
	case int64:
		return lane.FromSigned(v)
	default:
		return lane.None
	}
}
