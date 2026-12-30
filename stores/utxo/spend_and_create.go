package utxo

import (
	"bytes"
	"context"
	"slices"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/failpoint"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// unspendRetryBackoffBase is the base delay for the exponential backoff between
// rollback attempts. A variable so tests can shorten it.
var unspendRetryBackoffBase = time.Second

// defaultSequentialRollbackTimeout bounds the rollback of SequentialSpendAndCreate
// for a store that does not name its own bound: the settings default of
// utxostore_spendRollbackTimeout.
const defaultSequentialRollbackTimeout = settings.DefaultSpendRollbackTimeout

// spendRollbackBounded is implemented by a SequentialStore that bounds its
// rollbacks itself. The SQL and Aerospike stores return
// utxostore_spendRollbackTimeout, the bound their own partial-spend rollbacks
// already use.
type spendRollbackBounded interface {
	SpendRollbackTimeout() time.Duration
}

// createOutcomeUnknownKey is the error-data key MarkCreateOutcomeUnknown sets.
const createOutcomeUnknownKey = "createOutcomeUnknown"

// MarkCreateOutcomeUnknown marks err as returned by a Create whose write may
// have committed: the store stopped waiting for a write that could still
// commit, as when its own wait for its batch ran out, or the write failed in a
// way that leaves its commit unknown, as when a reply was lost after the write
// was sent. A store marks an error only when the write may exist; a failure the
// store knows wrote nothing stays unmarked. SequentialSpendAndCreate keeps the
// spends for a marked error, as it does for a context error. It returns err.
func MarkCreateOutcomeUnknown(err *errors.Error) *errors.Error {
	if err != nil {
		err.SetData(createOutcomeUnknownKey, true)
	}

	return err
}

// IsCreateOutcomeUnknown reports whether an error from Create leaves the
// create's outcome unknown: a context error, or an error the store marked with
// MarkCreateOutcomeUnknown anywhere in its chain.
func IsCreateOutcomeUnknown(err error) bool {
	if err == nil {
		return false
	}

	if errors.IsContextError(err) {
		return true
	}

	return hasErrorData(err, createOutcomeUnknownKey)
}

// leaseBoundKey is the context key WithLeaseBound sets.
type leaseBoundKey struct{}

// WithLeaseBound marks ctx as the context of a spend or a finalize that a spend lease bounds: the
// caller told every other actor, with its lease, that it acts no later than the deadline of ctx. A
// store that queues the write must then not start it after that deadline. A context that is not
// marked carries a deadline that only says when its caller stops waiting.
func WithLeaseBound(ctx context.Context) context.Context {
	return context.WithValue(ctx, leaseBoundKey{}, true)
}

// IsLeaseBound reports whether ctx carries the mark of WithLeaseBound.
func IsLeaseBound(ctx context.Context) bool {
	bound, _ := ctx.Value(leaseBoundKey{}).(bool)

	return bound
}

// rolledForwardKey is the error-data key MarkRolledForward sets.
const rolledForwardKey = "rolledForward"

// MarkRolledForward marks err as the ErrTxExists a create-first SpendAndCreate returns after
// it found a record still creating and rolled it forward itself (re-spend, finalize). The
// record is then final and its spends are in effect, so the caller hands the transaction on
// without spending again. It returns err.
func MarkRolledForward(err *errors.Error) *errors.Error {
	if err != nil {
		err.SetData(rolledForwardKey, true)
	}

	return err
}

// IsRolledForward reports whether an error carries the MarkRolledForward marker anywhere in
// its chain. It walks Unwrap because callers wrap the error before they test it.
func IsRolledForward(err error) bool {
	return hasErrorData(err, rolledForwardKey)
}

// alreadyFinalKey is the error-data key MarkAlreadyFinal sets.
const alreadyFinalKey = "alreadyFinal"

// MarkAlreadyFinal marks err as returned by a FinalizeTransaction that found the record already
// final under another actor's write. The store records the caller of the write that clears the
// creating state, so exactly one caller of an attempt gets nil, and that caller owns what follows,
// the hand-off to block assembly and any unwind of it. A call that gets this error treats the
// transaction as stored and takes neither step. It returns err.
func MarkAlreadyFinal(err *errors.Error) *errors.Error {
	if err != nil {
		err.SetData(alreadyFinalKey, true)
	}

	return err
}

// IsAlreadyFinal reports whether an error carries the MarkAlreadyFinal marker anywhere in its chain.
func IsAlreadyFinal(err error) bool {
	return hasErrorData(err, alreadyFinalKey)
}

// endedConflictingKey is the error-data key markEndedConflicting sets.
const endedConflictingKey = "endedConflicting"

// markEndedConflicting marks err as returned by a roll-forward that completed its record as
// conflicting (endConflicting). It returns err.
func markEndedConflicting(err *errors.Error) *errors.Error {
	if err != nil {
		err.SetData(endedConflictingKey, true)
	}

	return err
}

// IsEndedConflicting reports whether err is the error of a roll-forward that completed its record as
// conflicting: the finalize of the record had begun, so no rollback could claim it, and its
// transaction can no longer be mined. The record is final and conflicting. The caller does not hand
// it to block assembly, does not unlock it and has nothing to roll back.
func IsEndedConflicting(err error) bool {
	return hasErrorData(err, endedConflictingKey)
}

// unfinishedLoserKey is the error-data key markUnfinishedLoser sets.
const unfinishedLoserKey = "unfinishedLoser"

// markUnfinishedLoser marks err as the refusal of rollForwardCreating to complete an unfinished
// conflicting record, which is only ever rolled back. It returns err.
func markUnfinishedLoser(err *errors.Error) *errors.Error {
	if err != nil {
		err.SetData(unfinishedLoserKey, true)
	}

	return err
}

// isUnfinishedLoser reports whether an error carries the markUnfinishedLoser marker anywhere in its
// chain.
func isUnfinishedLoser(err error) bool {
	return hasErrorData(err, unfinishedLoserKey)
}

// spendLeaseLiveKey is the error-data key MarkSpendLeaseLive sets.
const spendLeaseLiveKey = "spendLeaseLive"

// MarkSpendLeaseLive marks err as returned by a BeginCreateFirstRollback that the store refused
// because a spender of the attempt holds a live lease. Nothing was written and the record is still
// creating. It returns err.
func MarkSpendLeaseLive(err *errors.Error) *errors.Error {
	if err != nil {
		err.SetData(spendLeaseLiveKey, true)
	}

	return err
}

// IsSpendLeaseLive reports whether an error carries the MarkSpendLeaseLive marker anywhere in its
// chain.
func IsSpendLeaseLive(err error) bool {
	return hasErrorData(err, spendLeaseLiveKey)
}

// rollBackAttemptKey is the error-data key MarkRollBackAttempt sets.
const rollBackAttemptKey = "rollBackAttempt"

// MarkRollBackAttempt marks err as returned by a create-first Create that published its master
// record and then failed. The record stays creating under attempt, because another actor may have
// read it and begun a roll-forward, and only the rollback protocol can undo it without leaving that
// actor's spends behind. The caller rolls the attempt back with RollBackCreating. It returns err.
func MarkRollBackAttempt(err *errors.Error, attempt []byte) *errors.Error {
	if err != nil {
		err.SetData(rollBackAttemptKey, attempt)
	}

	return err
}

// RollBackAttempt returns the token MarkRollBackAttempt set anywhere in the Unwrap chain of err, and
// nil when there is none.
func RollBackAttempt(err error) []byte {
	var attempt []byte

	anyErrorInChain(err, func(te *errors.Error) bool {
		attempt, _ = te.GetData(rollBackAttemptKey).([]byte)

		return len(attempt) > 0
	})

	return attempt
}

// hasErrorData reports whether any *errors.Error in the Unwrap chain of err carries key set to true.
func hasErrorData(err error, key string) bool {
	return anyErrorInChain(err, func(te *errors.Error) bool { return te.GetData(key) == true })
}

// anyErrorInChain reports whether match accepts any *errors.Error in the Unwrap chain of err. It
// stops at the first one match accepts.
func anyErrorInChain(err error, match func(*errors.Error) bool) bool {
	for cur := err; cur != nil; {
		if te, ok := cur.(*errors.Error); ok && match(te) {
			return true
		}

		u, ok := cur.(interface{ Unwrap() error })
		if !ok {
			return false
		}

		cur = u.Unwrap()
	}

	return false
}

// prometheusCreateFirstFinalizeFailed counts create-first FinalizeTransaction failures
// that occurred after the spends succeeded (the tx is left in the creating state for
// recovery). A steady non-zero rate means finalize is failing systemically.
var prometheusCreateFirstFinalizeFailed = promauto.NewCounter(prometheus.CounterOpts{
	Namespace: "teranode",
	Subsystem: "utxo",
	Name:      "create_first_finalize_failed_total",
	Help:      "Number of create-first FinalizeTransaction failures after successful spends (tx left creating for recovery)",
})

// ParseCreateOptions applies opts to a fresh CreateOptions and validates the
// combination. Every Store implementation of SpendAndCreate should use this so
// option validation stays identical across backends.
//
// Combinations that are ignored rather than rejected: with SpendOnly the
// create-side fields (MinedBlockInfos, TxID, IsCoinbase, Frozen, Conflicting,
// Locked, SkipExtendedInputs) are unused; with CreateOnly the IgnoreFlags are
// unused.
func ParseCreateOptions(opts ...CreateOption) (*CreateOptions, error) {
	options := &CreateOptions{}
	for _, opt := range opts {
		opt(options)
	}

	if options.CreateOnly && options.SpendOnly {
		return nil, errors.NewInvalidArgumentError("SpendAndCreate: WithCreateOnly and WithSpendOnly are mutually exclusive")
	}

	return options, nil
}

// SequentialStore is the subset of a concrete store's methods needed by
// SequentialSpendAndCreate. Out-of-tree backends that want the sequential
// behaviour implement these methods and delegate.
type SequentialStore interface {
	Create(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...CreateOption) (*meta.Data, error)
	Spend(ctx context.Context, tx *bt.Tx, blockHeight uint32, ignoreFlags ...IgnoreFlags) ([]*Spend, error)
	Unspend(ctx context.Context, spends []*Spend, flagAsLocked ...bool) error
	// FinalizeTransaction clears the tentative creating state of the attempt that carries the
	// token; used by the create-first path.
	FinalizeTransaction(ctx context.Context, tx *bt.Tx, attempt, lease []byte) error
	// DeleteComplete removes a record entirely; used by the create-first path to drop the
	// tentative record when its spends fail.
	DeleteComplete(ctx context.Context, hash *chainhash.Hash) error
	// BeginCreateFirstRollback claims the rollback of a still-creating record exclusively, so
	// no concurrent roll-forward can finalize it; see Store.BeginCreateFirstRollback.
	BeginCreateFirstRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error)
	// EndCreateFirstRollback ends the rollback of the attempt that carries the token, leaving a
	// hold for the txid; see Store.EndCreateFirstRollback.
	EndCreateFirstRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte) error
	// TakeRollbackHold and ReleaseRollbackHold bracket a reversal of spends after the mark; see
	// Store.TakeRollbackHold.
	TakeRollbackHold(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error)
	ReleaseRollbackHold(ctx context.Context, hash *chainhash.Hash, attempt []byte) error
	// FinishShedRollback takes their place for the rollback of a shed transaction; see
	// Store.FinishShedRollback.
	FinishShedRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte, spends []*Spend) (ShedRollbackStep, error)
	// TakeSpendLease, ReleaseSpendLease and SpendLeasesLive fence a spend of a creating record's
	// inputs against the rollback of the record; see Store.TakeSpendLease.
	TakeSpendLease(ctx context.Context, hash *chainhash.Hash, attempt []byte) ([]byte, bool, error)
	ReleaseSpendLease(ctx context.Context, hash *chainhash.Hash, attempt, lease []byte) error
	SpendLeasesLive(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error)
	// ClearCreateFirstHold removes an expired hold, or with adopt any hold that is not busy; see
	// Store.ClearCreateFirstHold.
	ClearCreateFirstHold(ctx context.Context, hash *chainhash.Hash, adopt bool) (bool, error)
	// GetMeta reads the record's flags; used to tell a creating, rolling-back or final
	// record apart when Create reports ErrTxExists.
	GetMeta(ctx context.Context, hash *chainhash.Hash, data *meta.Data) error
	// ConflictMarker marks a creating record whose finalize had begun and that lost an input, so
	// that its roll-forward completes it without a hand-off; see endConflicting.
	ConflictMarker
}

// LaneSpender is a SequentialStore whose spend can record the spender's lane position (util/lane)
// in each parent's slot, in the same write that marks the output spent. SequentialSpendAndCreate
// calls it, in place of Spend, when the call has a spender position: the one it just took for the
// record it creates, or the one a spend-only caller names for a record already written. With lane
// positions off every spend goes through Spend exactly as before. It is an
// interface of its own rather than a field of IgnoreFlags, because IgnoreFlags sits inside
// CreateOptions, which every create allocates, and eight more bytes there would move it up a size
// class.
//
// A LaneSpender writes no parent's slot for an input whose Spend comes back with a refusal its spend
// script makes before it writes that output (see LaneSpendWroteNothing).
type LaneSpender interface {
	SpendWithLanePosition(ctx context.Context, tx *bt.Tx, blockHeight uint32, position uint64, ignoreFlags IgnoreFlags) ([]*Spend, error)
}

// MultiSpender is a store that makes the spend-only calls of many transactions as one call, so it
// can send the spends of one parent record together. Result i is what transaction i's own
// spend-only SpendAndCreate gives: its spends, each with its own answer, and its error. Transaction
// i records positions[i] in each parent's slot when positions is not nil and positions[i] is not
// lane.None, and the options' LanePosition otherwise. Of the options, only IgnoreFlags and
// LanePosition apply.
type MultiSpender interface {
	SpendMulti(ctx context.Context, txs []*bt.Tx, blockHeight uint32, positions []uint64, opts ...CreateOption) []SpendMultiResult
}

// SpendMultiResult is one transaction's outcome in MultiSpender.SpendMulti.
type SpendMultiResult struct {
	Spends []*Spend
	Err    error
}

// CheckSpendOnlyPosition checks the lane position a spend-only call records in each parent's slot:
// lane.None, a record's position, or lane.CheckpointSpender.
func CheckSpendOnlyPosition(position uint64) error {
	if position == lane.None {
		return nil
	}

	if err := lane.CheckSpenderPosition(position); err != nil {
		return errors.NewInvalidArgumentError("[CheckSpendOnlyPosition] spender lane position", err)
	}

	return nil
}

// SequentialSpendAndCreate implements the Store.SpendAndCreate contract as the
// original two-call sequence: spend the inputs, create the outputs, and roll the
// spends back (with retries) when the create definitely failed. Concrete stores
// delegate to it until they implement SpendAndCreate atomically (Postgres
// transactions, Aerospike-specific logic).
//
// A create that fails with ErrTxExists, or with an error that leaves its
// outcome unknown (IsCreateOutcomeUnknown), keeps the spends. ErrTxExists means
// the record is there. The SQL and Aerospike creates go through a batcher, and
// a caller that stops waiting for its item returns at once, while the batch can
// still commit the record. That happens when the caller's context ends, and on
// Aerospike also when the store's own batcher wait runs out, which returns a
// ServiceUnavailable error marked with MarkCreateOutcomeUnknown. A write that
// failed after it was sent can also have committed: an Aerospike write in
// doubt, timed out or cut by a network error, or a Postgres write whose
// connection was lost before the commit was confirmed. The stores mark those
// errors too. Unspending then would leave a record whose
// inputs are unspent, which a repeat never heals, since a repeat drops a
// transaction whose record exists. Keeping the spends leaves either a written
// transaction or a parent naming a spender with no record yet, and a repeat of
// the same SpendAndCreate heals the second: the spend is accepted as the same
// spend and the create runs.
//
// A create that fails with ErrTxExists on the record of a create-first rollback,
// a hold included, is not a duplicate. The call reads the record after
// ErrTxExists to tell the two apart; see rollbackInTheWay.resolve for what it
// does then. This is the path a node takes after utxostore_useCreateFirstOrder
// is turned off while such records remain.
//
// Returned spends: nil when the create failed and the rollback succeeded (the
// spends are no longer in effect); the live spends when the create failed with
// ErrTxExists or an unknown outcome, or the rollback itself failed.
//
// The rollback does not run under ctx, so a ctx that ends during it cannot
// leave it half done. It runs under context.WithoutCancel(ctx), bounded by the
// store's SpendRollbackTimeout (defaultSequentialRollbackTimeout when the store
// names none), with the same three attempts, so a dead store still cannot hold
// the caller past that bound.
func SequentialSpendAndCreate(ctx context.Context, logger ulogger.Logger, s SequentialStore,
	tx *bt.Tx, blockHeight uint32, createFirst bool, opts ...CreateOption) (*meta.Data, []*Spend, error) {
	options, err := ParseCreateOptions(opts...)
	if err != nil {
		return nil, nil, err
	}

	// WithCreating is managed exclusively by the create-first path; a caller must never
	// set it on SpendAndCreate. Allowing it would let a caller-supplied WithCreating(false)
	// defeat the forced tentative create (last-write-wins on the option slice), producing a
	// spendable record before its inputs are spent — the exact invariant this design rests
	// on. Reject it rather than silently letting ordering decide.
	if options.Creating {
		return nil, nil, errors.NewInvalidArgumentError("SpendAndCreate: WithCreating is managed by the create-first path and must not be passed by callers")
	}

	// A caller's bad list of the parents' positions is refused first, for every call shape.
	strict, ok := findIn[LaneStrictStore](s)
	if err = CheckParentLanePositionList(ok && strict.LaneStrict(), tx, options.ParentLanePositions); err != nil {
		return nil, nil, err
	}

	// Under strict lane input a parent without a lane position is a fault. The parents are read
	// before anything is taken or spent, so a refusal writes nothing and a repeat meets it again.
	var parentLanes map[chainhash.Hash]uint64

	if !options.CreateOnly {
		if parentLanes, err = checkParentLanes(ctx, s, tx, options); err != nil {
			return nil, nil, err
		}
	}

	// The position is taken before the first spend, so a create that cannot get one fails having
	// spent nothing, rather than spending, failing and rolling the spends back.
	//
	// A position taken here from the source is this call's to record if it burns, and to return if
	// the create provably wrote nothing. The store's Create is handed it as a named position, so it
	// records and returns nothing for it.
	var (
		taker LanePositionTaker
		taken uint64
		// spender is the record's position, which a LaneSpender records in each parent's slot;
		// zero with lane positions off, so the spends go out exactly as before.
		spender uint64
	)

	if !options.SpendOnly {
		// The checkpoint marker names a spender with no record, so a call that creates one cannot
		// carry it.
		if options.LanePosition == lane.CheckpointSpender {
			return nil, nil, errors.NewInvalidArgumentError("[SequentialSpendAndCreate] the checkpoint spender marker is for spend-only calls")
		}

		var ok bool
		if taker, ok = s.(LanePositionTaker); ok {
			position, takeErr := taker.TakeLanePosition(ctx, options)
			if takeErr != nil {
				return nil, nil, takeErr
			}

			if position != options.LanePosition {
				opts = WithTakenLanePosition(opts, position)
			}

			if TookLanePosition(options.LanePosition, position) {
				taken = position
			}

			spender = position
		}
	} else if options.LanePosition != lane.None {
		// A spend-only call creates nothing, so it takes, burns and returns no position. A caller
		// that has already written the record, as a below-checkpoint list's second wave has, names
		// that record's position so its spends record it in each parent's slot. Quick validation
		// names lane.CheckpointSpender for a transaction it stores no record for.
		if err := CheckSpendOnlyPosition(options.LanePosition); err != nil {
			return nil, nil, err
		}

		spender = options.LanePosition
	}

	// Create-first ordering (create tentative → spend → finalize) applies only to the
	// combined path. Single-phase callers (CreateOnly / SpendOnly, e.g. coinbase, seeding,
	// reorg/conflict helpers) keep the direct behaviour — there is nothing to sequence.
	if createFirst && !options.CreateOnly && !options.SpendOnly {
		blockContext := options.IgnoreFlags.IgnoreLocked || len(options.MinedBlockInfos) > 0

		md, spends, err := sequentialCreateFirst(ctx, logger, s, tx, blockHeight, options.IgnoreFlags, blockContext, spender, takenPosition{taker: taker, position: taken, caller: options.Caller}, opts...)

		fillSpendLanes(spends, parentLanes)

		return md, spends, err
	}

	blockContext := options.IgnoreFlags.IgnoreLocked || len(options.MinedBlockInfos) > 0
	inTheWay := rollbackInTheWay{deadline: time.Now().Add(2 * rollbackBound(s)), txidSupplied: options.TxID != nil}

	// A position taken here goes back to the source only on a terminal exit, once. The loop calls
	// Create more than once with the same position, so it is never given back before a round that
	// goes around: it would then be handed to another create while this call still uses it. It
	// goes back only when no Create of this call failed without the store's proof that it wrote no
	// record carrying the position. Aerospike gives that proof for a refused spend only, so a
	// position after a failed Create stays burned there: a hole in the lane map is safe, a
	// position that two records carry is not.
	positionClean := true

	// spentWithLane is whether a spend of this call carried the spender's position into the
	// parents' slots. A refused spend of that kind may still have written a slot on a parent it
	// spent before the refusal, so it returns its position only when every input was refused before
	// its write (LaneSpendWroteNothing). It stays set across rounds: a slot that an earlier round
	// wrote is not undone by a later refusal.
	var spentWithLane bool

	// proposal is whether spender is a proposal that gives way to the first input's slot
	// position (AdoptedLanePosition): one taken here, or one a caller took and marked. A pinned
	// position, the seeder's, a coinbase's or block assembly's re-create, stays as it is.
	proposal := taken != lane.None || (options.ProposedLanePosition && options.LanePosition != lane.None)

	// adoptedAway is whether the create carries another validator's position in place of taken,
	// which then burns, by the create's outcome, and never goes back.
	var adoptedAway bool

	for {
		var (
			spends []*Spend
			// laneSpend is spentWithLane for this round's spends alone.
			laneSpend bool
			// proposed is the position this round's spends carried into fresh slots, before any
			// adoption.
			proposed uint64
			// moves are the slots that name the transaction at a position other than the one this
			// round's create carries, which the create records as owed; nil with no race.
			moves []SlotLaneRewrite
		)

		createOpts := opts

		if !options.CreateOnly {
			if options.SpendOnly && options.CompleteCreating {
				if rfSpends, handled, rfErr := completeCreatingBySpend(ctx, logger, s, tx, blockHeight, spender, options.IgnoreFlags); handled {
					return nil, rfSpends, rfErr
				}
			}

			spends, laneSpend, err = spendWithPosition(ctx, s, tx, blockHeight, spender, options.IgnoreFlags)
			spentWithLane = spentWithLane || laneSpend

			if err != nil {
				if inTheWay.reverseCarried(ctx, logger, s, tx, blockHeight, opts) {
					// The claim wrote a record that carries the position.
					positionClean = false
				}

				if taken != lane.None {
					// The spend half failed, so no create of this round ran and its outcome is known
					// even when the spend's was not.
					reason := LaneBurnReason(err, spends)
					if reason == LaneBurnOutcomeUnknown {
						reason = LaneBurnError
					}

					taker.BurnLanePosition(options.Caller, reason)

					// No record of this round carries the position; a refused spend returns it, when
					// no earlier Create of this call may have written it, and, for a spend that
					// carried it into the parents' slots, only when every input was refused before
					// its write.
					if positionClean && RefusedSpend(err, spends) && (!spentWithLane || LaneSpendWroteNothing(spends)) {
						taker.ReturnLanePosition(taken, LaneReturnSpendRejected, true)
					}
				}

				return nil, spends, err
			}

			fillSpendLanes(spends, parentLanes)

			if options.SpendOnly {
				// A spend-only call names the position of a record already written, which a slot another
				// validator spent first must follow.
				if laneSpend {
					// The spends are written, so the move runs under a context of its own: a
					// roll-forward calls this near the end of its lease bound.
					fCtx, cancelFollow := rollbackContext(ctx, s)
					followErr := FollowRecordLanePosition(fCtx, s, spends, spender)

					cancelFollow()

					if followErr != nil {
						logger.Warnf("[SpendAndCreate][%s] slot lane positions not moved to the record's: %v", tx.TxIDChainHash(), followErr)
					}
				}

				return nil, spends, nil
			}

			// Two validators of one transaction converge on the first input's slot position. With no
			// race no spend was a repeat and this does nothing.
			if laneSpend && proposal {
				proposed = spender

				if position := adoptLanePosition(spends, spender, options.Caller); position != spender {
					adoptedAway = taken != lane.None
					spender = position
					opts = WithTakenLanePosition(opts, position)
				}

				moves = AppendSlotLaneRewrites(nil, spends, proposed, spender)
			}

			// The child's copy of its parents' lane positions, from what its spends answered, when the
			// caller brought none: the bulk paths spend parents they never read. A spend that carried no
			// spender position asked for none, so lane positions off changes nothing here.
			if spender != lane.None && options.ParentLanePositions == nil {
				if parents := SpendLanePositions(tx, spends); parents != nil {
					opts = append(opts[:len(opts):len(opts)], WithParentLanePositions(parents))
				}
			}

			// The create records the slots it leaves to move on its own record, so a pod that dies
			// before it moves them leaves the debt where a later validation or the pruner finds it.
			// They go to this round's create only: a later round answers its own.
			createOpts = opts
			if len(moves) > 0 {
				createOpts = append(opts[:len(opts):len(opts)], WithSlotMovesOwed(SlotMoveInputs(moves)))
			}

			// crash-consistency seam: parents spent, child record not yet created.
			// Inside the spend branch so create-only calls never fire it.
			failpoint.Inject(failpoint.UTXOSpendBeforeCreate)
		}

		md, err := s.Create(ctx, tx, blockHeight, createOpts...)
		if err == nil {
			if adoptedAway {
				taker.BurnLanePosition(options.Caller, LaneBurnAdopted)
			}

			// The slots that name the transaction at another position follow the record just written,
			// which lists them as owed until they land. It runs after the create, so it never holds the
			// create or spends time the create needed; it still runs within the caller's remaining
			// deadline. A slot it misses stays owed on the record, and the store counts it failed.
			if len(moves) > 0 {
				txid := CreatedTxID(tx, options)
				if moveErr := repaySlotLaneMoves(ctx, s, &txid, spender, moves); moveErr != nil {
					logger.Warnf("[SpendAndCreate][%s] slot lane positions not all moved to the record's: %v", txid, moveErr)
				}
			}

			return md, spends, nil
		}

		// Only the store knows whether its failed Create wrote the position: it says so by marking
		// the error, and the mark is asked of the error of the Create.
		proven := errors.Is(err, errors.ErrTxExists) && LanePositionUnwritten(err)

		// The call ends here with the Create failed: the position burns, and goes back when the
		// store proved no record carries it, and no earlier Create of this call may have written it.
		burnPosition := func() {
			if taken == lane.None {
				return
			}

			taker.BurnLanePosition(options.Caller, LaneBurnReason(err, nil))

			// A position this call's spends carried into the parents' slots is never returned, whether
			// it was adopted away or kept: a fresh slot holds it until the slots follow the record, and
			// for good if that move fails, so a reuse would leave the slot naming another transaction.
			if positionClean && proven && !spentWithLane {
				taker.ReturnLanePosition(taken, LaneReturnExists, true)
			}
		}

		if errors.Is(err, errors.ErrTxExists) {
			existingHash := options.TxID
			if existingHash == nil {
				existingHash = tx.TxIDChainHash()
			}

			again, keptSpends, resolveErr := inTheWay.resolve(WithReversalCallHeight(ctx, blockHeight), logger, s, tx, existingHash, blockHeight, options.IgnoreFlags, blockContext, options.CreateOnly, spends, err)
			if again {
				positionClean = positionClean && proven

				continue
			}

			burnPosition()

			// A record that exists keeps its position, and this call's slots follow it. The read
			// runs only here, on a create that found a stored record and kept its spends, never on
			// one that wrote it or found a rollback. A failure is counted by the store and leaves
			// the answer as it is.
			if laneSpend && proposal && len(keptSpends) > 0 && errors.Is(resolveErr, errors.ErrTxExists) {
				if keepErr := keepRecordLanePosition(ctx, s, existingHash, keptSpends, proposed, spender, options.Caller); keepErr != nil {
					logger.Warnf("[SpendAndCreate][%s] slot lane positions not moved to the existing record's: %v", existingHash, keepErr)
				}
			}

			return nil, keptSpends, resolveErr
		}

		burnPosition()

		if IsCreateOutcomeUnknown(err) {
			// the create may still commit; leave the spends in place, as for ErrTxExists
			return nil, spends, err
		}

		if len(spends) > 0 {
			if rollbackErr := unspendDetached(ctx, logger, s, spends); rollbackErr != nil {
				return nil, spends, errors.NewProcessingError("SpendAndCreate: error reversing utxo spends: %v", rollbackErr, err)
			}
		}

		return nil, nil, err
	}
}

// ParentLanePositions turns one lane position per input into one per distinct parent, in the order
// subtree.TxInpoints lists a transaction's parents: by first appearance among the inputs. It
// returns nil for nil, for a transaction with no inputs, and for a list that does not have one
// position per input. The validator builds the list from its parent reads, and the stores from
// their spends' answers (Spend.ParentLanePosition).
func ParentLanePositions(tx *bt.Tx, inputLanes []uint64) []uint64 {
	if inputLanes == nil || len(tx.Inputs) == 0 || len(inputLanes) != len(tx.Inputs) {
		return nil
	}

	positions := make([]uint64, 0, len(tx.Inputs))

	// A few inputs are compared directly; a wide transaction, a consolidation of thousands of
	// parents, uses a set so the cost stays linear in its inputs.
	if len(tx.Inputs) <= parentLaneLinearMax {
		parents := make([]chainhash.Hash, 0, len(tx.Inputs))

		for i, input := range tx.Inputs {
			parent := *input.PreviousTxIDChainHash()
			if !slices.Contains(parents, parent) {
				parents = append(parents, parent)
				positions = append(positions, inputLanes[i])
			}
		}

		return positions
	}

	seen := make(map[chainhash.Hash]struct{}, len(tx.Inputs))

	for i, input := range tx.Inputs {
		parent := *input.PreviousTxIDChainHash()
		if _, ok := seen[parent]; !ok {
			seen[parent] = struct{}{}
			positions = append(positions, inputLanes[i])
		}
	}

	return positions
}

// parentLaneLinearMax is the most inputs ParentLanePositions compares directly.
const parentLaneLinearMax = 16

// SpendLanePositions is the child's copy of its parents' lane positions built from its spends'
// answers, one per distinct parent in TxInpoints order, or nil when any parent's answer carried no
// position: a copy is whole or absent, never partly zero. spends are one per input, in input order,
// as Spend returns them.
func SpendLanePositions(tx *bt.Tx, spends []*Spend) []uint64 {
	if len(spends) == 0 || len(spends) != len(tx.Inputs) {
		return nil
	}

	inputLanes := make([]uint64, len(spends))

	for i, sp := range spends {
		if sp == nil || sp.ParentLanePosition == lane.None {
			return nil
		}

		inputLanes[i] = sp.ParentLanePosition
	}

	return ParentLanePositions(tx, inputLanes)
}

// completeCreatingBySpend is the spend of a spend-only call that was told a record already exists
// at its txid (CompleteCreating). When that record is the tentative one of a create-first attempt,
// a spend alone would leave it creating: its inputs spent and its outputs gated, with the caller
// told that the transaction is stored. The spend then runs as the roll-forward of the record, by
// the rule every other caller uses (rollForwardCreating): a lease, the spend, the finalize.
//
// handled is false when the txid holds no tentative record of a create-first attempt, and the
// caller then makes its plain spend. A record that cannot be read is not known to be a stored
// transaction, and one that is rolling back is not one, so both are retryable errors and nothing
// is spent. The re-spend does not require the parent outputs, as no roll-forward does: the record
// it completes exists by design.
func completeCreatingBySpend(ctx context.Context, logger ulogger.Logger, s SequentialStore, tx *bt.Tx, blockHeight uint32, spender uint64, flags IgnoreFlags) (spends []*Spend, handled bool, err error) {
	hash := tx.TxIDChainHash()

	existing := &meta.Data{}
	if getErr := s.GetMeta(ctx, hash, existing); getErr != nil {
		if errors.Is(getErr, errors.ErrTxNotFound) {
			return nil, false, nil
		}

		logger.Errorf("SpendAndCreate: the record of tx %s could not be read before its spend-only call: %v", hash.String(), getErr)

		return nil, true, errors.NewStorageError("SpendAndCreate: tx %s exists but its record could not be read, so it is not known to be a stored transaction; retry", hash.String())
	}

	if existing.RollingBack {
		// The create of the wave found a record that was not rolling back, and its rollback has begun
		// since. A spend takes no lease, so one made now can land after the reversal and name a txid
		// that holds only a placeholder.
		return nil, true, errors.NewStorageError("SpendAndCreate: tx %s is being rolled back by a create-first attempt and is not a stored transaction; retry after it completes", hash.String())
	}

	if !existing.Creating || len(existing.Attempt) == 0 {
		return nil, false, nil
	}

	flags.RequireParentOutputs = false

	// The caller named the position of the record it found, so the re-spend records it in each
	// parent's slot as the spend of a call that creates the record does. A slot is written once:
	// the Lua spend takes the idempotent branch for an input this attempt already spent, and
	// writes no slot there, so a re-spend that carried no position would leave those slots empty
	// for good.
	respend := &recordRespend{s: s, tx: tx, blockHeight: blockHeight, flags: flags, fallback: spender}
	if err = respend.read(ctx); err != nil {
		return nil, true, err
	}

	spends, _, err = rollForwardCreating(ctx, logger, s, tx, existing.Attempt, respend.spend, nil)
	if isUnfinishedLoser(err) {
		// The call does not go round after the rollback: a spend alone would spend inputs for a txid
		// that holds only a hold. The create of the caller's retry clears the hold.
		if _, rbErr := rollBackUnfinishedLoser(ctx, logger, s, tx, existing.Attempt, blockHeight); rbErr != nil {
			return nil, true, rbErr
		}

		err = unfinishedLoserRetry(err)
	}

	if err == nil {
		respend.follow(ctx, logger)
	}

	return spends, true, err
}

// unfinishedLoserRetry is the refusal of rollForwardCreating as a call that only passes it on
// returns it: a storage error with the text of the refusal only, so that nothing above reads a
// verdict on the transaction in it.
func unfinishedLoserRetry(err error) error {
	return errors.NewStorageError("SpendAndCreate: the stored transaction is not decided, retry: %s", err.Error())
}

// rollBackUnfinishedLoser rolls back the unfinished conflicting record that rollForwardCreating
// refused, by the rule of SettleTentativeInTheWay: only when no spender of its attempt holds a live
// lease. ended reports that this call left a hold in the record's place.
func rollBackUnfinishedLoser(ctx context.Context, logger ulogger.Logger, s SequentialStore, tx *bt.Tx, attempt []byte, blockHeight uint32) (ended bool, err error) {
	hash := tx.TxIDChainHash()

	live, err := s.SpendLeasesLive(ctx, hash, attempt)
	if err != nil || live {
		return false, err
	}

	logger.Warnf("SpendAndCreate: rolling back the unfinished conflicting record of %s", hash.String())

	ended, err = rollBackCreating(WithReversalCallHeight(ctx, blockHeight), logger, s, tx, attempt)
	if err != nil {
		return false, errors.NewStorageError("SpendAndCreate: rolling back the unfinished conflicting record of %s failed, it is left for a retry: %s", hash.String(), err.Error())
	}

	return ended, nil
}

// recordRespend is the re-spend of a roll-forward by a call that holds the store. It carries the
// position the record holds, so a slot it writes gets that position, and follow then moves a slot
// that another spend of the transaction wrote first. A re-spend that carried no position would
// leave a fresh slot empty for good, and the roll-forward is the last actor that holds the spends.
type recordRespend struct {
	s           SequentialStore
	tx          *bt.Tx
	blockHeight uint32
	flags       IgnoreFlags
	// fallback is the position the spend carries when the record holds none.
	fallback uint64

	position  uint64
	laneSpend bool
	spends    []*Spend
}

// read takes the position the record holds, or the fallback when it holds none. It runs before the
// roll-forward takes its spend lease: a failed read ends the call with nothing written and no lease
// left behind, and without the position the re-spend would leave the slots empty.
func (r *recordRespend) read(ctx context.Context) error {
	position, err := recordLanePosition(ctx, r.s, r.tx.TxIDChainHash())
	if err != nil {
		return err
	}

	if position == lane.None {
		position = r.fallback
	}

	r.position = position

	return nil
}

// spend is the re-spend of the roll-forward, at the position read took.
func (r *recordRespend) spend(ctx context.Context) ([]*Spend, error) {
	var err error

	r.spends, r.laneSpend, err = spendWithPosition(ctx, r.s, r.tx, r.blockHeight, r.position, r.flags)

	return r.spends, err
}

// follow runs after a roll-forward that returned no error, so the record is final. It runs under
// a context of its own, as the finalize before it does: the caller's may have ended by then.
func (r *recordRespend) follow(ctx context.Context, logger ulogger.Logger) {
	if !r.laneSpend {
		return
	}

	fCtx, cancel := rollbackContext(ctx, r.s)
	defer cancel()

	if err := followRecordLanePositionAsRead(fCtx, r.s, r.tx.TxIDChainHash(), r.spends, r.position); err != nil {
		logger.Warnf("[SpendAndCreate][%s] roll-forward: slot lane positions not moved to the record's: %v", r.tx.TxIDChainHash(), err)
	}
}

// spendWithPosition spends the inputs of tx, recording the spender's lane position in each parent's
// slot when the store can and the call has a position. laneSpend reports whether it did.
func spendWithPosition(ctx context.Context, s SequentialStore, tx *bt.Tx, blockHeight uint32, spender uint64, flags IgnoreFlags) (spends []*Spend, laneSpend bool, err error) {
	if laneSpender, ok := s.(LaneSpender); ok && spender != lane.None {
		spends, err = laneSpender.SpendWithLanePosition(ctx, tx, blockHeight, spender, flags)

		return spends, true, err
	}

	spends, err = s.Spend(ctx, tx, blockHeight, flags)

	return spends, false, err
}

// rollbackInTheWay is the state of one spend-first SpendAndCreate across the rounds it needs to
// get past the record of a create-first rollback at its txid.
type rollbackInTheWay struct {
	// deadline ends the wait for the hold of the rollback. It is twice the rollback bound: the
	// owner of a rollback reverses and cleans up within one bound, and a holder that crashed is
	// treated as gone after two.
	deadline time.Time
	// carried holds the spends of an earlier round that may still be in effect: the round ended
	// with the record out of the way, and the call went around to spend and create again.
	carried []*Spend
	// rolledBack says the call has rolled an unfinished conflicting record back, which it does once.
	rolledBack bool
	// txidSupplied says the caller named the txid. With WithTXID the transaction may not hash to
	// it, or hash at all, as the seeder's does not; the call then finishes no rollback from it and
	// leaves that to the sweep, which reads the transaction of the record. A call of a
	// SpendAndCreateMulti list names the hash of its own transaction (hashesTo), and finishes it.
	txidSupplied bool
}

// hashesTo reports whether tx hashes to hash. A transaction with an empty input or output slot
// cannot be hashed, and does not.
func hashesTo(tx *bt.Tx, hash *chainhash.Hash) bool {
	if tx == nil || hash == nil {
		return false
	}

	for _, input := range tx.Inputs {
		if input == nil {
			return false
		}
	}

	for _, output := range tx.Outputs {
		if output == nil {
			return false
		}
	}

	return tx.TxIDChainHash().IsEqual(hash)
}

// besideRollback is what a spend-first call found, or did, at the record of a rollback.
type besideRollback int

const (
	// rollbackUndecided: the record is still that of a rollback and the call could not act.
	rollbackUndecided besideRollback = iota
	// rollbackGone: there is no record at the txid any more.
	rollbackGone
	// rollbackReplaced: the record is not that of a rollback: a later attempt wrote it.
	rollbackReplaced
	// rollbackHoldCleared: the call removed the hold.
	rollbackHoldCleared
	// rollbackReversed: the call reversed its spends under the hold of the attempt.
	rollbackReversed
)

// resolve handles the ErrTxExists of a spend-first create. It reports again when the caller must
// run its spend and its create once more, and otherwise the spends still in effect and the error
// to return.
//
// A record that is not rolling back is a duplicate: existsErr is returned with the spends. When it is
// still creating, its attempt was abandoned in the tentative state by a create-first call, and this
// call rolls it forward (rollForward), so a block that holds the transaction does not wait for the
// pruner sweep, which waits for the chain to advance. A record that cannot be read is not known to be one, so a retryable error that does not carry ErrTxExists
// is returned with the spends. A record that is rolling back, a hold included, is not a
// stored transaction, and its rollback reverses the inputs of the txid. Spends are the txid and
// the input index, so that reversal also clears the spends this call made, and this call's own
// reversal would clear the spends of a create that adopted the hold. Two rules follow.
//
//   - The call never creates over spends it made before the record was out of the way. After it
//     has cleared a hold, at once in block context and otherwise only an expired one, or has seen
//     the record go, it spends again and then creates. The hold is written after the reversal of
//     its attempt, so no reversal is left to run once it is gone.
//   - The call reverses its spends only while it holds the hold of the attempt
//     (TakeRollbackHold), which no create can adopt and no other actor can reverse under. It then
//     returns a retryable error and no spends. While the take is refused, because the owner of the
//     rollback is busy, the call waits at the record and does not spend again (settle).
//
// A create-only call made no spend: it creates again over a hold it may clear and otherwise
// returns existsErr. In block context it first finishes a rollback that its owner left open
// (FinishRollBackCreating), which leaves a hold it then clears, so a block does not wait for the
// pruner sweep with the create-first order on or off. A call that spends does the same, waiting
// while another holder is at work, and then spends again before it creates: the finish reversed its
// spends too.
func (r *rollbackInTheWay) resolve(ctx context.Context, logger ulogger.Logger, s SequentialStore, tx *bt.Tx, hash *chainhash.Hash, blockHeight uint32, ignoreFlags IgnoreFlags, blockContext, createOnly bool, spends []*Spend, existsErr error) (bool, []*Spend, error) {

	// The read runs under a context of its own: a caller whose context ended during the round
	// would otherwise get no answer, and the record may be a hold, which a duplicate is not.
	existing := &meta.Data{}

	readCtx, cancel := rollbackContext(ctx, s)
	getErr := s.GetMeta(readCtx, hash, existing)

	cancel()

	switch {
	case getErr == nil && existing.Creating && !existing.RollingBack && !createOnly:
		again, rfErr := r.rollForward(ctx, logger, s, tx, blockHeight, ignoreFlags, existing.Attempt, spends, existsErr)
		if again {
			return true, nil, nil
		}

		return false, spends, rfErr
	case errors.Is(getErr, errors.ErrTxNotFound), getErr == nil && !existing.RollingBack:
		return false, spends, existsErr
	case getErr != nil:
		// What is at the txid is not known, and it may be a hold that carries no transaction, so
		// the call does not report one. The spends stay in effect, as when the call cannot settle.
		//
		// The error is a storage error that does not carry the read error, in its chain or in its
		// text. The retry predicate refuses an error that holds a context error, matched by its text
		// too, and the bounded read ends in one when it times out. Quick validation retries a
		// retryable error and fails the block on any other. The read error goes to the log.
		logger.Errorf("SpendAndCreate: the record of tx %s could not be read after it was reported as existing: %v", hash.String(), getErr)

		return false, spends, errors.NewStorageError("SpendAndCreate: tx %s exists but its record could not be read, so it is not known to be a stored transaction; retry", hash.String())
	}

	clearHold := func() bool {
		cleared, clearErr := s.ClearCreateFirstHold(ctx, hash, blockContext)

		return clearErr == nil && cleared
	}

	// Past the deadline the call goes around no more: it neither clears nor takes a hold.
	expired := !time.Now().Before(r.deadline)

	if createOnly {
		if blockContext && !existing.Hold && !expired && len(existing.Attempt) > 0 && (!r.txidSupplied || hashesTo(tx, hash)) {
			// A rollback that its owner left open would otherwise wait for the pruner sweep, and the
			// sweep waits for the chain to advance. A block that contains the transaction must not
			// depend on that, so the call finishes the rollback when it can, as the create-first
			// call does. The finish leaves a hold, which the call then clears. A failure changes
			// nothing: the transient error below is returned and the sweep remains.
			finished, finishErr := FinishRollBackCreating(WithReversalCallHeight(ctx, blockHeight), logger, s, tx, existing.Attempt, existing.Reversed)
			if finishErr != nil {
				logger.Warnf("SpendAndCreate: finishing the open rollback of %s failed, left for the sweep: %v", hash.String(), finishErr)
			}

			if finished && clearHold() {
				return true, nil, nil
			}
		}

		if existing.Hold && !expired && clearHold() {
			return true, nil, nil
		}

		// A record that is being rolled back is not a stored transaction. Reporting it as one, with
		// ErrTxExists, lets a caller that treats that as done spend the parent outputs of a txid that
		// holds only a placeholder. The error is transient and does not carry ErrTxExists. It is a
		// storage error, as every exit of this function for a record that is rolling back is: the
		// state ends by itself, and a caller that validates a block must keep the block for a retry.
		return false, spends, errors.NewStorageError("SpendAndCreate: tx %s is being rolled back by a create-first attempt and is not a stored transaction; retry after it completes", hash.String())
	}

	if blockContext && !existing.Hold && !expired && len(existing.Attempt) > 0 && (!r.txidSupplied || hashesTo(tx, hash)) {
		if r.finishAbandoned(WithReversalCallHeight(ctx, blockHeight), logger, s, tx, hash, existing, clearHold) {
			r.carried = spends

			return true, nil, nil
		}

		expired = !time.Now().Before(r.deadline)
	}

	if expired {
		return false, spends, errors.NewStorageError("SpendAndCreate: tx %s is being rolled back by a create-first attempt and the spends of this call could not be reversed under its hold within twice the rollback bound; they are left in place", hash.String())
	}

	outcome, err := r.settle(ctx, logger, s, tx, hash, spends, clearHold)

	switch outcome {
	case rollbackGone, rollbackHoldCleared:
		r.carried = spends

		return true, nil, nil
	case rollbackReplaced:
		return false, spends, existsErr
	case rollbackReversed:
		return false, nil, errors.NewStorageError("SpendAndCreate: tx %s is held by a rolled back create-first attempt; retry after the hold expires", hash.String())
	default:
		return false, spends, errors.NewProcessingError("SpendAndCreate: tx %s is being rolled back by a create-first attempt and the spends of this call could not be reversed under its hold; they are left in place", hash.String(), err)
	}
}

// finishAbandoned finishes the open rollback at hash and clears the hold it leaves, for a create in
// block context, and reports whether it did both. While another holder is at work it looks again,
// with the waits of settle, until the deadline. It gives up when the record is no longer an open
// rollback or the finish fails.
func (r *rollbackInTheWay) finishAbandoned(ctx context.Context, logger ulogger.Logger, s SequentialStore, tx *bt.Tx, hash *chainhash.Hash, existing *meta.Data, clearHold func() bool) bool {
	wait := time.Duration(0)

	for {
		// The call spent, so the rollback of a shed transaction is opened again if it was reversed.
		finished, err := FinishRollBackCreating(ctx, logger, s, tx, existing.Attempt, existing.Reversed && !IsShedAttempt(existing.Attempt))
		if err != nil {
			logger.Warnf("SpendAndCreate: finishing the open rollback of %s failed: %v", hash.String(), err)

			return false
		}

		if finished {
			return clearHold()
		}

		if !time.Now().Before(r.deadline) {
			return false
		}

		wait = min(max(wait*2, leasePollMin), holdPollMax)

		timer := time.NewTimer(wait)

		select {
		case <-ctx.Done():
			timer.Stop()

			return false
		case <-timer.C:
		}

		existing = &meta.Data{}

		if getErr := s.GetMeta(ctx, hash, existing); getErr != nil || !existing.RollingBack || existing.Hold || len(existing.Attempt) == 0 {
			return false
		}
	}
}

// rollForward completes the creating record that a spend-first create found, with the rule the
// create-first path and the sweep use, under this call's ignore flags. The returned error is
// ErrTxExists marked as rolled forward when this call finalized the record, which tells the caller
// it owns the hand-off; existsErr, unmarked, when another actor had already completed it; and
// otherwise the error of the roll-forward, which does not carry ErrTxExists, so a caller never reads
// a record that is still creating as a stored transaction. The spends of this call stay in place in
// every case: they are the spends of the record.
//
// The exception is an unfinished conflicting record, which is rolled back instead, once: again then
// reports that the caller must run its spend and its create once more, since the rollback reversed
// the spends of this call too.
func (r *rollbackInTheWay) rollForward(ctx context.Context, logger ulogger.Logger, s SequentialStore, tx *bt.Tx, blockHeight uint32, ignoreFlags IgnoreFlags, attempt []byte, spends []*Spend, existsErr error) (again bool, err error) {
	respend := &recordRespend{s: s, tx: tx, blockHeight: blockHeight, flags: ignoreFlags, fallback: lane.None}
	if err := respend.read(ctx); err != nil {
		return false, err
	}

	_, completed, err := rollForwardCreating(ctx, logger, s, tx, attempt, respend.spend, func(rCtx context.Context) error {
		return reverseCallSpends(rCtx, logger, s, tx.TxIDChainHash(), spends)
	})
	if isUnfinishedLoser(err) && !r.rolledBack {
		ended, rbErr := rollBackUnfinishedLoser(ctx, logger, s, tx, attempt, blockHeight)
		if rbErr != nil {
			return false, rbErr
		}

		if ended {
			r.rolledBack, r.carried = true, nil

			return true, nil
		}
	}

	if isUnfinishedLoser(err) {
		return false, unfinishedLoserRetry(err)
	}

	if err != nil {
		return false, err
	}

	respend.follow(ctx, logger)

	if !completed {
		return false, existsErr
	}

	return false, MarkRolledForward(errors.NewTxExistsError("SpendAndCreate: tx %s was creating and has been rolled forward", tx.TxIDChainHash().String()))
}

// reverseCarried runs when the spend of a later round failed. The spends of the earlier round are
// then spends of a txid that this call will not create, and the store's own rollback covers only
// the inputs that the failed spend took. It reports whether it wrote a record for the txid.
//
// It runs under a context of its own. The spend that failed often failed because the caller's
// context ended, and this cleanup is needed most then, so it neither uses that context nor depends
// on it: it ignores the caller's cancellation and has its own bound, and the wait for a taken hold
// starts when it starts, not when the call did.
//
// The spends are reversed when no record owns them, and what decides that has to be a write that
// the store orders, not a read followed by a write: spends are the txid and the input index, so an
// attempt that creates the txid between the two would have its own spends reversed.
//   - A record of a rollback is at the txid: the hold of its attempt is taken, which no create can
//     adopt, and the spends are reversed under it (settle).
//   - A record of a later attempt is at the txid: it owns the spends, and they stay.
//   - No record is at the txid: the call claims it with the tentative create of the transaction,
//     which the store writes with CREATE_ONLY, so it is refused when another attempt got there
//     first and the call then looks again. With the record its own, the call rolls the attempt
//     back (RollBackCreating): the marker, the reversal of every input under the hold, and the
//     hold that keeps the txid taken until it expires.
//
// The claim is the only durable trace of these spends. A claim that fails with nothing written
// leaves them as spends of a txid that has no record, so it is tried again, with a growing wait,
// for as long as the call would wait at a busy hold: until twice the rollback bound has passed
// since it began. The claim is CREATE_ONLY, so a repeat of one whose answer was lost is safe: it is
// refused by the record that landed, which is then the record of a later attempt. A claim that
// wrote its record and could not end the rollback is not tried again: the record is at the txid,
// and its rollback is finished by the sweep.
//
// A look at the txid that does not decide what owns the spends leaves them without a trace in the
// same way: the read of the record failed, the take of the hold failed, or the reversal under the
// hold failed. It is tried again with the same wait and until the same time. Each try reads the
// record again and reverses only under the hold, so a repeat is safe.
//
// Residual: a store that refuses every read or write for that whole time leaves the spends in
// place. The failure is logged as an error that names the txid.
func (r *rollbackInTheWay) reverseCarried(ctx context.Context, logger ulogger.Logger, s SequentialStore, tx *bt.Tx, blockHeight uint32, opts []CreateOption) (wroteRecord bool) {
	if len(r.carried) == 0 {
		return false
	}

	hash := tx.TxIDChainHash()
	bound := rollbackBound(s)

	rbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 4*bound)
	defer cancel()

	r.deadline = time.Now().Add(2 * bound)

	raced := 0
	wait := claimRetryBackoffBase

	for {
		outcome, err := r.settle(WithReversalCallHeight(rbCtx, blockHeight), logger, s, tx, hash, r.carried, nil)

		// step is the step that failed with nothing written, and so is tried again.
		step := "the look at the txid"

		switch outcome {
		case rollbackReversed, rollbackReplaced:
			r.carried = nil

			return wroteRecord
		case rollbackGone:
			claimed, claimErr := claimAndRollBack(rbCtx, logger, s, tx, blockHeight, opts)
			wroteRecord = wroteRecord || claimed

			switch {
			case claimErr == nil:
				r.carried = nil

				return wroteRecord
			case claimed:
				logger.Errorf("SpendAndCreate: the spends of an earlier round for %s are owned by the record that claimed them, and its rollback did not end, it is left for the sweep: %v", hash.String(), claimErr)

				return wroteRecord
			case errors.Is(claimErr, errors.ErrTxExists):
				// Another attempt wrote the record first: look again, it owns the spends now.
				if raced++; raced >= reverseCarriedRounds {
					return wroteRecord
				}

				continue
			}

			step, err = "the claim of the txid", claimErr
		}

		// Nothing durable names these spends yet.
		if !time.Now().Add(wait).Before(r.deadline) {
			logger.Errorf("SpendAndCreate: the spends of an earlier round for %s could not be reversed after its spend failed, %s failed for twice the rollback bound and they are left in place: %v", hash.String(), step, err)

			return wroteRecord
		}

		logger.Warnf("SpendAndCreate: %s of %s, which reverses the spends of an earlier round, failed and is tried again in %s: %v", step, hash.String(), wait.String(), err)

		// The wait ends before the deadline above, which is half the life of rbCtx, and rbCtx
		// does not follow the cancellation of the caller, so there is nothing to select on.
		time.Sleep(wait)

		wait = min(wait*2, holdPollMax)
	}
}

// reverseCarriedRounds bounds how often reverseCarried looks again after another attempt wrote the
// record of the txid between its read and its claim.
const reverseCarriedRounds = 3

// claimRetryBackoffBase is the first wait of reverseCarried between two tries of a step that
// failed with nothing written: the claim, or the look at the txid before it. The wait doubles up
// to holdPollMax.
var claimRetryBackoffBase = time.Second

// claimAndRollBack writes the tentative record of tx and rolls its attempt back, which reverses
// every input of the transaction under the marker and the hold of the attempt. The create is the
// claim: the store writes it with CREATE_ONLY, so it fails with ErrTxExists when any record is at
// the txid, and the error is returned for the caller to look again. claimed reports whether the
// record was written.
func claimAndRollBack(ctx context.Context, logger ulogger.Logger, s SequentialStore, tx *bt.Tx, blockHeight uint32, opts []CreateOption) (claimed bool, err error) {
	createOpts := append(append([]CreateOption{}, opts...), WithCreating(true))

	md, err := s.Create(ctx, tx, blockHeight, createOpts...)
	if err != nil {
		return false, err
	}

	hash := tx.TxIDChainHash()

	releaseSpendLease(ctx, logger, s, hash, md.Attempt, md.Attempt)

	if rollbackErr := RollBackCreating(WithReversalCallHeight(ctx, blockHeight), logger, s, tx, md.Attempt); rollbackErr != nil {
		return true, errors.NewProcessingError("SpendAndCreate: rolling back the claim of %s failed, tx left for the sweep", hash.String(), rollbackErr)
	}

	return true, nil
}

// settle waits at the record of a rollback until the call can act on it, and acts:
//   - the record is gone, or is not that of a rollback any more: nothing is done;
//   - the record is a hold that clear removes (clear may be nil): nothing else is done;
//   - the hold of the attempt is free: the call takes it, reverses spends under it and releases
//     it. The reversal tolerates an input that is not spent by this txid, because the owner of the
//     rollback may have reversed it already.
//
// The rollback of a shed transaction is claimed and acted on under its claim. An open or reversed one
// is first finished to a hold with every input of tx (FinishRollBackCreating), which frees the spends
// of this call with them; where tx does not hash to a supplied txid the call leaves it and waits. A
// hold has the spends of this call freed by FinishShedRollback. A failure keeps the claim.
//
// While the hold is taken by the owner of the rollback, its cleanup or another holder, the call
// looks again, at a slower pace than a lease poll, until the deadline. Each of those ends within
// the rollback bound, and then the record is a hold that is free, or it is gone.
func (r *rollbackInTheWay) settle(ctx context.Context, logger ulogger.Logger, s SequentialStore, tx *bt.Tx, hash *chainhash.Hash, spends []*Spend, clear func() bool) (besideRollback, error) {
	wait := time.Duration(0)

	for {
		existing := &meta.Data{}

		getErr := s.GetMeta(ctx, hash, existing)

		switch {
		case errors.Is(getErr, errors.ErrTxNotFound):
			return rollbackGone, nil
		case getErr != nil:
			return rollbackUndecided, getErr
		case !existing.RollingBack:
			return rollbackReplaced, nil
		}

		if clear != nil && existing.Hold && clear() {
			return rollbackHoldCleared, nil
		}

		if IsShedAttempt(existing.Attempt) {
			switch {
			case existing.Hold:
				step, finishErr := finishShedRollbackDetached(ctx, logger, s, hash, existing.Attempt, spends)
				if finishErr != nil {
					return rollbackUndecided, finishErr
				}

				// Every step that was taken freed the spends given.
				if step != ShedRollbackBusy {
					return rollbackReversed, nil
				}
			case !r.txidSupplied || hashesTo(tx, hash):
				finished, finishErr := FinishRollBackCreating(ctx, logger, s, tx, existing.Attempt, false)
				if finishErr != nil {
					return rollbackUndecided, finishErr
				}

				if finished {
					// Every input of tx is free, the ones this call spent among them.
					return rollbackReversed, nil
				}
			}
		} else {
			took, takeErr := s.TakeRollbackHold(ctx, hash, existing.Attempt)
			if takeErr != nil {
				return rollbackUndecided, takeErr
			}

			if took {
				unspendErr := unspendDetached(WithReversedRecord(ctx, hash), logger, tolerantReverser{s}, spends)

				releaseRollbackHold(ctx, logger, s, hash, existing.Attempt)

				if unspendErr != nil {
					return rollbackUndecided, unspendErr
				}

				return rollbackReversed, nil
			}
		}

		if !time.Now().Before(r.deadline) {
			return rollbackUndecided, errors.NewStorageError("the hold of %s was not free within twice the rollback bound", hash.String())
		}

		wait = min(max(wait*2, leasePollMin), holdPollMax)

		timer := time.NewTimer(wait)

		select {
		case <-ctx.Done():
			timer.Stop()

			return rollbackUndecided, ctx.Err()
		case <-timer.C:
		}
	}
}

// rollbackBound returns the store's SpendRollbackTimeout, or the default when it names none.
func rollbackBound(s any) time.Duration {
	if b, ok := s.(spendRollbackBounded); ok && b.SpendRollbackTimeout() > 0 {
		return b.SpendRollbackTimeout()
	}

	return defaultSequentialRollbackTimeout
}

// rollbackContext returns a context that ignores ctx's cancellation and deadline
// and carries the rollback's own bound instead.
func rollbackContext(ctx context.Context, s any) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), rollbackBound(s))
}

// boundedContext returns a context that ends with ctx or after the rollback bound, whichever
// comes first. A roll-forward runs under it, so that its spend and finalize cannot outlast the
// hold a rollback leaves for the txid.
func boundedContext(ctx context.Context, s any) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, rollbackBound(s))
}

// unspendDetached runs unspendWithRetry under rollbackContext.
func unspendDetached(ctx context.Context, logger ulogger.Logger, s SpendReverser, spends []*Spend) error {
	rbCtx, cancel := rollbackContext(ctx, s)
	defer cancel()

	return unspendWithRetry(rbCtx, logger, s, spends)
}

// finalizeDetached runs finalizeWithRetry under rollbackContext.
func finalizeDetached(ctx context.Context, logger ulogger.Logger, s transactionFinalizer, tx *bt.Tx, attempt, lease []byte) error {
	fCtx, cancel := rollbackContext(WithLeaseBound(ctx), s)
	defer cancel()

	return finalizeWithRetry(fCtx, logger, s, tx, attempt, lease)
}

// SpendReverser is the store subset that reverses spends.
type SpendReverser interface {
	Unspend(ctx context.Context, spends []*Spend, flagAsLocked ...bool) error
}

// CreatingRollBacker is the store subset RollBackCreating needs.
type CreatingRollBacker interface {
	SpendReverser
	BeginCreateFirstRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error)
	EndCreateFirstRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte) error
	ReleaseRollbackHold(ctx context.Context, hash *chainhash.Hash, attempt []byte) error
}

// tolerantReverser unspends through UnspendTolerantOfMissingParents, so a parent that is
// already gone, a vout that does not exist or a UTXO hash that does not match does not fail
// a rollback.
type tolerantReverser struct {
	SpendReverser
}

func (r tolerantReverser) Unspend(ctx context.Context, spends []*Spend, flagAsLocked ...bool) error {
	return UnspendTolerantOfMissingParents(ctx, r.SpendReverser, spends)
}

// SpendRollbackTimeout is the bound of the store this reverser wraps. The reverser embeds the
// one-method SpendReverser, so without this its method set has no bound, rollbackBound falls back
// to its default, and a reversal under it ignores utxostore_spendRollbackTimeout.
func (r tolerantReverser) SpendRollbackTimeout() time.Duration {
	return rollbackBound(r.SpendReverser)
}

// RollBackCreating undoes a create-first transition whose spend failed: it marks the record
// rolling back, which the store allows only while no spender of the attempt holds a live lease,
// unspends every input of tx, then ends the rollback, which leaves a hold for the txid. attempt is the token of the attempt
// being rolled back, read from the record or returned by its create. A caller that holds a spend
// lease of the attempt releases it before this call. It runs under one detached context bounded
// like the spend-first rollback (SpendRollbackTimeout).
//
// The unspend covers the whole input set, not only the spends that succeeded in the caller's
// pass. An input that an earlier attempt spent may fail in this pass for another reason, for
// example a locked parent, and a reversal limited to this pass would leave it spent by the
// rolled back record. The store's ownership check makes an unspend of an input that tx does not
// own a no-op, so a rival's spend is never cleared.
//
// The unspend runs under WithReversedRecord, so a store that supports it keeps a spend that predates
// the record and is history (KeepBelowHeight). The record owns only the spends recorded at or after
// its own height, and a replay of a pruned transaction matches a confirmed spend recorded long
// before: clearing it would free an output that a confirmed transaction spent. A kept spend is
// not a failure of the rollback.
//
// The marker and the leases are what make the order safe. Every actor that spends the inputs of a
// creating record holds a lease on it: the attempt that created it from its create on, and a
// roll-forward from TakeSpendLease on, which refuses a record that carries the marker. The marker
// is claimed exclusively and only for the attempt that carries the token, and the store refuses
// the claim while a lease is live. Once it is set no new spender can start and nothing can
// finalize the record. A spend of the attempt therefore cannot land after the reversal, the hold
// that ends the rollback needs no transaction data to undo one, and a lease holder that is
// clearing the creating state of the pagination children is never overtaken by a rollback that
// deletes them.
//
// The call that sets the marker also takes the hold of the attempt, so the owner holds it for its
// whole unspend: a pruner sweep, which takes the hold before it reverses spends, finds the record
// busy and does nothing, and a block-context create cannot adopt the record while the unspend is
// in flight. The owner releases the hold when the unspend is done and before it ends the
// rollback. The end of the rollback does not delete the master record. It turns it into a hold
// that keeps the txid taken until it expires, so no new attempt can create records while the
// rollback removes the children and blobs of this one.
// The store's own partial-spend rollback cannot do this work, because it probes for the
// spender record and the tentative record makes that probe succeed.
//
//   - The marker call fails: the record is left creating and nothing is reversed. The error
//     is returned, and the sweep re-spends the record and either finalizes or rolls it back.
//   - The record is absent, already final, owned by another attempt or already rolling back
//     under another caller: a concurrent roll-forward finalized it and relies on the spends, or
//     the other caller owns the reversal, so nothing is reversed. The return is nil.
//   - The finalize of the record has begun (meta.Data.Finalizing): every input of the attempt is
//     spent and a pagination child may already have spendable outputs, so the store refuses the
//     marker and nothing is reversed. The return is nil, and a roll-forward completes the record.
//   - A lease stays live past the wait (spendLeaseWait, the longest one spend may run), because
//     its spender returned with an unknown outcome or crashed: the claim stays refused, nothing is
//     written or reversed and the error is returned. The record is left creating. A roll-forward
//     completes it, or the sweep rolls it back once the lease is stale.
//   - The reversal fails: the record is left rolling back and the error is returned. Nobody
//     can finalize it. The hold is released best effort, so the sweep can take it at once, and
//     otherwise once it has aged out, and finishes the rollback.
//   - The release of the hold fails: the error is returned and the record is left rolling back
//     and busy. The sweep takes it once the busy marker has aged out.
//   - The end of the rollback fails: same, the record is left rolling back for the sweep.
//
// Residual: an unspend still cannot tell two attempts of the same txid apart, because
// SpendingData is the txid and the input index. The token and the hold stop every actor that
// proves it still owns the txid before it unspends. A rollback owner that unspends without that
// proof and stalls past the hold, and past CreatingTxSweepMinAgeBlocks, which must outlast
// utxostore_spendRollbackTimeout in wall-clock time, can still clear the spends of a fresh create
// of the same txid. That is the attempt-identity gap tracked in issue 1291.
func RollBackCreating(ctx context.Context, logger ulogger.Logger, s CreatingRollBacker, tx *bt.Tx, attempt []byte) error {
	_, err := rollBackCreating(ctx, logger, s, tx, attempt)

	return err
}

// RollBackCreatingEnded is RollBackCreating that also reports whether this call ended the rollback
// of its record. A nil error with ended false means that the rollback did not begin and nothing was
// reversed: the record is final, finalizing, gone, owned by another attempt or already rolling back
// under another caller.
func RollBackCreatingEnded(ctx context.Context, logger ulogger.Logger, s CreatingRollBacker, tx *bt.Tx, attempt []byte) (ended bool, err error) {
	return rollBackCreating(ctx, logger, s, tx, attempt)
}

// rollBackCreating is RollBackCreating that also reports whether this call ended the rollback of
// its record. A nil error with ended false means the rollback did not begin: the record is final,
// finalizing, gone, owned by another attempt or already rolling back under another caller, and
// nothing was reversed. A final record of this attempt, finalized by a roll-forward, still carries the lane
// position of its creator.
func rollBackCreating(ctx context.Context, logger ulogger.Logger, s CreatingRollBacker, tx *bt.Tx, attempt []byte) (ended bool, err error) {
	rbCtx, cancel := rollbackContext(ctx, s)
	defer cancel()

	hash := tx.TxIDChainHash()

	began, err := beginAfterSpendLeases(rbCtx, s, hash, attempt)
	if err != nil {
		logger.Errorf("SpendAndCreate create-first: marking %s as rolling back failed, tx left creating for recovery: %v", hash.String(), err)

		return false, err
	}

	if !began {
		logger.Warnf("SpendAndCreate create-first: %s is not rolled back by this call: it is final, finalizing, gone, owned by another attempt or already rolling back under another caller, spends left in place", hash.String())

		return false, nil
	}

	inputs, err := inputSpends(tx)
	if err != nil {
		logger.Errorf("SpendAndCreate create-first: building the input spends failed for %s, tx left rolling back for the sweep: %v", hash.String(), err)
		releaseRollbackHold(ctx, logger, s, hash, attempt)

		return false, err
	}

	if len(inputs) > 0 {
		if err := unspendWithRetry(WithReversedRecord(rbCtx, hash), logger, tolerantReverser{s}, inputs); err != nil {
			logger.Errorf("SpendAndCreate create-first: reversing spends failed for %s, tx left rolling back for the sweep: %v", hash.String(), err)
			releaseRollbackHold(ctx, logger, s, hash, attempt)

			return false, err
		}
	}

	if err := releaseRollbackHoldStrict(ctx, s, hash, attempt); err != nil {
		logger.Errorf("SpendAndCreate create-first: releasing the hold of %s failed, tx left rolling back for the sweep: %v", hash.String(), err)

		return false, err
	}

	if err := s.EndCreateFirstRollback(rbCtx, hash, attempt); err != nil {
		logger.Errorf("SpendAndCreate create-first: ending the rollback failed for %s, tx left rolling back for the sweep: %v", hash.String(), err)

		return false, err
	}

	return true, nil
}

// CreatingRollbackFinisher is the store subset FinishRollBackCreating needs.
type CreatingRollbackFinisher interface {
	SpendReverser
	TakeRollbackHold(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error)
	ReleaseRollbackHold(ctx context.Context, hash *chainhash.Hash, attempt []byte) error
	EndCreateFirstRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte) error
	SpendLeasesLive(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error)
	FinishShedRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte, spends []*Spend) (ShedRollbackStep, error)
}

// FinishRollBackCreating completes a rollback that its owner left marked: the owner crashed, or
// gave up because a spend lease stayed live. reversed says that the record already carries the
// reversed marker, and the call then only ends the rollback. Otherwise it takes the hold of the
// attempt, which is exclusive and proves that the record still belongs to that attempt. With the
// hold it checks that no spend lease is live, unspends every input of tx under the rollback bound,
// skipping inputs the tx can never have spent, releases the hold and ends the rollback, which
// leaves a hold. Every step is idempotent.
//
// It reports true only when it ended the rollback. It reports false with no error, and reverses
// nothing, when the take fails (the record is gone, owned by another attempt, busy or already
// reversed) or a lease is still live: a spend of the attempt may still land, and the caller tries
// again later. The pruner sweep calls it, and so does a create-first SpendAndCreate that finds the
// record in its way, a spend-first one in block context, and, for the rollback of a shed transaction,
// settle.
//
// The rollback of a shed transaction is finished by the store's FinishShedRollback, which claims it
// by itself. No spend lease can be live on it: the claim of the record required none, and none can
// start on a record that is rolling back. With reversed set it is given no spends. A caller that spent
// an input, which must be freed, passes false for a shed attempt: the rollback is then opened again.
func FinishRollBackCreating(ctx context.Context, logger ulogger.Logger, s CreatingRollbackFinisher, tx *bt.Tx, attempt []byte, reversed bool) (bool, error) {
	hash := tx.TxIDChainHash()

	if IsShedAttempt(attempt) {
		var inputs []*Spend

		if !reversed {
			var err error

			if inputs, err = inputSpends(tx); err != nil {
				return false, err
			}
		}

		step, err := finishShedRollbackDetached(ctx, logger, s, hash, attempt, inputs)

		return step == ShedRollbackReversed || step == ShedRollbackCleaned, err
	}

	if !reversed {
		took, err := s.TakeRollbackHold(ctx, hash, attempt)
		if err != nil || !took {
			return false, err
		}

		live, err := s.SpendLeasesLive(ctx, hash, attempt)
		if err != nil || live {
			releaseRollbackHold(ctx, logger, s, hash, attempt)

			return false, err
		}

		inputs, err := inputSpends(tx)
		if err == nil && len(inputs) > 0 {
			rbCtx, cancel := rollbackContext(ctx, s)
			err = UnspendTolerantOfMissingParents(WithReversedRecord(rbCtx, hash), s, inputs)

			cancel()
		}

		if err != nil {
			releaseRollbackHold(ctx, logger, s, hash, attempt)

			return false, err
		}

		if err = releaseRollbackHoldStrict(ctx, s, hash, attempt); err != nil {
			return false, err
		}
	}

	if err := s.EndCreateFirstRollback(ctx, hash, attempt); err != nil {
		return false, err
	}

	return true, nil
}

// finishShedRollbackDetached runs FinishShedRollback under rollbackContext. A context error from it is
// therefore not the caller's: the rollback ran out of its own time or its claim ended. The retry
// predicate refuses an error that holds one, matched by its text too, so it is replaced with a storage
// error and its text goes to the log.
func finishShedRollbackDetached(ctx context.Context, logger ulogger.Logger, s CreatingRollbackFinisher, hash *chainhash.Hash, attempt []byte, spends []*Spend) (ShedRollbackStep, error) {
	rbCtx, cancel := rollbackContext(ctx, s)
	defer cancel()

	step, err := s.FinishShedRollback(rbCtx, hash, attempt, spends)
	if errors.IsContextError(err) {
		logger.Errorf("the rollback of the shed transaction %s did not finish within its bound: %v", hash.String(), err)

		return step, errors.NewStorageError("the rollback of the shed transaction %s did not finish in time, it is left for a later pass", hash.String())
	}

	return step, err
}

// leasePollMin and leasePollMax bound the wait between two tries of a write that a live spend
// lease, or a busy holder, refuses.
const (
	leasePollMin = 10 * time.Millisecond
	leasePollMax = 500 * time.Millisecond
)

// holdPollMax bounds the wait between two looks of a spend-first call at the hold of a rollback
// that is busy.
const holdPollMax = 5 * time.Second

// defaultSpendLeaseWait is how long a rollback waits for the spenders of its attempt when the store
// names no spend wait: the settings default of utxostore_spendWaitTimeout.
const defaultSpendLeaseWait = 30 * time.Second

// spendWaitBounded is implemented by a store that names the longest one spend may run,
// utxostore_spendWaitTimeout.
type spendWaitBounded interface {
	SpendWaitTimeout() time.Duration
}

// spendLeaseWait returns how long a rollback waits for the spenders of its attempt before it
// gives up: the longest one healthy spend may run. A spender that is still live after that either
// returned with an unknown outcome or crashed. It releases nothing, and its lease is live for
// longer than a rollback may run, so a longer wait would only hold the caller.
func spendLeaseWait(s any) time.Duration {
	if b, ok := s.(spendWaitBounded); ok && b.SpendWaitTimeout() > 0 {
		return b.SpendWaitTimeout()
	}

	return defaultSpendLeaseWait
}

// rollbackBeginner is the store subset beginAfterSpendLeases needs.
type rollbackBeginner interface {
	BeginCreateFirstRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error)
}

// beginAfterSpendLeases claims the rollback of the attempt. The store refuses the claim while a
// spender of the attempt holds a live lease (IsSpendLeaseLive), and the call then tries again until
// the claim is decided, spendLeaseWait has passed or ctx ends. A claim that is still refused then
// returns the store's error: nothing was written, the record is still creating, and a roll-forward
// or the sweep completes or rolls back the attempt later.
func beginAfterSpendLeases(ctx context.Context, s rollbackBeginner, hash *chainhash.Hash, attempt []byte) (bool, error) {
	waitCtx, cancel := context.WithTimeout(ctx, spendLeaseWait(s))
	defer cancel()

	wait := leasePollMin

	for {
		began, err := s.BeginCreateFirstRollback(ctx, hash, attempt)
		if err == nil || !IsSpendLeaseLive(err) {
			return began, err
		}

		timer := time.NewTimer(wait)

		select {
		case <-waitCtx.Done():
			timer.Stop()

			return false, err
		case <-timer.C:
		}

		wait = min(wait*2, leasePollMax)
	}
}

// rollbackHoldReleaser is the store subset that releases the hold of an attempt.
type rollbackHoldReleaser interface {
	ReleaseRollbackHold(ctx context.Context, hash *chainhash.Hash, attempt []byte) error
}

// releaseRollbackHoldStrict releases the hold that BeginCreateFirstRollback set, under a fresh
// context bounded by the store's rollback bound, so a bound that the reversal used up does not
// stop the release.
func releaseRollbackHoldStrict(ctx context.Context, s rollbackHoldReleaser, hash *chainhash.Hash, attempt []byte) error {
	relCtx, cancel := rollbackContext(ctx, s)
	defer cancel()

	return s.ReleaseRollbackHold(relCtx, hash, attempt)
}

// releaseRollbackHold releases the hold best effort and logs a failure: the record stays rolling
// back and the sweep takes it once the hold has aged out.
func releaseRollbackHold(ctx context.Context, logger ulogger.Logger, s rollbackHoldReleaser, hash *chainhash.Hash, attempt []byte) {
	if err := releaseRollbackHoldStrict(ctx, s, hash, attempt); err != nil {
		logger.Errorf("SpendAndCreate create-first: releasing the hold of %s failed, it expires on its own: %v", hash.String(), err)
	}
}

// sequentialCreateFirst persists a tx create-first: the record is created in the
// tentative "creating" state, the inputs are spent, then the flag is cleared. Because
// the record exists (spend-gated) before its inputs are spent, a crash in the
// spend→finalize window leaves an inspectable, recoverable record rather than a
// dangling spender reference. This addresses the spend-before-create crash window (one
// mechanism related to #1214); it does not by itself satisfy #1214's delete-path audit.
//
// The create writes this call's spend lease on the record, under the token the create returns.
// The lease names the time by which the spend must end, the store's rollback bound after the
// create, and the spend runs under a context that ends then. A rollback of the record waits for
// the lease before it reverses a spend; see RollBackCreating.
//
// Failure handling:
//   - Create returns ErrTxExists: the record is read back. A final record is an ordinary
//     duplicate and ErrTxExists is returned unchanged. A rolling-back record is a transient
//     ProcessingError, because its owner ends the rollback within the rollback bound or the
//     sweep does, and the hold it leaves expires. A rollback that its owner left open is
//     finished here when no holder is busy and no spend lease is live
//     (FinishRollBackCreating). Before it returns that error the call asks
//     the store to clear a hold: an expired one goes, and in block context (the caller ignores
//     locks or the create carries mined block info) a hold goes unless a holder is busy, so a
//     block that contains a transaction that lost a double-spend locally does not wait out the
//     hold. When the hold is cleared the create runs once more. A still-creating record is
//     rolled forward here, by the rule RollForwardCreating defines, for the attempt that wrote
//     it, under the caller's ignore flags and without RequireParentOutputs: that record exists
//     by design, and a parent is pruned only once every output is spent. On success the call
//     returns the spends and ErrTxExists marked with MarkRolledForward. On failure it returns
//     the roll-forward's error and its spends, and the record is left for the sweep.
//   - Create fails after it published the master record (MarkRollBackAttempt): the lease is
//     released and the attempt is rolled back.
//   - The first spend sets RequireParentOutputs. The record it would otherwise find is this
//     call's own tentative one, which proves nothing about a missing parent.
//   - Spend fails with no per-input result, with a context error or with ErrServiceUnavailable:
//     the spend batch may still commit after the caller returned, so nothing is reversed or
//     deleted and the lease is not released. The creating record stays as the recovery journal
//     and the sweep re-spends idempotently, or rolls back once the lease is stale.
//   - Spend fails and every input that failed is behind a parent that is locked or still
//     creating (spendFailureTransient): the lease is released and nothing is reversed. The
//     record stays creating, as the journal of the spends that landed, so a repeat of the call
//     finds it, spends again and finalizes. A rollback would leave a hold that the repeat meets.
//   - Spend fails otherwise: the lease is released and RollBackCreating marks the record rolling
//     back, unspends every input of the tx and ends the rollback, which leaves a hold for the
//     txid, under a detached context bounded like the spend-first rollback. Without the rollback
//     a partially spent tx would leave its free inputs naming a record that is later pruned (the
//     #1214 shape), and every rejected double-spend would leave a durable record. The per-input
//     spends and the error are returned, with nil meta, so the caller can classify them. If the
//     rollback fails, the returned error wraps both failures.
//   - FinalizeTransaction fails after successful spends: it is retried up to 3 times with
//     exponential backoff under a detached context. It clears only the record this call created,
//     identified by the token Create returned. If every attempt fails, return an
//     error. The inputs are durably spent but the tentative flag could not be cleared, so
//     outputs of the record are still unspendable; reporting success would make the validator
//     announce the tx to block assembly (and unlock it) while its children fail with an
//     unhandled ErrTxCreating. The record stays creating and is recovered by the
//     ErrTxExists roll-forward on re-encounter, the pruner sweep, or setMined. The lease is
//     released, because the spends it covers are complete. A paginated record may by then have
//     pagination children that are cleared, whose outputs are spendable. Its store marked it
//     finalizing before it cleared the first of them, so no rollback can claim it and delete
//     those pages: it can only be completed (meta.Data.Finalizing).
func sequentialCreateFirst(ctx context.Context, logger ulogger.Logger, s SequentialStore,
	tx *bt.Tx, blockHeight uint32, ignoreFlags IgnoreFlags, blockContext bool, spender uint64, taken takenPosition, opts ...CreateOption) (*meta.Data, []*Spend, error) {
	// Force WithCreating(true) last so it cannot be overridden by a caller option (belt and
	// suspenders alongside the caller-supplied WithCreating rejection in SequentialSpendAndCreate).
	createOpts := append(append([]CreateOption{}, opts...), WithCreating(true))

	hash := tx.TxIDChainHash()

	var (
		md            *meta.Data
		spendDeadline time.Time
	)

	// Every Create of the call is handed the same position, so it goes back only on a terminal
	// exit, and only when no earlier Create of the call may have written it.
	positionClean := true

	for round := 0; ; round++ {
		// Read before the create, so the time the store writes on the lease, which is in whole
		// seconds, is at most a second earlier. A lease is live for a further rollback bound.
		spendDeadline = time.Now().Add(rollbackBound(s))

		created, err := s.Create(ctx, tx, blockHeight, createOpts...)
		if err == nil {
			md = created

			break
		}

		if attempt := RollBackAttempt(err); attempt != nil {
			releaseSpendLease(ctx, logger, s, hash, attempt, attempt)

			ended, rollbackErr := rollBackCreating(WithReversalCallHeight(ctx, blockHeight), logger, s, tx, attempt)
			if rollbackErr != nil {
				return nil, nil, errors.NewProcessingError("SpendAndCreate create-first: rolling back the failed create of %s failed, tx left for the sweep: %v", hash.String(), rollbackErr, err)
			}

			// A rollback that ended turned the record into a hold that carries no position. One that
			// did not begin left a record, perhaps a final one, that may carry it. The failed
			// create's own writes are not proven absent, so the position stays burned.
			if ended {
				taken.burn(LaneBurnReason(err, nil))
			}

			return nil, nil, err
		}

		if !errors.Is(err, errors.ErrTxExists) {
			// The create may have written the record with the position, and the call leaves it.
			taken.burn(LaneBurnReason(err, nil))

			return nil, nil, err
		}

		// Only the store knows whether its refused Create wrote the position: it says so by marking
		// the error. The record found is another attempt's and carries its own position.
		proven := LanePositionUnwritten(err)
		exists := func() { taken.burnAndReturn(LaneBurnExists, LaneReturnExists, positionClean && proven) }

		existing := &meta.Data{}
		if getErr := s.GetMeta(ctx, hash, existing); getErr != nil {
			exists()

			return nil, nil, errors.NewProcessingError("SpendAndCreate create-first: tx %s exists but its state could not be read", hash.String(), getErr)
		}

		switch {
		case !existing.Creating:
			exists()

			return nil, nil, err
		case existing.RollingBack:
			if round == 0 {
				// A rollback that its owner left open, because it crashed or a spend lease stayed
				// live, would otherwise wait for the pruner sweep, and the sweep waits for the chain
				// to advance. A block that contains the transaction must not depend on that, so the
				// call finishes the rollback when it can. A failure changes nothing: the transient
				// error below is returned and the sweep remains.
				if !existing.Hold {
					if _, finishErr := FinishRollBackCreating(WithReversalCallHeight(ctx, blockHeight), logger, s, tx, existing.Attempt, existing.Reversed); finishErr != nil {
						logger.Warnf("SpendAndCreate create-first: finishing the open rollback of %s failed, left for the sweep: %v", hash.String(), finishErr)
					}
				}

				cleared, clearErr := s.ClearCreateFirstHold(ctx, hash, blockContext)
				if clearErr != nil {
					exists()

					return nil, nil, errors.NewProcessingError("SpendAndCreate create-first: tx %s is rolling back and its hold could not be cleared", hash.String(), clearErr)
				}

				if cleared {
					positionClean = positionClean && proven

					continue
				}
			}

			exists()

			// A storage error: the rollback ends by itself, and a block that holds the transaction is
			// kept for a retry.
			return nil, nil, errors.NewStorageError("SpendAndCreate create-first: tx %s is rolling back; retry after it completes", hash.String())
		}

		respend := &recordRespend{s: s, tx: tx, blockHeight: blockHeight, flags: ignoreFlags, fallback: lane.None}
		if readErr := respend.read(ctx); readErr != nil {
			exists()

			return nil, nil, readErr
		}

		spends, completed, rfErr := rollForwardCreating(ctx, logger, s, tx, existing.Attempt, respend.spend, nil)
		if isUnfinishedLoser(rfErr) && round == 0 {
			ended, rbErr := rollBackUnfinishedLoser(ctx, logger, s, tx, existing.Attempt, blockHeight)
			if rbErr != nil {
				exists()

				return nil, nil, rbErr
			}

			// A block goes round at once over the hold the rollback left. A clear that fails leaves
			// the refusal, which is retryable.
			if ended {
				if cleared, clearErr := s.ClearCreateFirstHold(ctx, hash, blockContext); clearErr == nil && cleared {
					positionClean = positionClean && proven

					continue
				}
			}
		}

		exists()

		if isUnfinishedLoser(rfErr) {
			rfErr = unfinishedLoserRetry(rfErr)
		}

		if rfErr != nil {
			return nil, spends, rfErr
		}

		respend.follow(ctx, logger)

		if !completed {
			// Another actor finalized the record after the read above: an ordinary duplicate.
			return nil, nil, err
		}

		return nil, spends, MarkRolledForward(errors.NewTxExistsError("SpendAndCreate create-first: tx %s was creating and has been rolled forward", hash.String()))
	}

	freshFlags := ignoreFlags
	freshFlags.RequireParentOutputs = true

	spendCtx, cancelSpend := context.WithDeadline(WithLeaseBound(ctx), spendDeadline)
	spends, laneSpend, err := spendWithPosition(spendCtx, s, tx, blockHeight, spender, freshFlags)

	cancelSpend()

	// The record was written before its spends, so it keeps its position and the slots follow it. A
	// slot that a spend-first attempt of this transaction, or another validator, spent first holds
	// that attempt's proposal, and only this call holds the spends that answered it. On an exit
	// where the record may no longer be this call's, the slots follow the position it holds now.
	// It runs after the finalize or the release of the lease, so it never holds the lease, and under
	// a context of its own, as the finalize does: the caller's may have ended by then, and nothing
	// else moves these slots.
	followRecord := func(own bool) {
		if !laneSpend {
			return
		}

		fCtx, cancelFollow := rollbackContext(ctx, s)
		defer cancelFollow()

		var followErr error
		if own {
			followErr = FollowRecordLanePosition(fCtx, s, spends, spender)
		} else {
			followErr = followRecordLanePositionAsRead(fCtx, s, hash, spends, spender)
		}

		if followErr != nil {
			logger.Warnf("[SpendAndCreate][%s] create-first: slot lane positions not moved to the record's: %v", hash.String(), followErr)
		}
	}

	if err != nil {
		if spendOutcomeUnknown(spends, err) {
			return nil, spends, err
		}

		releaseSpendLease(ctx, logger, s, hash, md.Attempt, md.Attempt)

		if spendFailureTransient(spends) {
			// Every input that failed is behind a parent that is committing: its record is locked
			// or still creating, and that window ends. A rollback would leave a hold on this txid
			// for the rollback timeout, which a retry of the same transaction meets before the
			// parent has committed, and the retry loop that exists for this window gives up on it.
			// The record stays creating instead, as the journal of the spends that landed. A repeat
			// of this call finds it, spends the inputs again and finalizes, and the sweep does the
			// same, or rolls it back once an input can no longer be spent.
			followRecord(false)

			return nil, spends, err
		}

		ended, rollbackErr := rollBackCreating(WithReversalCallHeight(ctx, blockHeight), logger, s, tx, md.Attempt)
		if rollbackErr != nil {
			// A claim that failed leaves the record creating with the spends in place. After a
			// step that failed later the spends are reversed, and the rewrite finds no slot of
			// this spender.
			followRecord(false)

			return nil, spends, errors.NewProcessingError("SpendAndCreate: error reversing utxo spends: %v", rollbackErr, err)
		}

		if !ended {
			// The rollback did not begin: a roll-forward of this attempt may have finalized the
			// record, which then carries the position.
			followRecord(false)

			return nil, spends, err
		}

		// The rollback turned the record into a hold that carries no position. A refused spend
		// returns the position when no earlier Create of the call may have written it, and, for a
		// spend that carried it into the parents' slots, only when every input was refused before
		// its write.
		taken.burnAndReturn(LaneBurnReason(err, spends), LaneReturnSpendRejected,
			positionClean && RefusedSpend(err, spends) && (!laneSpend || LaneSpendWroteNothing(spends)))

		return nil, spends, err
	}

	// The lease of the call that creates a record is its attempt token.
	if finErr := finalizeDetached(ctx, logger, s, tx, md.Attempt, md.Attempt); finErr != nil {
		if IsAlreadyFinal(finErr) {
			// A roll-forward of this attempt cleared the creating state. That actor owns the
			// hand-off of the transaction, so this call reports an ordinary duplicate. Its lease is
			// still on the record, because a finalize removes only the lease of its caller.
			releaseSpendLease(ctx, logger, s, hash, md.Attempt, md.Attempt)

			followRecord(false)

			return nil, spends, errors.NewTxExistsError("SpendAndCreate create-first: tx %s was completed by a roll-forward of this attempt", hash.String(), finErr)
		}

		releaseSpendLease(ctx, logger, s, hash, md.Attempt, md.Attempt)

		followRecord(false)

		logger.Errorf("SpendAndCreate create-first: FinalizeTransaction failed for %s, tx left creating for recovery: %v", hash.String(), finErr)
		prometheusCreateFirstFinalizeFailed.Inc()

		return md, spends, errors.NewProcessingError("SpendAndCreate create-first: finalize failed for %s, tx left creating for recovery", hash.String(), finErr)
	}

	md.Creating = false

	followRecord(true)

	return md, spends, nil
}

// takenPosition is the lane position a SequentialSpendAndCreate call took from the source, which the
// call burns or returns once on the exit where no record carries it. The zero value is no position.
type takenPosition struct {
	taker    LanePositionTaker
	position uint64
	caller   Caller
}

// burn counts the position as burned. It does nothing when the call took none.
func (p takenPosition) burn(reason string) {
	p.burnAndReturn(reason, "", false)
}

// burnAndReturn counts the position as burned, and hands it back to the source when unwritten is
// the caller's proof that no record carries it.
func (p takenPosition) burnAndReturn(reason, returnReason string, unwritten bool) {
	if p.position == lane.None {
		return
	}

	p.taker.BurnLanePosition(p.caller, reason)

	if unwritten {
		p.taker.ReturnLanePosition(p.position, returnReason, true)
	}
}

// spendOutcomeUnknown reports whether a failed spend may still commit after it returned: it gave
// no per-input result, its context ended, the store stopped waiting for its batch, the error of
// one input is not a verdict of the store on that input, or no input carries an error and the
// failure itself is not a verdict. Such a spend is never reversed by its
// caller and its lease is never released, so the lease stays live for as long as the store may
// still apply the write.
func spendOutcomeUnknown(spends []*Spend, err error) bool {
	if spends == nil || errors.IsContextError(err) || errors.Is(err, errors.ErrServiceUnavailable) {
		return true
	}

	verdicts := 0

	for _, sp := range spends {
		if sp == nil || sp.Err == nil {
			continue
		}

		if !isSpendVerdict(sp.Err) && !isInvalidSpend(sp.Err) {
			return true
		}

		verdicts++
	}

	// A failure that names no input is known only when the error itself is a verdict.
	return verdicts == 0 && !isSpendVerdict(err)
}

// spendFailureTransient reports whether every input of a failed spend that carries an error is
// behind a parent whose own two-phase commit is in flight: ErrTxLocked or ErrTxCreating. Such a
// failure ends by itself when the parent commits, and the store's own partial-spend rollback skips
// it for the same reason. One input with any other error, or no per-input error at all, is not
// transient.
func spendFailureTransient(spends []*Spend) bool {
	failed := 0

	for _, sp := range spends {
		if sp == nil || sp.Err == nil {
			continue
		}

		if !errors.Is(sp.Err, errors.ErrTxLocked) && !errors.Is(sp.Err, errors.ErrTxCreating) {
			return false
		}

		failed++
	}

	return failed > 0
}

// isSpendVerdict reports whether the error of one input is the store's answer about that input:
// the write was evaluated and refused, so it cannot still land. The refusal of a replay of a pruned
// transaction is one: it is made before the input is written and never ends by itself. Any other
// error, a storage fault or a timeout among them, may belong to a write that is still in doubt.
func isSpendVerdict(err error) bool {
	return errors.Is(err, errors.ErrSpent) ||
		errors.Is(err, errors.ErrTxNotFound) ||
		errors.Is(err, errors.ErrNotFound) ||
		errors.Is(err, errors.ErrTxConflicting) ||
		errors.Is(err, errors.ErrTxLocked) ||
		errors.Is(err, errors.ErrTxCreating) ||
		errors.Is(err, errors.ErrFrozen) ||
		errors.Is(err, errors.ErrUtxoHashMismatch) ||
		errors.Is(err, errors.ErrUtxoInvalidSize) ||
		errors.Is(err, errors.ErrTxCoinbaseImmature) ||
		errors.Is(err, errors.ErrUtxoSpendingTxPruned)
}

// isInvalidSpend reports whether the error of one input is the store's refusal of an invalid
// spend: a UTXO error that wraps no cause. It is a verdict on that input. It is not asked of the
// error of the whole spend, which is a UTXO error whatever made the spend fail, and a UTXO error
// that wraps a cause is judged by that cause.
func isInvalidSpend(err error) bool {
	var e *errors.Error

	return errors.As(err, &e) && e.Code() == errors.ERR_UTXO_ERROR && e.WrappedErr() == nil
}

// spendLeaseReleaser is the store subset releaseSpendLease needs.
type spendLeaseReleaser interface {
	ReleaseSpendLease(ctx context.Context, hash *chainhash.Hash, attempt, lease []byte) error
}

// releaseSpendLease releases a spend lease under a detached context bounded by the rollback bound,
// so that a caller whose own context has ended still releases it. A release that fails is logged:
// the lease goes stale on its own, and a rollback of the record waits for that.
func releaseSpendLease(ctx context.Context, logger ulogger.Logger, s spendLeaseReleaser, hash *chainhash.Hash, attempt, lease []byte) {
	relCtx, cancel := rollbackContext(ctx, s)
	defer cancel()

	if err := s.ReleaseSpendLease(relCtx, hash, attempt, lease); err != nil {
		logger.Errorf("SpendAndCreate create-first: releasing the spend lease of %s failed, it expires on its own: %v", hash.String(), err)
	}
}

// AllInputsSpent reports whether spends covered every input of tx with no per-input
// error — the completeness check every create-first roll-forward site must pass before
// finalizing. A nil top-level error is not sufficient proof on its own: a per-input error
// can be swallowed (e.g. by an "already blessed" fallback), which would otherwise let a
// caller finalize a tx whose input was never actually spent.
func AllInputsSpent(tx *bt.Tx, spends []*Spend) bool {
	if len(spends) != len(tx.Inputs) {
		return false
	}

	for _, sp := range spends {
		if sp == nil || sp.Err != nil {
			return false
		}
	}

	return true
}

// CreatingRollForwarder is the store subset needed to roll a creating record forward: take a
// spend lease, re-run the spend-only phase and clear the tentative flag.
type CreatingRollForwarder interface {
	creatingFinisher
	SpendAndCreate(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...CreateOption) (*meta.Data, []*Spend, error)
}

// RollForwardCreating completes a create-first transition abandoned in the tentative
// "creating" state: it re-runs the input spends (idempotent for the same spender) and
// finalizes the record. It is FAIL-CLOSED — it returns an error unless every input was
// actually spent and the finalize succeeded, so a caller can never mistake a partial
// roll-forward for a completed one. It returns the spends, and completed reports whether this call
// cleared the creating state. Exactly one finalize of an attempt does, and only that caller hands
// the tx to block assembly: with a nil error and completed false, another actor completed the
// record and owns its hand-off. It does NOT unlock the record: the caller unlocks only after block
// assembly holds the tx, the order loadUnminedTransactions enforces, so a child cannot
// be mined ahead of a parent that is in no template. Shared by the create-first
// SpendAndCreate on ErrTxExists, the setMined pre-flight, and the pruner sweeper so the
// "is this really spent?" rule has a single definition.
//
// attempt is the token of the attempt being recovered, read from the record by the caller. The
// lease and the finalize touch only a record that carries it.
//
// Before it spends, the roll-forward takes a spend lease on the record. The store grants it with
// one write that is refused when the record is rolling back, owned by another attempt or absent,
// so no input is spent for a record whose rollback has begun. A rollback that begins after the
// lease is granted waits for the lease before it reverses a spend, so every spend this call makes
// lands before that reversal and is undone by it. The roll-forward itself reverses nothing.
//
// The whole roll-forward, the lease, the spend and the finalize, runs under a context bounded by
// the store's rollback bound. That is the time the lease names, so a spend never runs past its
// lease.
//
// The outcomes:
//   - The lease is refused because the record is rolling back or owned by another attempt (a
//     retryable error) or absent (ErrTxNotFound): the error is returned and nothing is spent.
//   - The lease is refused because the record is already final, or the finalize finds it final:
//     another actor completed it. The inputs of a final record are spent, so the call returns
//     their spends, completed false and no error.
//   - A spend error, or a spend that did not cover every input: the lease is released, the error
//     is returned and the spends stay in place. The record is still creating and remains the
//     recovery journal, or it is rolling back and its owner reverses the spends. A spend whose
//     outcome is unknown keeps its lease, which goes stale on its own.
//   - The same, for a record whose finalize has begun (meta.Data.Finalizing): the failure of the
//     re-spend is set aside and the finalize runs. A store sets that mark only once every input of
//     the attempt is spent, and refuses a rollback of the record from then on, so the record can
//     only be completed. A parent that is locked, conflicting or gone today refuses the repeat of
//     a spend without undoing it.
//   - The same, when the re-spend says that an input is not the transaction's own (another
//     transaction spent it, it is frozen, or its UTXO hash does not match), or when the record is
//     conflicting: the record is still completed, as conflicting, and the error is one for which
//     IsEndedConflicting is true. The caller owns no hand-off and has nothing to roll back. See
//     endConflicting.
//   - FinalizeTransaction fails with ErrTxNotFound: the record is gone, rolling back or owned by
//     another attempt. The lease is released and the error is returned. The owner of the
//     rollback, which was waiting for the lease, reverses every input of the transaction.
//   - FinalizeTransaction fails otherwise: the lease is released, the error is returned and the
//     spends stay in place, because the record is still creating.
//
// opts thread the caller's IgnoreFlags into the re-spend. A roll-forward is COMPLETING a
// spend the node already committed to, so recovery callers that are in block context may
// pass at least as permissive a set as the original spend (e.g. WithIgnoreLocked). A caller
// that is not in block context must not bypass the lock: a locked parent is the handoff
// barrier, and the roll-forward then fails with ErrTxLocked, which is a retry. The re-spend
// does not set RequireParentOutputs, because the record it finds exists by design and a
// parent is pruned only once every output is spent.
//
// A transaction that carries no parent outputs, as the record of a below-checkpoint outpoint-only
// create returns it, is spent again by outpoint: no UTXO hash can be built from it, and the create
// it completes was made the same way.
func RollForwardCreating(ctx context.Context, logger ulogger.Logger, s CreatingRollForwarder, tx *bt.Tx, attempt []byte, blockHeight uint32, opts ...CreateOption) (spends []*Spend, completed bool, err error) {
	if !tx.IsExtended() && !tx.IsCoinbase() {
		opts = append(opts[:len(opts):len(opts)], WithSkipUTXOHashCheck(true))
	}

	// The re-spend carries the position the record holds, as recordRespend does: the spend-only
	// call then writes it into a fresh slot and moves a slot that holds another.
	named := &CreateOptions{}
	for _, opt := range opts {
		opt(named)
	}

	if named.LanePosition == lane.None {
		position, readErr := recordLanePosition(ctx, s, tx.TxIDChainHash())
		if readErr != nil {
			// Nothing is written yet and no lease is taken, so the caller retries.
			return nil, false, readErr
		}

		if position != lane.None {
			opts = append(opts[:len(opts):len(opts)], WithLanePosition(position))
		}
	}

	return rollForwardCreating(ctx, logger, s, tx, attempt, func(rfCtx context.Context) ([]*Spend, error) {
		_, spends, err := s.SpendAndCreate(rfCtx, tx, blockHeight, append([]CreateOption{WithSpendOnly()}, opts...)...)

		return spends, err
	}, nil)
}

// IsUnwinnableSpendError reports whether the error of a spend means that the transaction can never
// be completed: an input is spent by another transaction, conflicting, frozen, does not match,
// names an output that does not exist, or is a spend of a transaction that was mined and pruned.
// It is the rule by which a creating record that cannot be rolled forward is rolled back, and it
// has one definition for the pruner sweep and for a block that finds such a record in its way.
func IsUnwinnableSpendError(err error) bool {
	return errors.Is(err, errors.ErrSpent) ||
		errors.Is(err, errors.ErrTxNotFound) ||
		errors.Is(err, errors.ErrTxConflicting) ||
		errors.Is(err, errors.ErrFrozen) ||
		errors.Is(err, errors.ErrUtxoHashMismatch) ||
		errors.Is(err, errors.ErrUtxoSpendingTxPruned)
}

// TentativeSettler is the store subset SettleTentativeInTheWay needs.
type TentativeSettler interface {
	CreatingRollForwarder
	CreatingRollBacker
	CreatingRollbackFinisher
}

// SettleTentativeInTheWay ends, at once, the create-first attempt whose record is in the way of a
// transaction of a block, by the rule of the pruner sweep. The sweep runs when the chain advances
// and only for a record that is old enough, and a block that cannot store one of its transactions
// is what stops the chain, so a block must not wait for it. existing is the record as the caller
// read it, and opts are the ignore flags of the caller's own spend of the transaction.
//
//   - A rollback that its owner left open is finished (FinishRollBackCreating), which leaves a hold.
//   - A creating record is rolled forward (RollForwardCreating). When that fails because the
//     transaction can never be completed (IsUnwinnableSpendError) and no spender of the attempt
//     holds a live lease, the attempt is rolled back (RollBackCreating), which leaves a hold.
//
// It reports true when the record is no longer a tentative one in the way: it is final, also when
// the roll-forward completed it as conflicting (IsEndedConflicting), or it is a hold, which a
// caller in block context clears and creates over. It reports false, with no
// error, when the record is left as it was: it is a hold already, it carries no attempt token and
// so is not the record of a create-first attempt, another actor is at work on it (a live lease, a
// busy holder, a finalize that has begun), or its roll-forward failed for a reason that ends by
// itself. The caller then returns its own retryable error.
//
// One reason does not end while the block waits. A mark that stopped at a spender with no record
// leaves the record creating and conflicting, with a delete-at-height of the node's height plus the
// retention. The pruner removes the record at that height, and it runs as the chain advances, so a
// block that is itself the next block of the chain is refused on every attempt until other blocks
// advance the chain or the spender gets its record.
//
// A roll-forward that this call completed owns the hand-off of the transaction. The caller is
// storing the transaction for a block, so the block is what carries it from here.
func SettleTentativeInTheWay(ctx context.Context, logger ulogger.Logger, s TentativeSettler, tx *bt.Tx, existing *meta.Data, blockHeight uint32, opts ...CreateOption) (bool, error) {
	if existing == nil || existing.Hold || len(existing.Attempt) == 0 {
		return false, nil
	}

	hash := tx.TxIDChainHash()

	if existing.RollingBack {
		return FinishRollBackCreating(WithReversalCallHeight(ctx, blockHeight), logger, s, tx, existing.Attempt, existing.Reversed)
	}

	if !existing.Creating {
		return false, nil
	}

	_, _, rfErr := RollForwardCreating(ctx, logger, s, tx, existing.Attempt, blockHeight, opts...)
	if rfErr == nil || IsEndedConflicting(rfErr) {
		// A record that was completed as conflicting is final, and no rollback can claim it.
		return true, nil
	}

	if !IsUnwinnableSpendError(rfErr) {
		logger.Warnf("SpendAndCreate create-first: the creating record of %s is in the way of a block and its roll-forward failed, left for a retry: %v", hash.String(), rfErr)

		return false, nil
	}

	live, err := s.SpendLeasesLive(ctx, hash, existing.Attempt)
	if err != nil {
		return false, err
	}

	if live {
		logger.Warnf("SpendAndCreate create-first: the creating record of %s is in the way of a block and cannot be completed, but a spender may still hold a lease on it, left for a retry: %v", hash.String(), rfErr)

		return false, nil
	}

	logger.Warnf("SpendAndCreate create-first: the creating record of %s is in the way of a block and cannot be completed, rolling its attempt back: %v", hash.String(), rfErr)

	return rollBackCreating(WithReversalCallHeight(ctx, blockHeight), logger, s, tx, existing.Attempt)
}

// creatingFinisher is the store subset the roll-forward rule needs around the re-spend.
type creatingFinisher interface {
	FinalizeTransaction(ctx context.Context, tx *bt.Tx, attempt, lease []byte) error
	// ConflictMarker marks a record whose finalize had begun and that lost an input; see endConflicting.
	ConflictMarker
	GetMeta(ctx context.Context, hash *chainhash.Hash, data *meta.Data) error
	TakeSpendLease(ctx context.Context, hash *chainhash.Hash, attempt []byte) ([]byte, bool, error)
	ReleaseSpendLease(ctx context.Context, hash *chainhash.Hash, attempt, lease []byte) error
}

// ConflictingChildNamer is a store that puts a stored conflicting record on its parents' lists
// after the record is written, so a roll-forward that completes one does it too.
type ConflictingChildNamer interface {
	NameConflictingChild(ctx context.Context, tx *bt.Tx) error
}

// CreatingConflictEvictorProvider supplies the remote txmeta eviction callback for a
// create-first recovery that marks a record and its descendants conflicting.
type CreatingConflictEvictorProvider interface {
	CreatingConflictEvictor() func([]chainhash.Hash)
}

// reverseCallSpends reverses what spend-first calls spent for the conflicting record of hash, before
// they met it: made is the spends of the call at hand. It reverses those this call's write recorded,
// and those an earlier such call left behind, which its match reports at a slot position that is
// neither the record's own nor owed. Any other match is the spend of the record's creator and stays.
func reverseCallSpends(ctx context.Context, logger ulogger.Logger, s SequentialStore, hash *chainhash.Hash, made []*Spend) error {
	var (
		reverse  []*Spend
		position uint64
		owed     []uint32
		read     bool
	)

	for _, sp := range made {
		switch {
		case sp == nil || sp.Err != nil:
			continue
		case sp.Written:
			reverse = append(reverse, sp)
			continue
		case !sp.SlotLaneHeld || !lane.Valid(sp.SlotLanePosition) || sp.SpendingData == nil:
			continue
		}

		if !read {
			var err error
			if position, owed, err = recordLanes(ctx, s, hash); err != nil {
				return err
			}

			read = true
		}

		if lane.Valid(position) && sp.SlotLanePosition != position &&
			!slices.Contains(owed, uint32(sp.SpendingData.Vin)) { //nolint:gosec // an input index
			reverse = append(reverse, sp)
		}
	}

	if len(reverse) == 0 {
		return nil
	}

	return unspendDetached(ctx, logger, s, reverse)
}

// rollForwardCreating is the single definition of the roll-forward rule; spend is the re-spend of
// the caller's store, and reverseMade, nil for a caller that spent nothing before it met the record,
// runs reverseCallSpends over what it did spend. completed is true when this call spent and finalized the record, and false,
// with a nil error, when the record was already final and the call did nothing.
func rollForwardCreating(ctx context.Context, logger ulogger.Logger, s creatingFinisher, tx *bt.Tx, attempt []byte, spend func(context.Context) ([]*Spend, error), reverseMade func(context.Context) error) (spends []*Spend, completed bool, err error) {
	hash := tx.TxIDChainHash()

	bCtx, cancel := boundedContext(WithLeaseBound(ctx), s)
	defer cancel()

	// On a store that holds losers a re-spend that succeeded would finish an unfinished conflicting
	// record and hand its transaction on as a good one, so there a conflicting record is never spent
	// for, unless a block owns it. One whose finalize has not begun is only ever rolled back: the
	// refusal is a storage error for a caller that returns it and an unwinnable spend for one that
	// rolls back. One whose finalize has begun can only be completed, and is completed as conflicting
	// (endConflicting). One that a block owns is completed as any record is, once its parents' lists
	// name it. A store that does not hold losers is not read here, and re-spends as for any record.
	var conflicting, blockOwned bool

	if holder, found := findIn[LoserHolder](s); found && holder.HoldsLosers() {
		current := &meta.Data{}
		getErr := s.GetMeta(bCtx, hash, current)

		if getErr != nil && !errors.Is(getErr, errors.ErrTxNotFound) {
			return nil, false, errors.NewStorageError("RollForwardCreating: the record of %s could not be read, retry: %s", hash.String(), getErr.Error())
		}

		conflicting = getErr == nil && current.Creating && current.Conflicting && !current.RollingBack && bytes.Equal(current.Attempt, attempt)
		blockOwned = conflicting && (current.MarkOwed || len(current.BlockIDs) > 0)

		if conflicting && !blockOwned && !current.Finalizing {
			return nil, false, markUnfinishedLoser(errors.NewStorageError("RollForwardCreating: tx %s is an unfinished conflicting record, which is only ever rolled back", hash.String(),
				errors.NewTxConflictingError("tx %s is conflicting", hash.String())))
		}
	}

	lease, took, err := s.TakeSpendLease(bCtx, hash, attempt)
	if err != nil {
		return nil, false, err
	}

	if !took {
		return leaseRefused(ctx, s, tx, attempt)
	}

	if conflicting && !blockOwned {
		// Before the record is final: until then no conflict processing can make its transaction the
		// winner of these outputs, and under the lease no one rolls it back or spends for it.
		if reverseMade != nil {
			if err = reverseMade(ctx); err != nil {
				releaseSpendLease(ctx, logger, s, hash, attempt, lease)

				return nil, false, errors.NewStorageError("RollForwardCreating: the spends this call made for the conflicting tx %s could not be reversed, so it is not completed: %s", hash.String(), err.Error())
			}
		}

		return nil, false, endConflicting(ctx, logger, s, tx, attempt, lease, false,
			errors.NewTxConflictingError("its inputs are not spent again"))
	}

	spends, err = spend(bCtx)
	if err != nil && spendOutcomeUnknown(spends, err) {
		return spends, false, err
	}

	if err == nil && !AllInputsSpent(tx, spends) {
		err = errors.NewProcessingError("RollForwardCreating: re-spend of %s did not cover all inputs (%d spends for %d inputs)",
			hash.String(), len(spends), len(tx.Inputs))
	}

	if err != nil {
		current, begun := finalizeBegun(bCtx, s, hash, attempt)
		if !begun {
			releaseSpendLease(ctx, logger, s, hash, attempt, lease)

			return spends, false, err
		}

		// The finalize of this attempt has begun, which it does only once every input is spent, and
		// no rollback can claim the record since. The record can only be completed, so the finalize
		// runs. What the refusal says decides how the record ends.
		if taken := inputNotHeld(spends, err); taken || current.Conflicting {
			if current.MarkOwed || len(current.BlockIDs) > 0 {
				// The transaction is in a block, and this code cannot tell which chain that block is
				// on. Marking it conflicting, with every transaction that spends its outputs, would
				// demote a transaction of the current chain, so the record is left as it is.
				releaseSpendLease(ctx, logger, s, hash, attempt, lease)

				logger.Errorf("RollForwardCreating: tx %s belongs to a block (owed the longest-chain mark %t, block IDs %d), its finalize had begun and it can no longer take an input, so it is not marked conflicting and stays creating while its block is on the longest chain: %v", hash.String(), current.MarkOwed, len(current.BlockIDs), err)

				// The refusal is not passed on, only its text: a caller would read a verdict on the
				// transaction in it.
				return spends, false, errors.NewStorageError("RollForwardCreating: tx %s belongs to a block and can no longer take an input, it is not marked conflicting and is left creating (re-spend: %s)", hash.String(), err.Error())
			}

			return spends, false, endConflicting(ctx, logger, s, tx, attempt, lease, taken, err)
		}

		// The repeat of the spend was refused for what a parent is today, locked or gone, and that
		// does not undo the spend.
		logger.Warnf("RollForwardCreating: the re-spend of %s was refused, and its finalize had already begun, so the finalize is completed: %v", hash.String(), err)

		spends, _ = inputSpends(tx)
	}

	// A block owns this conflicting record, so it is completed. The create that stored it puts its
	// name on its parents' lists before it finalizes it, and may have stopped before it did.
	if blockOwned {
		if namer, found := findIn[ConflictingChildNamer](s); found {
			if err = namer.NameConflictingChild(bCtx, tx); err != nil {
				// As for a spend, a name that may still be written keeps the lease, so that a
				// rollback waits until it is stale, which is after the deadline of bCtx.
				if !hasErrorData(err, createOutcomeUnknownKey) {
					releaseSpendLease(ctx, logger, s, hash, attempt, lease)
				}

				return spends, false, errors.NewStorageError("RollForwardCreating: tx %s belongs to a block and its parents' lists could not be given its name, it is left creating: %s", hash.String(), err.Error())
			}
		}
	}

	// The spends are done, so the finalize runs to its end whatever happens to the caller's
	// context: it ends with the rollback bound, as the creator's does. A finalize that stopped
	// with its caller would leave the answer of a write that may still land with nobody to read it.
	if err = finalizeDetached(ctx, logger, s, tx, attempt, lease); err != nil {
		releaseSpendLease(ctx, logger, s, hash, attempt, lease)

		if IsAlreadyFinal(err) {
			// The record is complete, and another actor's finalize of this attempt cleared the
			// creating state. That actor owns the hand-off, so this call did not complete it.
			return spends, false, nil
		}

		// A finalize that reached its own bound ends in a context error, which the retry predicate
		// refuses, matched by its text too. It is replaced so the pass is repeated, as the same
		// failure is in endConflicting; its text goes to the log. Every other failure is passed on
		// as it is, because callers read what it says about the record.
		if errors.IsContextError(err) {
			logger.Errorf("RollForwardCreating: the record of %s could not be completed within the bound of the finalize: %v", hash.String(), err)

			return spends, false, errors.NewStorageError("RollForwardCreating: the record of %s could not be completed, it is left creating for a later pass", hash.String())
		}

		return spends, false, err
	}

	return spends, true, nil
}

// finalizeBegun reports whether the record of the attempt carries the mark of a finalize that has
// begun (meta.Data.Finalizing), and returns the record it read. A record that cannot be read is not
// known to carry it.
func finalizeBegun(ctx context.Context, s creatingFinisher, hash *chainhash.Hash, attempt []byte) (*meta.Data, bool) {
	current := &meta.Data{}
	if err := s.GetMeta(ctx, hash, current); err != nil {
		return current, false
	}

	return current, current.Creating && current.Finalizing && !current.RollingBack && bytes.Equal(current.Attempt, attempt)
}

// inputNotHeld reports whether the verdict of the store on a spend says that the transaction can no
// longer be mined through one of its inputs: another transaction spent the output, the output is
// frozen, its UTXO hash does not match, or the parent is conflicting. The store refuses a
// conflicting parent before it looks at the output, so that refusal says nothing on who holds the
// output, and a transaction that spends an output of a conflicting one is conflicting too. A spend
// that the same transaction made earlier is not refused with the first three: the store answers it
// as done, or refuses it for the state of the parent.
func inputNotHeld(spends []*Spend, err error) bool {
	notHeld := func(e error) bool {
		return errors.Is(e, errors.ErrSpent) || errors.Is(e, errors.ErrFrozen) || errors.Is(e, errors.ErrUtxoHashMismatch) || errors.Is(e, errors.ErrTxConflicting)
	}

	if notHeld(err) {
		return true
	}

	for _, sp := range spends {
		if sp != nil && sp.Err != nil && notHeld(sp.Err) {
			return true
		}
	}

	return false
}

// endConflicting completes a record whose finalize has begun and whose transaction can no longer be
// mined: taken says that it can no longer be mined through one of its inputs (inputNotHeld), and
// otherwise the record is already marked conflicting, as conflict processing marks the loser of a
// double spend and its descendants. No rollback can claim such a record, because a pagination child
// may already have spendable outputs, so it is completed. It is completed as conflicting, and the
// returned error carries the IsEndedConflicting mark, so that no caller hands the transaction to
// block assembly or unlocks it. The caller never calls it for a record that belongs to a block (the
// markOwed stamp or a block ID): that block may be on the current chain.
//
// The record is marked first, with every transaction that spends its outputs, and finalized after.
// The mark runs for a record that is marked already too. The walk writes a record before the
// transactions that spend its outputs, so a walk that failed part way left the record marked and a
// descendant not, and only a repeat of the walk reaches that descendant. The mark is safe to
// repeat. A failure between the mark and the finalize leaves the record creating, and the next
// roll-forward does both again. Nothing is reversed: the transaction keeps the spends it still
// holds, as the loser of a double spend keeps its other inputs when conflict processing demotes it.
func endConflicting(ctx context.Context, logger ulogger.Logger, s creatingFinisher, tx *bt.Tx, attempt, lease []byte, taken bool, cause error) error {
	hash := tx.TxIDChainHash()

	if err := markConflictingDetached(ctx, s, hash); err != nil {
		releaseSpendLease(ctx, logger, s, hash, attempt, lease)

		// The error of the mark is not passed on, only its text. The walk stops at a transaction
		// that it cannot read, and a spender that has no record gives ErrTxNotFound, which a caller
		// reads on a spend as a transaction that can never be completed (IsUnwinnableSpendError)
		// and answers with a rollback. No rollback can claim this record, so the caller would do
		// nothing and count nothing. The error is a storage error: the pass is repeated.
		//
		// The text of neither error is in the new one. The retry predicate refuses an error that
		// holds a context error, matched by its text too, and the mark ends in one when it reaches
		// its own bound. Both errors go to the log.
		logger.Errorf("RollForwardCreating: tx %s can no longer be mined (%v) and could not be marked conflicting: %v", hash.String(), cause, err)

		return errors.NewStorageError("RollForwardCreating: tx %s can no longer be mined and it, or a transaction that spends its outputs, could not be marked conflicting, it is left creating for a later pass", hash.String())
	}

	if err := finalizeDetached(ctx, logger, s, tx, attempt, lease); err != nil {
		releaseSpendLease(ctx, logger, s, hash, attempt, lease)

		// Another actor's finalize of this attempt cleared the creating state, and the record is
		// conflicting all the same.
		if !IsAlreadyFinal(err) {
			// A finalize that reached its own bound (rollbackContext) ends in a context error,
			// and the retry predicate refuses an error that holds one, matched by its text too.
			// Such an error is replaced, for the reason the mark branch above gives, so the pass
			// is repeated; its text goes to the log. Every other failure is passed on as it is,
			// because callers read what it says about the record.
			if errors.IsContextError(err) {
				logger.Errorf("RollForwardCreating: tx %s is conflicting and its record could not be completed within the bound of the finalize: %v", hash.String(), err)

				return errors.NewStorageError("RollForwardCreating: tx %s is conflicting and its record could not be completed, it is left creating for a later pass", hash.String())
			}

			return err
		}
	}

	logger.Warnf("RollForwardCreating: the finalize of %s had begun and its transaction can no longer be mined, so the record is completed as conflicting and is not handed off: %v", hash.String(), cause)

	if !taken {
		// The refusal of the re-spend names only the state of a parent today. It is not passed on,
		// only its text: a caller would read a locked parent in it and try again.
		return markEndedConflicting(errors.NewTxConflictingError("RollForwardCreating: tx %s is conflicting, its record is complete and is not handed off (re-spend: %s)", hash.String(), cause.Error()))
	}

	return markEndedConflicting(errors.NewTxConflictingError("RollForwardCreating: tx %s can no longer be mined through an input, its record is complete, conflicting and not handed off", hash.String(), cause))
}

// markConflictingDetached marks the record of hash as conflicting, and every transaction that
// spends its outputs (MarkConflictingRecursively). It runs under rollbackContext, as the finalize
// after it does.
func markConflictingDetached(ctx context.Context, s creatingFinisher, hash *chainhash.Hash) error {
	mCtx, cancel := rollbackContext(ctx, s)
	defer cancel()

	_, marked, err := MarkConflictingRecursively(mCtx, s, []chainhash.Hash{*hash})
	if publisher, ok := s.(CreatingConflictEvictorProvider); ok {
		if evict := publisher.CreatingConflictEvictor(); evict != nil {
			evict(marked)
		}
	}

	return err
}

// leaseRefused reads the record after its spend lease was refused and returns the roll-forward's
// result: an error for a record that is rolling back, owned by another attempt, absent or still
// creating, and the spends of the transaction for a record that is final.
func leaseRefused(ctx context.Context, s creatingFinisher, tx *bt.Tx, attempt []byte) ([]*Spend, bool, error) {
	hash := tx.TxIDChainHash()

	current := &meta.Data{}
	if err := s.GetMeta(ctx, hash, current); err != nil {
		return nil, false, err
	}

	// The three refusals are storage errors: each state ends by itself, and none is a verdict on the
	// transaction.
	switch {
	case current.RollingBack:
		return nil, false, errors.NewStorageError("RollForwardCreating: tx %s is rolling back; retry after it completes", hash.String())
	case current.Creating && !bytes.Equal(current.Attempt, attempt):
		return nil, false, errors.NewStorageError("RollForwardCreating: tx %s is creating under another attempt; retry", hash.String())
	case current.Creating:
		return nil, false, errors.NewStorageError("RollForwardCreating: the spend lease of %s was refused although the record is creating; retry", hash.String())
	}

	// The inputs of a final record are spent. Their spends are returned for the caller's hand-off;
	// a transaction they cannot be built from returns none, which is not a failure of a record
	// that is already complete.
	spends, _ := inputSpends(tx)

	return spends, false, nil
}

// unspendWithRetry reverses spends with up to 3 attempts and exponential backoff,
// ported from the validator's reverseSpends. The backoff aborts early when ctx
// is cancelled.
func unspendWithRetry(ctx context.Context, logger ulogger.Logger, s SpendReverser, spends []*Spend) error {
	for retries := uint(0); retries < 3; retries++ {
		if errReset := s.Unspend(ctx, spends); errReset != nil {
			if retries < 2 {
				backoff := time.Duration(1<<retries) * unspendRetryBackoffBase
				logger.Errorf("error resetting utxos, retrying in %s: %v", backoff.String(), errReset)

				timer := time.NewTimer(backoff)
				select {
				case <-ctx.Done():
					timer.Stop()
					return errors.NewProcessingError("error resetting utxos, context cancelled during retry backoff", errors.Join(errReset, ctx.Err()))
				case <-timer.C:
				}
			} else {
				return errors.NewProcessingError("error resetting utxos", errReset)
			}
		} else {
			break
		}
	}

	return nil
}

// transactionFinalizer is the store subset finalizeWithRetry needs.
type transactionFinalizer interface {
	FinalizeTransaction(ctx context.Context, tx *bt.Tx, attempt, lease []byte) error
}

// finalizeWithRetry finalizes tx with up to 3 attempts and the same exponential backoff
// as unspendWithRetry. The backoff aborts early when ctx is cancelled. A repeat is safe: the
// store records the lease of the caller whose write clears the creating state, so a try that
// finds the record final returns nil when an earlier try of this caller did it, and an error for
// which IsAlreadyFinal is true when another actor did.
func finalizeWithRetry(ctx context.Context, logger ulogger.Logger, s transactionFinalizer, tx *bt.Tx, attempt, lease []byte) error {
	var finErr error

	for retries := uint(0); retries < 3; retries++ {
		tryErr := s.FinalizeTransaction(ctx, tx, attempt, lease)
		if tryErr == nil || IsAlreadyFinal(tryErr) || errors.Is(tryErr, errors.ErrTxNotFound) {
			// A record that is final, gone, rolling back or under another attempt is an answer:
			// a repeat would get the same one.
			return tryErr
		}

		finErr = tryErr

		if retries < 2 {
			backoff := time.Duration(1<<retries) * unspendRetryBackoffBase
			logger.Errorf("error finalizing %s, retrying in %s: %v", tx.TxIDChainHash().String(), backoff.String(), finErr)

			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return errors.NewProcessingError("error finalizing, context cancelled during retry backoff", errors.Join(finErr, ctx.Err()))
			case <-timer.C:
			}
		}
	}

	return finErr
}
