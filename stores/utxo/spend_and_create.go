package utxo

import (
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

// createLockHeldKey is the error-data key MarkCreateLockHeld sets.
const createLockHeldKey = "createLockHeld"

// MarkCreateLockHeld marks err, a create's ErrTxExists, as the answer of another attempt's hold on
// the creation lock of a multi-record or external create. That record may not exist yet, and is never
// one a list left unfinished, so a combined SpendAndCreate keeps its spends and answers as main did.
func MarkCreateLockHeld(err *errors.Error) *errors.Error {
	if err != nil {
		err.SetData(createLockHeldKey, true)
	}

	return err
}

// IsCreateLockHeld reports whether err, or an error in its chain, carries MarkCreateLockHeld's mark.
func IsCreateLockHeld(err error) bool {
	for cur := err; cur != nil; {
		if te, ok := cur.(*errors.Error); ok && te.GetData(createLockHeldKey) == true {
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

	for cur := err; cur != nil; {
		if te, ok := cur.(*errors.Error); ok && te.GetData(createOutcomeUnknownKey) == true {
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
// behaviour implement these three methods and delegate.
type SequentialStore interface {
	Create(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...CreateOption) (*meta.Data, error)
	Spend(ctx context.Context, tx *bt.Tx, blockHeight uint32, ignoreFlags ...IgnoreFlags) ([]*Spend, error)
	Unspend(ctx context.Context, spends []*Spend, flagAsLocked ...bool) error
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
// Returned spends: nil when the create failed and the rollback succeeded (the
// spends are no longer in effect), or when a record the create found was deleted
// before its finish and the spends were given back; the live spends when the
// create failed with ErrTxExists or an unknown outcome, or the rollback itself failed.
//
// The rollback does not run under ctx, so a ctx that ends during it cannot
// leave it half done. It runs under context.WithoutCancel(ctx), bounded by the
// store's SpendRollbackTimeout (defaultSequentialRollbackTimeout when the store
// names none), with the same three attempts, so a dead store still cannot hold
// the caller past that bound.
func SequentialSpendAndCreate(ctx context.Context, logger ulogger.Logger, s SequentialStore,
	tx *bt.Tx, blockHeight uint32, opts ...CreateOption) (*meta.Data, []*Spend, error) {
	options, err := ParseCreateOptions(opts...)
	if err != nil {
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

	var (
		spends []*Spend
		// proposal is whether spender is a proposal that gives way to the first input's slot
		// position (AdoptedLanePosition): one taken here, or one a caller took and marked. A pinned
		// position, the seeder's, a coinbase's or block assembly's re-create, stays as it is.
		proposal = taken != lane.None || (options.ProposedLanePosition && options.LanePosition != lane.None)
		// adoptedAway is whether the create carries another validator's position in place of taken,
		// which then burns, by the create's outcome, and never goes back.
		adoptedAway bool
		// proposed is the position the spends carried into fresh slots, before any adoption.
		proposed uint64
		// moves are the slots that name the transaction at a position other than the one its create
		// carries, which the create records as owed; nil with no race.
		moves []SlotLaneRewrite
		// spentWithLane is whether the spends carried the spender's position into the parents'
		// slots. A refused spend of that kind may still have written a slot on a parent it spent
		// before the refusal, so it returns its position only when every input was refused before
		// its write (LaneSpendWroteNothing).
		spentWithLane bool
	)

	if !options.CreateOnly {
		if laneSpender, ok := s.(LaneSpender); ok && spender != lane.None {
			spentWithLane = true
			spends, err = laneSpender.SpendWithLanePosition(ctx, tx, blockHeight, spender, options.IgnoreFlags)
		} else {
			spends, err = s.Spend(ctx, tx, blockHeight, options.IgnoreFlags)
		}
		if err != nil {
			if taken != lane.None {
				// The spend half failed, so the create never ran and its outcome is known even
				// when the spend's was not.
				reason := LaneBurnReason(err, spends)
				if reason == LaneBurnOutcomeUnknown {
					reason = LaneBurnError
				}

				taker.BurnLanePosition(options.Caller, reason)

				// A refused plain spend wrote nothing that carries the position, so it goes back. A
				// refused lane spend goes back only when every input was refused before its write,
				// as a double spend of one output is. Otherwise it keeps the position burned: on
				// Aerospike a parent spent before the refusal keeps the position in its slot when
				// the rollback is skipped or fails, and a later spend of that output by the same
				// spender writes nothing, so a reuse would leave the slot naming another transaction.
				if RefusedSpend(err, spends) && (!spentWithLane || LaneSpendWroteNothing(spends)) {
					taker.ReturnLanePosition(taken, LaneReturnSpendRejected, true)
				}
			}

			return nil, spends, err
		}

		fillSpendLanes(spends, parentLanes)

		if options.SpendOnly {
			// A spend-only call names the position of a record already written, which a slot another
			// validator spent first must follow.
			if spentWithLane {
				if followErr := FollowRecordLanePosition(ctx, s, spends, spender); followErr != nil {
					logger.Warnf("[SpendAndCreate][%s] slot lane positions not moved to the record's: %v", tx.TxIDChainHash(), followErr)
				}
			}

			return nil, spends, nil
		}

		// Two validators of one transaction converge on the first input's slot position. With no
		// race no spend was a repeat and this does nothing.
		if spentWithLane && proposal {
			proposed = spender

			if position := adoptLanePosition(spends, spender, options.Caller); position != spender {
				adoptedAway = taken != lane.None
				spender = position
				opts = WithTakenLanePosition(opts, position)
			}

			// The create records the slots it leaves to move on its own record, so a pod that dies
			// before it moves them leaves the debt where a later validation or the pruner finds it.
			if moves = AppendSlotLaneRewrites(nil, spends, proposed, spender); len(moves) > 0 {
				opts = append(opts[:len(opts):len(opts)], WithSlotMovesOwed(SlotMoveInputs(moves)))
			}
		}

		// The child's copy of its parents' lane positions, from what its spends answered, when the
		// caller brought none: the bulk paths spend parents they never read. A spend that carried no
		// spender position asked for none, so lane positions off changes nothing here.
		if spender != lane.None && options.ParentLanePositions == nil {
			if parents := SpendLanePositions(tx, spends); parents != nil {
				opts = append(opts[:len(opts):len(opts)], WithParentLanePositions(parents))
			}
		}

		// crash-consistency seam: parents spent, child record not yet created.
		// Inside the spend branch so create-only calls never fire it.
		failpoint.Inject(failpoint.UTXOSpendBeforeCreate)
	}

	md, err := s.Create(ctx, tx, blockHeight, opts...)
	if err != nil {
		if taken != lane.None {
			taker.BurnLanePosition(options.Caller, LaneBurnReason(err, nil))

			// Only the store knows whether its failed Create wrote the position; it says so by
			// marking the error. A position this call's spends carried into the parents' slots is
			// never returned, whether it was adopted away or kept: a fresh slot holds it until the
			// slots follow the record, and for good if that move fails, so a reuse would leave the
			// slot naming another transaction.
			taker.ReturnLanePosition(taken, LaneReturnExists, !spentWithLane && errors.Is(err, errors.ErrTxExists) && LanePositionUnwritten(err))
		}

		if errors.Is(err, errors.ErrTxExists) {
			// A record that exists keeps its position, and this call's slots follow it. The read
			// runs only here, on a create that found its record, never on one that wrote it. A
			// failure is counted by the store and leaves the answer ErrTxExists.
			if spentWithLane && proposal {
				txid := CreatedTxID(tx, options)
				if keepErr := keepRecordLanePosition(ctx, s, &txid, spends, proposed, spender, options.Caller); keepErr != nil {
					logger.Warnf("[SpendAndCreate][%s] slot lane positions not moved to the existing record's: %v", txid, keepErr)
				}
			}

			// The record exists and this call's spends of every input have landed, so the
			// transaction is whole: a record an above-checkpoint list left unfinished is finished
			// here, one a settle or a release marked is reported as existing with ErrTxConflicting
			// inside, and one that cannot be finished is not reported as existing. An answer from
			// another attempt's creation lock names no record of that kind, so nothing is finished.
			if IsCreateLockHeld(err) {
				return nil, spends, err
			}

			if reversed, finishErr := finishFoundRecord(ctx, s, tx, blockHeight, options); finishErr != nil {
				if reversed {
					return nil, nil, finishErr
				}

				return nil, spends, finishErr
			}

			// the tx already exists; leave the spends in place for the caller to decide
			return nil, spends, err
		}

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

	if adoptedAway {
		taker.BurnLanePosition(options.Caller, LaneBurnAdopted)
	}

	// The slots that name the transaction at another position follow the record just written, which
	// lists them as owed until they land. It runs after the create, so it never holds the create or
	// spends time the create needed; it still runs within the caller's remaining deadline. A slot it
	// misses stays owed on the record, and the store counts it failed.
	if len(moves) > 0 {
		txid := CreatedTxID(tx, options)
		if moveErr := repaySlotLaneMoves(ctx, s, &txid, spender, moves); moveErr != nil {
			logger.Warnf("[SpendAndCreate][%s] slot lane positions not all moved to the record's: %v", txid, moveErr)
		}
	}

	return md, spends, nil
}

// finishFoundRecord finishes the record a combined SpendAndCreate found existing once its own
// spends landed, when the store writes unfinished records. The store decides from the record itself
// whether it is one it left unfinished. A create-only call made no spends and finishes nothing. When
// the finish fails, a record a release deleted after the create found it has this call's spends
// given back (ReverseMissing), as a list does for a transaction a release deleted; reversed reports that. Each
// runs under context.WithoutCancel(ctx), bounded as the rollback is (rollbackBound), so a caller that
// ends between the create and the finish cannot leave its spends naming no record.
func finishFoundRecord(ctx context.Context, s SequentialStore, tx *bt.Tx, blockHeight uint32, options *CreateOptions) (reversed bool, err error) {
	if options.CreateOnly {
		return false, nil
	}

	w, ok := s.(UnfinishedListWriter)
	if !ok {
		return false, nil
	}

	txid := tx.TxIDChainHash()
	if options.TxID != nil {
		txid = options.TxID
	}

	// A call the client refused for a connection permit sent nothing, so the store may send it again
	// (WithPermitRetryUntil). The finish and the probe after it share one budget for those repeats: the
	// permit wait of one of the store's own batch calls, which the spend and the create of this call
	// could each already take. The budget limits when a repeat may start; each send, the first and the
	// last repeat included, waits for its permit under its own policy, so a repeat started just before
	// the budget ends can wait one more permit wait past it.
	permitUntil := time.Now().Add(permitRetryBudget(s))

	finishCtx, cancel := context.WithTimeout(WithPermitRetryUntil(context.WithoutCancel(ctx), permitUntil), rollbackBound(s))
	defer cancel()

	if err := w.FinishFoundUnfinished(finishCtx, tx, *txid); err != nil {
		// A settle or a release marked the record and has not finished. The answer stays ErrTxExists,
		// carrying ErrTxConflicting, so a list carries the release on and writes tx again
		// (spendAndCreateFound), as the validator does from its own read (releaseFencedRecord).
		if errors.Is(err, errors.ErrTxConflicting) {
			return false, errors.NewTxExistsError("SpendAndCreate: %s exists, marked by a settle or a release that has not finished", txid, err)
		}

		// A finish that timed out says no more than ErrTxNotFound whether a release deleted the
		// record meanwhile, so every failure probes for it (ReverseMissing does) before it returns,
		// under a bound of its own, as the finish may have used all of its own.
		reverseCtx, cancelReverse := context.WithTimeout(WithPermitRetryUntil(context.WithoutCancel(ctx), permitUntil), rollbackBound(s))
		defer cancelReverse()

		reversed, reverseErr := w.ReverseMissing(reverseCtx, tx, *txid, blockHeight)
		if reverseErr != nil {
			w.ReportUncheckedReleases([]chainhash.Hash{*txid})

			return false, errors.NewProcessingError("SpendAndCreate: %s could not be finished, and checking for its release or giving back its spends failed: %v", txid, err, reverseErr)
		}

		if reversed {
			return true, errors.NewProcessingError("SpendAndCreate: %s was deleted before it was finished, and its spends were given back", txid, err)
		}

		return false, errors.NewProcessingError("SpendAndCreate: %s exists unfinished and could not be finished", txid, err)
	}

	return false, nil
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

// unspendDetached runs unspendWithRetry under a context that ignores ctx's
// cancellation and deadline and carries the rollback's own bound instead.
func unspendDetached(ctx context.Context, logger ulogger.Logger, s SequentialStore, spends []*Spend) error {
	rbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackBound(s))
	defer cancel()

	return unspendWithRetry(rbCtx, logger, s, spends)
}

// permitRetryKey is the context key of WithPermitRetryUntil.
type permitRetryKey struct{}

// WithPermitRetryUntil returns ctx carrying until, the time after which a store sends no call again
// that its client refused for a connection permit, even when ctx's own deadline is later.
func WithPermitRetryUntil(ctx context.Context, until time.Time) context.Context {
	return context.WithValue(ctx, permitRetryKey{}, until)
}

// PermitRetryUntil is the time WithPermitRetryUntil put on ctx, and whether it put one.
func PermitRetryUntil(ctx context.Context) (time.Time, bool) {
	until, ok := ctx.Value(permitRetryKey{}).(time.Time)

	return until, ok
}

// WithPermitRetryBudget is WithPermitRetryUntil at s's PermitRetryBudget from now, found through any
// wrapper (As). A caller that holds a transaction's lock for its call, as the validator does for a
// settle or a release, then starts no repeat of a call refused for a connection permit once that
// budget has passed. Each send waits for its permit under its own policy, so the last repeat can wait
// one permit wait past the budget. A store with no budget sends nothing again.
func WithPermitRetryBudget(ctx context.Context, s Store) context.Context {
	var budget time.Duration

	if b, ok := As[permitRetryBounded](s); ok {
		budget = max(b.PermitRetryBudget(), 0)
	}

	return WithPermitRetryUntil(ctx, time.Now().Add(budget))
}

// permitRetryBounded is a store that says for how long a combined SpendAndCreate's finish of a found
// record may go on starting repeats of a call refused for a connection permit.
type permitRetryBounded interface {
	PermitRetryBudget() time.Duration
}

// permitRetryBudget is s's PermitRetryBudget, or 0, no retry, for a store that has none.
func permitRetryBudget(s any) time.Duration {
	if b, ok := s.(permitRetryBounded); ok {
		return max(b.PermitRetryBudget(), 0)
	}

	return 0
}

// rollbackBound is the store's SpendRollbackTimeout, or defaultSequentialRollbackTimeout when the store
// names none.
func rollbackBound(s any) time.Duration {
	if b, ok := s.(spendRollbackBounded); ok && b.SpendRollbackTimeout() > 0 {
		return b.SpendRollbackTimeout()
	}

	return defaultSequentialRollbackTimeout
}

// unspendWithRetry reverses spends with up to 3 attempts and exponential backoff,
// ported from the validator's reverseSpends. The backoff aborts early when ctx
// is cancelled.
func unspendWithRetry(ctx context.Context, logger ulogger.Logger, s SequentialStore, spends []*Spend) error {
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
