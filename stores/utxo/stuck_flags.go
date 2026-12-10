package utxo

import (
	"context"
	"fmt"
	"runtime/debug"
	"slices"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Clearing a stuck locked or creating flag without the mined write (lanes design, "Stuck locked and
// creating flags"). Today the mined write clears both flags on every record of every mined
// transaction, and is the backstop when the path that normally clears one fails: the unlock after
// block assembly takes a transaction, the end of a multi-record create, quick validation's unlock.
// The lanes design drops the mined write at utxostore_laneMigration lanes, which this build refuses.
// teranode-cli clear-stuck-flags calls CheckAndClearStuckFlags, and so does RefusedSpendCheck, which
// the validator and block validation run on a spend the store refused for a stuck flag.
//
// The rule: clear only when the transaction is mined on the main chain, no process holds its
// creation lock, and its record is not that of a create-first attempt that has not ended. Nothing
// is cleared before the transaction is mined, which is today's behaviour.

// Flags a record can be stuck with.
const (
	// StuckFlagLocked is the locked flag: this node's own mempool and legacy-relay spends are refused.
	StuckFlagLocked = "locked"
	// StuckFlagCreating is the creating flag (Aerospike only): every spend is refused.
	StuckFlagCreating = "creating"
)

// Reasons a check refuses to clear, as metric labels and in the teranode-cli report.
const (
	// StuckFlagNotMined: the transaction is not mined on the main chain.
	StuckFlagNotMined = "not_mined"
	// StuckFlagCreationLockHeld: a process holds the transaction's creation lock, so its create may
	// still be running.
	StuckFlagCreationLockHeld = "creation_lock_held"
	// StuckFlagConflictLockHeld: a conflict resolution owns the lock (the SQL store's conflict_owner),
	// so it may still be working under it; block assembly's replay of a resolution that died
	// (replayConflictIntent) finishes or rolls it back, and either releases the lock.
	StuckFlagConflictLockHeld = "conflict_lock_held"
	// StuckFlagCreateFirst: the master is the record of a create-first attempt that has not ended. Its
	// inputs may be unspent, so its creating flag is what keeps its outputs from being spent. The
	// roll-forward, the creating sweep and the mined write complete or undo the attempt.
	StuckFlagCreateFirst = "create_first"
	// StuckFlagNoPosition: the rows judge, and the transaction has no lane position.
	StuckFlagNoPosition = "no_position"
	// StuckFlagNotReady: the rows judge, and the process's lane index has not loaded the chain yet.
	StuckFlagNotReady = "not_ready"
	// StuckFlagNotLoaded: the rows judge, and a row the lane index spilled past its budget is not in
	// memory (its read queued or failed), so the index cannot judge the transaction.
	StuckFlagNotLoaded = "not_loaded"
	// StuckFlagNotFound: the transaction's master record does not exist.
	StuckFlagNotFound = "not_found"
	// StuckFlagChanged: every attempt's store reported a record changed since its read (StuckFlagsChangedError).
	StuckFlagChanged = "changed"
	// StuckFlagCheckOnly: the check would clear, but the caller asked to clear nothing.
	StuckFlagCheckOnly = "check_only"
)

// Warnings the check reports without refusing the clear.
const (
	// StuckFlagMissingPage: a page record the master counts does not exist. It stays missing, as
	// today, and a spend of its outputs fails as not found.
	StuckFlagMissingPage = "missing_page"
	// StuckFlagMissingRawData: the transaction is stored externally and the blob store holds neither
	// its transaction nor its outputs file.
	StuckFlagMissingRawData = "missing_raw_data"
)

// Bases a judge decides on.
const (
	// StuckFlagBasisBlockIDs: the record's mined block list, judged against the main chain, at off and
	// shadow, as today's code judges it.
	StuckFlagBasisBlockIDs = "block_ids"
	// StuckFlagBasisRows: the lane rows of the main chain, at rows and lanes.
	StuckFlagBasisRows = "rows"
)

// stuckFlagMaxAttempts bounds how often a clear is tried again after the store reports a record
// changed since the read the decision used.
const stuckFlagMaxAttempts = 3

// StuckFlagsChangedError is returned by StuckFlagClearer.ClearStuckFlags when record Index changed
// between the read the decision used and its clear. Records cleared before it stay cleared. The caller
// reads and judges again. It is a type of its own, not a teranode error code, so no other failure
// matches it.
type StuckFlagsChangedError struct {
	TxHash chainhash.Hash
	Index  uint32
}

func (e *StuckFlagsChangedError) Error() string {
	return fmt.Sprintf("record %d of %s changed between the stuck-flag check and its clear", e.Index, e.TxHash.String())
}

// StuckFlagRecord is one record of a transaction: the master (Index 0) or a page.
type StuckFlagRecord struct {
	Index    uint32
	Locked   bool
	Creating bool
	// Missing is a page the master counts that does not exist.
	Missing bool
	// Version is the record's generation on Aerospike, which its clear expects unchanged.
	Version uint32
}

// Kind is the record's kind for metrics: master or page.
func (r StuckFlagRecord) Kind() string {
	if r.Index == 0 {
		return "master"
	}

	return "page"
}

// Stuck reports whether the record has either flag.
func (r StuckFlagRecord) Stuck() bool { return !r.Missing && (r.Locked || r.Creating) }

// StuckFlagState is what a check reads of one transaction.
type StuckFlagState struct {
	TxHash chainhash.Hash
	// Records holds the master first, then each page the master counts, in order.
	Records []StuckFlagRecord
	// BlockIDs is the master's mined block list (off and shadow judge from it).
	BlockIDs []uint32
	// LanePosition is the transaction's own lane position, lane.None when it has none.
	LanePosition uint64
	// CreationLockHeld is whether a process holds the transaction's creation lock (Aerospike).
	CreationLockHeld bool
	// ConflictLockHeld is whether a conflict resolution owns the lock (SQL).
	ConflictLockHeld bool
	// RawDataMissing is whether an externally stored transaction has no raw data in the blob store.
	RawDataMissing bool
	// CreateFirst is whether the master is the record of a create-first attempt that has not ended:
	// creating with an attempt token, or rolling back (Aerospike).
	CreateFirst bool
}

// Stuck reports whether any record has either flag.
func (s *StuckFlagState) Stuck() bool {
	for _, r := range s.Records {
		if r.Stuck() {
			return true
		}
	}

	return false
}

// StuckRecords returns the records that have a flag; none for a nil state.
func (s *StuckFlagState) StuckRecords() []StuckFlagRecord {
	if s == nil {
		return nil
	}

	var records []StuckFlagRecord

	for _, r := range s.Records {
		if r.Stuck() {
			records = append(records, r)
		}
	}

	return records
}

// Warnings lists what the check reports without refusing the clear; a nil state has none.
func (s *StuckFlagState) Warnings() []string {
	if s == nil {
		return nil
	}

	var warnings []string

	for _, r := range s.Records {
		if r.Missing {
			warnings = append(warnings, StuckFlagMissingPage)

			break
		}
	}

	if s.RawDataMissing {
		warnings = append(warnings, StuckFlagMissingRawData)
	}

	return warnings
}

// StuckFlagRefusal is the error a StuckFlagDecision returns to refuse a clear, naming why.
type StuckFlagRefusal struct {
	Reason string
}

func (r *StuckFlagRefusal) Error() string { return "stuck flags not cleared: " + r.Reason }

// StuckFlagDecision judges a state read by ClearStuckFlags: nil to clear it, a *StuckFlagRefusal to
// refuse, any other error to fail.
type StuckFlagDecision func(ctx context.Context, state *StuckFlagState) error

// StuckFlagClearer is the optional store method behind CheckAndClearStuckFlags. Reach it with As, so a
// wrapper does not hide it.
type StuckFlagClearer interface {
	// ReadStuckFlags reads the transaction's flags and what the check needs, and changes nothing. A
	// transaction with no master record returns ErrTxNotFound.
	ReadStuckFlags(ctx context.Context, hash chainhash.Hash) (*StuckFlagState, error)
	// ClearStuckFlags reads as ReadStuckFlags does, asks decide, and on nil clears both flags on every
	// record that has one: pages first, then the master. A store that finds a record changed since the
	// read decide judged returns *StuckFlagsChangedError, and the caller reads again. How each store
	// keeps its writes to the state decide judged is described in its implementation.
	// It returns the state decide judged and the records it cleared, with their flags as they were.
	// decide's refusal is returned as it is.
	ClearStuckFlags(ctx context.Context, hash chainhash.Hash, decide StuckFlagDecision) (*StuckFlagState, []StuckFlagRecord, error)
}

// StuckFlagJudge decides whether a transaction is mined on the main chain.
type StuckFlagJudge interface {
	// MinedOnMainChain reports whether the transaction state describes is mined on the main chain;
	// when it is not, reason names why (StuckFlagNotMined, StuckFlagNoPosition, StuckFlagNotReady,
	// StuckFlagNotLoaded).
	MinedOnMainChain(ctx context.Context, state *StuckFlagState) (mined bool, reason string, err error)
	// Basis names what the judge decides on (StuckFlagBasisBlockIDs or StuckFlagBasisRows).
	Basis() string
}

// ChainChecker is the part of the blockchain client the block-ID judge reads.
type ChainChecker interface {
	CheckBlockIsInCurrentChain(ctx context.Context, blockIDs []uint32) (bool, error)
}

// LaneRowLookup answers whether a lane position is mined on the main chain from the process's lane
// index (lanereader.Reader.MinedOnMainChain).
type LaneRowLookup interface {
	MinedOnMainChain(pos uint64) (mined bool, reason string)
}

// BlockIDJudge judges from the record's mined block list, at off and shadow: mined on the main chain
// when the main chain holds one of the listed blocks. Block ID 0 is passed on like any other: on a
// record the seeder imported it stands in for the block the snapshot was taken at, so that record is
// mined, as the lane rows' seeded rows also say. The validator's grace for a transaction whose
// parents are all gone drops ID 0 instead (nonGenesisBlockIDs), because there it would have to prove
// the record's own spends, which a seeded record never had.
type BlockIDJudge struct {
	Chain ChainChecker
}

// MinedOnMainChain implements StuckFlagJudge.
func (j BlockIDJudge) MinedOnMainChain(ctx context.Context, state *StuckFlagState) (bool, string, error) {
	if len(state.BlockIDs) == 0 {
		return false, StuckFlagNotMined, nil
	}

	onChain, err := j.Chain.CheckBlockIsInCurrentChain(ctx, state.BlockIDs)
	if err != nil {
		return false, "", errors.NewServiceError("[StuckFlags][%s] checking the block list against the main chain", state.TxHash.String(), err)
	}

	if !onChain {
		return false, StuckFlagNotMined, nil
	}

	return true, "", nil
}

// Basis implements StuckFlagJudge.
func (j BlockIDJudge) Basis() string { return StuckFlagBasisBlockIDs }

// RowJudge judges from the lane rows of the main chain, at rows and lanes, by the transaction's own
// lane position.
type RowJudge struct {
	Rows LaneRowLookup
}

// MinedOnMainChain implements StuckFlagJudge.
func (j RowJudge) MinedOnMainChain(_ context.Context, state *StuckFlagState) (bool, string, error) {
	if j.Rows == nil {
		return false, StuckFlagNotReady, nil
	}

	mined, reason := j.Rows.MinedOnMainChain(state.LanePosition)

	return mined, reason, nil
}

// Basis implements StuckFlagJudge.
func (j RowJudge) Basis() string { return StuckFlagBasisRows }

// NewStuckFlagJudge returns the judge for the lane migration step: the block-ID judge at off and
// shadow, the rows judge at rows and lanes.
func NewStuckFlagJudge(step settings.LaneMigration, chain ChainChecker, rows LaneRowLookup) StuckFlagJudge {
	switch step {
	case settings.LaneMigrationRows, settings.LaneMigrationLanes:
		return RowJudge{Rows: rows}
	default:
		return BlockIDJudge{Chain: chain}
	}
}

// StuckFlagOptions are a check's options.
type StuckFlagOptions struct {
	// Caller names who runs the check, as a metric label: cli, validator, legacy, block_validation,
	// subtree_validation.
	Caller string
	// CheckOnly judges and reports but clears nothing; a clear it would make is refused as
	// StuckFlagCheckOnly and counted would_clear.
	CheckOnly bool
}

// StuckFlagResult is what a check found and did.
type StuckFlagResult struct {
	// State is the last non-nil state a store attempt returned: nil when none returned one, as when the
	// first read finds no transaction, and kept from an earlier attempt when a retry finds it gone.
	State *StuckFlagState
	// Cleared is the records whose flags were cleared, with their flags as they were.
	Cleared []StuckFlagRecord
	// Refusal names why nothing (more) was cleared, "" when the check cleared every flag or found none.
	Refusal string
	// StillSet is the records whose flags a refusal left set, without those the last attempt cleared;
	// nil when nothing was refused or the transaction was not found.
	StillSet []StuckFlagRecord
	// Warnings is what the check reports without refusing the clear.
	Warnings []string
}

// CheckAndClearStuckFlags clears the stuck locked and creating flags of one transaction when it is
// mined on the main chain, judged by judge, and no process holds its creation lock. It returns a
// result naming what it cleared or why it refused, and an error only when the check itself failed. A
// StuckFlagsChangedError from the store makes it read and judge again, up to stuckFlagMaxAttempts
// times. Each flag of each record it clears, refuses or would clear is counted in
// teranode_utxo_stuck_flags_total.
func CheckAndClearStuckFlags(ctx context.Context, store Store, judge StuckFlagJudge, hash chainhash.Hash, opts StuckFlagOptions) (*StuckFlagResult, error) {
	initStuckFlagMetrics()

	clearer, ok := As[StuckFlagClearer](store)
	if !ok {
		return nil, errors.NewProcessingError("[StuckFlags][%s] this UTXO store cannot clear stuck flags", hash.String())
	}

	decide := func(ctx context.Context, state *StuckFlagState) error {
		if !state.Stuck() {
			return nil
		}

		if state.CreationLockHeld {
			return &StuckFlagRefusal{Reason: StuckFlagCreationLockHeld}
		}

		if state.ConflictLockHeld {
			return &StuckFlagRefusal{Reason: StuckFlagConflictLockHeld}
		}

		if state.CreateFirst {
			return &StuckFlagRefusal{Reason: StuckFlagCreateFirst}
		}

		mined, reason, err := judge.MinedOnMainChain(ctx, state)
		if err != nil {
			return err
		}

		if !mined {
			return &StuckFlagRefusal{Reason: reason}
		}

		if opts.CheckOnly {
			return &StuckFlagRefusal{Reason: StuckFlagCheckOnly}
		}

		return nil
	}

	result := &StuckFlagResult{}

	for attempt := 1; ; attempt++ {
		var (
			state   *StuckFlagState
			cleared []StuckFlagRecord
			err     error
		)

		if opts.CheckOnly {
			state, err = clearer.ReadStuckFlags(ctx, hash)
			if err == nil {
				err = decide(ctx, state)
			}
		} else {
			state, cleared, err = clearer.ClearStuckFlags(ctx, hash, decide)
		}

		if state != nil {
			result.State = state
		}

		result.Cleared = append(result.Cleared, cleared...)
		countStuckFlags(stuckFlagOutcomeCleared, cleared, opts.Caller, judge.Basis())

		var refusal *StuckFlagRefusal

		switch {
		case err == nil:
			result.Warnings = result.State.Warnings()
			countStuckFlagWarnings(result.Warnings, opts.Caller)

			return result, nil
		case errors.Is(err, errors.ErrTxNotFound):
			result.Refusal = StuckFlagNotFound
			countStuckFlagRefusal(StuckFlagNotFound, opts.Caller)

			return result, nil
		case errors.As(err, &refusal):
			result.Refusal = refusal.Reason
			result.Warnings = result.State.Warnings()
			countStuckFlagWarnings(result.Warnings, opts.Caller)

			outcome := stuckFlagOutcomeRefused
			if refusal.Reason == StuckFlagCheckOnly {
				outcome = stuckFlagOutcomeWouldClear
			}

			result.StillSet = result.State.StuckRecords()
			countStuckFlags(outcome, result.StillSet, opts.Caller, refusal.Reason)

			return result, nil
		case errors.As(err, new(*StuckFlagsChangedError)):
			if attempt < stuckFlagMaxAttempts {
				continue
			}

			result.Refusal = StuckFlagChanged
			if result.State != nil {
				result.Warnings = result.State.Warnings()
				countStuckFlagWarnings(result.Warnings, opts.Caller)
				// The state is this attempt's read, from before its writes: the records it cleared are
				// counted cleared above, not refused here too.
				result.StillSet = withoutRecords(result.State.StuckRecords(), cleared)
				countStuckFlags(stuckFlagOutcomeRefused, result.StillSet, opts.Caller, StuckFlagChanged)
			}

			return result, nil
		default:
			return result, err
		}
	}
}

// RefusedSpendParents returns the parents of the spends the store refused for a stuck flag
// (TX_LOCKED or TX_CREATING), each once, in the order of the spends. It reads each spend's own
// top-level code, as the validator's spendConflicts does, because the stores join the failed spends'
// errors into the first one's chain, so errors.Is on one spend's error also matches the inputs after it.
func RefusedSpendParents(spends []*Spend) []chainhash.Hash {
	var (
		parents []chainhash.Hash
		seen    map[chainhash.Hash]struct{}
	)

	for _, s := range spends {
		if s == nil || s.TxID == nil || s.Err == nil {
			continue
		}

		var spendErr *errors.Error
		if !errors.As(s.Err, &spendErr) {
			continue
		}

		if code := spendErr.Code(); code != errors.ERR_TX_LOCKED && code != errors.ERR_TX_CREATING {
			continue
		}

		if _, ok := seen[*s.TxID]; ok {
			continue
		}

		if seen == nil {
			seen = make(map[chainhash.Hash]struct{})
		}

		seen[*s.TxID] = struct{}{}
		parents = append(parents, *s.TxID)
	}

	return parents
}

// RefusedSpendCheck runs the check-and-clear on the parents of a spend the store refused, for the
// validator and block validation. Subtree validation has no check of its own: the transactions it
// sends the validator are checked there. What it does follows the utxostore_laneMigration step:
//   - off (or an unknown value): nothing, and nothing is read;
//   - shadow and rows: a check-only run, which writes nothing and counts would_clear for a stuck
//     flag the clear would take off, because the mined write still runs and clears a mined
//     transaction's flags itself;
//   - lanes: a check that clears, after which the caller retries the spend once.
type RefusedSpendCheck struct {
	// Recent, when set, limits each parent to one check a window.
	Recent *RecentStuckFlagChecks
	// Timeout bounds Check; zero means RefusedSpendCheckTimeout.
	Timeout time.Duration
	Store   Store
	Step    settings.LaneMigration
	// Judge decides whether a parent is mined on the main chain; NewStuckFlagJudge gives the one for
	// Step. A nil judge checks nothing.
	Judge StuckFlagJudge
	// Caller is the metric's caller label.
	Caller string
}

// NewRefusedSpendCheck builds the check for step. At off (or an unknown value) it has no judge and
// checks nothing. At shadow it judges from the block IDs through chain, and checks nothing when chain
// is nil. At rows and lanes it judges from rows, the process's lane index.
func NewRefusedSpendCheck(store Store, step settings.LaneMigration, chain ChainChecker, rows LaneRowLookup, caller string) RefusedSpendCheck {
	check := RefusedSpendCheck{Store: store, Caller: caller}

	if !step.Stamps() {
		return check
	}

	check.Step = step

	if step == settings.LaneMigrationShadow && chain == nil {
		return check
	}

	check.Judge = NewStuckFlagJudge(step, chain, rows)

	return check
}

// Clears reports whether the step clears flags (lanes), so a caller retries the spend after Check.
func (c RefusedSpendCheck) Clears() bool { return c.Step == settings.LaneMigrationLanes }

// Active reports whether the step runs a check at all: shadow, rows or lanes.
func (c RefusedSpendCheck) Active() bool { return c.Step.Stamps() }

// Check runs the check on each parent and reports whether the caller should retry the spend: only at
// lanes, and only when every parent's check finished with nothing left stuck (cleared, or found
// clear). A refusal, a failed check or a store with no clear makes it return false, and the caller
// keeps the spend's own error. It logs what it could not do and never returns an error, so a check
// never changes the verdict the spend already has.
func (c RefusedSpendCheck) Check(ctx context.Context, logger interface{ Warnf(string, ...interface{}) }, parents []chainhash.Hash) bool {
	retry, _ := c.CheckParents(ctx, logger, parents)

	return retry
}

// CheckParents is Check, and also reports how many of parents, from the first, it reached: a check
// that runs out of time stops before the rest, and one that cannot run reaches none.
func (c RefusedSpendCheck) CheckParents(ctx context.Context, logger interface{ Warnf(string, ...interface{}) }, parents []chainhash.Hash) (retry bool, reached int) {
	free, reached := c.CheckEach(ctx, logger, parents)
	if !c.Clears() || len(free) == 0 || reached < len(parents) {
		return false, reached
	}

	for _, ok := range free {
		if !ok {
			return false, reached
		}
	}

	return true, reached
}

// CheckEach checks parents in order and reports, for each parent it reached, whether its check
// ended with nothing left stuck. It reaches none when the step is inactive, there is no judge, or
// the store cannot clear. When ctx is done before a parent, it stops there, and the parents it
// finished keep their answers; when its bound passes during the last parent, every parent it
// reached is left not free.
func (c RefusedSpendCheck) CheckEach(ctx context.Context, logger interface{ Warnf(string, ...interface{}) }, parents []chainhash.Hash) (free []bool, reached int) {
	if !c.Active() || len(parents) == 0 {
		return nil, 0
	}

	if c.Judge == nil {
		logger.Warnf("[StuckFlags] no way to tell whether a parent is mined, so the %d parents a spend was refused on are not checked (%s)", len(parents), c.Caller)

		return nil, 0
	}

	if _, ok := As[StuckFlagClearer](c.Store); !ok {
		logger.Warnf("[StuckFlags] the store cannot clear stuck flags, so the %d parents a spend was refused on are not checked (%s)", len(parents), c.Caller)

		return nil, 0
	}

	timeout := c.Timeout
	if timeout <= 0 {
		timeout = RefusedSpendCheckTimeout
	}

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	free = make([]bool, len(parents))

	for i, parent := range parents {
		if ctx.Err() != nil {
			logger.Warnf("[StuckFlags] stopped before checking %d of the parents a spend was refused on (%s): %v", len(parents)-i, c.Caller, ctx.Err())

			return free[:i], i
		}

		if skipped := c.Recent.claim(parent); skipped != "" {
			// Checked within the window, or being checked now: its answer is not known here.
			initStuckFlagMetrics()
			prometheusStuckFlags.WithLabelValues(stuckFlagOutcomeSkipped, "none", "master", c.Caller, skipped).Inc()

			continue
		}

		// Only a claim needs releasing, and a window allows one claim of a parent at a time, so each
		// window joined to a shared check adds one release, and all of them run when the check ends.
		var release func()
		if c.Recent != nil {
			release = func() { c.Recent.release(parent) }
		}

		res, err := stuckFlagChecksInFlight.do(ctx, parent, !c.Clears(), timeout, func(checkCtx context.Context) (res *StuckFlagResult, err error) {
			defer recoverStuckFlagCheck(logger, parent, c.Caller, &res, &err)

			return CheckAndClearStuckFlags(checkCtx, c.Store, c.Judge, parent, StuckFlagOptions{Caller: c.Caller, CheckOnly: !c.Clears()})
		}, release)

		if err != nil {
			logger.Warnf("[StuckFlags][%s] checking the stuck flags of a parent a spend was refused on (%s): %v", parent.String(), c.Caller, err)

			continue
		}

		if res.Refusal == StuckFlagNotFound {
			logger.Warnf("[StuckFlags][%s] a parent a spend was refused on no longer exists (%s)", parent.String(), c.Caller)
		}

		for _, warning := range res.Warnings {
			logger.Warnf("[StuckFlags][%s] checking a parent a spend was refused on found %s (%s)", parent.String(), warning, c.Caller)
		}

		free[i] = res.Refusal == ""
	}

	// A check that ran past its bound frees nothing, even if its last clear went through.
	if ctx.Err() != nil {
		logger.Warnf("[StuckFlags] the check of the parents a spend was refused on ran past its bound (%s): %v", c.Caller, ctx.Err())

		return make([]bool, len(parents)), len(parents)
	}

	return free, len(parents)
}

// RefusedSpendCheckTimeout bounds how long a refused spend waits on its check. The check of each
// parent runs under its own context with this deadline: a PostgreSQL call (waiting on a row lock
// another process holds, say) stops at it, while an Aerospike call, or a SQLite one waiting on
// another connection's lock, runs on until it ends after the spend has stopped waiting.
const RefusedSpendCheckTimeout = 10 * time.Second

// RecentStuckFlagChecks remembers the parents refused spends' checks ran on, so each parent is
// checked at most once a window, however many of its children are refused, one after another or at
// once. A check reads every record of the parent, which a child refused again and again must not
// make the node repeat. A parent stays claimed while its check runs, however long that takes.
type RecentStuckFlagChecks struct {
	mu        sync.Mutex
	window    time.Duration
	checked   map[chainhash.Hash]*recentStuckFlagCheck
	lastSweep time.Time
	now       func() time.Time
}

// recentStuckFlagCheck is when a parent's check started, and whether it is still running.
type recentStuckFlagCheck struct {
	at      time.Time
	running bool
}

// NewRecentStuckFlagChecks returns a RecentStuckFlagChecks with the given window.
func NewRecentStuckFlagChecks(window time.Duration) *RecentStuckFlagChecks {
	return &RecentStuckFlagChecks{window: window, checked: make(map[chainhash.Hash]*recentStuckFlagCheck), now: time.Now}
}

// Window is the shortest time from the start of a parent's check to the next one; a check still
// running after it keeps the parent claimed until it ends.
func (r *RecentStuckFlagChecks) Window() time.Duration {
	return r.window
}

// Reasons a refused spend's check was skipped.
const (
	stuckFlagSkipRunning = "check_running"
	stuckFlagSkipRecent  = "checked_recently"
)

// claim returns "" when parent may be checked now, and marks its check started; otherwise it
// returns why not. release marks the check finished. A nil receiver allows every check.
func (r *RecentStuckFlagChecks) claim(parent chainhash.Hash) string {
	if r == nil {
		return ""
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	now := r.now()

	if now.Sub(r.lastSweep) >= r.window {
		for hash, check := range r.checked {
			if !check.running && now.Sub(check.at) >= r.window {
				delete(r.checked, hash)
			}
		}

		r.lastSweep = now
	}

	if check, ok := r.checked[parent]; ok {
		switch {
		case check.running:
			return stuckFlagSkipRunning
		case now.Sub(check.at) < r.window:
			return stuckFlagSkipRecent
		}
	}

	r.checked[parent] = &recentStuckFlagCheck{at: now, running: true}

	return ""
}

// stuckFlagChecksInFlight shares one check of a parent among the refused spends in this process
// that ask for it at once. On Aerospike a second clear would meet the first's creation lock and
// refuse, failing a block whose parent the first clear frees. A caller with a window (Recent) skips a
// parent its window has claimed, so it joins only a check started outside its window: by block
// validation, or by a validator with a window of its own. The
// shared check's metrics carry the caller label of the caller that started it.
var stuckFlagChecksInFlight = &inFlightStuckFlagChecks{calls: make(map[inFlightStuckFlagKey]*inFlightStuckFlagCall)}

type inFlightStuckFlagChecks struct {
	mu    sync.Mutex
	calls map[inFlightStuckFlagKey]*inFlightStuckFlagCall
}

type inFlightStuckFlagKey struct {
	parent    chainhash.Hash
	checkOnly bool
}

type inFlightStuckFlagCall struct {
	done chan struct{}
	res  *StuckFlagResult
	err  error
	// waiters counts the callers that joined the check. Only tests read it, to know a second caller
	// is waiting.
	waiters int
	// finished runs when the check ends, however long after its callers stopped waiting.
	finished []func()
}

// do runs check for parent, or joins the check of parent already running, and waits for its
// answer until ctx ends. The check runs under a context of its own, bounded by timeout from its
// start, so a caller that gives up or runs out of time does not end it for the others. finished,
// when not nil, runs when the check ends, even after every caller has stopped waiting.
func (g *inFlightStuckFlagChecks) do(ctx context.Context, parent chainhash.Hash, checkOnly bool, timeout time.Duration, check func(context.Context) (*StuckFlagResult, error), finished func()) (*StuckFlagResult, error) {
	key := inFlightStuckFlagKey{parent: parent, checkOnly: checkOnly}

	g.mu.Lock()

	call, ok := g.calls[key]
	if ok {
		call.waiters++
	} else {
		call = &inFlightStuckFlagCall{done: make(chan struct{})}
		g.calls[key] = call

		checkCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)

		go func() {
			defer cancel()

			res, err := check(checkCtx)

			g.mu.Lock()
			delete(g.calls, key)
			call.res, call.err = res, err
			finish := call.finished
			g.mu.Unlock()
			close(call.done)

			for _, f := range finish {
				f()
			}
		}()
	}

	if finished != nil {
		call.finished = append(call.finished, finished)
	}

	g.mu.Unlock()

	select {
	case <-call.done:
		return call.res, call.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// recoverStuckFlagCheck recovers a panic in a refused spend's check, which runs on a goroutine of
// its own (inFlightStuckFlagChecks.do), so the panic does not end the process. Defer it as the
// check's first statement: recover works only when the deferred function calls it. It counts the
// panic, logs the panic value and the stack on one line, at Error level when the logger has one,
// and makes the check's answer an error, so the check still ends and its claim is released.
func recoverStuckFlagCheck(logger interface{ Warnf(string, ...interface{}) }, parent chainhash.Hash, caller string, res **StuckFlagResult, err *error) {
	recovered := recover()
	if recovered == nil {
		return
	}

	initStuckFlagMetrics()
	prometheusStuckFlagPanics.WithLabelValues(caller).Inc()

	// The panic value goes only into the log line, where fmt guards an Error or String method that
	// panics; the error text stays fixed.
	format := "[StuckFlags][%s] PANIC in the check of a parent a spend was refused on (%s): %s stack=%q"
	args := []interface{}{parent.String(), caller, fmt.Sprint(recovered), debug.Stack()}

	if errorLogger, ok := logger.(interface{ Errorf(string, ...interface{}) }); ok {
		errorLogger.Errorf(format, args...)
	} else {
		logger.Warnf(format, args...)
	}

	*res, *err = nil, errors.NewProcessingError("[StuckFlags][%s] the check panicked, see the PANIC log line", parent.String())
}

// release marks parent's check finished; its window still runs from when the check started.
func (r *RecentStuckFlagChecks) release(parent chainhash.Hash) {
	if r == nil {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if check, ok := r.checked[parent]; ok {
		check.running = false
	}
}

// withoutRecords is records without those whose index is in drop.
func withoutRecords(records, drop []StuckFlagRecord) []StuckFlagRecord {
	var kept []StuckFlagRecord

	for _, r := range records {
		if !slices.ContainsFunc(drop, func(d StuckFlagRecord) bool { return d.Index == r.Index }) {
			kept = append(kept, r)
		}
	}

	return kept
}

// Outcomes of teranode_utxo_stuck_flags_total.
const (
	stuckFlagOutcomeCleared    = "cleared"
	stuckFlagOutcomeRefused    = "refused"
	stuckFlagOutcomeWouldClear = "would_clear"
	// stuckFlagOutcomeSkipped is a refused spend's check not run, because the parent's check is
	// running (stuckFlagSkipRunning) or ran within the window (stuckFlagSkipRecent).
	stuckFlagOutcomeSkipped = "skipped"
)

var (
	stuckFlagMetricsOnce      sync.Once
	prometheusStuckFlags      *prometheus.CounterVec
	prometheusStuckWarning    *prometheus.CounterVec
	prometheusStuckFlagPanics *prometheus.CounterVec
)

func initStuckFlagMetrics() {
	stuckFlagMetricsOnce.Do(func() {
		prometheusStuckFlags = promauto.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "teranode",
				Subsystem: "utxo",
				Name:      "stuck_flags_total",
				Help:      "Stuck locked and creating flags the check-and-clear met, one per flag per record, by outcome (cleared; refused; would_clear, a check-only run that would have cleared), flag (locked, creating), record (master, page), caller (cli, validator, legacy, block_validation, subtree_validation) and reason: for cleared, what judged the transaction mined on the main chain (block_ids, rows); otherwise why it was not cleared (not_mined, creation_lock_held, conflict_lock_held, no_position, not_ready, not_loaded, changed, check_only). A transaction whose master record is missing counts once under flag none, record master, reason not_found. A refused spend's check the validator skipped counts once as outcome skipped, flag none, record master, with reason check_running or checked_recently",
			},
			[]string{"outcome", "flag", "record", "caller", "reason"},
		)
		prometheusStuckWarning = promauto.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "teranode",
				Subsystem: "utxo",
				Name:      "stuck_flag_warnings_total",
				Help:      "What the stuck-flag check reported without refusing the clear, by reason (missing_page, missing_raw_data) and caller",
			},
			[]string{"reason", "caller"},
		)
		prometheusStuckFlagPanics = promauto.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "teranode",
				Subsystem: "utxo",
				Name:      "stuck_flag_check_panics_total",
				Help:      "Refused spends' stuck-flag checks that panicked, were recovered and ended with an error, by caller",
			},
			[]string{"caller"},
		)
	})
}

func countStuckFlags(outcome string, records []StuckFlagRecord, caller, reason string) {
	for _, r := range records {
		if r.Locked {
			prometheusStuckFlags.WithLabelValues(outcome, StuckFlagLocked, r.Kind(), caller, reason).Inc()
		}

		if r.Creating {
			prometheusStuckFlags.WithLabelValues(outcome, StuckFlagCreating, r.Kind(), caller, reason).Inc()
		}
	}
}

func countStuckFlagRefusal(reason, caller string) {
	prometheusStuckFlags.WithLabelValues(stuckFlagOutcomeRefused, "none", "master", caller, reason).Inc()
}

func countStuckFlagWarnings(warnings []string, caller string) {
	for _, w := range warnings {
		prometheusStuckWarning.WithLabelValues(w, caller).Inc()
	}
}
