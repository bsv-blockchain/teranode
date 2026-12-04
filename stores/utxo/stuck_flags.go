package utxo

import (
	"context"
	"fmt"
	"slices"
	"sync"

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
// teranode-cli clear-stuck-flags calls CheckAndClearStuckFlags; no spend path calls it yet.
//
// The rule: clear only when the transaction is mined on the main chain and no process holds its
// creation lock. Nothing is cleared before the transaction is mined, which is today's behaviour.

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
	// StuckFlagNoPosition: the rows judge, and the transaction has no lane position.
	StuckFlagNoPosition = "no_position"
	// StuckFlagNotReady: the rows judge, and the process's lane index has not loaded the chain yet.
	StuckFlagNotReady = "not_ready"
	// StuckFlagNotFound: the transaction's master record does not exist.
	StuckFlagNotFound = "not_found"
	// StuckFlagChanged: a record changed between every read and its clear, up to the attempt limit.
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

// stuckFlagMaxAttempts bounds how often a clear is tried again after a record changed between the
// read the decision used and the clear.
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
	// record that has one: pages first, then the master. A record is cleared only if it has not changed
	// since the read decide judged, so a lock written in between is kept; on Aerospike each write
	// expects the record's generation unchanged, and returns *StuckFlagsChangedError when it is not.
	// Aerospike cannot tell a one-record transaction deleted and created again with the same bins.
	// It returns the state decide judged and the records it cleared, with their flags as they were.
	// decide's refusal is returned as it is.
	ClearStuckFlags(ctx context.Context, hash chainhash.Hash, decide StuckFlagDecision) (*StuckFlagState, []StuckFlagRecord, error)
}

// StuckFlagJudge decides whether a transaction is mined on the main chain.
type StuckFlagJudge interface {
	// MinedOnMainChain reports whether the transaction state describes is mined on the main chain;
	// when it is not, reason names why (StuckFlagNotMined, StuckFlagNoPosition, StuckFlagNotReady).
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
// record that changed between the read and its clear makes it read and judge again, up to
// stuckFlagMaxAttempts times. Each flag of each record it clears, refuses or would clear is counted in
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
)

var (
	stuckFlagMetricsOnce   sync.Once
	prometheusStuckFlags   *prometheus.CounterVec
	prometheusStuckWarning *prometheus.CounterVec
)

func initStuckFlagMetrics() {
	stuckFlagMetricsOnce.Do(func() {
		prometheusStuckFlags = promauto.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "teranode",
				Subsystem: "utxo",
				Name:      "stuck_flags_total",
				Help:      "Stuck locked and creating flags the check-and-clear met, one per flag per record, by outcome (cleared; refused; would_clear, a check-only run that would have cleared), flag (locked, creating), record (master, page), caller (cli, validator, legacy, block_validation, subtree_validation) and reason: for cleared, what judged the transaction mined on the main chain (block_ids, rows); otherwise why it was not cleared (not_mined, creation_lock_held, conflict_lock_held, no_position, not_ready, changed, check_only). A transaction whose master record is missing counts once under flag none, record master, reason not_found",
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
