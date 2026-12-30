package utxo

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// fakeStuckStore is a StuckFlagClearer over one state. Each clear call takes the next entry of
// changes: true makes it fail as changed after deciding.
type fakeStuckStore struct {
	Store
	state   *StuckFlagState
	readErr error
	changes []bool
	// vanishAfter, when set, makes every clear call after that many find the transaction gone.
	vanishAfter int
	clears      int
	reads       int
	// afterRead, when set, runs after each read.
	afterRead func()
	// waitForDone makes a read wait until its context is done, as a read blocked on a lock does.
	waitForDone bool
	// clearDelay is how long a clear takes, whatever its context says, as an Aerospike write does.
	clearDelay time.Duration
	// readDelay is how long a read takes, whatever its context says.
	readDelay time.Duration
	// deadline is the last read's context deadline, zero when it had none.
	deadline time.Time
	// beforeClear, when set, runs as each clear starts.
	beforeClear func()
}

func (f *fakeStuckStore) ReadStuckFlags(ctx context.Context, _ chainhash.Hash) (*StuckFlagState, error) {
	f.reads++
	f.deadline, _ = ctx.Deadline()

	time.Sleep(f.readDelay)

	if f.waitForDone {
		<-ctx.Done()
		// A store notices its context done a little after the caller does.
		time.Sleep(10 * time.Millisecond)

		return nil, ctx.Err()
	}

	if f.afterRead != nil {
		f.afterRead()
	}

	return f.state, f.readErr
}

func (f *fakeStuckStore) ClearStuckFlags(ctx context.Context, hash chainhash.Hash, decide StuckFlagDecision) (*StuckFlagState, []StuckFlagRecord, error) {
	if f.readErr != nil {
		return nil, nil, f.readErr
	}

	if f.vanishAfter > 0 && f.clears >= f.vanishAfter {
		return nil, nil, errors.NewTxNotFoundError("gone")
	}

	if f.beforeClear != nil {
		f.beforeClear()
	}

	// As a SQL clear does, give up on a context already done.
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}

	time.Sleep(f.clearDelay)

	if err := decide(ctx, f.state); err != nil {
		return f.state, nil, err
	}

	call := f.clears
	f.clears++

	if call < len(f.changes) && f.changes[call] {
		// As Aerospike does: the pages are written, then the master's write finds it changed.
		var pages []StuckFlagRecord
		for _, r := range f.state.StuckRecords() {
			if r.Index > 0 {
				pages = append(pages, r)
			}
		}

		return f.state, pages, &StuckFlagsChangedError{TxHash: hash, Index: 0}
	}

	return f.state, f.state.StuckRecords(), nil
}

type fixedJudge struct {
	mined  bool
	reason string
	err    error
}

func (j fixedJudge) MinedOnMainChain(context.Context, *StuckFlagState) (bool, string, error) {
	return j.mined, j.reason, j.err
}

func (j fixedJudge) Basis() string { return StuckFlagBasisBlockIDs }

// turningJudge answers mined on its first call and not mined after: the block left the main chain
// between two attempts. With minedLater it answers the reverse: the parent was mined in between.
type turningJudge struct {
	calls      int
	minedLater bool
}

func (j *turningJudge) MinedOnMainChain(context.Context, *StuckFlagState) (bool, string, error) {
	j.calls++

	if (j.calls == 1) != j.minedLater {
		return true, "", nil
	}

	return false, StuckFlagNotMined, nil
}

func (j *turningJudge) Basis() string { return StuckFlagBasisBlockIDs }

type fakeRows map[uint64]bool

func (r fakeRows) MinedOnMainChain(pos uint64) (bool, string) {
	if r[pos] {
		return true, ""
	}

	return false, StuckFlagNotMined
}

type fakeChainChecker struct {
	onChain bool
	err     error
	asked   []uint32
}

func (c *fakeChainChecker) CheckBlockIsInCurrentChain(_ context.Context, ids []uint32) (bool, error) {
	c.asked = ids

	return c.onChain, c.err
}

// TestCheckAndClearStuckFlags pins each outcome of the check: what it clears, what refuses it and
// that a changed record is judged again, at most stuckFlagMaxAttempts times.
func TestCheckAndClearStuckFlags(t *testing.T) {
	ctx := context.Background()
	hash := chainhash.Hash{0x51}

	stuck := func() *StuckFlagState {
		return &StuckFlagState{TxHash: hash, Records: []StuckFlagRecord{
			{Index: 0, Locked: true},
			{Index: 1, Creating: true},
			{Index: 2},
		}}
	}

	noRawData := func() *StuckFlagState {
		s := stuck()
		s.RawDataMissing = true

		return s
	}

	cases := []struct {
		name        string
		store       *fakeStuckStore
		judge       StuckFlagJudge
		checkOnly   bool
		wantRefusal string
		wantCleared []uint32
		wantErr     bool
		wantClears  int
		wantOutcome string
		wantReason  string
		// wantWarnings are the result's warnings; each is counted once when the check clears or refuses.
		wantWarnings []string
		// wantPageLocked: a locked page is counted under record page.
		wantPageLocked bool
		// wantStillSet are the records a refusal reports still set.
		wantStillSet []uint32
	}{
		{name: "page locked: counted as a page's", store: &fakeStuckStore{state: &StuckFlagState{TxHash: hash, Records: []StuckFlagRecord{{Index: 0}, {Index: 1, Locked: true}}}}, judge: fixedJudge{mined: true}, wantCleared: []uint32{1}, wantClears: 1, wantPageLocked: true},
		{name: "mined: cleared", store: &fakeStuckStore{state: stuck()}, judge: fixedJudge{mined: true}, wantCleared: []uint32{0, 1}, wantClears: 1, wantOutcome: stuckFlagOutcomeCleared, wantReason: StuckFlagBasisBlockIDs},
		{name: "not mined: refused", store: &fakeStuckStore{state: stuck()}, judge: fixedJudge{reason: StuckFlagNotMined}, wantRefusal: StuckFlagNotMined, wantOutcome: stuckFlagOutcomeRefused, wantReason: StuckFlagNotMined, wantStillSet: []uint32{0, 1}},
		{name: "the judge's own reason is the refusal", store: &fakeStuckStore{state: stuck()}, judge: fixedJudge{reason: StuckFlagNotReady}, wantRefusal: StuckFlagNotReady, wantOutcome: stuckFlagOutcomeRefused, wantReason: StuckFlagNotReady, wantStillSet: []uint32{0, 1}},
		{name: "raw data missing: cleared with a warning", store: &fakeStuckStore{state: noRawData()}, judge: fixedJudge{mined: true}, wantCleared: []uint32{0, 1}, wantClears: 1, wantOutcome: stuckFlagOutcomeCleared, wantReason: StuckFlagBasisBlockIDs, wantWarnings: []string{StuckFlagMissingRawData}},
		{name: "raw data missing: refused with a warning", store: &fakeStuckStore{state: noRawData()}, judge: fixedJudge{reason: StuckFlagNotMined}, wantRefusal: StuckFlagNotMined, wantOutcome: stuckFlagOutcomeRefused, wantReason: StuckFlagNotMined, wantWarnings: []string{StuckFlagMissingRawData}, wantStillSet: []uint32{0, 1}},
		{name: "raw data missing: changed every time keeps the warning", store: &fakeStuckStore{state: noRawData(), changes: []bool{true, true, true}}, judge: fixedJudge{mined: true}, wantRefusal: StuckFlagChanged, wantCleared: []uint32{1, 1, 1}, wantClears: stuckFlagMaxAttempts, wantOutcome: stuckFlagOutcomeRefused, wantReason: StuckFlagChanged, wantWarnings: []string{StuckFlagMissingRawData}, wantStillSet: []uint32{0}},
		{name: "creation lock held: refused before judging", store: &fakeStuckStore{state: func() *StuckFlagState { s := stuck(); s.CreationLockHeld = true; return s }()}, judge: fixedJudge{err: errors.NewProcessingError("must not judge")}, wantRefusal: StuckFlagCreationLockHeld, wantOutcome: stuckFlagOutcomeRefused, wantReason: StuckFlagCreationLockHeld, wantStillSet: []uint32{0, 1}},
		{name: "create-first attempt not ended: refused before judging", store: &fakeStuckStore{state: func() *StuckFlagState { s := stuck(); s.CreateFirst = true; return s }()}, judge: fixedJudge{err: errors.NewProcessingError("must not judge")}, wantRefusal: StuckFlagCreateFirst, wantOutcome: stuckFlagOutcomeRefused, wantReason: StuckFlagCreateFirst, wantStillSet: []uint32{0, 1}},
		{name: "conflict lock held: refused before judging", store: &fakeStuckStore{state: func() *StuckFlagState { s := stuck(); s.ConflictLockHeld = true; return s }()}, judge: fixedJudge{err: errors.NewProcessingError("must not judge")}, wantRefusal: StuckFlagConflictLockHeld, wantOutcome: stuckFlagOutcomeRefused, wantReason: StuckFlagConflictLockHeld, wantStillSet: []uint32{0, 1}},
		{name: "check only: would clear, nothing written", store: &fakeStuckStore{state: stuck()}, judge: fixedJudge{mined: true}, checkOnly: true, wantRefusal: StuckFlagCheckOnly, wantOutcome: stuckFlagOutcomeWouldClear, wantReason: StuckFlagCheckOnly, wantStillSet: []uint32{0, 1}},
		{name: "nothing stuck: no judgement, nothing cleared", store: &fakeStuckStore{state: &StuckFlagState{TxHash: hash, Records: []StuckFlagRecord{{Index: 0}}}}, judge: fixedJudge{err: errors.NewProcessingError("must not judge")}, wantClears: 1},
		{name: "changed once: judged again and cleared", store: &fakeStuckStore{state: stuck(), changes: []bool{true}}, judge: fixedJudge{mined: true}, wantCleared: []uint32{1, 0, 1}, wantClears: 2, wantOutcome: stuckFlagOutcomeCleared, wantReason: StuckFlagBasisBlockIDs},
		{name: "page cleared, then refused: the page stays reported", store: &fakeStuckStore{state: stuck(), changes: []bool{true}}, judge: &turningJudge{}, wantRefusal: StuckFlagNotMined, wantCleared: []uint32{1}, wantClears: 1, wantOutcome: stuckFlagOutcomeRefused, wantReason: StuckFlagNotMined, wantStillSet: []uint32{0, 1}},
		{name: "changed every time: refused after the attempt limit", store: &fakeStuckStore{state: stuck(), changes: []bool{true, true, true}}, judge: fixedJudge{mined: true}, wantRefusal: StuckFlagChanged, wantCleared: []uint32{1, 1, 1}, wantClears: stuckFlagMaxAttempts, wantOutcome: stuckFlagOutcomeRefused, wantReason: StuckFlagChanged, wantStillSet: []uint32{0}},
		{name: "changed, then gone: nothing reported still set", store: &fakeStuckStore{state: stuck(), changes: []bool{true}, vanishAfter: 1}, judge: fixedJudge{mined: true}, wantRefusal: StuckFlagNotFound, wantCleared: []uint32{1}, wantClears: 1},
		{name: "not found", store: &fakeStuckStore{readErr: errors.NewTxNotFoundError("gone")}, judge: fixedJudge{mined: true}, wantRefusal: StuckFlagNotFound},
		{name: "judge failure is an error", store: &fakeStuckStore{state: stuck()}, judge: fixedJudge{err: errors.NewServiceError("chain down")}, wantErr: true},
		{name: "read failure is an error", store: &fakeStuckStore{readErr: errors.NewStorageError("disk")}, judge: fixedJudge{mined: true}, wantErr: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			initStuckFlagMetrics()

			caller := "test_" + tc.name
			var before float64
			if tc.wantOutcome != "" {
				before = testutil.ToFloat64(prometheusStuckFlags.WithLabelValues(tc.wantOutcome, StuckFlagLocked, "master", caller, tc.wantReason))
			}

			pageCreating := prometheusStuckFlags.WithLabelValues(tc.wantOutcome, StuckFlagCreating, "page", caller, tc.wantReason)
			pageLocked := prometheusStuckFlags.WithLabelValues(stuckFlagOutcomeCleared, StuckFlagLocked, "page", caller, StuckFlagBasisBlockIDs)
			notFound := prometheusStuckFlags.WithLabelValues(stuckFlagOutcomeRefused, "none", "master", caller, StuckFlagNotFound)
			rawDataWarning := prometheusStuckWarning.WithLabelValues(StuckFlagMissingRawData, caller)

			res, err := CheckAndClearStuckFlags(ctx, tc.store, tc.judge, hash, StuckFlagOptions{Caller: caller, CheckOnly: tc.checkOnly})
			if tc.wantErr {
				require.Error(t, err)

				return
			}

			require.NoError(t, err)
			require.Equal(t, tc.wantRefusal, res.Refusal)
			require.Equal(t, tc.wantWarnings, res.Warnings)

			if tc.wantPageLocked {
				require.InDelta(t, 1, testutil.ToFloat64(pageLocked), 0)
			}

			if tc.wantRefusal == StuckFlagNotFound {
				require.InDelta(t, 1, testutil.ToFloat64(notFound), 0, "a missing master counts once under flag none")
				if tc.store.vanishAfter > 0 {
					require.Same(t, tc.store.state, res.State, "a retry that finds the transaction gone keeps the earlier attempt's state")
				} else {
					require.Nil(t, res.State)
				}
			}

			if tc.wantWarnings != nil {
				require.InDelta(t, 1, testutil.ToFloat64(rawDataWarning), 0)
			}

			var cleared []uint32
			for _, r := range res.Cleared {
				cleared = append(cleared, r.Index)
			}

			require.Equal(t, tc.wantCleared, cleared)

			var stillSet []uint32
			for _, r := range res.StillSet {
				stillSet = append(stillSet, r.Index)
			}

			require.Equal(t, tc.wantStillSet, stillSet, "a page the last attempt cleared is not reported still set")

			if tc.checkOnly {
				require.Zero(t, tc.store.clears, "check-only must not call the clear")
				require.Equal(t, 1, tc.store.reads)
			} else {
				require.Equal(t, tc.wantClears, tc.store.clears)
			}

			if tc.wantOutcome != "" {
				after := testutil.ToFloat64(prometheusStuckFlags.WithLabelValues(tc.wantOutcome, StuckFlagLocked, "master", caller, tc.wantReason))
				require.InDelta(t, 1, after-before, 0, "the master's locked flag is counted once")
				if tc.wantOutcome == stuckFlagOutcomeCleared || slices.Contains(tc.wantStillSet, 1) {
					require.Positive(t, testutil.ToFloat64(pageCreating), "page 1's creating flag is counted as a page's")
				} else {
					require.Zero(t, testutil.ToFloat64(pageCreating), "page 1, cleared by the last attempt, is not counted refused too")
				}
			}
		})
	}
}

// TestCheckAndClearStuckFlagsNeedsAClearer: a store without the method is an error, not a refusal.
func TestCheckAndClearStuckFlagsNeedsAClearer(t *testing.T) {
	_, err := CheckAndClearStuckFlags(context.Background(), &MockUtxostore{}, fixedJudge{mined: true}, chainhash.Hash{}, StuckFlagOptions{Caller: "test"})
	require.ErrorContains(t, err, "cannot clear stuck flags")
}

// TestStuckFlagJudges pins the judge each lane migration step uses and what each answers.
func TestStuckFlagJudges(t *testing.T) {
	ctx := context.Background()
	rows := fakeRows{42: true}
	chain := &fakeChainChecker{onChain: true}

	for _, step := range []settings.LaneMigration{settings.LaneMigrationOff, settings.LaneMigrationShadow} {
		require.Equal(t, StuckFlagBasisBlockIDs, NewStuckFlagJudge(step, chain, rows).Basis(), step)
	}

	for _, step := range []settings.LaneMigration{settings.LaneMigrationRows, settings.LaneMigrationLanes} {
		require.Equal(t, StuckFlagBasisRows, NewStuckFlagJudge(step, chain, rows).Basis(), step)
	}

	blockIDs := BlockIDJudge{Chain: chain}

	mined, reason, err := blockIDs.MinedOnMainChain(ctx, &StuckFlagState{})
	require.NoError(t, err)
	require.False(t, mined, "no block list is not mined, without asking the chain")
	require.Equal(t, StuckFlagNotMined, reason)
	require.Nil(t, chain.asked)

	mined, _, err = blockIDs.MinedOnMainChain(ctx, &StuckFlagState{BlockIDs: []uint32{0}})
	require.NoError(t, err)
	require.True(t, mined)
	require.Equal(t, []uint32{0}, chain.asked, "the seeder's stand-in block 0 is asked about like any block")

	mined, _, err = blockIDs.MinedOnMainChain(ctx, &StuckFlagState{BlockIDs: []uint32{3, 9}})
	require.NoError(t, err)
	require.True(t, mined)
	require.Equal(t, []uint32{3, 9}, chain.asked)

	chain.onChain = false
	mined, reason, err = blockIDs.MinedOnMainChain(ctx, &StuckFlagState{BlockIDs: []uint32{3}})
	require.NoError(t, err)
	require.False(t, mined)
	require.Equal(t, StuckFlagNotMined, reason)

	chain.err = errors.NewServiceError("down")
	_, _, err = blockIDs.MinedOnMainChain(ctx, &StuckFlagState{BlockIDs: []uint32{3}})
	require.Error(t, err)

	rowJudge := RowJudge{Rows: rows}

	mined, _, err = rowJudge.MinedOnMainChain(ctx, &StuckFlagState{LanePosition: 42, BlockIDs: nil})
	require.NoError(t, err)
	require.True(t, mined, "rows judge by the position, whatever the block list says")

	mined, reason, _ = rowJudge.MinedOnMainChain(ctx, &StuckFlagState{LanePosition: 43, BlockIDs: []uint32{3}})
	require.False(t, mined)
	require.Equal(t, StuckFlagNotMined, reason)

	mined, reason, _ = RowJudge{}.MinedOnMainChain(ctx, &StuckFlagState{LanePosition: 42})
	require.False(t, mined)
	require.Equal(t, StuckFlagNotReady, reason)
}

// TestStuckFlagStateWarnings: a missing page and missing raw data are each reported once, and a nil
// state reports none.
func TestStuckFlagStateWarnings(t *testing.T) {
	require.Nil(t, (*StuckFlagState)(nil).Warnings())

	state := &StuckFlagState{Records: []StuckFlagRecord{{Index: 0, Creating: true}, {Index: 1, Missing: true, Creating: true}, {Index: 2, Missing: true}}, RawDataMissing: true}

	require.Equal(t, []string{StuckFlagMissingPage, StuckFlagMissingRawData}, state.Warnings())
	require.Equal(t, []StuckFlagRecord{{Index: 0, Creating: true}}, state.StuckRecords(), "a missing page has nothing to clear")
	require.Equal(t, "master", state.Records[0].Kind())
	require.Equal(t, "page", state.Records[1].Kind())
}

// TestRefusedSpendParents pins which refused spends name a parent to check: only a spend whose own
// code is TX_LOCKED or TX_CREATING, each parent once, though the stores join later spends' errors
// into the first one's chain.
func TestRefusedSpendParents(t *testing.T) {
	p1, p2, p3 := chainhash.Hash{0x01}, chainhash.Hash{0x02}, chainhash.Hash{0x03}
	creating := errors.NewTxCreatingError("creating")
	locked := errors.NewTxLockedError("locked")

	spends := []*Spend{
		{TxID: &p1, Vout: 0, Err: creating},
		{TxID: &p1, Vout: 1, Err: creating},
		{TxID: &p2, Err: locked},
		{TxID: &p3, Err: errors.NewTxConflictingError("conflicting", creating)},
		{TxID: &p3, Err: context.Canceled},
		{TxID: &p3},
		{TxID: nil, Err: creating},
		nil,
	}

	require.Equal(t, []chainhash.Hash{p1, p2}, RefusedSpendParents(spends))
	require.Empty(t, RefusedSpendParents(nil))
}

// warnCounter is the logger RefusedSpendCheck.Check reports a failed check to.
type warnCounter struct {
	warnings int
	errors   int
	// lastError is the last Errorf line, formatted.
	lastError string
}

func (w *warnCounter) Warnf(string, ...interface{}) { w.warnings++ }

func (w *warnCounter) Errorf(format string, args ...interface{}) {
	w.errors++
	w.lastError = fmt.Sprintf(format, args...)
}

// TestRefusedSpendCheck pins what a refused spend's check does at each utxostore_laneMigration step:
// nothing is read at off, shadow and rows read and count would_clear without writing, and only
// lanes clears and asks for the retry, and only when every parent was cleared.
func TestRefusedSpendCheck(t *testing.T) {
	ctx := context.Background()
	parent := chainhash.Hash{0x52}

	stuck := func() *StuckFlagState {
		return &StuckFlagState{TxHash: parent, Records: []StuckFlagRecord{{Index: 0, Creating: true}}}
	}

	cases := []struct {
		name      string
		step      settings.LaneMigration
		store     *fakeStuckStore
		noClearer bool
		// cancelAfterReads cancels the check's context once the store has read this many parents.
		cancelAfterReads int
		// timeout is the check's bound; zero leaves the default.
		timeout time.Duration
		// recent gives the check a window, so each parent is checked once.
		recent    bool
		judge     StuckFlagJudge
		parents   []chainhash.Hash
		wantRetry bool
		wantReads int
		// wantClears counts the store clears that got past the decision.
		wantClears     int
		wantWarnings   int
		wantWouldClear float64
		// wantPanics counts the checks that panicked and were recovered.
		wantPanics float64
		// wantReached is how many parents the check reached, when not all of them.
		wantReached int
		// wantDeadline, when set, is the deadline the store's read must see, from the check's start.
		wantDeadline time.Duration
	}{
		{name: "off reads nothing", step: settings.LaneMigrationOff, store: &fakeStuckStore{state: stuck()}, judge: fixedJudge{mined: true}, parents: []chainhash.Hash{parent}},
		{name: "an unknown step reads nothing", step: "", store: &fakeStuckStore{state: stuck()}, judge: fixedJudge{mined: true}, parents: []chainhash.Hash{parent}},
		{name: "lanes, raw data missing: cleared, the warning logged", step: settings.LaneMigrationLanes, store: &fakeStuckStore{state: func() *StuckFlagState { s := stuck(); s.RawDataMissing = true; return s }()}, judge: fixedJudge{mined: true}, parents: []chainhash.Hash{parent}, wantRetry: true, wantClears: 1, wantWarnings: 1},
		{name: "shadow checks only", step: settings.LaneMigrationShadow, store: &fakeStuckStore{state: stuck()}, judge: fixedJudge{mined: true}, parents: []chainhash.Hash{parent}, wantReads: 1, wantWouldClear: 1, wantDeadline: RefusedSpendCheckTimeout},
		{name: "rows checks only", step: settings.LaneMigrationRows, store: &fakeStuckStore{state: stuck()}, judge: fixedJudge{mined: true}, parents: []chainhash.Hash{parent}, wantReads: 1, wantWouldClear: 1},
		{name: "lanes clears and retries", step: settings.LaneMigrationLanes, store: &fakeStuckStore{state: stuck()}, judge: fixedJudge{mined: true}, parents: []chainhash.Hash{parent}, wantRetry: true, wantClears: 1},
		{name: "lanes with nothing stuck any more retries", step: settings.LaneMigrationLanes, store: &fakeStuckStore{state: &StuckFlagState{TxHash: parent, Records: []StuckFlagRecord{{Index: 0}}}}, judge: fixedJudge{mined: true}, parents: []chainhash.Hash{parent}, wantRetry: true, wantClears: 1},
		{name: "lanes, not mined: no retry", step: settings.LaneMigrationLanes, store: &fakeStuckStore{state: stuck()}, judge: fixedJudge{reason: StuckFlagNotMined}, parents: []chainhash.Hash{parent}},
		{name: "lanes, one of two parents refused: no retry", step: settings.LaneMigrationLanes, store: &fakeStuckStore{state: stuck()}, judge: &turningJudge{}, parents: []chainhash.Hash{parent, {0x53}}, wantClears: 1},
		{name: "lanes, a failed check: no retry, warned", step: settings.LaneMigrationLanes, store: &fakeStuckStore{readErr: errors.NewStorageError("disk")}, judge: fixedJudge{mined: true}, parents: []chainhash.Hash{parent}, wantWarnings: 1},
		{name: "lanes, no judge: nothing read, a warning", step: settings.LaneMigrationLanes, store: &fakeStuckStore{state: stuck()}, parents: []chainhash.Hash{parent}, wantWarnings: 1},
		{name: "lanes, no parents: nothing read", step: settings.LaneMigrationLanes, store: &fakeStuckStore{state: stuck()}, judge: fixedJudge{mined: true}},
		{name: "shadow, a context done after the first parent: the rest unread, a warning", step: settings.LaneMigrationShadow, store: &fakeStuckStore{state: stuck()}, cancelAfterReads: 1, judge: fixedJudge{mined: true}, parents: []chainhash.Hash{parent, {0x53}, {0x54}}, wantReads: 1, wantWouldClear: 1, wantWarnings: 2, wantReached: 1},
		{name: "shadow, a read that outlasts the check's bound: stopped, a warning", step: settings.LaneMigrationShadow, store: &fakeStuckStore{state: stuck(), waitForDone: true}, timeout: 20 * time.Millisecond, judge: fixedJudge{mined: true}, parents: []chainhash.Hash{parent}, wantReads: 1, wantWarnings: 2},
		{name: "lanes, a clear that ends past the check's bound: no retry, a warning", step: settings.LaneMigrationLanes, store: &fakeStuckStore{state: stuck(), clearDelay: 40 * time.Millisecond}, timeout: 20 * time.Millisecond, judge: fixedJudge{mined: true}, parents: []chainhash.Hash{parent}, wantClears: 1, wantWarnings: 2},
		{name: "shadow, a read that ends past the check's bound: counted, a warning, the next parent unread", step: settings.LaneMigrationShadow, store: &fakeStuckStore{state: stuck(), readDelay: 40 * time.Millisecond}, timeout: 20 * time.Millisecond, judge: fixedJudge{mined: true}, parents: []chainhash.Hash{parent, {0x53}}, wantReads: 1, wantWouldClear: 1, wantWarnings: 2, wantReached: 1},
		{name: "shadow, the last read ends past the check's bound: counted, a warning", step: settings.LaneMigrationShadow, store: &fakeStuckStore{state: stuck(), readDelay: 40 * time.Millisecond}, timeout: 20 * time.Millisecond, judge: fixedJudge{mined: true}, parents: []chainhash.Hash{parent}, wantReads: 1, wantWouldClear: 1, wantWarnings: 2},
		{name: "lanes, a parent gone: no retry, a warning", step: settings.LaneMigrationLanes, store: &fakeStuckStore{readErr: errors.NewTxNotFoundError("gone")}, judge: fixedJudge{mined: true}, parents: []chainhash.Hash{parent}, wantWarnings: 1},
		{name: "lanes, a parent named twice: cleared and retried", step: settings.LaneMigrationLanes, store: &fakeStuckStore{state: stuck()}, judge: fixedJudge{mined: true}, parents: []chainhash.Hash{parent, parent}, wantRetry: true, wantClears: 2},
		{name: "lanes, a parent named twice within a window: checked once, no retry", step: settings.LaneMigrationLanes, store: &fakeStuckStore{state: stuck()}, recent: true, judge: fixedJudge{mined: true}, parents: []chainhash.Hash{parent, parent}, wantClears: 1},
		{name: "lanes, a store that cannot clear: nothing read, a warning", step: settings.LaneMigrationLanes, noClearer: true, judge: fixedJudge{mined: true}, parents: []chainhash.Hash{parent}, wantWarnings: 1},
		{name: "shadow, a parent with nothing stuck: read, no retry", step: settings.LaneMigrationShadow, store: &fakeStuckStore{state: &StuckFlagState{TxHash: parent, Records: []StuckFlagRecord{{Index: 0}}}}, judge: fixedJudge{mined: true}, parents: []chainhash.Hash{parent}, wantReads: 1},
		{name: "lanes, a clear that panics: no retry, the panic logged with its stack and counted, the claim released", step: settings.LaneMigrationLanes, store: &fakeStuckStore{state: stuck(), beforeClear: func() { panic("store fault") }}, recent: true, judge: fixedJudge{mined: true}, parents: []chainhash.Hash{parent}, wantWarnings: 1, wantPanics: 1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			initStuckFlagMetrics()

			caller := "refused_" + tc.name
			wouldClear := prometheusStuckFlags.WithLabelValues(stuckFlagOutcomeWouldClear, StuckFlagCreating, "master", caller, StuckFlagCheckOnly)
			wouldClearBefore := testutil.ToFloat64(wouldClear)
			panics := prometheusStuckFlagPanics.WithLabelValues(caller)
			panicsBefore := testutil.ToFloat64(panics)

			check := RefusedSpendCheck{Store: tc.store, Step: tc.step, Judge: tc.judge, Caller: caller, Timeout: tc.timeout}
			if tc.recent {
				check.Recent = NewRecentStuckFlagChecks(time.Minute)
			}
			if tc.noClearer {
				check.Store = struct{ Store }{}
			}

			logger := &warnCounter{}

			checkCtx := ctx

			if tc.cancelAfterReads > 0 {
				var cancel context.CancelFunc
				checkCtx, cancel = context.WithCancel(ctx)
				t.Cleanup(cancel)
				tc.store.afterRead = func() {
					if tc.store.reads >= tc.cancelAfterReads {
						cancel()
						// The read ends after the caller has seen its context done.
						time.Sleep(50 * time.Millisecond)
					}
				}
			}

			start := time.Now()
			retry, reached := check.CheckParents(checkCtx, logger, tc.parents)

			// A caller stops waiting at its own deadline; the check it started runs on to its end.
			require.Eventually(t, func() bool {
				stuckFlagChecksInFlight.mu.Lock()
				defer stuckFlagChecksInFlight.mu.Unlock()

				return len(stuckFlagChecksInFlight.calls) == 0
			}, 5*time.Second, time.Millisecond, "the checks finish")

			if check.Recent != nil {
				require.Eventually(t, func() bool {
					check.Recent.mu.Lock()
					defer check.Recent.mu.Unlock()

					for _, p := range tc.parents {
						if claim, ok := check.Recent.checked[p]; ok && claim.running {
							return false
						}
					}

					return true
				}, 5*time.Second, time.Millisecond, "every claim is released")
			}

			if tc.wantDeadline > 0 {
				require.WithinDuration(t, start.Add(tc.wantDeadline), tc.store.deadline, time.Second, "the store sees the check's default deadline")
				require.Equal(t, 10*time.Second, RefusedSpendCheckTimeout)
			}
			require.Equal(t, tc.wantRetry, retry)

			if tc.wantReached > 0 {
				require.Equal(t, tc.wantReached, reached, "parents reached")
			}
			require.Equal(t, tc.wantWarnings, logger.warnings)
			require.InDelta(t, tc.wantWouldClear, testutil.ToFloat64(wouldClear)-wouldClearBefore, 0)
			require.InDelta(t, tc.wantPanics, testutil.ToFloat64(panics)-panicsBefore, 0, "panics counted")
			require.Equal(t, int(tc.wantPanics), logger.errors, "a panic is logged once at Error level")

			if tc.wantPanics > 0 {
				require.Contains(t, logger.lastError, "store fault", "the panic value is logged")
				require.Contains(t, logger.lastError, "goroutine ", "the stack is logged")
			}

			if tc.store != nil {
				require.Equal(t, tc.wantReads, tc.store.reads, "check-only reads")
				require.Equal(t, tc.wantClears, tc.store.clears, "clears past the decision")
			}
		})
	}
}

// TestNewRefusedSpendCheck pins the judge each utxostore_laneMigration step gets: none at off, the
// block-ID judge at shadow (none without a blockchain client), the rows judge at rows and lanes.
func TestNewRefusedSpendCheck(t *testing.T) {
	chain := &fakeChainChecker{}
	rows := fakeRows{}

	cases := []struct {
		name       string
		step       settings.LaneMigration
		chain      ChainChecker
		wantJudge  StuckFlagJudge
		wantActive bool
		wantClears bool
	}{
		{name: "off", step: settings.LaneMigrationOff, chain: chain},
		{name: "unknown", step: "on", chain: chain},
		{name: "shadow", step: settings.LaneMigrationShadow, chain: chain, wantJudge: BlockIDJudge{Chain: chain}, wantActive: true},
		{name: "shadow without a chain", step: settings.LaneMigrationShadow, wantActive: true},
		{name: "rows", step: settings.LaneMigrationRows, chain: chain, wantJudge: RowJudge{Rows: rows}, wantActive: true},
		{name: "lanes", step: settings.LaneMigrationLanes, wantJudge: RowJudge{Rows: rows}, wantActive: true, wantClears: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeStuckStore{}
			check := NewRefusedSpendCheck(store, tc.step, tc.chain, rows, "validator")

			require.Equal(t, tc.wantJudge, check.Judge)
			require.Equal(t, tc.wantActive, check.Active())
			require.Equal(t, tc.wantClears, check.Clears())
			require.Equal(t, "validator", check.Caller)
			require.Same(t, store, check.Store)
		})
	}
}

// TestRefusedSpendCheckSharesAConcurrentCheck pins that two refused spends of one parent at once
// share one check, so the second does not meet the first's creation lock and refuse.
func TestRefusedSpendCheckSharesAConcurrentCheck(t *testing.T) {
	parent := chainhash.Hash{0x61}
	gate := make(chan struct{})
	store := &fakeStuckStore{state: &StuckFlagState{TxHash: parent, Records: []StuckFlagRecord{{Index: 0, Creating: true}}}}
	store.beforeClear = func() { <-gate }
	check := RefusedSpendCheck{Store: store, Step: settings.LaneMigrationLanes, Judge: fixedJudge{mined: true}, Caller: "shared"}

	inFlight := func() (running bool, waiters, finished int) {
		stuckFlagChecksInFlight.mu.Lock()
		defer stuckFlagChecksInFlight.mu.Unlock()

		call, ok := stuckFlagChecksInFlight.calls[inFlightStuckFlagKey{parent: parent}]
		if !ok {
			return false, 0, 0
		}

		return true, call.waiters, len(call.finished)
	}

	first, second := make(chan bool, 1), make(chan bool, 1)
	// The spend that starts the check has little time left; the one that joins it has plenty.
	firstCtx, cancelFirst := context.WithTimeout(context.Background(), 200*time.Millisecond)
	t.Cleanup(cancelFirst)

	go func() { first <- check.Check(firstCtx, &warnCounter{}, []chainhash.Hash{parent}) }()
	require.Eventually(t, func() bool { running, _, _ := inFlight(); return running }, 5*time.Second, time.Millisecond, "the first check starts")

	go func() { second <- check.Check(context.Background(), &warnCounter{}, []chainhash.Hash{parent}) }()
	require.Eventually(t, func() bool { _, waiters, _ := inFlight(); return waiters == 1 }, 5*time.Second, time.Millisecond, "the second waits on the first")

	_, _, finished := inFlight()
	require.Zero(t, finished, "callers with no window leave nothing to run when the check ends")

	// The spend that started the check runs out of time; the check runs on for the one still waiting.
	require.False(t, <-first, "the spend that ran out of time gets no retry")

	close(gate)
	require.True(t, <-second, "the waiting spend retries on the clear")
	require.Equal(t, 1, store.clears, "one clear for both spends")

	running, _, _ := inFlight()
	require.False(t, running, "a finished check is forgotten")
}

// TestRefusedSpendCheckEachKeepsFinishedAnswers pins what a check its bound stops returns: stopped
// before a parent, it keeps the answers of the parents it finished; past its bound on the last
// parent, it leaves every parent not free.
func TestRefusedSpendCheckEachKeepsFinishedAnswers(t *testing.T) {
	a, b, c := chainhash.Hash{0x71}, chainhash.Hash{0x72}, chainhash.Hash{0x73}
	clearsStarted := 0
	store := &fakeStuckStore{state: &StuckFlagState{TxHash: a, Records: []StuckFlagRecord{{Index: 0, Creating: true}}}}
	store.beforeClear = func() {
		clearsStarted++
		if clearsStarted == 2 {
			time.Sleep(40 * time.Millisecond)
		}
	}
	check := RefusedSpendCheck{Store: store, Step: settings.LaneMigrationLanes, Judge: fixedJudge{mined: true}, Caller: "each", Timeout: 20 * time.Millisecond}

	free, reached := check.CheckEach(context.Background(), &warnCounter{}, []chainhash.Hash{a, b, c})
	require.Equal(t, 2, reached, "c is not reached once b's check runs past the bound")
	require.Equal(t, []bool{true, false}, free, "a keeps its clear; b is not free")

	finished := func() bool {
		stuckFlagChecksInFlight.mu.Lock()
		defer stuckFlagChecksInFlight.mu.Unlock()

		return len(stuckFlagChecksInFlight.calls) == 0
	}
	require.Eventually(t, finished, 5*time.Second, time.Millisecond, "b's clear finishes")

	d, e := chainhash.Hash{0x74}, chainhash.Hash{0x75}
	clearsStarted = 0
	free, reached = check.CheckEach(context.Background(), &warnCounter{}, []chainhash.Hash{d, e})
	require.Equal(t, 2, reached)
	require.Equal(t, []bool{false, false}, free, "past the bound on the last parent, none is free")
	require.Eventually(t, finished, 5*time.Second, time.Millisecond, "e's clear finishes")
}

// TestRecentStuckFlagChecks pins the window: a parent is checked again only once its window has
// passed and its check has finished, other parents are not held back, old entries are swept, and
// nil allows every check.
func TestRecentStuckFlagChecks(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	recent := NewRecentStuckFlagChecks(30 * time.Second)
	require.Equal(t, 30*time.Second, recent.Window())
	recent.now = func() time.Time { return now }

	checkOf := func(parent chainhash.Hash) bool {
		if recent.claim(parent) != "" {
			return false
		}

		recent.release(parent)

		return true
	}

	a, b := chainhash.Hash{0xa}, chainhash.Hash{0xb}

	require.True(t, checkOf(a), "first check of a")
	require.False(t, checkOf(a), "a again within the window")
	require.True(t, checkOf(b), "b is not held back by a")

	now = now.Add(29 * time.Second)
	require.False(t, checkOf(a), "a one second before its window ends")

	now = now.Add(time.Second)
	require.True(t, checkOf(a), "a once its window has passed")

	now = now.Add(31 * time.Second)
	require.True(t, checkOf(a), "a again after another window")
	require.NotContains(t, recent.checked, b, "b's old entry is swept")

	// A parent claimed after a sweep expires on its own age, not at the next sweep.
	c, d := chainhash.Hash{0xc}, chainhash.Hash{0xd}
	now = now.Add(time.Second)
	require.True(t, checkOf(c), "c, a second after the last sweep")
	now = now.Add(29 * time.Second)
	require.True(t, checkOf(d), "d, whose claim sweeps but keeps c")
	now = now.Add(time.Second)
	require.True(t, checkOf(c), "c once its own window has passed, before the next sweep")

	// A check still running holds its parent past the window, through a sweep, until it finishes.
	e := chainhash.Hash{0xe}
	require.Empty(t, recent.claim(e), "e's check starts")
	require.Equal(t, stuckFlagSkipRunning, recent.claim(e), "e while its check runs")
	now = now.Add(time.Minute)
	require.Equal(t, stuckFlagSkipRunning, recent.claim(e), "e's check is still running a window later")
	require.Contains(t, recent.checked, e, "a running check is not swept")
	recent.release(e)
	require.Empty(t, recent.claim(e), "e once its check has finished and its window passed")
	recent.release(e)
	require.Equal(t, stuckFlagSkipRecent, recent.claim(e), "e within the window of its finished check")

	// Check releases what it claims, so the parent is checked again once its window has passed.
	f := chainhash.Hash{0xf}
	store := &fakeStuckStore{state: &StuckFlagState{TxHash: f, Records: []StuckFlagRecord{{Index: 0, Creating: true}}}}
	check := RefusedSpendCheck{Store: store, Step: settings.LaneMigrationShadow, Judge: fixedJudge{mined: true}, Caller: "recent", Recent: recent}
	initStuckFlagMetrics()
	skippedRecent := prometheusStuckFlags.WithLabelValues(stuckFlagOutcomeSkipped, "none", "master", "recent", stuckFlagSkipRecent)
	before := testutil.ToFloat64(skippedRecent)

	// A caller can return before its check releases the claim, so wait for the release.
	waitReleased := func(parent chainhash.Hash) {
		require.Eventually(t, func() bool {
			recent.mu.Lock()
			defer recent.mu.Unlock()

			return !recent.checked[parent].running
		}, 5*time.Second, time.Millisecond, "the check finishes")
	}

	check.Check(context.Background(), &warnCounter{}, []chainhash.Hash{f})
	waitReleased(f)
	check.Check(context.Background(), &warnCounter{}, []chainhash.Hash{f})
	require.Equal(t, 1, store.reads, "f is not checked again within its window")
	require.InDelta(t, 1, testutil.ToFloat64(skippedRecent)-before, 0, "the skipped check is counted")

	now = now.Add(time.Minute)
	check.Check(context.Background(), &warnCounter{}, []chainhash.Hash{f})
	require.Equal(t, 2, store.reads, "f is checked again after its window")

	// A refusal holds the window too: a parent mined after its check found it unmined waits it out.
	h := chainhash.Hash{0x11}
	judge := &turningJudge{minedLater: true}
	refusing := &fakeStuckStore{state: &StuckFlagState{TxHash: h, Records: []StuckFlagRecord{{Index: 0, Creating: true}}}}
	refusedCheck := RefusedSpendCheck{Store: refusing, Step: settings.LaneMigrationLanes, Judge: judge, Caller: "recent", Recent: recent}
	require.False(t, refusedCheck.Check(context.Background(), &warnCounter{}, []chainhash.Hash{h}), "h is not mined yet")
	waitReleased(h)

	before = testutil.ToFloat64(skippedRecent)
	require.False(t, refusedCheck.Check(context.Background(), &warnCounter{}, []chainhash.Hash{h}), "h, mined since, keeps its refusal within the window")
	require.Equal(t, 1, judge.calls, "h is judged once within its window")
	require.InDelta(t, 1, testutil.ToFloat64(skippedRecent)-before, 0, "skipped as checked recently")

	now = now.Add(time.Minute)
	require.True(t, refusedCheck.Check(context.Background(), &warnCounter{}, []chainhash.Hash{h}), "h is cleared once its window has passed")
	require.Equal(t, 2, judge.calls, "h is judged again after its window")

	// A parent stays claimed while its store call runs on past the caller's deadline and the window.
	g := chainhash.Hash{0x10}
	gate := make(chan struct{})
	slow := &fakeStuckStore{state: &StuckFlagState{TxHash: g, Records: []StuckFlagRecord{{Index: 0, Creating: true}}}, beforeClear: func() { <-gate }}
	slowCheck := RefusedSpendCheck{Store: slow, Step: settings.LaneMigrationLanes, Judge: fixedJudge{mined: true}, Caller: "recent", Recent: recent, Timeout: 20 * time.Millisecond}
	require.False(t, slowCheck.Check(context.Background(), &warnCounter{}, []chainhash.Hash{g}), "the caller stops waiting at its deadline")

	skippedRunning := prometheusStuckFlags.WithLabelValues(stuckFlagOutcomeSkipped, "none", "master", "recent", stuckFlagSkipRunning)
	runningBefore := testutil.ToFloat64(skippedRunning)
	require.False(t, slowCheck.Check(context.Background(), &warnCounter{}, []chainhash.Hash{g}), "a child refused while g's check runs is skipped")
	require.InDelta(t, 1, testutil.ToFloat64(skippedRunning)-runningBefore, 0, "skipped as check_running")
	require.Equal(t, stuckFlagSkipRunning, recent.claim(g), "g while its store call runs on")
	now = now.Add(time.Minute)
	require.Equal(t, stuckFlagSkipRunning, recent.claim(g), "g a window later, its store call still running")
	close(gate)
	require.Eventually(t, func() bool { return recent.claim(g) == "" }, 5*time.Second, time.Millisecond, "g once its store call has ended")
	recent.release(g)

	var none *RecentStuckFlagChecks
	require.Empty(t, none.claim(a))
	require.Empty(t, none.claim(a), "nil allows every check")
	none.release(a)
}
