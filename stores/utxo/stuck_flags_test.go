package utxo

import (
	"context"
	"slices"
	"testing"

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
}

func (f *fakeStuckStore) ReadStuckFlags(context.Context, chainhash.Hash) (*StuckFlagState, error) {
	f.reads++

	return f.state, f.readErr
}

func (f *fakeStuckStore) ClearStuckFlags(ctx context.Context, hash chainhash.Hash, decide StuckFlagDecision) (*StuckFlagState, []StuckFlagRecord, error) {
	if f.readErr != nil {
		return nil, nil, f.readErr
	}

	if f.vanishAfter > 0 && f.clears >= f.vanishAfter {
		return nil, nil, errors.NewTxNotFoundError("gone")
	}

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
// between two attempts.
type turningJudge struct{ calls int }

func (j *turningJudge) MinedOnMainChain(context.Context, *StuckFlagState) (bool, string, error) {
	j.calls++

	if j.calls == 1 {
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
