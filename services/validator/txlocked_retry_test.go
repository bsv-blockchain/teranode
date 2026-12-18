package validator

import (
	"context"
	"net/url"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	blockchain_store "github.com/bsv-blockchain/teranode/stores/blockchain"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/nullstore"
	"github.com/bsv-blockchain/teranode/stores/utxo/sql"
	tpostgres "github.com/bsv-blockchain/teranode/test/utils/postgres"
	"github.com/bsv-blockchain/teranode/test/utils/transactions"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/lanereader/lanetest"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/tracing"
	"github.com/ordishs/gocore"
	prometheustestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// TestValidateWithOptions_RetryPredicateByErrorType pins which errors returned
// by the UTXO store's SpendAndCreate get the TX_LOCKED/TX_CREATING retry
// treatment in ValidateWithOptions, and which break out on the first attempt.
//
// NOTE: this uses a fully mocked utxo.Store (utxo.MockUtxostore) rather than
// the sqlitememory SQL store that Validator_test.go's validator tests use. The
// sqlitememory store can genuinely produce ErrTxLocked, via the parent's
// `locked` column -- see
// TestValidator_LockedFlagNotChangedIfBlockAssemblyDidNotStoreTx in
// Validator_test.go -- but it cannot produce ErrTxCreating: that error only
// comes from Aerospike's LuaErrorCodeCreating path
// (stores/utxo/aerospike/spend.go) for a large, multi-record parent still being
// written, which the SQL store has no equivalent state for. Rather than fake
// that condition through a store that cannot express it, this test drives the
// retry predicate directly by injecting each error type at the point where the
// validator's own spend call returns it, which is what the "retry on
// locked/creating" logic actually branches on.
func TestValidateWithOptions_RetryPredicateByErrorType(t *testing.T) {
	// MANDATORY here, for the same reason as in
	// TestValidator_TwoPhaseCommitCompletesAfterTxMetaSerializationFailure
	// (Validator_test.go): the retry loop increments package-level CounterVecs that
	// only New() (via initPrometheusMetrics) populates, so without this they are nil
	// and the retry path panics. Running the whole package hides it — an earlier test
	// happens to have run the sync.Once — so the crash only shows up under -run, which
	// is the documented single-test workflow.
	initPrometheusMetrics()

	tracing.SetupMockTracer()

	// The verdict Aerospike really produces for a still-creating parent. When the
	// Lua layer reports CREATING as a top-level response, handleErrorSpends sets
	// one general error across every spend in the parent's record group
	// (aerospike/spend.go:1001), and Spend then returns them nested inside a
	// top-level utxo error (aerospike/spend.go:525).
	aerospikeCreatingErr := errors.NewTxCreatingError("parent still being written (multi-record create)")

	tests := []struct {
		name      string
		returnErr error
		// returnSpends is the []*utxo.Spend returned alongside returnErr. Only
		// the Aerospike-shaped case needs it; nil elsewhere.
		returnSpends []*utxo.Spend
		// wantSentinel is the error the retry predicate must still find after
		// validateInternal has finished rewriting the wrap chain. Defaults to
		// returnErr when nil.
		wantSentinel error
		wantRetried  bool
		// wantCondition is the value the "condition" label must carry on both
		// counters. Only meaningful when wantRetried is true. These label values
		// are promised to operators by docs/references/prometheusMetrics.md and by
		// the validator_txlocked_maxRetries help text, so they are pinned here.
		wantCondition string
	}{
		{
			name:          "TX_LOCKED is retried to the configured budget",
			returnErr:     errors.NewTxLockedError("parent still committing its own two-phase commit"),
			wantRetried:   true,
			wantCondition: "TX_LOCKED",
		},
		{
			name:          "TX_CREATING is retried to the configured budget",
			returnErr:     errors.NewTxCreatingError("parent still being written (multi-record create)"),
			wantRetried:   true,
			wantCondition: "TX_CREATING",
		},
		{
			// The cases above hand the sentinel back as the top-level error,
			// which is not the shape production takes: the store returns an
			// ErrUtxoError with the per-input verdicts nested underneath. That
			// difference matters because being an ErrUtxoError sends
			// validateInternal down the branch at Validator.go:863, which the
			// other cases never enter -- it walks spentUtxos, can divert to the
			// conflicting-create path, and calls SetWrappedErr. So this case
			// pins that the retry still fires when the sentinel is nested rather
			// than top-level, and that the branch leaves it reachable.
			//
			// SetWrappedErr appends to the end of the chain rather than
			// replacing it, so it cannot lose a sentinel that arrived via the
			// constructor -- verified, not assumed. The exposure that remains is
			// the JoinCapped(maxAggregatedSpendErrs) cap inside the store: with
			// more than ten failing inputs, a verdict sorting past the tenth is
			// dropped before the validator ever sees it. That cap is
			// pre-existing and shared with ErrTxLocked.
			name:      "TX_CREATING is retried when nested in the ErrUtxoError the store returns",
			returnErr: errors.NewUtxoError("failed to spend utxos", aerospikeCreatingErr),
			returnSpends: []*utxo.Spend{
				{Err: aerospikeCreatingErr},
				{Err: aerospikeCreatingErr},
			},
			wantSentinel:  aerospikeCreatingErr,
			wantRetried:   true,
			wantCondition: "TX_CREATING",
		},
		{
			name:        "TX_CONFLICTING breaks out on the first attempt",
			returnErr:   errors.NewTxConflictingError("tx conflicts with chain state"),
			wantRetried: false,
		},
		{
			name:        "a generic processing error breaks out on the first attempt",
			returnErr:   errors.NewProcessingError("unrelated storage failure"),
			wantRetried: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()

			v, mockStore, childTx := newRetryHarness(t, &utxo.MockUtxostore{})
			tSettings := v.settings
			mockStore.On("SpendAndCreate", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
				Return(nil, tc.returnSpends, tc.returnErr)

			opts := &Options{}

			// Counters are package-level and shared across subtests, so compare
			// deltas rather than absolute values.
			retriesBefore := map[string]float64{}
			exhaustedBefore := map[string]float64{}
			for _, c := range []string{"TX_LOCKED", "TX_CREATING"} {
				retriesBefore[c] = prometheustestutil.ToFloat64(prometheusValidatorParentCommitRetries.WithLabelValues(c))
				exhaustedBefore[c] = prometheustestutil.ToFloat64(prometheusValidatorParentCommitExhausted.WithLabelValues(c))
			}

			start := time.Now()
			_, err := v.ValidateWithOptions(ctx, childTx, 2, opts)
			elapsed := time.Since(start)

			require.Error(t, err)

			wantSentinel := tc.wantSentinel
			if wantSentinel == nil {
				wantSentinel = tc.returnErr
			}

			require.True(t, errors.Is(err, wantSentinel), "expected the sentinel to be reachable via errors.Is through the wrap chain, got: %v", err)

			wantCalls := 1
			if tc.wantRetried {
				wantCalls = tSettings.Validator.TxLockedMaxRetries + 1 // 1 initial attempt + N retries

				// 10ms + 20ms backoff between the 3 attempts; assert a floor so a
				// regression that stops sleeping between retries (i.e. retries
				// fire back-to-back with no backoff) is caught. No sleeps beyond
				// what the retry budget itself needs.
				require.GreaterOrEqual(t, elapsed, 30*time.Millisecond, "retried case should have paid the exponential backoff between attempts")
			}
			// No upper bound on elapsed for the non-retried case. The backoff sleep is
			// only reachable between two attempts, so the call count below already
			// proves no sleep happened, and a wall-clock ceiling would only add a
			// scheduler- and GC-sensitive flake under CI contention.

			mockStore.AssertNumberOfCalls(t, "SpendAndCreate", wantCalls)

			// The counters are the observable half of this change: the docs and the
			// setting's help text tell operators to watch these two names with these
			// label values, so a rename or a mislabelled increment has to fail here.
			for _, c := range []string{"TX_LOCKED", "TX_CREATING"} {
				wantRetries, wantExhausted := 0.0, 0.0
				if tc.wantRetried && c == tc.wantCondition {
					wantRetries = float64(tSettings.Validator.TxLockedMaxRetries)
					wantExhausted = 1
				}

				require.Equal(t, wantRetries,
					prometheustestutil.ToFloat64(prometheusValidatorParentCommitRetries.WithLabelValues(c))-retriesBefore[c],
					"parent_commit_retries{condition=%q} delta", c)
				require.Equal(t, wantExhausted,
					prometheustestutil.ToFloat64(prometheusValidatorParentCommitExhausted.WithLabelValues(c))-exhaustedBefore[c],
					"parent_commit_exhausted{condition=%q} delta", c)
			}
		})
	}
}

// newRetryHarness is a validator over store, with a retry budget of 2, and the child transaction
// whose parent store reads as mined with its outputs. store is the mock the caller sets
// SpendAndCreate on.
func newRetryHarness(t *testing.T, store utxo.Store) (*Validator, *utxo.MockUtxostore, *bt.Tx) {
	t.Helper()

	txs := transactions.CreateTestTransactionChainWithCount(t, 3)
	childTx := txs[1]
	require.True(t, childTx.IsExtended(), "test fixture arrives extended, as a submitter's would")

	mockStore, ok := utxo.As[*utxo.MockUtxostore](store)
	require.True(t, ok)

	mockStore.On("GetBlockState").Return(utxo.BlockState{Height: 1, MedianTime: 1700000000})
	t.Cleanup(func() { mockStore.AssertExpectations(t) })
	// One parent per input; validateInternal always fetches the parent's height and outputs in one
	// call, extended or not, and re-extends from the parent's outputs rather than trusting the
	// supplied ones (GHSA-v76m-6vc7-g7c7), so the parent must carry them.
	parentOutput := txs[0].Outputs[childTx.Inputs[0].PreviousTxOutIndex]
	mockStore.On("ParentOutputsForValidation", mock.Anything, mock.Anything).
		Return([]utxo.ParentOutput{{
			Status:        utxo.ParentOutputMined,
			Height:        100,
			Satoshis:      parentOutput.Satoshis,
			LockingScript: parentOutput.LockingScript,
			// Strict lane input at rows and lanes refuses a parent without a valid lane position.
			LanePosition: lane.Pack(9, 1),
		}}, nil)

	tSettings := test.CreateBaseTestSettings(t)
	// Keep the budget small so the backoff (10ms, 20ms, ...) stays cheap while still proving the
	// loop is bounded rather than unbounded or single-shot for the retried cases.
	tSettings.Validator.TxLockedMaxRetries = 2

	v := &Validator{
		logger:      ulogger.TestLogger{},
		utxoStore:   store,
		settings:    tSettings,
		txValidator: NewTxValidator(ulogger.TestLogger{}, tSettings),
		stats:       gocore.NewStat("validator"),
	}

	return v, mockStore, childTx
}

// stuckMockStore is the mock store with a stuck-flag clear over one parent's state, counting what
// the validator's check does to it. Its spend is refused while the parent has a flag and returns
// afterClear once the clear has taken it off, so a retry succeeds only after a real clear.
type stuckMockStore struct {
	*utxo.MockUtxostore
	state      *utxo.StuckFlagState
	refusal    error
	afterClear error
	// hidden puts a storage error in place of the refusal in the returned error, as the stores'
	// ten-input cap does when other inputs failed first; the refused spend is still returned.
	hidden     bool
	reads      int
	clears     int
	spendCalls int
}

func (s *stuckMockStore) SpendAndCreate(context.Context, *bt.Tx, uint32, ...utxo.CreateOption) (*meta.Data, []*utxo.Spend, error) {
	s.spendCalls++

	if s.state.Stuck() {
		spends := []*utxo.Spend{{TxID: &s.state.TxHash, Err: s.refusal}}
		if s.hidden {
			return nil, spends, errors.NewStorageError("ten other inputs failed first")
		}

		return nil, spends, errors.NewUtxoError("failed to spend utxos", s.refusal)
	}

	return nil, nil, s.afterClear
}

func (s *stuckMockStore) ReadStuckFlags(context.Context, chainhash.Hash) (*utxo.StuckFlagState, error) {
	s.reads++

	return s.state, nil
}

func (s *stuckMockStore) ClearStuckFlags(ctx context.Context, _ chainhash.Hash, decide utxo.StuckFlagDecision) (*utxo.StuckFlagState, []utxo.StuckFlagRecord, error) {
	if err := decide(ctx, s.state); err != nil {
		return s.state, nil, err
	}

	s.clears++

	cleared := s.state.StuckRecords()
	for i := range s.state.Records {
		s.state.Records[i].Locked, s.state.Records[i].Creating = false, false
	}

	return s.state, cleared, nil
}

func (s *stuckMockStore) Unwrap() utxo.Store { return s.MockUtxostore }

// minedJudge answers every stuck-flag judgement with mined.
type minedJudge bool

func (j minedJudge) MinedOnMainChain(context.Context, *utxo.StuckFlagState) (bool, string, error) {
	if j {
		return true, "", nil
	}

	return false, utxo.StuckFlagNotMined, nil
}

func (j minedJudge) Basis() string { return utxo.StuckFlagBasisRows }

// TestValidateWithOptions_StuckFlagCheckOnGiveUp pins the stuck-flag check when the TX_LOCKED and
// TX_CREATING retries are spent: nothing at off, a check that writes nothing at shadow and rows,
// and at lanes a clear of a mined parent and one more attempt, whose answer is returned.
func TestValidateWithOptions_StuckFlagCheckOnGiveUp(t *testing.T) {
	initPrometheusMetrics()
	tracing.SetupMockTracer()

	// A code no refusal carries, so errors.Is, which matches teranode errors by code, tells them apart.
	retriedErr := errors.NewInvalidArgumentError("the attempt after the clear")

	cases := []struct {
		name       string
		step       settings.LaneMigration
		refusal    error
		mined      bool
		wantReads  int
		wantClears int
		wantRetry  bool
		hidden     bool
		// noRetries sets validator_txlocked_maxRetries to 0: one attempt, then the check.
		noRetries bool
	}{
		{name: "off: no check", step: settings.LaneMigrationOff, refusal: errors.NewTxCreatingError("creating"), mined: true},
		{name: "shadow: check only", step: settings.LaneMigrationShadow, refusal: errors.NewTxCreatingError("creating"), mined: true, wantReads: 1},
		{name: "rows: check only", step: settings.LaneMigrationRows, refusal: errors.NewTxLockedError("locked"), mined: true, wantReads: 1},
		{name: "lanes: creating cleared and retried", step: settings.LaneMigrationLanes, refusal: errors.NewTxCreatingError("creating"), mined: true, wantClears: 1, wantRetry: true},
		{name: "lanes: locked cleared and retried", step: settings.LaneMigrationLanes, refusal: errors.NewTxLockedError("locked"), mined: true, wantClears: 1, wantRetry: true},
		{name: "lanes: not mined, not retried", step: settings.LaneMigrationLanes, refusal: errors.NewTxCreatingError("creating")},
		{name: "lanes: no retries, still checked, cleared and retried", step: settings.LaneMigrationLanes, refusal: errors.NewTxCreatingError("creating"), mined: true, noRetries: true, wantClears: 1, wantRetry: true},
		{name: "shadow: no retries, still checked", step: settings.LaneMigrationShadow, refusal: errors.NewTxLockedError("locked"), mined: true, noRetries: true, wantReads: 1},
		{name: "off: a refusal hidden by the error cap, no check", step: settings.LaneMigrationOff, refusal: errors.NewTxCreatingError("creating"), mined: true, hidden: true},
		{name: "shadow: a refusal hidden by the error cap, check only", step: settings.LaneMigrationShadow, refusal: errors.NewTxCreatingError("creating"), mined: true, hidden: true, wantReads: 1},
		{name: "lanes: a refusal hidden by the error cap, cleared and retried", step: settings.LaneMigrationLanes, refusal: errors.NewTxLockedError("locked"), mined: true, hidden: true, wantClears: 1, wantRetry: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := &stuckMockStore{MockUtxostore: &utxo.MockUtxostore{}, refusal: tc.refusal, afterClear: retriedErr, hidden: tc.hidden}
			v, _, childTx := newRetryHarness(t, store)
			v.settings.UtxoStore.LaneMigration = tc.step
			v.stuckFlagJudge = minedJudge(tc.mined)

			// At lanes the parent's height comes from its lane position, which this index settles.
			if tc.step == settings.LaneMigrationLanes {
				lanetest.Install(t, lanetest.Options{})
			}

			if tc.noRetries {
				v.settings.Validator.TxLockedMaxRetries = 0
			}

			parent := childTx.Inputs[0].PreviousTxIDChainHash()
			store.state = &utxo.StuckFlagState{TxHash: *parent, Records: []utxo.StuckFlagRecord{{Index: 0, Locked: true, Creating: true}}}

			// A hidden refusal is not retried as a parent still committing: the first attempt is the last.
			budget, wantExhausted := v.settings.Validator.TxLockedMaxRetries+1, 1.0
			if tc.hidden {
				budget, wantExhausted = 1, 0
			}

			condition := "TX_CREATING"
			if errors.Is(tc.refusal, errors.ErrTxLocked) {
				condition = "TX_LOCKED"
			}

			exhausted := prometheusValidatorParentCommitExhausted.WithLabelValues(condition)
			before := prometheustestutil.ToFloat64(exhausted)

			_, err := v.ValidateWithOptions(context.Background(), childTx, 2, &Options{})
			require.Error(t, err)

			wantCalls := budget
			if tc.wantRetry {
				wantCalls++

				require.ErrorIs(t, err, retriedErr, "the retried attempt's answer is returned")
			} else {
				wantErr := tc.refusal
				if tc.hidden {
					wantErr = errors.ErrStorageError
				}

				require.ErrorIs(t, err, wantErr)
				require.NotErrorIs(t, err, retriedErr)
			}

			require.Equal(t, wantCalls, store.spendCalls, "spend calls")
			require.Equal(t, tc.wantReads, store.reads, "check-only reads")
			require.Equal(t, tc.wantClears, store.clears, "clears")
			require.InDelta(t, wantExhausted, prometheustestutil.ToFloat64(exhausted)-before, 0, "a spent budget is counted before the check")
		})
	}
}

// TestRefusedSpendCheckJudge pins the judge the validator's check gets: none without settings or at
// off, the block-ID judge over the blockchain client at shadow (none without one), the rows judge at
// rows and lanes, and the test's judge only where a judge is used at all.
func TestRefusedSpendCheckJudge(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	chainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)
	chain, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, chainStore, nil, nil)
	require.NoError(t, err)

	// The rows judge must read the process's lane reader.
	reader := lanereader.InstallIndex(ulogger.TestLogger{}, lane.NewIndex(100), 100)
	t.Cleanup(func() { lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil) })

	cases := []struct {
		name       string
		noSettings bool
		step       settings.LaneMigration
		chain      blockchain.ClientI
		override   utxo.StuckFlagJudge
		wantJudge  string
		// blockWindow: a block's transactions get the window too, where a check clears nothing.
		blockWindow bool
	}{
		{name: "no settings", noSettings: true, chain: chain},
		{name: "off", step: settings.LaneMigrationOff, chain: chain, override: minedJudge(true), blockWindow: true},
		{name: "shadow", step: settings.LaneMigrationShadow, chain: chain, wantJudge: "block_ids", blockWindow: true},
		{name: "shadow without a blockchain client", step: settings.LaneMigrationShadow, blockWindow: true},
		{name: "rows", step: settings.LaneMigrationRows, wantJudge: "rows", blockWindow: true},
		{name: "lanes, the test's judge", step: settings.LaneMigrationLanes, override: minedJudge(true), wantJudge: "override"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			v := &Validator{blockchainClient: tc.chain, stuckFlagJudge: tc.override, stuckFlagChecks: utxo.NewRecentStuckFlagChecks(time.Minute)}
			if !tc.noSettings {
				v.settings = test.CreateBaseTestSettings(t)
				v.settings.UtxoStore.LaneMigration = tc.step
			}

			check := v.refusedSpendCheck(&Options{InBlock: true})

			switch tc.wantJudge {
			case "":
				require.Nil(t, check.Judge)
			case "override":
				require.Equal(t, tc.override, check.Judge)
			default:
				require.NotNil(t, check.Judge)
				require.Equal(t, tc.wantJudge, check.Judge.Basis())

				if rowJudge, ok := check.Judge.(utxo.RowJudge); ok {
					require.Same(t, reader, rowJudge.Rows, "the rows judge reads the process's lane reader")
				}
			}

			if !tc.noSettings {
				require.Equal(t, utxo.CallerSubtreeValidation.String(), check.Caller)
				if tc.blockWindow {
					require.Same(t, v.stuckFlagChecks, check.Recent, "where a check clears nothing, a block's transactions are checked once a window")
				} else {
					require.Nil(t, check.Recent, "at lanes a block's transactions are checked every time")
				}
				require.Same(t, v.stuckFlagChecks, v.refusedSpendCheck(&Options{}).Recent, "other parents are checked once a window")
			}
		})
	}

	t.Run("New gives the validator its window", func(t *testing.T) {
		store, err := nullstore.NewNullStore()
		require.NoError(t, err)

		built, err := New(context.Background(), ulogger.TestLogger{}, test.CreateBaseTestSettings(t), store, nil, nil, nil, nil, nil)
		require.NoError(t, err)

		v, ok := built.(*Validator)
		require.True(t, ok)
		require.NotNil(t, v.stuckFlagChecks)
		require.Equal(t, 30*time.Second, v.stuckFlagChecks.Window(), "the documented 30 second window")
	})
}

// TestValidateWithOptions_ClearsStuckLockedOnSQL validates, on a real SQLite store, a child of a
// parent mined on the main chain but left locked. Only at lanes, with the parent mined, is the lock
// cleared and the child's spend stored; otherwise the lock stays and the child is refused.
func TestValidateWithOptions_ClearsStuckLockedOnSQL(t *testing.T) {
	initPrometheusMetrics()
	tracing.SetupMockTracer()

	cases := []struct {
		name    string
		step    settings.LaneMigration
		mined   bool
		wantErr bool
	}{
		{name: "lanes, mined: cleared and spent", step: settings.LaneMigrationLanes, mined: true},
		{name: "lanes, not mined: refused, lock kept", step: settings.LaneMigrationLanes, wantErr: true},
		{name: "shadow: refused, lock kept", step: settings.LaneMigrationShadow, mined: true, wantErr: true},
		{name: "off: refused, lock kept", step: settings.LaneMigrationOff, mined: true, wantErr: true},
	}

	// storeURL gives each case a fresh store: SQLite in memory, or a new PostgreSQL database.
	backends := []struct {
		name     string
		storeURL func(t *testing.T) string
	}{
		{name: "sqlite", storeURL: func(*testing.T) string { return "sqlitememory:///stuck" }},
		{name: "postgres", storeURL: func(t *testing.T) string {
			dsn, cleanup, err := tpostgres.SetupTestPostgresContainer()
			if err != nil {
				test.SkipIfContainerUnavailable(t, err)
				t.Fatalf("postgres container unavailable: %v", err)
			}

			t.Cleanup(func() { _ = cleanup() })

			return dsn
		}},
	}

	for _, backend := range backends {
		for _, tc := range cases {
			t.Run(backend.name+"/"+tc.name, func(t *testing.T) {
				// A hung lock wait fails this case by name instead of the whole package.
				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()

				tSettings := test.CreateBaseTestSettings(t)
				tSettings.Validator.TxLockedMaxRetries = 1
				tSettings.UtxoStore.LaneMigration = tc.step

				storeURL, err := url.Parse(backend.storeURL(t))
				require.NoError(t, err)

				store, err := sql.New(ctx, ulogger.TestLogger{}, tSettings, storeURL)
				require.NoError(t, err)
				require.NoError(t, store.SetBlockHeight(2))
				require.NoError(t, store.SetMedianBlockTime(1700000000))

				txs := transactions.CreateTestTransactionChainWithCount(t, 3)
				parent, child := txs[0], txs[1]
				parentHash := *parent.TxIDChainHash()

				_, err = store.Create(ctx, parent, 1, utxo.WithLocked(true), utxo.WithLanePosition(lane.Pack(1, 1)),
					utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 1, BlockHeight: 1, OnLongestChain: true}))
				require.NoError(t, err)

				before, err := store.ReadStuckFlags(ctx, parentHash)
				require.NoError(t, err)
				require.True(t, before.Stuck(), "the parent starts locked")

				v := &Validator{
					logger:         ulogger.TestLogger{},
					utxoStore:      store,
					settings:       tSettings,
					txValidator:    NewTxValidator(ulogger.TestLogger{}, tSettings),
					stats:          gocore.NewStat("validator"),
					stuckFlagJudge: minedJudge(tc.mined),
				}

				_, err = v.ValidateWithOptions(ctx, child, 2, &Options{})
				if tc.wantErr {
					require.ErrorIs(t, err, errors.ErrTxLocked)
				} else {
					require.NoError(t, err)
				}

				after, err := store.ReadStuckFlags(ctx, parentHash)
				require.NoError(t, err)
				require.Equal(t, tc.wantErr, after.Stuck(), "the parent's lock")

				input := child.Inputs[0]
				utxoHash, err := util.UTXOHashFromInput(input)
				require.NoError(t, err)

				res, err := store.GetSpend(ctx, &utxo.Spend{TxID: &parentHash, Vout: input.PreviousTxOutIndex, UTXOHash: utxoHash})
				require.NoError(t, err)
				require.Equal(t, !tc.wantErr, res.SpendingData != nil, "the child's spend of the parent's output")
			})
		}
	}
}
