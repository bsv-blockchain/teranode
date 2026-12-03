package blockvalidation

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/nullstore"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// spendRetrySpyStore wraps NullStore; spend-phase SpendAndCreate behaviour is
// scripted per tx hash, while create-phase calls fall through to NullStore so
// the create leg of createAndSpendUTXOsForBatch stays exercised.
type spendRetrySpyStore struct {
	*nullstore.NullStore
	mu sync.Mutex
	// failuresLeft[txid] = how many times a spend-phase call should fail with failErr[txid]
	failuresLeft map[chainhash.Hash]int
	failErr      map[chainhash.Hash]error
	// failSpends[txid] is returned beside failErr[txid], as a store returns the refused spends.
	failSpends map[chainhash.Hash][]*utxo.Spend
	spendCalls atomic.Int64
}

// SpendAndCreateMulti runs the list one transaction at a time through this store's
// SpendAndCreate, so the wrapper sees every call quick validation makes when it applies a
// batch as one list.
func (s *spendRetrySpyStore) SpendAndCreateMulti(ctx context.Context, txs []*bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) ([]utxo.SpendAndCreateMultiResult, error) {
	return utxo.DefaultSpendAndCreateMulti(ctx, s, utxo.UniformSpendAndCreateMultiWidths(1), txs, blockHeight, opts...)
}

func (s *spendRetrySpyStore) SpendAndCreate(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) (*meta.Data, []*utxo.Spend, error) {
	options, err := utxo.ParseCreateOptions(opts...)
	if err != nil {
		return nil, nil, err
	}

	if options.CreateOnly {
		return s.NullStore.SpendAndCreate(ctx, tx, blockHeight, opts...)
	}

	s.spendCalls.Add(1)
	h := *tx.TxIDChainHash()
	s.mu.Lock()
	defer s.mu.Unlock()
	if n, ok := s.failuresLeft[h]; ok && n > 0 {
		s.failuresLeft[h] = n - 1
		return nil, s.failSpends[h], s.failErr[h]
	}
	return nil, nil, nil
}

func newSpendRetryHarness(t *testing.T, spy *spendRetrySpyStore) (*BlockValidation, *model.Block, []*bt.Tx) {
	t.Helper()

	tSettings := test.CreateBaseTestSettings(t)

	u := &BlockValidation{
		logger:            ulogger.TestLogger{},
		settings:          tSettings,
		utxoStore:         spy,
		spendRetryBackoff: time.Millisecond,
	}

	// three distinct txs (coinbase-style, distinct via locktime)
	txs := make([]*bt.Tx, 3)
	for i := range txs {
		tx := bt.NewTx()
		tx.LockTime = uint32(i + 1)
		txs[i] = tx
	}

	block := &model.Block{Height: 100, Header: model.GenesisBlockHeader}

	return u, block, txs
}

// A hard failure must fail the wave without tearing down the store calls already running
// beside it. errgroup.WithContext cancels its context on the first non-nil return, and that
// context is the one the store call runs under; SpendAndCreate is not atomic on any backend,
// so a cancel landing between its spend and its create is how a transaction ends up with its
// inputs spent and no row of its own. The goroutines therefore record their outcome and return
// nil, and this pins that: a sibling that is mid-call when another item hard-fails still sees a
// live context and still completes, and the wave still returns the hard failure.
func TestApplyTxsWithRetry_HardFailDoesNotCancelSiblingsMidCall(t *testing.T) {
	spy := &spendRetrySpyStore{failuresLeft: map[chainhash.Hash]int{}, failErr: map[chainhash.Hash]error{}}
	u, block, txs := newSpendRetryHarness(t, spy)

	items := make([]txApply, len(txs))
	for i, tx := range txs {
		items[i] = txApply{tx: tx}
	}

	failing := *txs[0].TxIDChainHash()

	// Cancellations come back over a buffered channel rather than a shared variable: every
	// sibling would write it at once if the guard ever regressed, which is a data race in the
	// very run that is supposed to report the regression.
	var (
		siblingStarted = make(chan struct{})
		failed         = make(chan struct{})
		siblingCtxErrs = make(chan error, len(txs))
		siblingDone    atomic.Int64
		startOnce      sync.Once
	)

	err := u.applyTxsWithRetry(context.Background(), block, "test", items, 3,
		func(ctx context.Context, item txApply) error {
			if *item.tx.TxIDChainHash() == failing {
				// Wait until a sibling is genuinely inside its call, so the cancel this test
				// is looking for would land mid-call rather than before one starts.
				<-siblingStarted
				close(failed)

				return errors.NewTxInvalidError("hard fail")
			}

			startOnce.Do(func() { close(siblingStarted) })
			<-failed

			// The sibling is mid-call at the instant the hard failure is recorded. Give the
			// cancellation a real chance to arrive rather than racing it: if the failing
			// goroutine returned its error to the errgroup, applyCtx is cancelled within
			// microseconds and Done fires long before this timer.
			select {
			case <-ctx.Done():
				siblingCtxErrs <- ctx.Err()
			case <-time.After(250 * time.Millisecond):
			}

			siblingDone.Add(1)

			return nil
		})

	close(siblingCtxErrs)

	require.Error(t, err, "the wave fails on the hard error")
	require.Empty(t, siblingCtxErrs, "a hard failure must not cancel a sibling that is mid store call")
	require.Equal(t, int64(len(txs)-1), siblingDone.Load(), "every sibling ran to completion")
}

func TestSpendBatchWithRetry(t *testing.T) {
	t.Run("clean spends: one call each, no retries", func(t *testing.T) {
		spy := &spendRetrySpyStore{failuresLeft: map[chainhash.Hash]int{}, failErr: map[chainhash.Hash]error{}}
		u, block, txs := newSpendRetryHarness(t, spy)

		require.NoError(t, u.spendBatchWithRetry(context.Background(), block, txs, false))
		require.Equal(t, int64(3), spy.spendCalls.Load())
	})

	t.Run("transient failure converges: retried tx succeeds on attempt 2", func(t *testing.T) {
		spy := &spendRetrySpyStore{failuresLeft: map[chainhash.Hash]int{}, failErr: map[chainhash.Hash]error{}}
		u, block, txs := newSpendRetryHarness(t, spy)

		h := *txs[1].TxIDChainHash()
		spy.failuresLeft[h] = 1
		spy.failErr[h] = errors.NewStorageError("transient device overload") // retryable class

		require.NoError(t, u.spendBatchWithRetry(context.Background(), block, txs, false))
		// 3 first-attempt + 1 retry
		require.Equal(t, int64(4), spy.spendCalls.Load())
	})

	t.Run("conflicting spend fails hard, never retried", func(t *testing.T) {
		spy := &spendRetrySpyStore{failuresLeft: map[chainhash.Hash]int{}, failErr: map[chainhash.Hash]error{}}
		u, block, txs := newSpendRetryHarness(t, spy)

		h := *txs[0].TxIDChainHash()
		spy.failuresLeft[h] = 999
		spy.failErr[h] = errors.NewTxConflictingError("conflicting")

		err := u.spendBatchWithRetry(context.Background(), block, txs, false)
		require.Error(t, err)
		require.True(t, errors.Is(err, errors.ErrTxConflicting) || errors.Is(err, errors.ErrProcessing), "hard fail must surface the conflict")
		require.Equal(t, int64(3), spy.spendCalls.Load()) // first attempt only — never retried
	})

	t.Run("non-retryable error fails hard on first attempt", func(t *testing.T) {
		spy := &spendRetrySpyStore{failuresLeft: map[chainhash.Hash]int{}, failErr: map[chainhash.Hash]error{}}
		u, block, txs := newSpendRetryHarness(t, spy)

		h := *txs[2].TxIDChainHash()
		spy.failuresLeft[h] = 1
		spy.failErr[h] = errors.NewTxInvalidError("bad tx") // not retryable

		require.Error(t, u.spendBatchWithRetry(context.Background(), block, txs, false))
	})

	t.Run("a cancelled context surfaces as a context error and spends nothing", func(t *testing.T) {
		spy := &spendRetrySpyStore{failuresLeft: map[chainhash.Hash]int{}, failErr: map[chainhash.Hash]error{}}
		u, block, txs := newSpendRetryHarness(t, spy)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		err := u.spendBatchWithRetry(ctx, block, txs, false)
		require.Error(t, err)
		// A context error, not a processing one: the legacy park's commit classifier reads a
		// processing error as a verdict on the block and drops it.
		require.True(t, errors.IsContextError(err), "a cancel must surface as a context error, got: %v", err)
		require.Equal(t, int64(0), spy.spendCalls.Load())
	})

	t.Run("no progress: permanently-retryable tx gives up with error", func(t *testing.T) {
		spy := &spendRetrySpyStore{failuresLeft: map[chainhash.Hash]int{}, failErr: map[chainhash.Hash]error{}}
		u, block, txs := newSpendRetryHarness(t, spy)

		h := *txs[1].TxIDChainHash()
		spy.failuresLeft[h] = 999
		spy.failErr[h] = errors.NewStorageError("still overloaded")

		err := u.spendBatchWithRetry(context.Background(), block, txs, false)
		require.Error(t, err)
		// gave up on no-progress after attempt 1 (same 1 tx failing), NOT after 10 attempts:
		// 3 first-attempt calls + 1 retry call = 4
		require.Equal(t, int64(4), spy.spendCalls.Load())
	})
}

// stuckSpyStore is the spy with a stuck-flag clear over one parent's state, counting what quick
// validation's check does to it.
type stuckSpyStore struct {
	*spendRetrySpyStore
	state   *utxo.StuckFlagState
	touched int
	reads   int
	clears  int
}

func (s *stuckSpyStore) ReadStuckFlags(context.Context, chainhash.Hash) (*utxo.StuckFlagState, error) {
	s.touched++
	s.reads++

	return s.state, nil
}

func (s *stuckSpyStore) ClearStuckFlags(ctx context.Context, _ chainhash.Hash, decide utxo.StuckFlagDecision) (*utxo.StuckFlagState, []utxo.StuckFlagRecord, error) {
	s.touched++

	if err := decide(ctx, s.state); err != nil {
		return s.state, nil, err
	}

	s.clears++

	return s.state, s.state.StuckRecords(), nil
}

// blockJudge answers every stuck-flag judgement with mined.
type blockJudge bool

func (j blockJudge) MinedOnMainChain(context.Context, *utxo.StuckFlagState) (bool, string, error) {
	if j {
		return true, "", nil
	}

	return false, utxo.StuckFlagNotMined, nil
}

func (j blockJudge) Basis() string { return utxo.StuckFlagBasisRows }

// TestQuickValidateStuckFlagRetry pins the stuck-flag check at quick validation's three spend sites,
// for a spend refused TX_CREATING: nothing at off, a check that writes nothing at shadow, and at
// lanes a clear of a mined parent and one more try, which is the only one even if it fails again.
func TestQuickValidateStuckFlagRetry(t *testing.T) {
	sites := []struct {
		name  string
		apply func(u *BlockValidation, block *model.Block, txs []*bt.Tx) error
	}{
		{name: "spendBatchWithRetry", apply: func(u *BlockValidation, block *model.Block, txs []*bt.Tx) error {
			return u.spendBatchWithRetry(context.Background(), block, txs, false)
		}},
		{name: "applyOneByOne", apply: func(u *BlockValidation, block *model.Block, txs []*bt.Tx) error {
			return u.applyOneByOne(context.Background(), block, txs, make([]int, len(txs)), false, false, func(*bt.Tx, int) {})
		}},
		{name: "applyList", apply: func(u *BlockValidation, block *model.Block, txs []*bt.Tx) error {
			txids := make([]chainhash.Hash, len(txs))
			for i, tx := range txs {
				txids[i] = *tx.TxIDChainHash()
			}

			return u.applyList(context.Background(), block, txs, txids, make([]int, len(txs)), false, false, func(*bt.Tx, int) {})
		}},
	}

	cases := []struct {
		name  string
		step  settings.LaneMigration
		mined bool
		// refusals is how many calls the store refuses before it accepts the spend.
		refusals    int
		wantErr     bool
		wantTouched int
		wantReads   int
		wantClears  int
	}{
		{name: "off: no check", step: settings.LaneMigrationOff, mined: true, refusals: 1, wantErr: true},
		{name: "shadow: check only", step: settings.LaneMigrationShadow, mined: true, refusals: 1, wantErr: true, wantTouched: 1, wantReads: 1},
		{name: "lanes: cleared and retried", step: settings.LaneMigrationLanes, mined: true, refusals: 1, wantTouched: 1, wantClears: 1},
		{name: "lanes: not mined, not retried", step: settings.LaneMigrationLanes, refusals: 1, wantErr: true, wantTouched: 1},
		{name: "lanes: refused again after the clear, checked once", step: settings.LaneMigrationLanes, mined: true, refusals: 2, wantErr: true, wantTouched: 1, wantClears: 1},
	}

	for _, site := range sites {
		for _, tc := range cases {
			t.Run(site.name+"/"+tc.name, func(t *testing.T) {
				spy := &spendRetrySpyStore{failuresLeft: map[chainhash.Hash]int{}, failErr: map[chainhash.Hash]error{}, failSpends: map[chainhash.Hash][]*utxo.Spend{}}
				store := &stuckSpyStore{spendRetrySpyStore: spy}

				u, block, txs := newSpendRetryHarness(t, spy)
				u.utxoStore = store
				u.settings.UtxoStore.LaneMigration = tc.step
				u.stuckFlagJudge = blockJudge(tc.mined)

				parent := chainhash.Hash{0x7a}
				store.state = &utxo.StuckFlagState{TxHash: parent, Records: []utxo.StuckFlagRecord{{Index: 0, Creating: true}}}

				refusal := errors.NewTxCreatingError("creating")
				h := *txs[1].TxIDChainHash()
				spy.failuresLeft[h] = tc.refusals
				spy.failErr[h] = errors.NewUtxoError("failed to spend utxos", refusal)
				spy.failSpends[h] = []*utxo.Spend{{TxID: &parent, Err: refusal}}

				err := site.apply(u, block, txs)
				if tc.wantErr {
					require.ErrorIs(t, err, errors.ErrTxCreating)
				} else {
					require.NoError(t, err)
				}

				require.Equal(t, tc.wantTouched, store.touched, "stuck-flag store calls")
				require.Equal(t, tc.wantReads, store.reads, "check-only reads")
				require.Equal(t, tc.wantClears, store.clears, "clears")
			})
		}
	}
}

// TestBlockRefusedSpendCheckJudge pins the judge block validation's check gets at each step: none at
// off, the block-ID judge at shadow (none without a blockchain client), the rows judge at lanes.
func TestBlockRefusedSpendCheckJudge(t *testing.T) {
	cases := []struct {
		name       string
		noSettings bool
		step       settings.LaneMigration
		chain      blockchain.ClientI
		wantBasis  string
	}{
		{name: "no settings", noSettings: true},
		{name: "off", step: settings.LaneMigrationOff, chain: &blockchain.Mock{}},
		{name: "shadow", step: settings.LaneMigrationShadow, chain: &blockchain.Mock{}, wantBasis: utxo.StuckFlagBasisBlockIDs},
		{name: "shadow without a blockchain client", step: settings.LaneMigrationShadow},
		{name: "lanes", step: settings.LaneMigrationLanes, wantBasis: utxo.StuckFlagBasisRows},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			u := &BlockValidation{blockchainClient: tc.chain}
			if !tc.noSettings {
				u.settings = test.CreateBaseTestSettings(t)
				u.settings.UtxoStore.LaneMigration = tc.step
			}

			check := u.refusedSpendCheck()
			if tc.wantBasis == "" {
				require.Nil(t, check.Judge)

				return
			}

			require.Equal(t, tc.wantBasis, check.Judge.Basis())
			require.Equal(t, utxo.CallerBlockValidation.String(), check.Caller)
		})
	}
}
