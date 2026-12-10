package blockvalidation

import (
	"context"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	blockchain_store "github.com/bsv-blockchain/teranode/stores/blockchain"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	utxoaerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/nullstore"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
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
	// failFirst[txid] are returned one per call, before the failures failuresLeft counts.
	failFirst map[chainhash.Hash][]spyFailure
	// multiErrs is how many list calls fail whole, with a storage error, before one runs.
	multiErrs  int
	spendCalls atomic.Int64
	// expiredCalls counts spend calls made with a context already done.
	expiredCalls atomic.Int64
	// callsByTx counts the spend-phase calls for each transaction.
	callsByTx map[chainhash.Hash]int
	// spendLanes[txid] is the lane position the last spend-phase call named.
	spendLanes map[chainhash.Hash]uint64
}

// SpendAndCreateMulti runs the list one transaction at a time through this store's
// SpendAndCreate, so the wrapper sees every call quick validation makes when it applies a
// batch as one list.
func (s *spendRetrySpyStore) SpendAndCreateMulti(ctx context.Context, txs []*bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) ([]utxo.SpendAndCreateMultiResult, error) {
	s.mu.Lock()
	if s.multiErrs > 0 {
		s.multiErrs--
		s.mu.Unlock()

		return nil, errors.NewStorageError("the list call failed")
	}
	s.mu.Unlock()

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
	if ctx.Err() != nil {
		s.expiredCalls.Add(1)
	}
	h := *tx.TxIDChainHash()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.callsByTx != nil {
		s.callsByTx[h]++
	}

	if s.spendLanes != nil {
		s.spendLanes[h] = options.LanePosition
	}

	if fails := s.failFirst[h]; len(fails) > 0 {
		s.failFirst[h] = fails[1:]
		return nil, fails[0].spends, fails[0].err
	}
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

// A detached store call's bound is the spend wait plus the rollback as the stores resolve them, so
// a timeout set to zero counts as its default (30 s wait, 120 s rollback).
func TestDetachedStoreCallBound(t *testing.T) {
	for _, tc := range []struct {
		name           string
		wait, rollback time.Duration
		want           time.Duration
	}{
		{"zero wait takes the 30 s default", 0, 15 * time.Second, 45 * time.Second},
		{"both zero take the defaults", 0, 0, 150 * time.Second},
		{"set values add", 10 * time.Second, 20 * time.Second, 30 * time.Second},
		{"zero rollback takes the 120 s default", 10 * time.Second, 0, 130 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tSettings := test.CreateBaseTestSettings(t)
			tSettings.UtxoStore.SpendWaitTimeout = tc.wait
			tSettings.UtxoStore.SpendRollbackTimeout = tc.rollback

			u := &BlockValidation{settings: tSettings}

			require.Equal(t, tc.want, u.detachedStoreCallBound())
		})
	}

	require.Equal(t, 150*time.Second, (&BlockValidation{}).detachedStoreCallBound(), "no settings")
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

	// The transactions spendBatchWithRetry spends have no record. At shadow, below the highest
	// checkpoint and with no catch-up checkpoint override, their spends write the checkpoint marker
	// into each parent's slot; otherwise none.
	for _, tc := range []struct {
		name      string
		migration settings.LaneMigration
		height    uint32
		override  bool
		want      uint64
	}{
		{"shadow below the checkpoint: the checkpoint marker", settings.LaneMigrationShadow, 100, false, lane.CheckpointSpender},
		{"shadow above the checkpoint: nothing", settings.LaneMigrationShadow, 2000, false, lane.None},
		{"off: nothing", settings.LaneMigrationOff, 100, false, lane.None},
		{"a catch-up checkpoint override: nothing", settings.LaneMigrationShadow, 100, true, lane.None},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spy := &spendRetrySpyStore{failuresLeft: map[chainhash.Hash]int{}, failErr: map[chainhash.Hash]error{}, spendLanes: map[chainhash.Hash]uint64{}}
			u, block, txs := newSpendRetryHarness(t, spy)

			params := *u.settings.ChainCfgParams
			params.Checkpoints = []chaincfg.Checkpoint{{Height: 1000, Hash: &chainhash.Hash{0xff}}}
			u.settings.ChainCfgParams = &params
			u.settings.UtxoStore.LaneMigration = tc.migration
			block.Height = tc.height

			if tc.override {
				u.settings.BlockValidation.CatchupCheckpointHash = (&chainhash.Hash{0xee}).String()
				u.settings.BlockValidation.CatchupCheckpointHeight = 500
			}

			require.NoError(t, u.spendBatchWithRetry(context.Background(), block, txs, false))
			require.Len(t, spy.spendLanes, len(txs))

			for _, position := range spy.spendLanes {
				require.Equal(t, tc.want, position)
			}
		})
	}

	// A store that spends many transactions at once gets the pass in one call; a transaction that
	// fails there goes through the per-transaction path, retries included.
	for _, tc := range []struct {
		name            string
		fail            func(spy *spendRetrySpyStore, txs []*bt.Tx)
		wantSpendCalls  int64
		waitTimeout     time.Duration
		rollbackTimeout time.Duration
		minCallBudget   time.Duration
	}{
		{"clean: one grouped call, nothing after", func(*spendRetrySpyStore, []*bt.Tx) {}, 3, 0, 0, 0},
		{"a failure in the grouped call is spent again on its own", func(spy *spendRetrySpyStore, txs []*bt.Tx) {
			spy.failuresLeft[*txs[1].TxIDChainHash()] = 1
			spy.failErr[*txs[1].TxIDChainHash()] = errors.NewStorageError("transient device overload")
		}, 4, 0, 0, 0},
		{"zero spend wait uses the store default", func(*spendRetrySpyStore, []*bt.Tx) {}, 3, 0, 15 * time.Second, 45 * time.Second},
		{"zero rollback uses the store default", func(*spendRetrySpyStore, []*bt.Tx) {}, 3, 15 * time.Second, 0, 135 * time.Second},
	} {
		t.Run("grouped store: "+tc.name, func(t *testing.T) {
			spy := &groupedSpendSpyStore{spendRetrySpyStore: &spendRetrySpyStore{failuresLeft: map[chainhash.Hash]int{}, failErr: map[chainhash.Hash]error{}}}
			u, block, txs := newSpendRetryHarness(t, spy.spendRetrySpyStore)
			u.utxoStore = spy
			if tc.minCallBudget > 0 {
				u.settings.UtxoStore.SpendWaitTimeout = tc.waitTimeout
				u.settings.UtxoStore.SpendRollbackTimeout = tc.rollbackTimeout
			}
			tc.fail(spy.spendRetrySpyStore, txs)

			require.NoError(t, u.spendBatchWithRetry(context.Background(), block, txs, false))
			require.Equal(t, [][]*bt.Tx{txs}, spy.multiCalls)
			require.Equal(t, tc.wantSpendCalls, spy.spendCalls.Load())
			if tc.minCallBudget > 0 {
				require.Len(t, spy.callCtxs, 1)
				require.GreaterOrEqual(t, spy.callCtxs[0].remaining, tc.minCallBudget-time.Second)
			}
		})
	}

	t.Run("grouped store: under strict lane input a spend of a parent without a position goes on its own", func(t *testing.T) {
		for _, missing := range []bool{true, false} {
			spy := &groupedSpendSpyStore{spendRetrySpyStore: &spendRetrySpyStore{failuresLeft: map[chainhash.Hash]int{}, failErr: map[chainhash.Hash]error{}}}
			u, block, txs := newSpendRetryHarness(t, spy.spendRetrySpyStore)

			for i, tx := range txs {
				in := &bt.Input{PreviousTxOutIndex: 0, SequenceNumber: bt.DefaultSequenceNumber}
				require.NoError(t, in.PreviousTxIDAdd(&chainhash.Hash{byte(i + 1)}))
				tx.Inputs = append(tx.Inputs, in)
			}

			second := lane.Pack(3, 2)
			if missing {
				second = lane.None
			}

			strict := &strictGroupedSpendSpyStore{groupedSpendSpyStore: spy, positions: map[chainhash.Hash]uint64{
				{1}: lane.Pack(3, 1), {2}: second, {3}: lane.Pack(3, 3),
			}}
			u.utxoStore = strict

			require.NoError(t, u.spendBatchWithRetry(context.Background(), block, txs, false))

			if !missing {
				require.Equal(t, [][]*bt.Tx{txs}, spy.multiCalls, "every parent holds a position: one grouped call")
				continue
			}

			require.Equal(t, [][]*bt.Tx{{txs[0], txs[2]}}, spy.multiCalls, "the grouped call leaves the refused spend out")
			require.Equal(t, int64(3), spy.spendCalls.Load(), "and it is spent on its own, where its own call checks it")
		}
	})

	// A cancel stops later grouped calls, as it stops per-transaction calls that have not started;
	// each call runs detached under its own deadline.
	t.Run("grouped store: a cancel during one grouped call starts no later call", func(t *testing.T) {
		// The harness's transactions have no inputs, so a bound of 0 closes each call after one.
		chunk := groupedSpendChunkSpends
		groupedSpendChunkSpends = 0
		t.Cleanup(func() { groupedSpendChunkSpends = chunk })

		spy := &groupedSpendSpyStore{spendRetrySpyStore: &spendRetrySpyStore{failuresLeft: map[chainhash.Hash]int{}, failErr: map[chainhash.Hash]error{}}}
		u, block, txs := newSpendRetryHarness(t, spy.spendRetrySpyStore)
		u.utxoStore = spy

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		spy.during = cancel

		err := u.spendBatchWithRetry(ctx, block, txs, false)
		require.True(t, errors.Is(err, errors.ErrContextCanceled), "got %v", err)
		require.Equal(t, [][]*bt.Tx{txs[:1]}, spy.multiCalls)
		require.Equal(t, int64(1), spy.spendCalls.Load())
		require.Len(t, spy.callCtxs, 1)

		require.LessOrEqual(t, spy.callCtxs[0].remaining, u.detachedStoreCallBound())
		require.GreaterOrEqual(t, spy.callCtxs[0].remaining, u.detachedStoreCallBound()-time.Second, "the grouped call gets the whole bound")
		require.NoError(t, spy.callCtxs[0].err, "the cancel does not reach the call in flight")
	})

	// A call closes once its spends reach groupedSpendChunkSpends, counted over whole transactions,
	// and a failure in a later call is spent again as that call's own transaction.
	t.Run("grouped store: a call closes at the spend count", func(t *testing.T) {
		chunk := groupedSpendChunkSpends
		groupedSpendChunkSpends = 2
		t.Cleanup(func() { groupedSpendChunkSpends = chunk })

		spy := &groupedSpendSpyStore{spendRetrySpyStore: &spendRetrySpyStore{failuresLeft: map[chainhash.Hash]int{}, failErr: map[chainhash.Hash]error{}}}
		u, block, txs := newSpendRetryHarness(t, spy.spendRetrySpyStore)
		u.utxoStore = spy

		for i, tx := range txs {
			input := &bt.Input{PreviousTxOutIndex: uint32(i)} //nolint:gosec // i is below 3
			require.NoError(t, input.PreviousTxIDAdd(&chainhash.Hash{byte(i + 1)}))
			tx.Inputs = append(tx.Inputs, input)
		}

		spy.callsByTx = map[chainhash.Hash]int{}
		spy.failuresLeft[*txs[2].TxIDChainHash()] = 1
		spy.failErr[*txs[2].TxIDChainHash()] = errors.NewStorageError("transient device overload")

		require.NoError(t, u.spendBatchWithRetry(context.Background(), block, txs, false))
		require.Equal(t, [][]*bt.Tx{txs[:2], txs[2:]}, spy.multiCalls)
		require.Equal(t, map[chainhash.Hash]int{*txs[0].TxIDChainHash(): 1, *txs[1].TxIDChainHash(): 1, *txs[2].TxIDChainHash(): 2}, spy.callsByTx)
	})

	t.Run("grouped store: a cancel during the grouped call fails the pass though every spend succeeded", func(t *testing.T) {
		spy := &groupedSpendSpyStore{spendRetrySpyStore: &spendRetrySpyStore{failuresLeft: map[chainhash.Hash]int{}, failErr: map[chainhash.Hash]error{}}}
		u, block, txs := newSpendRetryHarness(t, spy.spendRetrySpyStore)
		u.utxoStore = spy

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		spy.during = cancel

		err := u.spendBatchWithRetry(ctx, block, txs, false)
		require.True(t, errors.Is(err, errors.ErrContextCanceled), "got %v", err)
		require.Equal(t, int64(3), spy.spendCalls.Load(), "nothing is spent again")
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

// groupedSpendSpyStore is the spy for a store that spends many transactions in one call. Its
// SpendMulti spends each through the spy's own SpendAndCreate and keeps the transactions of each call.
type groupedSpendSpyStore struct {
	*spendRetrySpyStore
	multiCalls [][]*bt.Tx
	// callCtxs holds, for each SpendMulti, the time its context had left and its error once during
	// had run.
	callCtxs []spyCallCtx
	// during runs inside each SpendMulti, before its spends.
	during func()
}

func (s *groupedSpendSpyStore) SpendMulti(ctx context.Context, txs []*bt.Tx, blockHeight uint32, _ []uint64, opts ...utxo.CreateOption) []utxo.SpendMultiResult {
	s.multiCalls = append(s.multiCalls, txs)

	if s.during != nil {
		s.during()
	}

	call := spyCallCtx{err: ctx.Err()}
	if deadline, ok := ctx.Deadline(); ok {
		call.remaining = time.Until(deadline)
	}

	s.callCtxs = append(s.callCtxs, call)

	results := make([]utxo.SpendMultiResult, len(txs))
	for i, tx := range txs {
		_, spends, err := s.SpendAndCreate(ctx, tx, blockHeight, opts...)
		results[i] = utxo.SpendMultiResult{Spends: spends, Err: err}
	}

	return results
}

// strictGroupedSpendSpyStore is the grouped spy under strict lane input, whose parents hold positions.
type strictGroupedSpendSpyStore struct {
	*groupedSpendSpyStore
	positions map[chainhash.Hash]uint64
}

func (s *strictGroupedSpendSpyStore) LaneStrict() bool { return true }

func (s *strictGroupedSpendSpyStore) ReadLanePositions(_ context.Context, txids []chainhash.Hash) (map[chainhash.Hash]uint64, error) {
	read := make(map[chainhash.Hash]uint64, len(txids))

	for _, txid := range txids {
		if position, ok := s.positions[txid]; ok {
			read[txid] = position
		}
	}

	return read, nil
}

// spyCallCtx is what a grouped spy call saw of its context.
type spyCallCtx struct {
	// remaining is zero when the context had no deadline.
	remaining time.Duration
	err       error
}

// spyFailure is one answer the spy store gives before its usual ones.
type spyFailure struct {
	err    error
	spends []*utxo.Spend
}

// stuckSpyStore is the spy with a stuck-flag clear over one parent's state, counting what quick
// validation's check does to it.
type stuckSpyStore struct {
	*spendRetrySpyStore
	// mu guards the counters: spendBatchWithRetry checks its transactions in parallel.
	mu      sync.Mutex
	state   *utxo.StuckFlagState
	touched int
	reads   int
	clears  int
	// clearDelay is how long a clear takes.
	clearDelay time.Duration
	// onClear, when set, runs as a clear finishes.
	onClear func()
	// readDelay is how long a read takes, whatever its context says.
	readDelay time.Duration
	// active is the store calls still running, which a check past its deadline leaves behind.
	active int
}

// settled waits for the store calls still running, then returns the counters.
func (s *stuckSpyStore) settled(t *testing.T) (touched, reads, clears int) {
	require.Eventually(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()

		return s.active == 0
	}, 5*time.Second, time.Millisecond, "the store calls finish")

	s.mu.Lock()
	defer s.mu.Unlock()

	return s.touched, s.reads, s.clears
}

func (s *stuckSpyStore) done() {
	s.mu.Lock()
	s.active--
	s.mu.Unlock()
}

func (s *stuckSpyStore) ReadStuckFlags(context.Context, chainhash.Hash) (*utxo.StuckFlagState, error) {
	s.mu.Lock()
	s.active++
	s.touched++
	s.reads++
	state := s.state
	s.mu.Unlock()

	defer s.done()

	time.Sleep(s.readDelay)

	return state, nil
}

func (s *stuckSpyStore) ClearStuckFlags(ctx context.Context, _ chainhash.Hash, decide utxo.StuckFlagDecision) (*utxo.StuckFlagState, []utxo.StuckFlagRecord, error) {
	s.mu.Lock()
	s.active++
	s.touched++
	s.mu.Unlock()

	defer s.done()

	time.Sleep(s.clearDelay)

	if err := decide(ctx, s.state); err != nil {
		return s.state, nil, err
	}

	s.mu.Lock()
	s.clears++
	s.mu.Unlock()

	if s.onClear != nil {
		s.onClear()
	}

	return s.state, s.state.StuckRecords(), nil
}

// laterJudge answers not mined until its minedFrom-th call, as a parent whose block the node
// learns of between two passes.
type laterJudge struct {
	mu        sync.Mutex
	minedFrom int
	calls     int
}

func (j *laterJudge) MinedOnMainChain(context.Context, *utxo.StuckFlagState) (bool, string, error) {
	j.mu.Lock()
	defer j.mu.Unlock()

	j.calls++
	if j.calls >= j.minedFrom {
		return true, "", nil
	}

	return false, utxo.StuckFlagNotMined, nil
}

func (j *laterJudge) Basis() string { return utxo.StuckFlagBasisRows }

// blockJudge answers every stuck-flag judgement with mined.
type blockJudge bool

func (j blockJudge) MinedOnMainChain(context.Context, *utxo.StuckFlagState) (bool, string, error) {
	if j {
		return true, "", nil
	}

	return false, utxo.StuckFlagNotMined, nil
}

func (j blockJudge) Basis() string { return utxo.StuckFlagBasisRows }

// quickSpendSite is one of quick validation's three spend sites, applying txs as block's.
type quickSpendSite struct {
	name  string
	apply func(ctx context.Context, u *BlockValidation, block *model.Block, txs []*bt.Tx) error
}

func quickSpendSites() []quickSpendSite {
	return []quickSpendSite{
		{name: "spendBatchWithRetry", apply: func(ctx context.Context, u *BlockValidation, block *model.Block, txs []*bt.Tx) error {
			return u.spendBatchWithRetry(ctx, block, txs, false)
		}},
		{name: "applyOneByOne", apply: func(ctx context.Context, u *BlockValidation, block *model.Block, txs []*bt.Tx) error {
			return u.applyOneByOne(ctx, block, txs, make([]int, len(txs)), false, false, func(*bt.Tx, int) {})
		}},
		{name: "applyList", apply: func(ctx context.Context, u *BlockValidation, block *model.Block, txs []*bt.Tx) error {
			txids := make([]chainhash.Hash, len(txs))
			for i, tx := range txs {
				txids[i] = *tx.TxIDChainHash()
			}

			return u.applyList(ctx, block, txs, txids, make([]int, len(txs)), false, false, func(*bt.Tx, int) {})
		}},
	}
}

// TestQuickValidateStuckFlagRetry pins the stuck-flag check at quick validation's three spend sites,
// for a spend refused TX_CREATING: nothing at off, a check that writes nothing at shadow, and at
// lanes a clear of a mined parent and one more try, which is the only one even if it fails again.
func TestQuickValidateStuckFlagRetry(t *testing.T) {
	sites := quickSpendSites()

	cases := []struct {
		name  string
		step  settings.LaneMigration
		mined bool
		// refusals is how many calls the store refuses before it accepts the spend.
		refusals int
		// firstErr, when set, is the store's answer to the first call, before the refusals.
		firstErr error
		// lastAttempt makes every attempt but the last fail with a storage error, so the refusal
		// and its clear come on the last one.
		lastAttempt bool
		// skipSites are the sites the case cannot reach.
		skipSites map[string]bool
		// secondParent refuses a second parent on the pass after the first parent's clear; on the
		// first pass that parent had a storage error.
		secondParent bool
		// sharedParent refuses the third transaction on the same parent as the second.
		sharedParent bool
		// slowSpendsFirst makes the retries before the refusal outlast the check's bound.
		slowSpendsFirst bool
		// slowSecondTx refuses the third transaction on another parent, with reads that outlast
		// the check's bound, so the first check uses up the pass's budget.
		slowSecondTx bool
		// minedFrom, when set, makes the judge answer not mined until its minedFrom-th call.
		minedFrom int
		// slowClear makes the clear outlast the store-call bound.
		slowClear bool
		// cancelDuringClear cancels the block's context as the clear finishes, so no retry may start.
		cancelDuringClear bool
		// slowTwoParents refuses two parents on two passes, with a read that outlasts the check's
		// bound, so each pass's check reaches only its first unchecked parent.
		slowTwoParents bool
		// withStorageErr adds a storage error on another input to each refusal, as Aerospike joins
		// the inputs' errors, so the refusal's error is also retryable.
		withStorageErr bool
		wantErr        bool
		wantTouched    int
		// touchedBySite overrides wantTouched for a site, and clearsBySite wantClears.
		touchedBySite map[string]int
		clearsBySite  map[string]int
		// mayShareBySite marks a site whose checks run at once or one after the other; at once they
		// share one clear, so the store sees one call or two.
		mayShareBySite map[string]bool
		wantReads      int
		wantClears     int
		// childOfRefused makes the third transaction spend the refused one, so in a list the store
		// fails it as ParentFailed beside its parent.
		childOfRefused bool
	}{
		{name: "off: no check", step: settings.LaneMigrationOff, mined: true, refusals: 1, wantErr: true},
		{name: "shadow: check only", step: settings.LaneMigrationShadow, mined: true, refusals: 1, wantErr: true, wantTouched: 1, wantReads: 1},
		{name: "lanes: cleared and retried", step: settings.LaneMigrationLanes, mined: true, refusals: 1, wantTouched: 1, wantClears: 1},
		{name: "lanes: not mined, not retried", step: settings.LaneMigrationLanes, refusals: 1, wantErr: true, wantTouched: 1},
		{name: "lanes: refused again after the clear, checked once", step: settings.LaneMigrationLanes, mined: true, refusals: 2, wantErr: true, wantTouched: 1, wantClears: 1},
		{name: "lanes: a clear on the last attempt still earns its pass", step: settings.LaneMigrationLanes, mined: true, refusals: 1, lastAttempt: true, wantTouched: 1, wantClears: 1,
			// Its no-progress rule ends a lone failing spend after one repeat, and its retry after
			// a clear is a call of its own rather than a pass.
			skipSites: map[string]bool{"spendBatchWithRetry": true}},
		{name: "lanes: a parent not cleared on one pass is checked again on the next", step: settings.LaneMigrationLanes, refusals: 2, withStorageErr: true, minedFrom: 2, wantTouched: 2, wantClears: 1,
			// It retries the storage error itself, and no call is left to refuse after it.
			skipSites: map[string]bool{"applyOneByOne": true}},
		{name: "shadow: a parent refused on two passes is counted once", step: settings.LaneMigrationShadow, mined: true, refusals: 2, withStorageErr: true, wantErr: true, wantTouched: 1, wantReads: 1,
			skipSites: map[string]bool{"applyOneByOne": true, "spendBatchWithRetry": true}},
		{name: "lanes: a slow clear leaves the retry a store-call bound of its own", step: settings.LaneMigrationLanes, mined: true, refusals: 1, slowClear: true, wantTouched: 1, wantClears: 1},
		{name: "lanes: a block cancelled during the clear starts no retry", step: settings.LaneMigrationLanes, mined: true, refusals: 1, cancelDuringClear: true, wantErr: true, wantTouched: 1, wantClears: 1},
		{name: "shadow: a parent a timed-out check never reached is checked on the next pass", step: settings.LaneMigrationShadow, mined: true, withStorageErr: true, slowTwoParents: true, wantErr: true, wantTouched: 2, wantReads: 1,
			skipSites: map[string]bool{"spendBatchWithRetry": true, "applyOneByOne": true}},
		{name: "lanes: spends that outlast the check's bound before the refusal leave the check its budget", step: settings.LaneMigrationLanes, mined: true, refusals: 1, firstErr: errors.NewStorageError("transient"), slowSpendsFirst: true, wantTouched: 1, wantClears: 1},
		{name: "shadow: a slow check uses up the pass's budget, so the next transaction's parent is not read", step: settings.LaneMigrationShadow, mined: true, refusals: 1, slowSecondTx: true, wantErr: true, wantTouched: 1, wantReads: 1,
			skipSites: map[string]bool{"spendBatchWithRetry": true, "applyOneByOne": true}},
		{name: "shadow: two transactions refused on one parent in one pass read it once", step: settings.LaneMigrationShadow, mined: true, refusals: 1, sharedParent: true, wantErr: true, wantTouched: 1, wantReads: 1,
			skipSites: map[string]bool{"spendBatchWithRetry": true, "applyOneByOne": true}},
		{name: "lanes: two transactions refused on one parent each get their retry", step: settings.LaneMigrationLanes, mined: true, refusals: 1, sharedParent: true, wantTouched: 2, wantClears: 2,
			mayShareBySite: map[string]bool{"spendBatchWithRetry": true},
			// The list refuses both in one pass, and the second reuses the first's answer.
			touchedBySite: map[string]int{"applyList": 1}, clearsBySite: map[string]int{"applyList": 1}},
		{name: "lanes: a second parent refused on a later pass is checked too", step: settings.LaneMigrationLanes, mined: true, secondParent: true, wantTouched: 2, wantClears: 2,
			// They check once per call and retry once; a second refusal fails as it does today.
			skipSites: map[string]bool{"spendBatchWithRetry": true, "applyOneByOne": true}},
		{name: "lanes: a child of the cleared transaction goes through with it", step: settings.LaneMigrationLanes, mined: true, refusals: 1, childOfRefused: true, wantTouched: 1, wantClears: 1},
		{name: "lanes: a refusal after a retryable failure still earns its pass", step: settings.LaneMigrationLanes, mined: true, refusals: 1, firstErr: errors.NewStorageError("transient"), wantTouched: 1, wantClears: 1},
		// applyOneByOne retries the storage error at once and checks only a call that still fails.
		{name: "shadow: a refusal beside a retryable failure is still checked", step: settings.LaneMigrationShadow, mined: true, refusals: 1, withStorageErr: true, wantTouched: 1, wantReads: 1, touchedBySite: map[string]int{"applyOneByOne": 0}},
	}

	for _, site := range sites {
		for _, tc := range cases {
			t.Run(site.name+"/"+tc.name, func(t *testing.T) {
				if tc.skipSites[site.name] {
					t.Skip("the site cannot reach this case")
				}

				spy := &spendRetrySpyStore{failuresLeft: map[chainhash.Hash]int{}, failErr: map[chainhash.Hash]error{}, failSpends: map[chainhash.Hash][]*utxo.Spend{}, failFirst: map[chainhash.Hash][]spyFailure{}, callsByTx: map[chainhash.Hash]int{}}
				store := &stuckSpyStore{spendRetrySpyStore: spy}

				u, block, txs := newSpendRetryHarness(t, spy)
				u.utxoStore = store
				u.settings.UtxoStore.LaneMigration = tc.step
				u.stuckFlagJudge = blockJudge(tc.mined)
				if tc.slowClear {
					u.settings.UtxoStore.SpendWaitTimeout, u.settings.UtxoStore.SpendRollbackTimeout = 30*time.Millisecond, 0
					store.clearDelay = 60 * time.Millisecond
				}

				if tc.minedFrom > 0 {
					u.stuckFlagJudge = &laterJudge{minedFrom: tc.minedFrom}
				}

				parent := chainhash.Hash{0x7a}
				store.state = &utxo.StuckFlagState{TxHash: parent, Records: []utxo.StuckFlagRecord{{Index: 0, Creating: true}}}

				if tc.childOfRefused {
					require.NoError(t, txs[1].PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1))

					txs[2] = bt.NewTx()
					require.NoError(t, txs[2].From(txs[1].TxIDChainHash().String(), 0, "51", 1))
				}

				refusal := errors.NewTxCreatingError("creating")
				h := *txs[1].TxIDChainHash()
				spy.failuresLeft[h] = tc.refusals
				spy.failErr[h] = errors.NewUtxoError("failed to spend utxos", refusal)
				spy.failSpends[h] = []*utxo.Spend{{TxID: &parent, Err: refusal}}

				if tc.withStorageErr {
					storageErr := errors.NewStorageError("disk")
					other := chainhash.Hash{0x7b}
					spy.failErr[h] = errors.NewUtxoError("failed to spend utxos", refusal, storageErr)
					spy.failSpends[h] = append(spy.failSpends[h], &utxo.Spend{TxID: &other, Err: storageErr})
				}

				if tc.firstErr != nil {
					spy.failFirst[h] = []spyFailure{{err: tc.firstErr}}
				}

				if tc.sharedParent {
					h2 := *txs[2].TxIDChainHash()
					spy.failuresLeft[h2] = tc.refusals
					spy.failErr[h2] = spy.failErr[h]
					spy.failSpends[h2] = spy.failSpends[h]
				}

				if tc.slowSpendsFirst {
					u.spendRetryBackoff = 40 * time.Millisecond
					u.stuckFlagCheckTimeout = 20 * time.Millisecond
				}

				if tc.slowSecondTx {
					u.stuckFlagCheckTimeout = 20 * time.Millisecond
					store.readDelay = 40 * time.Millisecond

					second := chainhash.Hash{0x7c}
					h2 := *txs[2].TxIDChainHash()
					spy.failuresLeft[h2] = tc.refusals
					spy.failErr[h2] = spy.failErr[h]
					spy.failSpends[h2] = []*utxo.Spend{{TxID: &second, Err: refusal}}
				}

				if tc.slowTwoParents {
					u.stuckFlagCheckTimeout = 20 * time.Millisecond
					store.readDelay = 40 * time.Millisecond

					other, third := chainhash.Hash{0x7d}, chainhash.Hash{0x7e}
					storageErr := errors.NewStorageError("disk")
					failure := spyFailure{
						err:    errors.NewUtxoError("failed to spend utxos", refusal, storageErr),
						spends: []*utxo.Spend{{TxID: &parent, Err: refusal}, {TxID: &other, Err: refusal}, {TxID: &third, Err: storageErr}},
					}
					spy.failFirst[h] = []spyFailure{failure, failure}
				}

				if tc.secondParent {
					other := chainhash.Hash{0x7c}
					storageErr, otherRefusal := errors.NewStorageError("disk"), errors.NewTxCreatingError("creating")
					spy.failFirst[h] = []spyFailure{
						{err: errors.NewUtxoError("failed to spend utxos", refusal, storageErr), spends: []*utxo.Spend{{TxID: &parent, Err: refusal}, {TxID: &other, Err: storageErr}}},
						{err: errors.NewUtxoError("failed to spend utxos", otherRefusal), spends: []*utxo.Spend{{TxID: &other, Err: otherRefusal}}},
					}
				}

				if tc.lastAttempt {
					// Quick validation's three sites each try 1 + 10 times.
					const failedAttempts = 10
					if site.name == "applyList" {
						spy.multiErrs = failedAttempts
					} else {
						for range failedAttempts {
							spy.failFirst[h] = append(spy.failFirst[h], spyFailure{err: errors.NewStorageError("transient")})
						}
					}
				}

				wantTouched := tc.wantTouched
				if n, ok := tc.touchedBySite[site.name]; ok {
					wantTouched = n
				}

				ctx, cancel := context.WithCancel(context.Background())
				t.Cleanup(cancel)

				if tc.cancelDuringClear {
					store.onClear = cancel
				}

				err := site.apply(ctx, u, block, txs)
				switch {
				case tc.cancelDuringClear:
					// The refused transaction's spend is not called again.
					require.Error(t, err)
					require.Equal(t, 1, spy.callsByTx[h], "spend calls of the refused transaction")
				case tc.wantErr && tc.withStorageErr:
					// The list gives up on the storage error, which it names; the refusal is beside it.
					require.ErrorContains(t, err, "giving up")
				case tc.wantErr:
					require.ErrorIs(t, err, errors.ErrTxCreating)
				default:
					require.NoError(t, err)
				}

				require.Zero(t, spy.expiredCalls.Load(), "spend calls made with an expired context")

				touched, reads, clears := store.settled(t)

				if tc.mayShareBySite[site.name] {
					require.Contains(t, []int{1, 2}, touched, "stuck-flag store calls")
					require.Equal(t, touched, clears, "clears")

					return
				}

				require.Equal(t, wantTouched, touched, "stuck-flag store calls")
				require.Equal(t, wantTouched*tc.wantReads, reads, "check-only reads")
				wantClears := tc.wantClears
				if n, ok := tc.clearsBySite[site.name]; ok {
					wantClears = n
				}

				require.Equal(t, wantClears, clears, "clears")
			})
		}
	}
}

// TestRetryAfterStuckFlagsOnceSpentBudget pins that at lanes a list transaction whose check never
// reached its parent, because the pass's budget was already spent, gets no retry.
func TestRetryAfterStuckFlagsOnceSpentBudget(t *testing.T) {
	spy := &spendRetrySpyStore{failuresLeft: map[chainhash.Hash]int{}, failErr: map[chainhash.Hash]error{}, failSpends: map[chainhash.Hash][]*utxo.Spend{}, failFirst: map[chainhash.Hash][]spyFailure{}, callsByTx: map[chainhash.Hash]int{}}
	store := &stuckSpyStore{spendRetrySpyStore: spy}

	u, _, _ := newSpendRetryHarness(t, spy)
	u.utxoStore = store
	u.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
	u.stuckFlagJudge = blockJudge(true)

	parent := chainhash.Hash{0x7c}
	store.state = &utxo.StuckFlagState{TxHash: parent, Records: []utxo.StuckFlagRecord{{Index: 0, Creating: true}}}

	spent, cancel := context.WithCancel(context.Background())
	cancel()

	checks := u.refusedSpendChecksBudget(spent)
	t.Cleanup(checks.stop)

	checked := map[stuckCheck]bool{}
	spends := []*utxo.Spend{{TxID: &parent, Err: errors.NewTxCreatingError("creating")}}
	require.False(t, u.retryAfterStuckFlagsOnce(checks, checked, map[chainhash.Hash]bool{}, chainhash.Hash{0x7d}, spends), "no retry without an answer")
	require.Empty(t, checked, "the parent is left for the next pass")
}

// TestBlockRefusedSpendCheckJudge pins the judge block validation's check gets at each step: none at
// off, the block-ID judge at shadow (none without a blockchain client), the rows judge at lanes.
func TestBlockRefusedSpendCheckJudge(t *testing.T) {
	// The rows judge must read the process's lane reader.
	reader := lanereader.InstallIndex(ulogger.TestLogger{}, lane.NewIndex(100), 100)
	t.Cleanup(func() { lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil) })

	tSettings := test.CreateBaseTestSettings(t)
	chainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)
	chain, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, chainStore, nil, nil)
	require.NoError(t, err)

	cases := []struct {
		name       string
		noSettings bool
		step       settings.LaneMigration
		chain      blockchain.ClientI
		wantBasis  string
	}{
		{name: "no settings", noSettings: true},
		{name: "off", step: settings.LaneMigrationOff, chain: chain},
		{name: "shadow", step: settings.LaneMigrationShadow, chain: chain, wantBasis: utxo.StuckFlagBasisBlockIDs},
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

			if rowJudge, ok := check.Judge.(utxo.RowJudge); ok {
				require.Same(t, reader, rowJudge.Rows, "the rows judge reads the process's lane reader")
			}
		})
	}
}

// stuckChainIDs is the main chain a stuck-flag judgement reads: the block IDs on it.
type stuckChainIDs map[uint32]bool

func (c stuckChainIDs) CheckBlockIsInCurrentChain(_ context.Context, blockIDs []uint32) (bool, error) {
	for _, id := range blockIDs {
		if c[id] {
			return true, nil
		}
	}

	return false, nil
}

// TestQuickValidateClearsStuckCreatingOnAerospike spends, at each quick-validation site on a real
// Aerospike store, an output of a parent whose create was killed after its first page cleared. Only
// at lanes, with the parent mined, does the clear land and the spend go through.
func TestQuickValidateClearsStuckCreatingOnAerospike(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping Aerospike integration test in short mode")
	}

	const (
		blockID     = 7
		createdAt   = 100
		spendHeight = createdAt + 1_000 // the parent spends the zero hash, so it matures as a coinbase
	)

	cases := []struct {
		name    string
		step    settings.LaneMigration
		mined   bool
		wantErr bool
	}{
		{name: "lanes, mined: cleared and spent", step: settings.LaneMigrationLanes, mined: true},
		{name: "lanes, not mined: refused, flag kept", step: settings.LaneMigrationLanes, wantErr: true},
		{name: "shadow: refused, flag kept", step: settings.LaneMigrationShadow, mined: true, wantErr: true},
		{name: "off: refused, flag kept", step: settings.LaneMigrationOff, mined: true, wantErr: true},
	}

	var lockTime uint32

	for _, site := range quickSpendSites() {
		for _, tc := range cases {
			lockTime++

			t.Run(site.name+"/"+tc.name, func(t *testing.T) {
				ctx := context.Background()

				// The namespace is shared and keeps the batch size it was first written with, so the
				// parent takes enough outputs for three records: the master, page 1 and page 2.
				tSettings := quickTestSettings(t, false)
				outputs := 2*tSettings.UtxoStore.UtxoBatchSize + 2
				last := uint32(outputs - 1)

				store := openQuickLaneAerospike(t, tSettings, false)
				aero, ok := store.(*utxoaerospike.Store)
				require.True(t, ok)

				parent := bt.NewTx()
				parent.LockTime = lockTime
				require.NoError(t, parent.From("0000000000000000000000000000000000000000000000000000000000000000", 0,
					"76a914000000000000000000000000000000000000000088ac", 1000))

				for range outputs {
					require.NoError(t, parent.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1000))
				}

				// With a lane position, which strict lane input (lanes) requires of a spent parent.
				_, err := aero.Create(ctx, parent, createdAt, utxo.WithLanePosition(lane.Pack(3, uint64(lockTime))))
				require.NoError(t, err)

				hash := *parent.TxIDChainHash()
				_, err = store.SetMinedMulti(ctx, []*chainhash.Hash{&hash}, utxo.MinedBlockInfo{BlockID: blockID, BlockHeight: createdAt, OnLongestChain: true})
				require.NoError(t, err)

				key := func(idx uint32) *aerospike.Key {
					k, keyErr := aerospike.NewKey(aero.GetNamespace(), aero.GetSet(), uaerospike.CalculateKeySourceInternal(&hash, idx))
					require.NoError(t, keyErr)

					return k
				}

				creating := func(idx uint32) bool {
					rec, getErr := aero.GetClient().Get(nil, key(idx), fields.Creating.String())
					require.NoError(t, getErr)

					v, _ := rec.Bins[fields.Creating.String()].(bool)

					return v
				}

				// The create was killed after it cleared page 1: page 2 and the master still say creating.
				for _, idx := range []uint32{2, 0} {
					require.NoError(t, aero.GetClient().PutBins(nil, key(idx), aerospike.NewBin(fields.Creating.String(), true)))
				}

				out := parent.Outputs[last]
				child := bt.NewTx()
				require.NoError(t, child.From(hash.String(), last, out.LockingScript.String(), out.Satoshis))
				require.NoError(t, child.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", out.Satoshis-100))

				u := newQuickTestBlockValidation(t, tSettings, store)
				// A refusal not cleared is retried; keep the pauses between attempts short.
				u.spendRetryBackoff = time.Millisecond
				u.settings.UtxoStore.LaneMigration = tc.step
				u.stuckFlagJudge = utxo.BlockIDJudge{Chain: stuckChainIDs{blockID: tc.mined}}

				block := &model.Block{Height: spendHeight, ID: blockID + 2, Header: model.GenesisBlockHeader}

				err = site.apply(ctx, u, block, []*bt.Tx{child})
				if tc.wantErr {
					require.ErrorIs(t, err, errors.ErrTxCreating)
				} else {
					require.NoError(t, err)
				}

				require.Equal(t, tc.wantErr, creating(2), "page 2's flag")
				require.Equal(t, tc.wantErr, creating(0), "the master's flag")

				res, err := store.GetSpend(ctx, &utxo.Spend{TxID: &hash, Vout: last, UTXOHash: mustUTXOHash(t, &hash, last, out)})
				require.NoError(t, err)
				require.Equal(t, !tc.wantErr, res.SpendingData != nil, "the child's spend of the last output")
			})
		}
	}
}

func mustUTXOHash(t *testing.T, hash *chainhash.Hash, vout uint32, out *bt.Output) *chainhash.Hash {
	t.Helper()

	h, err := util.UTXOHashFromOutput(hash, out, vout)
	require.NoError(t, err)

	return h
}
