package pruner

import (
	"context"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	blockassembly_api "github.com/bsv-blockchain/teranode/services/blockassembly/blockassembly_api"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	prunerstore "github.com/bsv-blockchain/teranode/stores/utxo/pruner"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// getCounterValue reads the current value of a prometheus counter with the given label.
// Fails the test if the metric cannot be read.
func getCounterValue(t *testing.T, cv *prometheus.CounterVec, label string) float64 {
	t.Helper()
	m := &dto.Metric{}
	counter, err := cv.GetMetricWithLabelValues(label)
	require.NoError(t, err, "failed to get metric with label %q", label)
	require.NoError(t, counter.Write(m), "failed to write metric")
	require.NotNil(t, m.Counter, "metric counter is nil")
	return m.Counter.GetValue()
}

// TestMinBlockHeightSkipsPruning verifies that prunerProcessor skips all pruning
// operations when blockHeight <= MinBlockHeight and increments the prunerSkipped
// metric with reason "below_min_height".
func TestMinBlockHeightSkipsPruning(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	logger := ulogger.New("test")

	server := &Server{
		ctx:         ctx,
		logger:      logger,
		pruneNotify: make(chan pruneSignal, 2),
		blobNotify:  make(chan pruneSignal, 1),
		settings: &settings.Settings{
			Pruner: settings.PrunerSettings{
				MinBlockHeight: 100,
			},
		},
	}

	// Capture skip metric before test
	skipsBefore := getCounterValue(t, prunerSkipped, "below_min_height")

	// Start the processor in a goroutine
	go server.prunerProcessor(ctx)

	// Send a signal below the minimum height - should be skipped
	server.pruneNotify <- pruneSignal{blockHeight: 50, blockHash: chainhash.Hash{}}

	// Send a signal at exactly the minimum height - should also be skipped (<=)
	server.pruneNotify <- pruneSignal{blockHeight: 100, blockHash: chainhash.Hash{}}

	// Wait for the counter to reflect both skips (deterministic sync on the metric itself)
	require.Eventually(t, func() bool {
		return getCounterValue(t, prunerSkipped, "below_min_height")-skipsBefore >= 2
	}, time.Second, 10*time.Millisecond)

	// Verify no phase processing occurred by checking lastProcessedHeight is still 0
	// (if pruning had run, it would have been updated)
	require.Equal(t, uint32(0), server.lastProcessedHeight.Load(),
		"lastProcessedHeight should remain 0 when all signals are below MinBlockHeight")

	// Verify blob deletion worker was NOT notified
	select {
	case <-server.blobNotify:
		t.Fatal("blob deletion worker should not have been notified for skipped heights")
	default:
		// Expected: no blob notification
	}

	// Verify prunerSkipped metric incremented exactly twice
	skipsAfter := getCounterValue(t, prunerSkipped, "below_min_height")
	require.Equal(t, float64(2), skipsAfter-skipsBefore,
		"prunerSkipped{reason=below_min_height} should have incremented by 2")
}

// TestMinBlockHeightZeroAllowsPruning verifies that with MinBlockHeight=0 (default),
// pruning proceeds normally without the height check blocking.
func TestMinBlockHeightZeroAllowsPruning(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	logger := ulogger.New("test")

	server := &Server{
		ctx:         ctx,
		logger:      logger,
		pruneNotify: make(chan pruneSignal, 1),
		blobNotify:  make(chan pruneSignal, 1),
		settings: &settings.Settings{
			Pruner: settings.PrunerSettings{
				MinBlockHeight: 0, // Default - no minimum
			},
		},
	}

	// Start the processor in a goroutine
	go server.prunerProcessor(ctx)

	// Send a signal at height 1 - should proceed past the min height check
	// and the block assembly safety check (which passes when blockAssemblyClient is nil).
	server.pruneNotify <- pruneSignal{blockHeight: 1, blockHash: chainhash.Hash{}}

	// With MinBlockHeight=0 and no block assembly client (nil), pruning should proceed.
	// The blobNotify channel should have received a signal (block assembly check passes when client is nil).
	select {
	case sig := <-server.blobNotify:
		require.Equal(t, uint32(1), sig.blockHeight, "blob worker should be notified at height 1")
	case <-time.After(time.Second):
		t.Fatal("blob deletion worker should have been notified when MinBlockHeight is 0")
	}
}

// TestMinBlockHeightAboveThresholdProceeds verifies that pruning proceeds normally
// when blockHeight exceeds MinBlockHeight.
func TestMinBlockHeightAboveThresholdProceeds(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	logger := ulogger.New("test")

	server := &Server{
		ctx:         ctx,
		logger:      logger,
		pruneNotify: make(chan pruneSignal, 1),
		blobNotify:  make(chan pruneSignal, 1),
		settings: &settings.Settings{
			Pruner: settings.PrunerSettings{
				MinBlockHeight: 100,
			},
		},
	}

	// Start the processor in a goroutine
	go server.prunerProcessor(ctx)

	// Send a signal above the minimum height - should proceed
	server.pruneNotify <- pruneSignal{blockHeight: 101, blockHash: chainhash.Hash{}}

	// With no block assembly client (nil), the safety check passes and blob worker is notified
	select {
	case sig := <-server.blobNotify:
		require.Equal(t, uint32(101), sig.blockHeight, "blob worker should be notified at height 101")
	case <-time.After(time.Second):
		t.Fatal("blob deletion worker should have been notified when blockHeight > MinBlockHeight")
	}
}

// TestWaitForBlockMinedStatusProceeds verifies that when blockAssemblyClient is non-nil
// and GetBlockIsMined returns true, pruning proceeds past the mined_set wait.
func TestWaitForBlockMinedStatusProceeds(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	logger := ulogger.New("test")

	blockchainMock := &blockchain.Mock{}
	blockAssemblyMock := &blockassembly.Mock{}

	server := &Server{
		ctx:                 ctx,
		logger:              logger,
		pruneNotify:         make(chan pruneSignal, 1),
		blobNotify:          make(chan pruneSignal, 1),
		blockchainClient:    blockchainMock,
		blockAssemblyClient: blockAssemblyMock,
		settings: &settings.Settings{
			Pruner: settings.PrunerSettings{
				MinBlockHeight:           0,
				BlockAssemblyWaitTimeout: 5 * time.Second,
			},
		},
	}

	blockHash := chainhash.Hash{0x01}

	// GetBlockIsMined returns true immediately
	blockchainMock.On("GetBlockIsMined", mock.Anything, &blockHash).Return(true, nil)

	// Block assembly safety check: return running state at correct height
	blockAssemblyMock.On("GetBlockAssemblyState", mock.Anything).Return(
		&blockassembly_api.StateMessage{
			BlockAssemblyState: "running",
			CurrentHeight:      200,
		}, nil,
	)

	go server.prunerProcessor(ctx)

	server.pruneNotify <- pruneSignal{blockHeight: 200, blockHash: blockHash}

	// The pruner should proceed through both the mined_set wait and the BA safety check,
	// then notify the blob deletion worker.
	select {
	case sig := <-server.blobNotify:
		require.Equal(t, uint32(200), sig.blockHeight, "blob worker should be notified at height 200")
	case <-time.After(3 * time.Second):
		t.Fatal("pruning should have proceeded when GetBlockIsMined returns true")
	}
}

// TestWaitForBlockMinedStatusTimeout verifies that when blockAssemblyClient is non-nil
// and GetBlockIsMined consistently returns false, the pruner skips the block after timeout.
func TestWaitForBlockMinedStatusTimeout(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	logger := ulogger.New("test")

	blockchainMock := &blockchain.Mock{}
	blockAssemblyMock := &blockassembly.Mock{}

	server := &Server{
		ctx:                 ctx,
		logger:              logger,
		pruneNotify:         make(chan pruneSignal, 1),
		blobNotify:          make(chan pruneSignal, 1),
		blockchainClient:    blockchainMock,
		blockAssemblyClient: blockAssemblyMock,
		settings: &settings.Settings{
			Pruner: settings.PrunerSettings{
				MinBlockHeight:           0,
				BlockAssemblyWaitTimeout: 1 * time.Second, // Short timeout for test
			},
		},
	}

	blockHash := chainhash.Hash{0x02}

	// GetBlockIsMined always returns false - block never gets mined_set=true
	blockchainMock.On("GetBlockIsMined", mock.Anything, &blockHash).Return(false, nil)

	go server.prunerProcessor(ctx)

	server.pruneNotify <- pruneSignal{blockHeight: 300, blockHash: blockHash}

	// The pruner should time out waiting for mined_set and skip, so blob worker
	// should NOT be notified.
	select {
	case <-server.blobNotify:
		t.Fatal("blob deletion worker should NOT be notified when mined_set wait times out")
	case <-time.After(3 * time.Second):
		// Expected: no blob notification after timeout
	}

	// Verify lastProcessedHeight was NOT updated (pruning was skipped)
	require.Equal(t, uint32(0), server.lastProcessedHeight.Load(),
		"lastProcessedHeight should remain 0 when mined_set wait times out")
}

// TestWaitForBlockMinedStatusSkippedWhenNoBAClient verifies that without a
// blockAssemblyClient, the mined_set wait is skipped and pruning proceeds.
func TestWaitForBlockMinedStatusSkippedWhenNoBAClient(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	logger := ulogger.New("test")

	server := &Server{
		ctx:                 ctx,
		logger:              logger,
		pruneNotify:         make(chan pruneSignal, 1),
		blobNotify:          make(chan pruneSignal, 1),
		blockchainClient:    nil,
		blockAssemblyClient: nil, // No BA client - mined_set wait should be skipped
		settings: &settings.Settings{
			Pruner: settings.PrunerSettings{
				MinBlockHeight: 0,
			},
		},
	}

	go server.prunerProcessor(ctx)

	server.pruneNotify <- pruneSignal{blockHeight: 400, blockHash: chainhash.Hash{0x03}}

	// Without blockAssemblyClient, both the mined_set wait and the BA safety check
	// are skipped, so blob worker should be notified.
	select {
	case sig := <-server.blobNotify:
		require.Equal(t, uint32(400), sig.blockHeight, "blob worker should be notified at height 400")
	case <-time.After(time.Second):
		t.Fatal("pruning should proceed without blockAssemblyClient")
	}
}

// TestSkipDuringCatchupSkipsWhenCatchingUp verifies that when
// pruner_skipDuringCatchup=true and the FSM reports CATCHINGBLOCKS, the
// pruner records prunerSkipped("catchup_mode"), never notifies the blob
// deletion worker, and never advances lastProcessedHeight.
// IDLE is covered because an operator STOP can park a node while its catchup
// batch is still marking transactions mined.
func TestSkipDuringCatchupSkipsWhenCatchingUp(t *testing.T) {
	for _, state := range []blockchain.FSMStateType{blockchain.FSMStateCATCHINGBLOCKS, blockchain.FSMStateIDLE} {
		t.Run(state.String(), func(t *testing.T) { testSkipDuringCatchupSkipsInState(t, state) })
	}
}

func testSkipDuringCatchupSkipsInState(t *testing.T, state blockchain.FSMStateType) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	logger := ulogger.New("test")

	blockchainMock := &blockchain.Mock{}
	blockchainMock.On("GetFSMCurrentState", mock.Anything).Return(&state, nil)

	server := &Server{
		ctx:              ctx,
		logger:           logger,
		pruneNotify:      make(chan pruneSignal, 1),
		blobNotify:       make(chan pruneSignal, 1),
		blockchainClient: blockchainMock,
		settings: &settings.Settings{
			Pruner: settings.PrunerSettings{
				SkipDuringCatchup: true,
			},
		},
	}

	skipsBefore := getCounterValue(t, prunerSkipped, "catchup_mode")

	go server.prunerProcessor(ctx)

	server.pruneNotify <- pruneSignal{blockHeight: 500, blockHash: chainhash.Hash{0x04}}

	require.Eventually(t, func() bool {
		return getCounterValue(t, prunerSkipped, "catchup_mode")-skipsBefore >= 1
	}, time.Second, 10*time.Millisecond)

	select {
	case <-server.blobNotify:
		t.Fatal("blob deletion worker should not have been notified while catching up")
	default:
		// Expected: no blob notification
	}

	require.Equal(t, uint32(0), server.lastProcessedHeight.Load(),
		"lastProcessedHeight should remain 0 when the block is skipped for catchup")

	blockchainMock.AssertExpectations(t)
}

// TestSkipDuringCatchupProceedsWhenRunning verifies that when
// pruner_skipDuringCatchup=true but the FSM reports RUNNING, pruning
// proceeds normally and the blob deletion worker is notified.
func TestSkipDuringCatchupProceedsWhenRunning(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	logger := ulogger.New("test")

	blockchainMock := &blockchain.Mock{}
	running := blockchain.FSMStateRUNNING
	blockchainMock.On("GetFSMCurrentState", mock.Anything).Return(&running, nil)

	server := &Server{
		ctx:              ctx,
		logger:           logger,
		pruneNotify:      make(chan pruneSignal, 1),
		blobNotify:       make(chan pruneSignal, 1),
		blockchainClient: blockchainMock,
		settings: &settings.Settings{
			Pruner: settings.PrunerSettings{
				SkipDuringCatchup: true,
			},
		},
	}

	go server.prunerProcessor(ctx)

	server.pruneNotify <- pruneSignal{blockHeight: 501, blockHash: chainhash.Hash{0x05}}

	select {
	case sig := <-server.blobNotify:
		require.Equal(t, uint32(501), sig.blockHeight, "blob worker should be notified when FSM is RUNNING")
	case <-time.After(time.Second):
		t.Fatal("pruning should have proceeded when FSM state is RUNNING")
	}

	blockchainMock.AssertExpectations(t)
}

// TestSkipDuringCatchupWithNilBlockchainClientDoesNotPanic verifies the
// missing nil guard: pruner_skipDuringCatchup=true with blockchainClient==nil
// must not panic on the s.blockchainClient.GetFSMCurrentState call, mirroring
// the existing blockAssemblyClient!=nil guard used for the mined_set wait.
// Existing test harnesses construct &Server{} with blockchainClient nil, so
// without this guard, flipping the flag on in such a harness panics.
func TestSkipDuringCatchupWithNilBlockchainClientDoesNotPanic(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	server := &Server{
		ctx:              ctx,
		logger:           ulogger.New("test"),
		pruneNotify:      make(chan pruneSignal, 1),
		blobNotify:       make(chan pruneSignal, 1),
		blockchainClient: nil, // no client wired, mirrors real test harness construction
		settings: &settings.Settings{
			Pruner: settings.PrunerSettings{
				SkipDuringCatchup: true,
			},
		},
	}

	// A missing nil guard panics inside the prunerProcessor goroutine, which
	// crashes the test binary (not recoverable via require.NotPanics since
	// the panic occurs on a different goroutine); a passing run without a
	// crash, receiving the blob notification below, proves the guard exists.
	go server.prunerProcessor(ctx)

	server.pruneNotify <- pruneSignal{blockHeight: 502, blockHash: chainhash.Hash{0x06}}

	select {
	case sig := <-server.blobNotify:
		require.Equal(t, uint32(502), sig.blockHeight, "blob worker should be notified when the FSM state cannot be determined")
	case <-time.After(time.Second):
		t.Fatal("pruning should have proceeded without touching a nil blockchainClient")
	}
}

// TestStart_FSMContextCancellation verifies graceful shutdown handling when
// the context is cancelled during the FSM wait. The error must be returned
// (not swallowed) and must be a context error so the service manager can
// distinguish it from a real failure.
func TestStart_FSMContextCancellation(t *testing.T) {
	ctx := context.Background()

	mockBlockchainClient := &blockchain.Mock{}
	mockBlockchainClient.On("WaitUntilFSMTransitionFromIdleState", mock.Anything).Return(context.Canceled)

	server := &Server{
		ctx:              ctx,
		logger:           ulogger.New("test"),
		settings:         &settings.Settings{},
		blockchainClient: mockBlockchainClient,
	}

	readyCh := make(chan struct{})
	err := server.Start(ctx, readyCh)

	require.Error(t, err)
	require.True(t, errors.IsContextError(err), "expected context error, got %v", err)
	mockBlockchainClient.AssertExpectations(t)
}

// TestProcessExpiredPreservationsPhaseRuns verifies that Phase 1b calls
// ProcessExpiredPreservations with the current block height when the feature is enabled
// (pruner_skipProcessExpiredPreservations=false, the default). Phase 1 is skipped so the test
// does not need to mock the unmined-tx iterator, and prunerService is nil so Phase 2 is skipped.
func TestProcessExpiredPreservationsPhaseRuns(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	called := make(chan uint32, 1)
	mockStore := &utxo.MockUtxostore{}
	mockStore.On("ProcessExpiredPreservations", mock.Anything, uint32(101)).
		Run(func(args mock.Arguments) { called <- args.Get(1).(uint32) }).
		Return(nil)

	server := &Server{
		ctx:         ctx,
		logger:      ulogger.New("test"),
		pruneNotify: make(chan pruneSignal, 1),
		blobNotify:  make(chan pruneSignal, 1),
		utxoStore:   mockStore,
		settings: &settings.Settings{
			Pruner: settings.PrunerSettings{
				SkipPreserveParents:             true,  // skip Phase 1 (no iterator to mock)
				SkipProcessExpiredPreservations: false, // Phase 1b enabled
			},
		},
	}

	go server.prunerProcessor(ctx)
	server.pruneNotify <- pruneSignal{blockHeight: 101, blockHash: chainhash.Hash{}}

	select {
	case h := <-called:
		require.Equal(t, uint32(101), h, "Phase 1b must call ProcessExpiredPreservations with the block height")
	case <-time.After(2 * time.Second):
		t.Fatal("Phase 1b did not call ProcessExpiredPreservations")
	}
}

// TestProcessExpiredPreservationsPhaseSkipped verifies the kill-switch: when
// pruner_skipProcessExpiredPreservations=true, Phase 1b is skipped and ProcessExpiredPreservations
// is never called, while the rest of the cycle still proceeds (blob worker is notified).
func TestProcessExpiredPreservationsPhaseSkipped(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	called := make(chan struct{}, 1)
	mockStore := &utxo.MockUtxostore{}
	mockStore.On("ProcessExpiredPreservations", mock.Anything, mock.Anything).
		Run(func(mock.Arguments) { called <- struct{}{} }).
		Return(nil)

	server := &Server{
		ctx:         ctx,
		logger:      ulogger.New("test"),
		pruneNotify: make(chan pruneSignal, 1),
		blobNotify:  make(chan pruneSignal, 1),
		utxoStore:   mockStore,
		settings: &settings.Settings{
			Pruner: settings.PrunerSettings{
				SkipPreserveParents:             true,
				SkipProcessExpiredPreservations: true, // Phase 1b disabled (kill-switch)
			},
		},
	}

	go server.prunerProcessor(ctx)
	server.pruneNotify <- pruneSignal{blockHeight: 101, blockHash: chainhash.Hash{}}

	// blobNotify is signalled before the phases run; once seen, Phase 1b would have executed if enabled.
	select {
	case <-server.blobNotify:
	case <-time.After(2 * time.Second):
		t.Fatal("blob deletion worker should have been notified")
	}

	select {
	case <-called:
		t.Fatal("Phase 1b ran despite pruner_skipProcessExpiredPreservations=true")
	case <-time.After(200 * time.Millisecond):
		// expected: ProcessExpiredPreservations was not called
	}
}

// failingIterator is a typed nil used only as the (ignored) iterator return value
// of a mocked GetPrunableUnminedTxIterator call that fails.
type failingIterator struct{ utxo.UnminedTxIterator }

// recordingPruner records Prune calls so tests can assert whether Phase 2 ran, and returns
// deleted and err from each call.
type recordingPruner struct {
	prunerstore.Service
	calls   chan uint32
	deleted int64
	err     error
}

func (r *recordingPruner) Prune(_ context.Context, height uint32, _ string) (int64, error) {
	r.calls <- height
	return r.deleted, r.err
}

// TestPhase1FailureSkipsPhase2 verifies that when Phase 1 (parent preservation) fails, Phase 2
// (DAH deletion) does not run in that cycle, the error is counted, the cycle is counted as
// skipped, and lastProcessedHeight is not advanced so the height is retried on the next trigger.
func TestPhase1FailureSkipsPhase2(t *testing.T) {
	initPrometheusMetrics()
	prunerPreserveParentsFailing.Set(0) // process-global gauge: reset so state does not leak between tests or -count runs

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	mockStore := &utxo.MockUtxostore{}
	mockStore.On("GetPrunableUnminedTxIterator", mock.Anything).
		Return((*failingIterator)(nil), errors.NewStorageError("boom"))
	mockStore.On("ProcessExpiredPreservations", mock.Anything, mock.Anything).Return(nil)

	pruneSvc := &recordingPruner{calls: make(chan uint32, 2)}

	server := &Server{
		ctx:           ctx,
		logger:        ulogger.New("test"),
		pruneNotify:   make(chan pruneSignal, 1),
		blobNotify:    make(chan pruneSignal, 1),
		utxoStore:     mockStore,
		prunerService: pruneSvc,
		settings: &settings.Settings{
			UtxoStore: settings.UtxoStoreSettings{
				UnminedTxRetention:       10,
				ParentPreservationBlocks: 100,
			},
		},
	}

	errsBefore := getCounterValue(t, prunerErrors, "preserve_parents")
	skippedBefore := getCounterValue(t, prunerSkipped, "preserve_parents_failed")

	go server.prunerProcessor(ctx)
	server.pruneNotify <- pruneSignal{blockHeight: 101, blockHash: chainhash.Hash{}}

	require.Eventually(t, func() bool {
		return getCounterValue(t, prunerSkipped, "preserve_parents_failed") == skippedBefore+1
	}, 2*time.Second, 10*time.Millisecond, "cycle should be counted as skipped when Phase 1 fails")

	require.Equal(t, errsBefore+1, getCounterValue(t, prunerErrors, "preserve_parents"))
	require.Empty(t, pruneSvc.calls, "Phase 2 must not run when Phase 1 failed")
	require.Equal(t, uint32(0), server.lastProcessedHeight.Load(),
		"lastProcessedHeight must not advance so the height is retried")
	require.Equal(t, float64(1), testutil.ToFloat64(prunerPreserveParentsFailing), "one consecutive Phase 1 failure")
	mockStore.AssertCalled(t, "ProcessExpiredPreservations", mock.Anything, uint32(101))
}

// emptyIterator is an unmined tx iterator with nothing in it.
type emptyIterator struct{ utxo.UnminedTxIterator }

func (emptyIterator) Next(context.Context) ([]*utxo.UnminedTransaction, error) { return nil, nil }
func (emptyIterator) Err() error                                               { return nil }
func (emptyIterator) Close() error                                             { return nil }

func newPhase1TestServer(ctx context.Context, store *utxo.MockUtxostore, pruneSvc *recordingPruner, skipPreserve bool) *Server {
	return &Server{
		ctx:           ctx,
		logger:        ulogger.New("test"),
		pruneNotify:   make(chan pruneSignal, 1),
		blobNotify:    make(chan pruneSignal, 1),
		utxoStore:     store,
		prunerService: pruneSvc,
		settings: &settings.Settings{
			UtxoStore: settings.UtxoStoreSettings{
				UnminedTxRetention:       10,
				ParentPreservationBlocks: 100,
			},
			Pruner: settings.PrunerSettings{SkipPreserveParents: skipPreserve},
		},
	}
}

// A cycle skipped because Phase 1 failed does not wedge pruning: the next block
// runs Phase 1 again and, once it succeeds, Phase 2 and the height advance.
func TestPhase1FailureThenSuccessPrunes(t *testing.T) {
	initPrometheusMetrics()
	prunerPreserveParentsFailing.Set(0) // process-global gauge: reset so state does not leak between tests or -count runs

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	mockStore := &utxo.MockUtxostore{}
	mockStore.On("GetPrunableUnminedTxIterator", mock.Anything).
		Return((*failingIterator)(nil), errors.NewStorageError("boom")).Once()
	mockStore.On("GetPrunableUnminedTxIterator", mock.Anything).Return(emptyIterator{}, nil)
	mockStore.On("ProcessExpiredPreservations", mock.Anything, mock.Anything).Return(nil)

	pruneSvc := &recordingPruner{calls: make(chan uint32, 2)}
	server := newPhase1TestServer(ctx, mockStore, pruneSvc, false)

	go server.prunerProcessor(ctx)

	server.pruneNotify <- pruneSignal{blockHeight: 101, blockHash: chainhash.Hash{}}
	require.Eventually(t, func() bool { return testutil.ToFloat64(prunerPreserveParentsFailing) == 1 },
		2*time.Second, 10*time.Millisecond)

	server.pruneNotify <- pruneSignal{blockHeight: 102, blockHash: chainhash.Hash{}}

	select {
	case h := <-pruneSvc.calls:
		require.Equal(t, uint32(102), h)
	case <-time.After(2 * time.Second):
		t.Fatal("Phase 2 did not run after Phase 1 succeeded again")
	}

	require.Eventually(t, func() bool { return server.lastProcessedHeight.Load() == 102 },
		2*time.Second, 10*time.Millisecond)
	require.Equal(t, float64(0), testutil.ToFloat64(prunerPreserveParentsFailing), "a success resets the failure streak")
}

// A Phase 1 error caused by shutdown is not a Phase 1 failure: the streak gauge and
// the preserve_parents error counter must not move, and the processor must return.
func TestPhase1ErrorOnContextCancelIsNotAFailure(t *testing.T) {
	initPrometheusMetrics()
	prunerPreserveParentsFailing.Set(0)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	mockStore := &utxo.MockUtxostore{}
	mockStore.On("GetPrunableUnminedTxIterator", mock.Anything).
		Run(func(mock.Arguments) { cancel() }).
		Return((*failingIterator)(nil), errors.NewStorageError("boom"))
	// Stubbed so that if the shutdown guard regresses, the flow reaches Phase 1b
	// and the assertions below fail cleanly instead of the mock panicking.
	mockStore.On("ProcessExpiredPreservations", mock.Anything, mock.Anything).Return(nil)

	pruneSvc := &recordingPruner{calls: make(chan uint32, 2)}
	server := newPhase1TestServer(ctx, mockStore, pruneSvc, false)

	errsBefore := getCounterValue(t, prunerErrors, "preserve_parents")
	skippedBefore := getCounterValue(t, prunerSkipped, "preserve_parents_failed")

	done := make(chan struct{})
	go func() {
		server.prunerProcessor(ctx)
		close(done)
	}()
	server.pruneNotify <- pruneSignal{blockHeight: 101, blockHash: chainhash.Hash{}}

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("processor did not return after the context was cancelled")
	}

	require.Equal(t, float64(0), testutil.ToFloat64(prunerPreserveParentsFailing), "shutdown must not count as a Phase 1 failure")
	require.Equal(t, errsBefore, getCounterValue(t, prunerErrors, "preserve_parents"))
	require.Equal(t, skippedBefore, getCounterValue(t, prunerSkipped, "preserve_parents_failed"))
	require.Empty(t, pruneSvc.calls, "Phase 2 must not run")
}

// Phase 1 is skipped on purpose, not failed, with pruner_skipPreserveParents set and at
// utxostore_laneMigration lanes, where the lane rule keeps parents and only half-written records
// carry unminedSince: Phase 2 still runs and the failure gauge resets. Off and shadow still run it.
func TestSkipPreserveParentsStillPrunes(t *testing.T) {
	initPrometheusMetrics()

	for _, tc := range []struct {
		name         string
		skipPreserve bool
		step         settings.LaneMigration
		wantPhase1   bool
	}{
		{"pruner_skipPreserveParents", true, settings.LaneMigrationOff, false},
		{"lanes", false, settings.LaneMigrationLanes, false},
		{"off", false, settings.LaneMigrationOff, true},
		{"shadow", false, settings.LaneMigrationShadow, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prunerPreserveParentsFailing.Set(1) // a streak from an earlier cycle, which a skip or a success ends

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			mockStore := &utxo.MockUtxostore{}
			mockStore.On("ProcessExpiredPreservations", mock.Anything, mock.Anything).Return(nil)

			if tc.wantPhase1 {
				mockStore.On("GetPrunableUnminedTxIterator", mock.Anything).Return(emptyIterator{}, nil)
			}

			pruneSvc := &recordingPruner{calls: make(chan uint32, 2)}
			server := newPhase1TestServer(ctx, mockStore, pruneSvc, tc.skipPreserve)
			server.settings.UtxoStore.LaneMigration = tc.step

			go server.prunerProcessor(ctx)
			server.pruneNotify <- pruneSignal{blockHeight: 101, blockHash: chainhash.Hash{}}

			select {
			case h := <-pruneSvc.calls:
				require.Equal(t, uint32(101), h)
			case <-time.After(2 * time.Second):
				t.Fatal("Phase 2 did not run")
			}

			if tc.wantPhase1 {
				mockStore.AssertCalled(t, "GetPrunableUnminedTxIterator", mock.Anything)
			} else {
				mockStore.AssertNotCalled(t, "GetPrunableUnminedTxIterator", mock.Anything)
			}

			mockStore.AssertCalled(t, "ProcessExpiredPreservations", mock.Anything, uint32(101))
			require.Equal(t, float64(0), testutil.ToFloat64(prunerPreserveParentsFailing))
		})
	}
}

// A prune that fails after deleting records still counts them: each chunk commits on its own,
// so the deletion counter would otherwise fall behind what was actually removed.
func TestFailedPruneStillCountsDeletedRecords(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	mockStore := &utxo.MockUtxostore{}
	mockStore.On("ProcessExpiredPreservations", mock.Anything, mock.Anything).Return(nil)

	pruneSvc := &recordingPruner{calls: make(chan uint32, 2), deleted: 5, err: errors.NewStorageError("chunk 2 failed")}
	server := newPhase1TestServer(ctx, mockStore, pruneSvc, true)

	deletedBefore := testutil.ToFloat64(prunerDeletingChildren)
	errsBefore := getCounterValue(t, prunerErrors, "dah_pruner")

	go server.prunerProcessor(ctx)
	server.pruneNotify <- pruneSignal{blockHeight: 101, blockHash: chainhash.Hash{}}

	require.Eventually(t, func() bool { return getCounterValue(t, prunerErrors, "dah_pruner") == errsBefore+1 },
		2*time.Second, 10*time.Millisecond, "the failed prune is counted as an error")
	require.Equal(t, deletedBefore+5, testutil.ToFloat64(prunerDeletingChildren), "the records deleted before the error are counted")
}
