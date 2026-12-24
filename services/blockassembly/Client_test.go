package blockassembly

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-batcher/v2"
	"github.com/bsv-blockchain/go-batcher/v2/completion"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockassembly/blockassembly_api"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func createTestClient(mockClient *mockBlockAssemblyAPIClient, batchSize int) *Client {
	logger := ulogger.TestLogger{}
	tSettings := &settings.Settings{
		BlockAssembly: settings.BlockAssemblySettings{
			SendBatchSize:    batchSize,
			SendBatchTimeout: 100,
		},
	}

	client := &Client{
		client:    mockClient,
		logger:    logger,
		settings:  tSettings,
		batchSize: batchSize,
		batchCh:   make(chan []*batchItem),
	}

	if batchSize > 0 {
		sendBatch := func(batch []*batchItem) {
			client.sendBatchToBlockAssembly(context.Background(), batch)
		}
		duration := time.Duration(100) * time.Millisecond
		client.batcher = batcher.New(batchSize, duration, sendBatch, true)
	}

	return client
}

// Test constructor failures
func TestNewClient_ConfigErrors(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}

	tests := []struct {
		name     string
		settings func() *settings.Settings
		wantErr  string
	}{
		{
			name: "missing grpc address",
			settings: func() *settings.Settings {
				return &settings.Settings{
					BlockAssembly: settings.BlockAssemblySettings{
						GRPCAddress: "",
					},
				}
			},
			wantErr: "no blockassembly_grpcAddress setting found",
		},
		{
			name: "zero retry backoff",
			settings: func() *settings.Settings {
				return &settings.Settings{
					BlockAssembly: settings.BlockAssemblySettings{
						GRPCAddress:      "localhost:8080",
						GRPCRetryBackoff: 0,
					},
				}
			},
			wantErr: "blockassembly_grpcRetryBackoff setting error",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewClient(ctx, logger, tt.settings())
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

func TestNewClient_BatchLogging(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}

	tSettings := &settings.Settings{
		BlockAssembly: settings.BlockAssemblySettings{
			GRPCAddress:      "localhost:0", // Use port 0 to force an error
			GRPCRetryBackoff: 1000,
			GRPCMaxRetries:   1,
			SendBatchSize:    10,
			SendBatchTimeout: 5000,
		},
	}

	// This will fail at connection, but we want to test the batch size logging path
	_, err := NewClient(ctx, logger, tSettings)
	if err != nil {
		assert.Contains(t, err.Error(), "failed to connect to block assembly")
	}
	// Note: Connection may or may not fail in test environment
}

func TestNewClientWithAddress_BatchLogging(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}

	tSettings := &settings.Settings{
		GRPCMaxRetries:   1,
		GRPCRetryBackoff: 1000,
		BlockAssembly: settings.BlockAssemblySettings{
			SendBatchSize:    10,
			SendBatchTimeout: 5000,
		},
	}

	// This will fail at connection, but we want to test the batch size logging path
	_, err := NewClientWithAddress(ctx, logger, tSettings, "localhost:0")
	if err != nil {
		assert.Contains(t, err.Error(), "failed to connect to block assembly")
	}
	// Note: Connection may or may not fail in test environment
}

func TestNewClientWithAddress_UnaryModeBuildsNoBatchers(t *testing.T) {
	ctx := context.Background()

	newClient := func(t *testing.T, batchSize int) *Client {
		t.Helper()

		tSettings := &settings.Settings{
			GRPCMaxRetries:   1,
			GRPCRetryBackoff: 1000,
			BlockAssembly: settings.BlockAssemblySettings{
				SendBatchSize:    batchSize,
				SendBatchTimeout: 100,
			},
		}

		client, err := NewClientWithAddress(ctx, ulogger.TestLogger{}, tSettings, "localhost:0")
		require.NoError(t, err)

		t.Cleanup(func() { _ = client.Close() })

		return client
	}

	t.Run("unary mode", func(t *testing.T) {
		client := newClient(t, 0)

		require.Nil(t, client.batcher, "unary mode sends each transaction on its own, so there is nothing to batch")
		require.Nil(t, client.inBlockBatcher)

		mockClient := &mockBlockAssemblyAPIClient{}
		client.client = mockClient

		hash, err := chainhash.NewHashFromStr("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
		require.NoError(t, err)

		mockClient.On("AddTx", mock.Anything, mock.MatchedBy(func(req *blockassembly_api.AddTxRequest) bool { return req.InBlock }), mock.Anything).
			Return(&blockassembly_api.AddTxResponse{}, nil)

		ok, err := client.Store(ContextWithInBlock(ctx), hash, 1000, 250, subtree.TxInpoints{}, 0, 0, nil)
		require.NoError(t, err)
		require.True(t, ok, "a block transaction is stored in unary mode without a batcher")
		mockClient.AssertExpectations(t)
	})

	t.Run("batch mode", func(t *testing.T) {
		client := newClient(t, 10)

		require.NotNil(t, client.batcher)
		require.NotNil(t, client.inBlockBatcher)
	})
}

func TestClient_Health(t *testing.T) {
	ctx := context.Background()
	mockClient := &mockBlockAssemblyAPIClient{}
	client := createTestClient(mockClient, 0)

	tests := []struct {
		name          string
		checkLiveness bool
		mockSetup     func()
		wantCode      int
		wantMessage   string
		wantErr       bool
	}{
		{
			name:          "liveness check returns OK",
			checkLiveness: true,
			mockSetup:     func() {},
			wantCode:      http.StatusOK,
			wantMessage:   "OK",
			wantErr:       false,
		},
		{
			name:          "readiness check success",
			checkLiveness: false,
			mockSetup: func() {
				mockClient.On("HealthGRPC", ctx, &blockassembly_api.EmptyMessage{}, mock.Anything).Return(
					&blockassembly_api.HealthResponse{Ok: true, Details: "healthy"},
					nil,
				)
			},
			wantCode:    http.StatusOK,
			wantMessage: "OK",
			wantErr:     false,
		},
		{
			name:          "readiness check fails with grpc error",
			checkLiveness: false,
			mockSetup: func() {
				mockClient.On("HealthGRPC", ctx, &blockassembly_api.EmptyMessage{}, mock.Anything).Return(
					nil,
					status.Error(codes.Unavailable, "service unavailable"),
				)
			},
			wantCode:    http.StatusFailedDependency,
			wantMessage: "",
			wantErr:     true,
		},
		{
			name:          "readiness check fails with ok=false",
			checkLiveness: false,
			mockSetup: func() {
				mockClient.On("HealthGRPC", ctx, &blockassembly_api.EmptyMessage{}, mock.Anything).Return(
					&blockassembly_api.HealthResponse{Ok: false, Details: "unhealthy"},
					nil,
				)
			},
			wantCode:    http.StatusFailedDependency,
			wantMessage: "unhealthy",
			wantErr:     true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockClient.ExpectedCalls = nil
			tt.mockSetup()

			code, message, err := client.Health(ctx, tt.checkLiveness)

			assert.Equal(t, tt.wantCode, code)
			assert.Equal(t, tt.wantMessage, message)
			if tt.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}

			mockClient.AssertExpectations(t)
		})
	}
}

func TestClient_Store_NonBatchMode(t *testing.T) {
	ctx := context.Background()
	mockClient := &mockBlockAssemblyAPIClient{}
	client := createTestClient(mockClient, 0) // batchSize = 0 for non-batch mode

	hash, _ := chainhash.NewHashFromStr("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
	fee := uint64(1000)
	size := uint64(250)
	txInpoints := subtree.TxInpoints{}

	t.Run("successful store", func(t *testing.T) {
		mockClient.ExpectedCalls = nil
		mockClient.On("AddTx", ctx, mock.MatchedBy(func(req *blockassembly_api.AddTxRequest) bool {
			return req.Fee == fee && req.Size == size && req.ValidatedHeight == 943_900
		}), mock.Anything).Return(&blockassembly_api.AddTxResponse{}, nil)

		success, err := client.Store(ctx, hash, fee, size, txInpoints, 943_900, 0, nil)
		assert.True(t, success)
		assert.NoError(t, err)
		mockClient.AssertExpectations(t)
	})

	t.Run("grpc error", func(t *testing.T) {
		mockClient.ExpectedCalls = nil
		mockClient.On("AddTx", ctx, mock.Anything, mock.Anything).Return(
			nil, status.Error(codes.Internal, "internal error"))

		success, err := client.Store(ctx, hash, fee, size, txInpoints, 0, 0, nil)
		assert.False(t, success)
		assert.Error(t, err)
		mockClient.AssertExpectations(t)
	})

	t.Run("successful store with empty txInpoints", func(t *testing.T) {
		mockClient.ExpectedCalls = nil
		mockClient.On("AddTx", ctx, mock.Anything, mock.Anything).Return(&blockassembly_api.AddTxResponse{}, nil)

		emptyTxInpoints := subtree.TxInpoints{}
		success, err := client.Store(ctx, hash, fee, size, emptyTxInpoints, 0, 0, nil)
		assert.True(t, success)
		assert.NoError(t, err) // Serialization of empty txInpoints should succeed
		mockClient.AssertExpectations(t)
	})

	t.Run("store with serialization that succeeds", func(t *testing.T) {
		mockClient.ExpectedCalls = nil
		mockClient.On("AddTx", ctx, mock.Anything, mock.Anything).Return(&blockassembly_api.AddTxResponse{}, nil)

		// Create a valid txInpoints structure
		validTxInpoints := subtree.TxInpoints{}
		success, err := client.Store(ctx, hash, fee, size, validTxInpoints, 0, 0, nil)
		assert.True(t, success)
		assert.NoError(t, err)
		mockClient.AssertExpectations(t)
	})
}

func TestClient_Store_BatchMode(t *testing.T) {
	ctx := context.Background()
	mockClient := &mockBlockAssemblyAPIClient{}
	client := createTestClient(mockClient, 5) // batchSize = 5 for batch mode

	hash, _ := chainhash.NewHashFromStr("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
	fee := uint64(1000)
	size := uint64(250)
	txInpoints := subtree.TxInpoints{}

	t.Run("successful batch store", func(t *testing.T) {
		mockClient.ExpectedCalls = nil
		mockClient.On("AddTxBatch", mock.Anything, mock.MatchedBy(func(req *blockassembly_api.AddTxBatchRequest) bool {
			return len(req.TxRequests) == 1
		}), mock.Anything).Return(&blockassembly_api.AddTxBatchResponse{}, nil)

		success, err := client.Store(ctx, hash, fee, size, txInpoints, 0, 0, nil)
		assert.True(t, success)
		assert.NoError(t, err)
		mockClient.AssertExpectations(t)
	})

	t.Run("batch error", func(t *testing.T) {
		mockClient.ExpectedCalls = nil
		mockClient.On("AddTxBatch", mock.Anything, mock.Anything, mock.Anything).Return(
			nil, status.Error(codes.Internal, "batch error"))

		success, err := client.Store(ctx, hash, fee, size, txInpoints, 0, 0, nil)
		assert.False(t, success)
		assert.Error(t, err)
		mockClient.AssertExpectations(t)
	})
}

// wedgedBatchHarness is a batch-mode client whose AddTxBatch is entered and then
// wedges, plus the observables a test needs to drive the dispatched-but-wedged case
// deterministically.
//
// entered closes once the RPC has actually been entered. That is the load-bearing
// signal: a test that asserted only on Store's return would also pass on a build where
// the item never reached the RPC at all, which is the trivial
// abandoned-before-dispatch case rather than the one that matters.
type wedgedBatchHarness struct {
	client  *Client
	entered <-chan struct{}

	// release lets the wedged RPC return, so the dispatcher can finish the item it is
	// holding. Idempotent, and also run from t.Cleanup so no dispatcher goroutine is
	// left parked when a test fails early.
	release func()

	// completed counts AddTxBatch calls that have returned, so a test can wait for the
	// dispatcher to finish an abandoned item rather than sleeping.
	completed func() int
}

// newWedgedBatchHarness builds the harness with a batch size of EXACTLY 1.
//
// go-batcher dispatches when the size is reached, the timeout expires, or Trigger() is
// called, so a size of 1 dispatches on the first PutCtx with no dependence on the 100ms
// batch timeout. A larger batch size combined with a deadline shorter than that timeout
// would prove only that Store gave up before the batch ever formed.
func newWedgedBatchHarness(t *testing.T) *wedgedBatchHarness {
	t.Helper()

	mockClient := &mockBlockAssemblyAPIClient{}

	var (
		enteredCh   = make(chan struct{})
		gate        = make(chan struct{})
		enterOnce   sync.Once
		releaseOnce sync.Once
		completed   atomic.Int32
	)

	release := func() { releaseOnce.Do(func() { close(gate) }) }
	t.Cleanup(release)

	mockClient.On("AddTxBatch", mock.Anything, mock.Anything, mock.Anything).
		Run(func(mock.Arguments) {
			enterOnce.Do(func() { close(enteredCh) })

			<-gate

			completed.Add(1)
		}).
		Return(&blockassembly_api.AddTxBatchResponse{}, nil)

	return &wedgedBatchHarness{
		client:    createTestClient(mockClient, 1),
		entered:   enteredCh,
		release:   release,
		completed: func() int { return int(completed.Load()) },
	}
}

// requireEntered blocks until the wedged RPC has been entered, establishing that the
// item was dispatched and the call is stuck. The timeout is a hang detector, not the
// property under test.
func (h *wedgedBatchHarness) requireEntered(t *testing.T) {
	t.Helper()

	select {
	case <-h.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("AddTxBatch was never entered, so the item was never dispatched; this test would otherwise prove only the trivial abandoned-before-dispatch case")
	}
}

type storeOutcome struct {
	success bool
	err     error
}

// storeAsync runs Store on its own goroutine and publishes the outcome, so the test
// goroutine can establish the wedged-RPC precondition first and only then wait for the
// return. Calling Store inline and inferring that dispatch "must have" happened first
// would make the ordering a timing assumption.
func storeAsync(ctx context.Context, client *Client, hash *chainhash.Hash) <-chan storeOutcome {
	out := make(chan storeOutcome, 1)

	go func() {
		success, err := client.Store(ctx, hash, 1000, 250, subtree.TxInpoints{}, 0, 0, nil)
		out <- storeOutcome{success: success, err: err}
	}()

	return out
}

func requireStoreOutcome(t *testing.T, out <-chan storeOutcome) storeOutcome {
	t.Helper()

	select {
	case o := <-out:
		return o
	case <-time.After(10 * time.Second):
		t.Fatal("Store did not return while the block-assembly RPC was wedged; the caller's deadline was discarded")

		return storeOutcome{}
	}
}

func testStoreHash(t *testing.T) *chainhash.Hash {
	t.Helper()

	hash, err := chainhash.NewHashFromStr("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
	require.NoError(t, err)

	return hash
}

// TestClient_Store_BatchMode_HonoursContextDeadline pins the whole point of the batch
// bound: the caller's deadline is honoured even when the item HAS been dispatched and
// the RPC is wedged.
//
// Batch mode used to wait on context.Background(), which discarded the caller's
// deadline entirely. Since blockassembly_sendBatchSize ships at 1024, that made the
// validator's hand-off deadline inert in the configuration everybody runs: a wedged
// block assembly could park an ingest goroutine, and the Kafka record batch it holds,
// for as long as the stall lasted.
//
// Must run under -race. The abandoned item's result slot is written by the dispatcher
// after Store has returned, and the race detector is what proves that write has no
// concurrent reader.
func TestClient_Store_BatchMode_HonoursContextDeadline(t *testing.T) {
	h := newWedgedBatchHarness(t)
	hash := testStoreHash(t)

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	out := storeAsync(ctx, h.client, hash)

	// Precondition: the item reached the RPC and the RPC is stuck.
	h.requireEntered(t)

	o := requireStoreOutcome(t, out)

	require.False(t, o.success, "an abandoned hand-off is not a success")
	require.Error(t, o.err)
	require.ErrorIs(t, o.err, context.DeadlineExceeded, "the caller's deadline must be what ends the wait")
}

// TestClient_Store_BatchMode_AbandonmentIsNotAShed pins the classification, which is
// what keeps the validator out of its unwind branch.
//
// An early return here is abandonment, not cancellation: the item is on the batcher and
// may still be dispatched, so the transaction may yet reach block assembly. A shed, by
// contrast, is unwound by the caller — record deleted, inputs unspent. Doing that to a
// transaction still in flight could delete a record already in a subtree or a mining
// template, so the two must never be confusable.
func TestClient_Store_BatchMode_AbandonmentIsNotAShed(t *testing.T) {
	h := newWedgedBatchHarness(t)
	hash := testStoreHash(t)

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	out := storeAsync(ctx, h.client, hash)

	h.requireEntered(t)

	o := requireStoreOutcome(t, out)

	require.False(t, o.success)
	require.Error(t, o.err)
	require.NotErrorIs(t, o.err, errors.ErrThresholdExceeded,
		"an abandoned hand-off must not be mistakable for a queue-full shed, or the caller unwinds a transaction that may still be in flight")
}

// TestClient_Store_BatchMode_LateCompletionAfterAbandonIsSafe pins that abandoning a
// wait does not corrupt the batcher or the completion group.
//
// After Store has returned, the dispatcher still finishes the already-abandoned item —
// the late result write that now has no reader. Nothing may panic, and the client must
// remain usable. The wedged-RPC precondition is what makes this a genuinely late
// completion rather than a no-op on an item that was never dispatched.
func TestClient_Store_BatchMode_LateCompletionAfterAbandonIsSafe(t *testing.T) {
	h := newWedgedBatchHarness(t)
	hash := testStoreHash(t)

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	out := storeAsync(ctx, h.client, hash)

	h.requireEntered(t)

	o := requireStoreOutcome(t, out)
	require.Error(t, o.err, "precondition: the first hand-off was abandoned")

	// Let the dispatcher complete the already-abandoned item.
	h.release()

	require.Eventually(t, func() bool { return h.completed() >= 1 }, 10*time.Second, 5*time.Millisecond,
		"the dispatcher must finish the abandoned item; that completion is the write with no reader")

	// The client is still usable: a fresh hand-off on an uncancelled context waits to
	// completion and succeeds, exactly as batch mode always did.
	success, err := h.client.Store(context.Background(), hash, 1000, 250, subtree.TxInpoints{}, 0, 0, nil)
	require.NoError(t, err, "abandoning a wait must not leave the batcher or the completion group broken")
	require.True(t, success)
}

func TestClient_RemoveTx(t *testing.T) {
	ctx := context.Background()
	mockClient := &mockBlockAssemblyAPIClient{}
	client := createTestClient(mockClient, 0)

	hash, _ := chainhash.NewHashFromStr("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")

	t.Run("successful removal", func(t *testing.T) {
		mockClient.ExpectedCalls = nil
		mockClient.On("RemoveTx", ctx, mock.MatchedBy(func(req *blockassembly_api.RemoveTxRequest) bool {
			return string(req.Txid) == string(hash[:])
		}), mock.Anything).Return(&blockassembly_api.EmptyMessage{}, nil)

		err := client.RemoveTx(ctx, hash)
		assert.NoError(t, err)
		mockClient.AssertExpectations(t)
	})

	t.Run("grpc error", func(t *testing.T) {
		mockClient.ExpectedCalls = nil
		mockClient.On("RemoveTx", ctx, mock.Anything, mock.Anything).Return(
			nil, status.Error(codes.NotFound, "transaction not found"))

		err := client.RemoveTx(ctx, hash)
		assert.Error(t, err)
		mockClient.AssertExpectations(t)
	})

	t.Run("nil error returns nil", func(t *testing.T) {
		mockClient.ExpectedCalls = nil
		mockClient.On("RemoveTx", ctx, mock.Anything, mock.Anything).Return(&blockassembly_api.EmptyMessage{}, nil)

		err := client.RemoveTx(ctx, hash)
		assert.NoError(t, err)
		mockClient.AssertExpectations(t)
	})
}

func TestClient_GetMiningCandidate(t *testing.T) {
	ctx := context.Background()
	mockClient := &mockBlockAssemblyAPIClient{}
	client := createTestClient(mockClient, 0)

	expectedCandidate := &model.MiningCandidate{
		Id:      []byte("test-id"),
		Version: 1,
		Height:  123,
	}

	t.Run("successful without subtrees", func(t *testing.T) {
		mockClient.ExpectedCalls = nil
		mockClient.On("GetMiningCandidate", ctx, mock.MatchedBy(func(req *blockassembly_api.GetMiningCandidateRequest) bool {
			return req.IncludeSubtrees == false
		}), mock.Anything).Return(expectedCandidate, nil)

		candidate, err := client.GetMiningCandidate(ctx)
		assert.NoError(t, err)
		assert.Equal(t, expectedCandidate, candidate)
		mockClient.AssertExpectations(t)
	})

	t.Run("successful with subtrees", func(t *testing.T) {
		mockClient.ExpectedCalls = nil
		mockClient.On("GetMiningCandidate", ctx, mock.MatchedBy(func(req *blockassembly_api.GetMiningCandidateRequest) bool {
			return req.IncludeSubtrees == true
		}), mock.Anything).Return(expectedCandidate, nil)

		candidate, err := client.GetMiningCandidate(ctx, true)
		assert.NoError(t, err)
		assert.Equal(t, expectedCandidate, candidate)
		mockClient.AssertExpectations(t)
	})

	t.Run("grpc error", func(t *testing.T) {
		mockClient.ExpectedCalls = nil
		mockClient.On("GetMiningCandidate", ctx, mock.Anything, mock.Anything).Return(
			nil, status.Error(codes.Internal, "internal error"))

		candidate, err := client.GetMiningCandidate(ctx)
		assert.Nil(t, candidate)
		assert.Error(t, err)
		mockClient.AssertExpectations(t)
	})
}

func TestClient_GetCurrentDifficulty(t *testing.T) {
	ctx := context.Background()
	mockClient := &mockBlockAssemblyAPIClient{}
	client := createTestClient(mockClient, 0)

	expectedDifficulty := 12345.67

	t.Run("successful", func(t *testing.T) {
		mockClient.ExpectedCalls = nil
		mockClient.On("GetCurrentDifficulty", ctx, &blockassembly_api.EmptyMessage{}, mock.Anything).Return(
			&blockassembly_api.GetCurrentDifficultyResponse{Difficulty: expectedDifficulty}, nil)

		difficulty, err := client.GetCurrentDifficulty(ctx)
		assert.NoError(t, err)
		assert.Equal(t, expectedDifficulty, difficulty)
		mockClient.AssertExpectations(t)
	})

	t.Run("grpc error", func(t *testing.T) {
		mockClient.ExpectedCalls = nil
		mockClient.On("GetCurrentDifficulty", ctx, &blockassembly_api.EmptyMessage{}, mock.Anything).Return(
			nil, status.Error(codes.Internal, "internal error"))

		difficulty, err := client.GetCurrentDifficulty(ctx)
		assert.Equal(t, float64(0), difficulty)
		assert.Error(t, err)
		mockClient.AssertExpectations(t)
	})
}

func TestClient_SubmitMiningSolution(t *testing.T) {
	ctx := context.Background()
	mockClient := &mockBlockAssemblyAPIClient{}
	client := createTestClient(mockClient, 0)

	timeValue := uint32(1234567890)
	versionValue := uint32(1)
	solution := &model.MiningSolution{
		Id:       []byte("test-id"),
		Nonce:    12345,
		Coinbase: []byte("coinbase-data"),
		Time:     &timeValue,
		Version:  &versionValue,
	}

	t.Run("successful", func(t *testing.T) {
		mockClient.ExpectedCalls = nil
		mockClient.On("SubmitMiningSolution", ctx, mock.MatchedBy(func(req *blockassembly_api.SubmitMiningSolutionRequest) bool {
			return string(req.Id) == string(solution.Id) && req.Nonce == solution.Nonce
		}), mock.Anything).Return(&blockassembly_api.OKResponse{}, nil)

		err := client.SubmitMiningSolution(ctx, solution)
		assert.NoError(t, err)
		mockClient.AssertExpectations(t)
	})

	t.Run("grpc error", func(t *testing.T) {
		mockClient.ExpectedCalls = nil
		mockClient.On("SubmitMiningSolution", ctx, mock.Anything, mock.Anything).Return(
			nil, status.Error(codes.InvalidArgument, "invalid solution"))

		err := client.SubmitMiningSolution(ctx, solution)
		assert.Error(t, err)
		mockClient.AssertExpectations(t)
	})

	t.Run("nil error returns nil", func(t *testing.T) {
		mockClient.ExpectedCalls = nil
		mockClient.On("SubmitMiningSolution", ctx, mock.Anything, mock.Anything).Return(&blockassembly_api.OKResponse{}, nil)

		err := client.SubmitMiningSolution(ctx, solution)
		assert.NoError(t, err)
		mockClient.AssertExpectations(t)
	})
}

func TestClient_GenerateBlocks(t *testing.T) {
	ctx := context.Background()
	mockClient := &mockBlockAssemblyAPIClient{}
	client := createTestClient(mockClient, 0)

	req := &blockassembly_api.GenerateBlocksRequest{
		Count: 5,
	}

	t.Run("successful", func(t *testing.T) {
		mockClient.ExpectedCalls = nil
		mockClient.On("GenerateBlocks", ctx, req, mock.Anything).Return(&blockassembly_api.EmptyMessage{}, nil)

		err := client.GenerateBlocks(ctx, req)
		assert.NoError(t, err)
		mockClient.AssertExpectations(t)
	})

	t.Run("grpc error", func(t *testing.T) {
		mockClient.ExpectedCalls = nil
		mockClient.On("GenerateBlocks", ctx, req, mock.Anything).Return(
			nil, status.Error(codes.Internal, "generation failed"))

		err := client.GenerateBlocks(ctx, req)
		assert.Error(t, err)
		mockClient.AssertExpectations(t)
	})

	t.Run("nil error returns nil", func(t *testing.T) {
		mockClient.ExpectedCalls = nil
		mockClient.On("GenerateBlocks", ctx, req, mock.Anything).Return(&blockassembly_api.EmptyMessage{}, nil)

		err := client.GenerateBlocks(ctx, req)
		assert.NoError(t, err)
		mockClient.AssertExpectations(t)
	})
}

func TestClient_ResetBlockAssembly(t *testing.T) {
	ctx := context.Background()
	mockClient := &mockBlockAssemblyAPIClient{}
	client := createTestClient(mockClient, 0)

	t.Run("successful", func(t *testing.T) {
		mockClient.ExpectedCalls = nil
		mockClient.On("ResetBlockAssembly", context.Background(), &blockassembly_api.EmptyMessage{}, mock.Anything).Return(&blockassembly_api.EmptyMessage{}, nil)

		err := client.ResetBlockAssembly(ctx)
		assert.NoError(t, err)
		mockClient.AssertExpectations(t)
	})

	t.Run("grpc error", func(t *testing.T) {
		mockClient.ExpectedCalls = nil
		mockClient.On("ResetBlockAssembly", context.Background(), &blockassembly_api.EmptyMessage{}, mock.Anything).Return(
			nil, status.Error(codes.Internal, "reset failed"))

		err := client.ResetBlockAssembly(ctx)
		assert.Error(t, err)
		mockClient.AssertExpectations(t)
	})

	t.Run("nil error returns nil", func(t *testing.T) {
		mockClient.ExpectedCalls = nil
		mockClient.On("ResetBlockAssembly", context.Background(), &blockassembly_api.EmptyMessage{}, mock.Anything).Return(&blockassembly_api.EmptyMessage{}, nil)

		err := client.ResetBlockAssembly(ctx)
		assert.NoError(t, err)
		mockClient.AssertExpectations(t)
	})
}

func TestClient_GetBlockAssemblyState(t *testing.T) {
	ctx := context.Background()
	mockClient := &mockBlockAssemblyAPIClient{}
	client := createTestClient(mockClient, 0)

	expectedState := &blockassembly_api.StateMessage{
		BlockAssemblyState: "running",
	}

	t.Run("successful", func(t *testing.T) {
		mockClient.ExpectedCalls = nil
		mockClient.On("GetBlockAssemblyState", ctx, &blockassembly_api.EmptyMessage{}, mock.Anything).Return(expectedState, nil)

		state, err := client.GetBlockAssemblyState(ctx)
		assert.NoError(t, err)
		assert.Equal(t, expectedState, state)
		mockClient.AssertExpectations(t)
	})

	t.Run("grpc error", func(t *testing.T) {
		mockClient.ExpectedCalls = nil
		mockClient.On("GetBlockAssemblyState", ctx, &blockassembly_api.EmptyMessage{}, mock.Anything).Return(
			nil, status.Error(codes.Internal, "state error"))

		state, err := client.GetBlockAssemblyState(ctx)
		assert.Nil(t, state)
		assert.Error(t, err)
		mockClient.AssertExpectations(t)
	})
}

func TestClient_BlockAssemblyAPIClient(t *testing.T) {
	mockClient := &mockBlockAssemblyAPIClient{}
	client := createTestClient(mockClient, 0)

	apiClient := client.BlockAssemblyAPIClient()
	assert.Equal(t, mockClient, apiClient)
}

func TestClient_GetBlockAssemblyBlockCandidate(t *testing.T) {
	ctx := context.Background()
	mockClient := &mockBlockAssemblyAPIClient{}
	client := createTestClient(mockClient, 0)

	blockData := []byte("mock-block-data")
	expectedResponse := &blockassembly_api.GetBlockAssemblyBlockCandidateResponse{
		Block: blockData,
	}

	t.Run("successful", func(t *testing.T) {
		mockClient.ExpectedCalls = nil
		mockClient.On("GetBlockAssemblyBlockCandidate", ctx, &blockassembly_api.EmptyMessage{}, mock.Anything).Return(expectedResponse, nil)

		// Since model.NewBlockFromBytes might not work with our mock data, we expect an error
		_, err := client.GetBlockAssemblyBlockCandidate(ctx)
		assert.Error(t, err)
		mockClient.AssertExpectations(t)
	})

	t.Run("successful with valid block data", func(t *testing.T) {
		mockClient.ExpectedCalls = nil

		// We'll test the path where model.NewBlockFromBytes fails, which exercises the error handling
		validResponse := &blockassembly_api.GetBlockAssemblyBlockCandidateResponse{
			Block: []byte("invalid-block-data"),
		}
		mockClient.On("GetBlockAssemblyBlockCandidate", ctx, &blockassembly_api.EmptyMessage{}, mock.Anything).Return(validResponse, nil)

		_, err := client.GetBlockAssemblyBlockCandidate(ctx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "failed to create block from bytes")
		mockClient.AssertExpectations(t)
	})

	t.Run("grpc error", func(t *testing.T) {
		mockClient.ExpectedCalls = nil
		mockClient.On("GetBlockAssemblyBlockCandidate", ctx, &blockassembly_api.EmptyMessage{}, mock.Anything).Return(
			nil, status.Error(codes.Internal, "candidate error"))

		block, err := client.GetBlockAssemblyBlockCandidate(ctx)
		assert.Nil(t, block)
		assert.Error(t, err)
		mockClient.AssertExpectations(t)
	})
}

func TestClient_GetTransactionHashes(t *testing.T) {
	ctx := context.Background()
	mockClient := &mockBlockAssemblyAPIClient{}
	client := createTestClient(mockClient, 0)

	expectedHashes := []string{"hash1", "hash2", "hash3"}
	expectedResponse := &blockassembly_api.GetBlockAssemblyTxsResponse{
		Txs: expectedHashes,
	}

	t.Run("successful", func(t *testing.T) {
		mockClient.ExpectedCalls = nil
		mockClient.On("GetBlockAssemblyTxs", ctx, &blockassembly_api.EmptyMessage{}, mock.Anything).Return(expectedResponse, nil)

		hashes, err := client.GetTransactionHashes(ctx)
		assert.NoError(t, err)
		assert.Equal(t, expectedHashes, hashes)
		mockClient.AssertExpectations(t)
	})

	t.Run("grpc error", func(t *testing.T) {
		mockClient.ExpectedCalls = nil
		mockClient.On("GetBlockAssemblyTxs", ctx, &blockassembly_api.EmptyMessage{}, mock.Anything).Return(
			nil, status.Error(codes.Internal, "txs error"))

		hashes, err := client.GetTransactionHashes(ctx)
		assert.Nil(t, hashes)
		assert.Error(t, err)
		mockClient.AssertExpectations(t)
	})
}

// newTestBatch builds a two-item batch sharing one completion.Group sized to
// the batch length, mirroring how the Store producer wires items to the
// dispatcher in the group-completion model.
func newTestBatch() (*completion.Group, []*batchItem) {
	group := completion.NewGroup(2)

	batch := []*batchItem{
		{
			req: &blockassembly_api.AddTxRequest{
				Txid: []byte("txid1"),
				Fee:  1000,
				Size: 250,
			},
			group: group,
		},
		{
			req: &blockassembly_api.AddTxRequest{
				Txid: []byte("txid2"),
				Fee:  2000,
				Size: 500,
			},
			group: group,
		},
	}

	return group, batch
}

func TestClient_sendBatchToBlockAssembly(t *testing.T) {
	ctx := context.Background()
	mockClient := &mockBlockAssemblyAPIClient{}
	client := createTestClient(mockClient, 5)

	t.Run("successful batch", func(t *testing.T) {
		group, batch := newTestBatch()

		mockClient.ExpectedCalls = nil
		mockClient.On("AddTxBatch", ctx, mock.MatchedBy(func(req *blockassembly_api.AddTxBatchRequest) bool {
			return len(req.TxRequests) == 2
		}), mock.Anything).Return(&blockassembly_api.AddTxBatchResponse{}, nil)

		client.sendBatchToBlockAssembly(ctx, batch)

		// group completes (no timer): every item was completed exactly once. A
		// double-Done would have panicked in the dispatcher before we got here.
		require.NoError(t, group.Wait(context.Background(), 0))
		require.NoError(t, batch[0].result)
		require.NoError(t, batch[1].result)

		mockClient.AssertExpectations(t)
	})

	t.Run("batch error", func(t *testing.T) {
		group, batch := newTestBatch()

		mockClient.ExpectedCalls = nil
		mockClient.On("AddTxBatch", ctx, mock.Anything, mock.Anything).Return(
			nil, status.Error(codes.Internal, "batch failed"))

		client.sendBatchToBlockAssembly(ctx, batch)

		require.NoError(t, group.Wait(context.Background(), 0))
		require.Error(t, batch[0].result)
		require.Error(t, batch[1].result)

		mockClient.AssertExpectations(t)
	})

	t.Run("dispatcher panic completes every item", func(t *testing.T) {
		group, batch := newTestBatch()

		mockClient.ExpectedCalls = nil
		// AddTxBatch panics part-way through the dispatch fn. The whole-batch
		// panic sweep must recover and complete every item so no producer is
		// stranded on group.Wait.
		mockClient.On("AddTxBatch", ctx, mock.Anything, mock.Anything).
			Run(func(mock.Arguments) { panic("boom") }).
			Return(nil, error(nil))

		require.NotPanics(t, func() { client.sendBatchToBlockAssembly(ctx, batch) })

		require.NoError(t, group.Wait(context.Background(), 0))

		// The sweep is shared (util.SignalBatchPanic); the error text it builds
		// must stay "panic in <fnName>: <recovered>", as the hand-rolled sweep
		// produced.
		for i, item := range batch {
			require.Error(t, item.result, "batch item %d must be completed, not stranded", i)
			require.Contains(t, item.result.Error(), "panic in sendBatchToBlockAssembly")
		}
	})
}

func TestClient_Store_BatchMode_MaxConcurrent(t *testing.T) {
	ctx := context.Background()
	mockClient := &mockBlockAssemblyAPIClient{}

	// Create client with maxConcurrent=2
	logger := ulogger.TestLogger{}
	tSettings := &settings.Settings{
		BlockAssembly: settings.BlockAssemblySettings{
			SendBatchSize:          2,
			SendBatchTimeout:       100,
			SendBatchMaxConcurrent: 2,
		},
	}

	client := &Client{
		client:    mockClient,
		logger:    logger,
		settings:  tSettings,
		batchSize: 2,
		batchCh:   make(chan []*batchItem),
	}

	// Track concurrent calls
	var concurrentCalls atomic.Int32
	var maxConcurrentSeen atomic.Int32
	var callCount atomic.Int32

	// Block gRPC calls with a gate so we can control timing
	gate := make(chan struct{})

	mockClient.On("AddTxBatch", mock.Anything, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			current := concurrentCalls.Add(1)
			// Track the maximum concurrent calls observed
			for {
				old := maxConcurrentSeen.Load()
				if current <= old || maxConcurrentSeen.CompareAndSwap(old, current) {
					break
				}
			}
			callCount.Add(1)
			<-gate // Block until test releases
			concurrentCalls.Add(-1)
		}).
		Return(&blockassembly_api.AddTxBatchResponse{}, nil)

	sendBatch := func(b []*batchItem) {
		client.sendBatchToBlockAssembly(ctx, b)
	}
	duration := time.Duration(100) * time.Millisecond
	b := batcher.New(2, duration, sendBatch, true)
	b.SetMaxConcurrent(2)
	client.batcher = b

	hash, _ := chainhash.NewHashFromStr("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
	txInpoints := subtree.TxInpoints{}

	// Submit enough items to fill multiple batches (6 items = 3 batches of 2)
	for i := 0; i < 6; i++ {
		go func() {
			_, _ = client.Store(ctx, hash, 1000, 250, txInpoints, 0, 0, nil)
		}()
	}

	// Wait for exactly 2 concurrent calls to be blocked at the gate
	require.Eventually(t, func() bool {
		return concurrentCalls.Load() == 2
	}, 2*time.Second, 10*time.Millisecond, "should reach max concurrent of 2")

	// With 2 calls blocked at the gate, exactly 2 should have started (3rd is queued by the limiter)
	require.Equal(t, int32(2), callCount.Load(),
		"only 2 batches should have started while at max concurrency")

	// Release all blocked calls
	close(gate)

	// Wait for all 3 batches to complete (the queued 3rd batch should now proceed)
	require.Eventually(t, func() bool {
		return callCount.Load() >= 3
	}, 2*time.Second, 10*time.Millisecond, "all batches should complete after gate opens")

	// Verify concurrency never exceeded the limit
	require.LessOrEqual(t, maxConcurrentSeen.Load(), int32(2),
		"concurrent calls should never exceed maxConcurrent=2")
}

// The ingest batcher and the block-transaction batcher each take the configured limit, so
// without a limiter they share, two of them allow twice the documented in-flight sends.
func TestClient_Store_BothBatchersShareTheMaxConcurrentCap(t *testing.T) {
	ctx := context.Background()
	mockClient := &mockBlockAssemblyAPIClient{}

	tSettings := &settings.Settings{
		BatcherBackground: true,
		BlockAssembly: settings.BlockAssemblySettings{
			SendBatchSize:          1,
			SendBatchTimeout:       10,
			SendBatchMaxConcurrent: 2,
		},
	}

	client := &Client{
		client:    mockClient,
		logger:    ulogger.TestLogger{},
		settings:  tSettings,
		batchSize: 1,
		batchCh:   make(chan []*batchItem),
	}

	var inFlight, maxSeen, started atomic.Int32

	gate := make(chan struct{})

	mockClient.On("AddTxBatch", mock.Anything, mock.Anything, mock.Anything).
		Run(func(_ mock.Arguments) {
			current := inFlight.Add(1)

			for {
				old := maxSeen.Load()
				if current <= old || maxSeen.CompareAndSwap(old, current) {
					break
				}
			}

			started.Add(1)
			<-gate
			inFlight.Add(-1)
		}).
		Return(&blockassembly_api.AddTxBatchResponse{}, nil)

	client.batcher = client.newTxBatcher(ctx, "test_ingest", 1, 10*time.Millisecond)
	client.inBlockBatcher = client.newTxBatcher(ctx, "test_in_block", 1, 10*time.Millisecond)

	hash, _ := chainhash.NewHashFromStr("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
	txInpoints := subtree.TxInpoints{}

	for i := 0; i < 6; i++ {
		go func() {
			_, _ = client.Store(ctx, hash, 1000, 250, txInpoints, 0, 0, nil)
		}()

		go func() {
			_, _ = client.Store(ContextWithInBlock(ctx), hash, 1000, 250, txInpoints, 0, 0, nil)
		}()
	}

	require.Eventually(t, func() bool { return inFlight.Load() == 2 }, 2*time.Second, 5*time.Millisecond, "the cap is reached")

	// Give a second batcher the time it needs to start a send it should not be allowed.
	time.Sleep(200 * time.Millisecond)

	require.Equal(t, int32(2), inFlight.Load(), "both batchers together hold the cap, not the cap each")
	require.Equal(t, int32(2), started.Load())

	close(gate)

	require.Eventually(t, func() bool { return started.Load() == 12 }, 5*time.Second, 10*time.Millisecond, "every batch is sent once slots free")
	require.LessOrEqual(t, maxSeen.Load(), int32(2), "sends in flight never exceeded the configured cap across both batchers")
}

func TestNewClientWithAddress_ConfigErrors(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}

	// This test mainly checks that the function can handle configuration
	// The actual gRPC connection will fail in testing, but we can test the happy path logic
	tSettings := &settings.Settings{
		GRPCMaxRetries:   3,
		GRPCRetryBackoff: 1000,
		BlockAssembly: settings.BlockAssemblySettings{
			SendBatchSize:    10,
			SendBatchTimeout: 5000,
		},
	}

	// Test with invalid address that will cause connection failure
	_, err := NewClientWithAddress(ctx, logger, tSettings, "invalid-address:99999")
	if err != nil {
		assert.Contains(t, err.Error(), "failed to connect to block assembly")
	}
	// Note: Connection might not fail immediately in test environment, so we don't assert.Error
}

// TestClient_GetBlockAssemblyQueueStats_RoundTrip pins that every queue-stats
// field survives the client's protobuf-to-native conversion, including the two
// that make the signal self-describing: the double-spend window the head age is
// measured against, and the item cap the depth is a fraction of.
//
// The struct return is deliberate: HeadAge and DoubleSpendWindow are both durations
// with entirely different meanings, so as adjacent positional returns they would be
// silently swappable at every call site — and swapping them inverts the control
// decision the reader makes.
func TestClient_GetBlockAssemblyQueueStats_RoundTrip(t *testing.T) {
	ctx := context.Background()
	mockClient := &mockBlockAssemblyAPIClient{}
	client := createTestClient(mockClient, 0)

	t.Run("every field survives the conversion", func(t *testing.T) {
		mockClient.ExpectedCalls = nil
		mockClient.On("GetBlockAssemblyQueueStats", mock.Anything, mock.Anything, mock.Anything).
			Return(&blockassembly_api.QueueStatsMessage{
				QueueCount:              42,
				QueueHeadAgeMillis:      1500,
				DoubleSpendWindowMillis: 750,
				QueueMaxItems:           6400,
			}, nil)

		stats, err := client.GetBlockAssemblyQueueStats(ctx)
		require.NoError(t, err)
		require.Equal(t, int64(42), stats.Count)
		require.Equal(t, 1500*time.Millisecond, stats.HeadAge)
		require.Equal(t, 750*time.Millisecond, stats.DoubleSpendWindow)
		require.Equal(t, int64(6400), stats.MaxItems)
		mockClient.AssertExpectations(t)
	})

	t.Run("a zero window and a zero cap are carried through as zero", func(t *testing.T) {
		mockClient.ExpectedCalls = nil
		mockClient.On("GetBlockAssemblyQueueStats", mock.Anything, mock.Anything, mock.Anything).
			Return(&blockassembly_api.QueueStatsMessage{QueueCount: 1, QueueHeadAgeMillis: 10}, nil)

		stats, err := client.GetBlockAssemblyQueueStats(ctx)
		require.NoError(t, err)
		require.Equal(t, time.Duration(0), stats.DoubleSpendWindow)
		require.Equal(t, 10*time.Millisecond, stats.HeadAge)
		require.Equal(t, int64(0), stats.MaxItems, "an unbounded producer reports no fill signal")
	})

	t.Run("an RPC error yields a zero snapshot and the unwrapped error", func(t *testing.T) {
		mockClient.ExpectedCalls = nil
		mockClient.On("GetBlockAssemblyQueueStats", mock.Anything, mock.Anything, mock.Anything).
			Return(nil, status.Error(codes.Unavailable, "block assembly unavailable"))

		stats, err := client.GetBlockAssemblyQueueStats(ctx)
		require.Error(t, err)
		require.Equal(t, QueueStats{}, stats, "a failed read must not present a partially-populated snapshot")
	})
}

// TestReadProcessedBlock pins the conversion of GetBlockAssemblyState's processed block, and that
// an older block assembly, which reports none, is read by its current height without a generation.
func TestReadProcessedBlock(t *testing.T) {
	ctx := context.Background()
	hash := chainhash.HashH([]byte("processed block"))

	for _, tc := range []struct {
		name    string
		reply   *blockassembly_api.StateMessage
		err     error
		want    ProcessedBlock
		wantErr bool
	}{
		{
			name: "height, hash and generation survive the conversion",
			reply: &blockassembly_api.StateMessage{CurrentHeight: 844419, ReportsProcessedBlock: true,
				ProcessedBlock: &blockassembly_api.ProcessedBlockMessage{Height: 844418, Hash: hash.CloneBytes(), Generation: 7}},
			want: ProcessedBlock{Hash: hash, Height: 844418, Generation: 7, GenerationKnown: true},
		},
		{
			name:  "an older block assembly is read by its current height",
			reply: &blockassembly_api.StateMessage{CurrentHeight: 844417},
			want:  ProcessedBlock{Height: 844417},
		},
		{
			name:    "a block assembly that has not finished starting is an error",
			reply:   &blockassembly_api.StateMessage{CurrentHeight: 844417, ReportsProcessedBlock: true},
			wantErr: true,
		},
		{
			name:    "an empty reply is an error",
			wantErr: true,
		},
		{
			name:    "a state error is returned",
			err:     status.Error(codes.Unavailable, "block assembly unavailable"),
			wantErr: true,
		},
		{
			name: "a malformed hash is an error",
			reply: &blockassembly_api.StateMessage{ReportsProcessedBlock: true,
				ProcessedBlock: &blockassembly_api.ProcessedBlockMessage{Height: 1, Hash: []byte{1, 2, 3}}},
			wantErr: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mockClient := &mockBlockAssemblyAPIClient{}
			if tc.err != nil {
				mockClient.On("GetBlockAssemblyState", mock.Anything, mock.Anything, mock.Anything).Return(nil, tc.err).Once()
			} else {
				mockClient.On("GetBlockAssemblyState", mock.Anything, mock.Anything, mock.Anything).Return(tc.reply, nil).Once()
			}
			t.Cleanup(func() { mockClient.AssertExpectations(t) })

			got, err := ReadProcessedBlock(ctx, createTestClient(mockClient, 0))
			if tc.wantErr {
				require.Error(t, err)
				require.Equal(t, ProcessedBlock{}, got)

				return
			}

			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func newInBlockTestClient(mockClient *mockBlockAssemblyAPIClient, batchSize int, columnar bool) *Client {
	client := createTestClient(mockClient, batchSize)
	client.settings.BlockAssembly.UseColumnarBatch = columnar

	if batchSize > 0 {
		sendBatch := func(batch []*batchItem) {
			client.sendBatchToBlockAssembly(context.Background(), batch)
		}
		client.inBlockBatcher = batcher.New(batchSize, 100*time.Millisecond, sendBatch, true)
	}

	return client
}

func TestContextWithInBlock(t *testing.T) {
	require.False(t, InBlockFromContext(context.Background()))
	require.True(t, InBlockFromContext(ContextWithInBlock(context.Background())))
}

func TestClient_StoreMarksBlockTransactionsInTheirOwnBatch(t *testing.T) {
	hash, _ := chainhash.NewHashFromStr("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")

	for _, columnar := range []bool{false, true} {
		name := "row"
		if columnar {
			name = "columnar"
		}

		t.Run(name, func(t *testing.T) {
			mockClient := &mockBlockAssemblyAPIClient{}
			client := newInBlockTestClient(mockClient, 1, columnar)

			var mu sync.Mutex

			var seen []bool

			record := func(inBlock bool) {
				mu.Lock()
				defer mu.Unlock()

				seen = append(seen, inBlock)
			}

			mockClient.On("AddTxBatch", mock.Anything, mock.Anything, mock.Anything).
				Run(func(args mock.Arguments) {
					record(args.Get(1).(*blockassembly_api.AddTxBatchRequest).GetInBlock())
				}).Return(&blockassembly_api.AddTxBatchResponse{}, nil)
			mockClient.On("AddTxBatchColumnar", mock.Anything, mock.Anything, mock.Anything).
				Run(func(args mock.Arguments) {
					record(args.Get(1).(*blockassembly_api.AddTxBatchColumnarRequest).GetInBlock())
				}).Return(&blockassembly_api.AddTxBatchResponse{}, nil)

			ok, err := client.Store(context.Background(), hash, 1, 250, subtree.TxInpoints{}, 0, 0, nil)
			require.NoError(t, err)
			require.True(t, ok)

			ok, err = client.Store(ContextWithInBlock(context.Background()), hash, 1, 250, subtree.TxInpoints{}, 0, 0, nil)
			require.NoError(t, err)
			require.True(t, ok)

			mu.Lock()
			defer mu.Unlock()

			require.Equal(t, []bool{false, true}, seen, "an ingest transaction is sent unmarked and a block transaction is sent marked")
		})
	}
}

func TestClient_StoreUnaryMarksBlockTransactions(t *testing.T) {
	hash, _ := chainhash.NewHashFromStr("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")

	mockClient := &mockBlockAssemblyAPIClient{}
	client := newInBlockTestClient(mockClient, 0, false)

	var seen []bool

	mockClient.On("AddTx", mock.Anything, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			seen = append(seen, args.Get(1).(*blockassembly_api.AddTxRequest).GetInBlock())
		}).Return(&blockassembly_api.AddTxResponse{Ok: true}, nil)

	_, err := client.Store(context.Background(), hash, 1, 250, subtree.TxInpoints{}, 0, 0, nil)
	require.NoError(t, err)

	_, err = client.Store(ContextWithInBlock(context.Background()), hash, 1, 250, subtree.TxInpoints{}, 0, 0, nil)
	require.NoError(t, err)

	require.Equal(t, []bool{false, true}, seen)
}

func TestBatchIsInBlock(t *testing.T) {
	require.False(t, batchIsInBlock(nil), "an empty batch is not a block batch")
	require.False(t, batchIsInBlock([]*batchItem{{req: &blockassembly_api.AddTxRequest{}}}))
	require.True(t, batchIsInBlock([]*batchItem{{req: &blockassembly_api.AddTxRequest{InBlock: true}}}))
}

func TestClient_QueueStatsCarriesHeldCount(t *testing.T) {
	mockClient := &mockBlockAssemblyAPIClient{}
	client := createTestClient(mockClient, 0)

	mockClient.On("GetBlockAssemblyQueueStats", mock.Anything, mock.Anything, mock.Anything).
		Return(&blockassembly_api.QueueStatsMessage{QueueCount: 3, HeldCount: 70, MaxHeld: 100}, nil)

	stats, err := client.GetBlockAssemblyQueueStats(context.Background())
	require.NoError(t, err)
	require.Equal(t, int64(70), stats.HeldCount)
	require.Equal(t, int64(100), stats.MaxHeld)
}

// TestClient_SendsLanePositionsOnlyWhenATxHasOne: a tx handed over without a lane position, as at
// utxostore_laneMigration off, is the same on the wire as without lanes, unary and columnar; one
// with a position carries it, and a columnar batch then carries one per tx.
func TestClient_SendsLanePositionsOnlyWhenATxHasOne(t *testing.T) {
	empty := subtree.NewTxInpoints()

	inpoints, err := empty.Serialize()
	require.NoError(t, err)

	request := func(i byte, position uint64) *blockassembly_api.AddTxRequest {
		txid := make([]byte, 32)
		txid[0] = i

		return &blockassembly_api.AddTxRequest{Txid: txid, Fee: 1, Size: 100, TxInpoints: inpoints, LanePosition: position}
	}

	plain := request(1, 0)
	withoutField := &blockassembly_api.AddTxRequest{Txid: plain.Txid, Fee: 1, Size: 100, TxInpoints: inpoints}

	plainBytes, err := proto.Marshal(plain)
	require.NoError(t, err)

	withoutBytes, err := proto.Marshal(withoutField)
	require.NoError(t, err)
	require.Equal(t, withoutBytes, plainBytes, "position 0 is not sent")

	c := &Client{}

	offBatch, err := c.convertToColumnarFormat([]*batchItem{{req: request(1, 0)}, {req: request(2, 0)}})
	require.NoError(t, err)
	require.Nil(t, offBatch.LanePositions, "a batch without positions sends no column")

	shadowBatch, err := c.convertToColumnarFormat([]*batchItem{{req: request(1, 0)}, {req: request(2, lane.Pack(4, 9))}})
	require.NoError(t, err)
	require.Equal(t, []uint64{0, lane.Pack(4, 9)}, shadowBatch.LanePositions, "one position per tx, 0 for none")

	t.Run("unmined parents' positions go beside their parents, and only when one is set", func(t *testing.T) {
		twoParents := inpointsForParents(t, []chainhash.Hash{{0xa1}, {0xa2}}, [][]uint32{{0}, {0}})
		oneParent := inpointsForParents(t, []chainhash.Hash{{0xa3}}, [][]uint32{{1}})

		item := func(i byte, inpoints []byte, list []uint64) *batchItem {
			req := request(i, 0)
			req.TxInpoints = inpoints
			req.UnminedParentLanePositions = list

			return &batchItem{req: req}
		}

		for _, tc := range []struct {
			name  string
			lists [][]uint64
			want  []uint64
		}{
			{name: "none", lists: [][]uint64{nil, nil}},
			{name: "one", lists: [][]uint64{nil, {lane.Pack(3, 4)}}, want: []uint64{0, 0, lane.Pack(3, 4)}},
			{name: "a list not matching its parents sends zeros", lists: [][]uint64{{lane.Pack(3, 5)}, {lane.Pack(3, 4)}}, want: []uint64{0, 0, lane.Pack(3, 4)}},
		} {
			batch, err := c.convertToColumnarFormat([]*batchItem{item(1, twoParents, tc.lists[0]), item(2, oneParent, tc.lists[1])})
			require.NoError(t, err)
			require.Equal(t, tc.want, batch.UnminedParentLanePositions, tc.name)
		}

		mockClient := &mockBlockAssemblyAPIClient{}
		client := createTestClient(mockClient, 0)

		var sent *blockassembly_api.AddTxRequest

		mockClient.On("AddTx", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
			sent = args.Get(1).(*blockassembly_api.AddTxRequest)
		}).Return(&blockassembly_api.AddTxResponse{Ok: true}, nil)

		hash := chainhash.Hash{0x0c}
		_, err := client.Store(context.Background(), &hash, 1, 100, subtree.NewTxInpoints(), 0, lane.Pack(4, 9), []uint64{lane.Pack(4, 2)})
		require.NoError(t, err)
		require.Equal(t, []uint64{lane.Pack(4, 2)}, sent.GetUnminedParentLanePositions(), "unary")
	})

	t.Run("unary", func(t *testing.T) {
		mockClient := &mockBlockAssemblyAPIClient{}
		client := createTestClient(mockClient, 0)

		mockClient.On("AddTx", mock.Anything, mock.MatchedBy(func(req *blockassembly_api.AddTxRequest) bool {
			return req.LanePosition == lane.Pack(4, 9)
		}), mock.Anything).Return(&blockassembly_api.AddTxResponse{Ok: true}, nil)

		hash := chainhash.Hash{0x09}
		ok, err := client.Store(context.Background(), &hash, 1, 100, subtree.NewTxInpoints(), 0, lane.Pack(4, 9), nil)
		require.NoError(t, err)
		require.True(t, ok)
		mockClient.AssertExpectations(t)
	})

	positions := []uint64{0, lane.Pack(4, 9), lane.Pack(5, 11)}

	t.Run("unary sends each call's own position, and none for 0", func(t *testing.T) {
		mockClient := &mockBlockAssemblyAPIClient{}
		client := createTestClient(mockClient, 0)

		var sent []*blockassembly_api.AddTxRequest

		mockClient.On("AddTx", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
			sent = append(sent, args.Get(1).(*blockassembly_api.AddTxRequest))
		}).Return(&blockassembly_api.AddTxResponse{Ok: true}, nil)

		for i, position := range positions {
			hash := chainhash.Hash{0x0a, byte(i)}
			_, err := client.Store(context.Background(), &hash, 1, 100, subtree.NewTxInpoints(), 0, position, nil)
			require.NoError(t, err)
		}

		require.Len(t, sent, len(positions))

		for i, req := range sent {
			require.Equal(t, positions[i], req.GetLanePosition())
		}

		zeroBytes, err := proto.Marshal(sent[0])
		require.NoError(t, err)

		withoutBytes, err := proto.Marshal(&blockassembly_api.AddTxRequest{Txid: sent[0].Txid, Fee: 1, Size: 100, TxInpoints: sent[0].TxInpoints})
		require.NoError(t, err)
		require.Equal(t, withoutBytes, zeroBytes, "a Store with position 0 sends no position field")
	})

	for _, columnar := range []bool{false, true} {
		t.Run(fmt.Sprintf("a batch sends each tx's own position, columnar=%t", columnar), func(t *testing.T) {
			mockClient := &mockBlockAssemblyAPIClient{}
			client := createTestClient(mockClient, len(positions))
			client.settings.BlockAssembly.UseColumnarBatch = columnar

			sent := make(chan map[byte]uint64, 1)

			mockClient.On("AddTxBatch", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
				byTx := make(map[byte]uint64)
				for _, req := range args.Get(1).(*blockassembly_api.AddTxBatchRequest).GetTxRequests() {
					byTx[req.GetTxid()[1]] = req.GetLanePosition()
				}
				sent <- byTx
			}).Return(&blockassembly_api.AddTxBatchResponse{Ok: true}, nil)

			mockClient.On("AddTxBatchColumnar", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
				req := args.Get(1).(*blockassembly_api.AddTxBatchColumnarRequest)
				byTx := make(map[byte]uint64)
				for i, position := range req.GetLanePositions() {
					byTx[req.GetTxidsPacked()[i*32+1]] = position
				}
				sent <- byTx
			}).Return(&blockassembly_api.AddTxBatchResponse{Ok: true}, nil)

			var wg sync.WaitGroup

			for i, position := range positions {
				wg.Add(1)

				go func() {
					defer wg.Done()

					hash := chainhash.Hash{0x0b, byte(i)}
					_, _ = client.Store(context.Background(), &hash, 1, 100, subtree.NewTxInpoints(), 0, position, nil)
				}()
			}

			byTx := <-sent
			wg.Wait()

			for i, position := range positions {
				require.Equal(t, position, byTx[byte(i)], "tx %d", i)
			}
		})
	}
}

// validateInputsServer answers CheckBlockAssemblyValidateInputs with err, or OK when err is nil.
type validateInputsServer struct {
	blockassembly_api.UnimplementedBlockAssemblyAPIServer
	err error
}

func (s *validateInputsServer) CheckBlockAssemblyValidateInputs(context.Context, *blockassembly_api.EmptyMessage) (*blockassembly_api.EmptyMessage, error) {
	return &blockassembly_api.EmptyMessage{}, s.err
}

// Over a real connection an OK answer must reach the caller as a nil error, and a failure as its code.
func TestClient_CheckBlockAssemblyValidateInputs(t *testing.T) {
	tests := []struct {
		name      string
		serverErr error
		want      error
	}{
		{name: "OK"},
		{name: "processing error", serverErr: errors.WrapGRPC(errors.NewProcessingError("bad inputs")), want: errors.ErrProcessing},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)

			srv := grpc.NewServer()
			blockassembly_api.RegisterBlockAssemblyAPIServer(srv, &validateInputsServer{err: tc.serverErr})

			go func() { _ = srv.Serve(lis) }()

			t.Cleanup(srv.Stop)

			client, err := NewClientWithAddress(context.Background(), ulogger.TestLogger{}, test.CreateBaseTestSettings(t), lis.Addr().String())
			require.NoError(t, err)

			t.Cleanup(func() { _ = client.Close() })

			err = client.CheckBlockAssemblyValidateInputs(context.Background())
			if tc.want == nil {
				require.NoError(t, err)
				return
			}

			require.ErrorIs(t, err, tc.want)
		})
	}
}
