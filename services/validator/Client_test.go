package validator

import (
	"context"
	"encoding/binary"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-batcher/v2"
	"github.com/bsv-blockchain/go-batcher/v2/completion"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/validator/validator_api"
	utxometa "github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// MockValidatorAPIClient is a mock implementation of validator_api.ValidatorAPIClient interface
type MockValidatorAPIClient struct {
	validateTxFunc         func(ctx context.Context, in *validator_api.ValidateTransactionRequest) (*validator_api.ValidateTransactionResponse, error)
	validateBatchFunc      func(ctx context.Context, in *validator_api.ValidateTransactionBatchRequest) (*validator_api.ValidateTransactionBatchResponse, error)
	healthGRPCFunc         func(ctx context.Context, in *validator_api.EmptyMessage) (*validator_api.HealthResponse, error)
	getBlockHeightFunc     func(ctx context.Context, in *validator_api.EmptyMessage) (*validator_api.GetBlockHeightResponse, error)
	getMedianBlockTimeFunc func(ctx context.Context, in *validator_api.EmptyMessage) (*validator_api.GetMedianBlockTimeResponse, error)
}

func (m *MockValidatorAPIClient) ValidateTransaction(ctx context.Context, in *validator_api.ValidateTransactionRequest, opts ...grpc.CallOption) (*validator_api.ValidateTransactionResponse, error) {
	if m.validateTxFunc != nil {
		return m.validateTxFunc(ctx, in)
	}

	return nil, errors.NewProcessingError("not implemented")
}

func (m *MockValidatorAPIClient) ValidateTransactionBatch(ctx context.Context, in *validator_api.ValidateTransactionBatchRequest, opts ...grpc.CallOption) (*validator_api.ValidateTransactionBatchResponse, error) {
	if m.validateBatchFunc != nil {
		return m.validateBatchFunc(ctx, in)
	}

	return nil, errors.NewProcessingError("not implemented")
}

func (m *MockValidatorAPIClient) HealthGRPC(ctx context.Context, in *validator_api.EmptyMessage, opts ...grpc.CallOption) (*validator_api.HealthResponse, error) {
	if m.healthGRPCFunc != nil {
		return m.healthGRPCFunc(ctx, in)
	}

	return nil, errors.NewProcessingError("not implemented")
}

func (m *MockValidatorAPIClient) GetBlockHeight(ctx context.Context, in *validator_api.EmptyMessage, opts ...grpc.CallOption) (*validator_api.GetBlockHeightResponse, error) {
	if m.getBlockHeightFunc != nil {
		return m.getBlockHeightFunc(ctx, in)
	}

	return nil, errors.NewProcessingError("not implemented")
}

func (m *MockValidatorAPIClient) GetMedianBlockTime(ctx context.Context, in *validator_api.EmptyMessage, opts ...grpc.CallOption) (*validator_api.GetMedianBlockTimeResponse, error) {
	if m.getMedianBlockTimeFunc != nil {
		return m.getMedianBlockTimeFunc(ctx, in)
	}

	return nil, errors.NewProcessingError("not implemented")
}

func setupTestClient(t *testing.T, mockClient *MockValidatorAPIClient) (*Client, *httptest.Server) {
	// Create an HTTP test server for HTTP fallback testing
	mockHTTPServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Check if tx path
		if r.URL.Path == "/tx" {
			w.WriteHeader(http.StatusOK)
			return
		}
		// Check if txs batch path
		if r.URL.Path == "/txs" {
			w.WriteHeader(http.StatusOK)
			return
		}
		// Default response for unexpected paths
		w.WriteHeader(http.StatusNotFound)
	}))

	// Parse the URL
	validatorHTTPAddr, err := url.Parse(mockHTTPServer.URL)
	require.NoError(t, err)

	// Create running atomic
	running := atomic.Bool{}
	running.Store(true)

	// Create client instance
	client := &Client{
		client:            mockClient,
		logger:            &testLogger{t: t},
		running:           &running,
		validatorHTTPAddr: validatorHTTPAddr,
		batchSize:         0, // No batching by default
	}

	return client, mockHTTPServer
}

// Simple test logger implementing ulogger.Logger
type testLogger struct {
	t *testing.T
}

func (l *testLogger) Debug(args ...interface{}) {
	l.t.Log(args...)
}

func (l *testLogger) Debugf(format string, args ...interface{}) {
	l.t.Logf(format, args...)
}

func (l *testLogger) Info(args ...interface{}) {
	l.t.Log(args...)
}

func (l *testLogger) Infof(format string, args ...interface{}) {
	l.t.Logf(format, args...)
}

func (l *testLogger) Warn(args ...interface{}) {
	l.t.Log(args...)
}

func (l *testLogger) Warnf(format string, args ...interface{}) {
	l.t.Logf(format, args...)
}

func (l *testLogger) Error(args ...interface{}) {
	l.t.Log(args...)
}

func (l *testLogger) Errorf(format string, args ...interface{}) {
	l.t.Logf(format, args...)
}

func (l *testLogger) Fatal(args ...interface{}) {
	l.t.Log(args...)
}

func (l *testLogger) Fatalf(format string, args ...interface{}) {
	l.t.Logf(format, args...)
}

func (l *testLogger) LogLevel() int {
	return 0 // Debug level
}

func (l *testLogger) SetLogLevel(level string) {
	// No-op for test logger
}

func (l *testLogger) New(service string, options ...ulogger.Option) ulogger.Logger {
	return l
}

func (l *testLogger) Duplicate(options ...ulogger.Option) ulogger.Logger {
	return l
}

func (l *testLogger) WithTraceContext(_ context.Context) ulogger.Logger {
	return l
}

func createTestTransaction(t *testing.T) *bt.Tx {
	rawTx := "0100000001abad53d72f342dd3f338e5e3346b492110d261a66ead1e2478051a30cda38890000000006a4730440220570b3cb3585f04b1bbad82532911441b6189e037d42628cd1391b12912682cb802206d20166f8207be1372c990a2bd8ad7c58908b66f19b706ef2b549c89adebe1de4121020d0fb6753e03f956a9ad3aaf68e0c4abe0f6825883e9768e3f77b73782fc14d5ffffffff010065cd1d000000001976a9144d196d35d2d908914a0395268ac105794510410088ac00000000"
	tx, err := bt.NewTxFromString(rawTx)
	require.NoError(t, err)

	return tx
}

func TestValidateWithOptions_Success(t *testing.T) {
	// Create mock client that returns a successful validation response
	mockClient := &MockValidatorAPIClient{
		validateTxFunc: func(ctx context.Context, in *validator_api.ValidateTransactionRequest) (*validator_api.ValidateTransactionResponse, error) {
			// Create valid metadata with minimum required length (25 bytes)
			// 8 bytes for Fee
			// 8 bytes for SizeInBytes
			// 1 byte for flags
			// 8 bytes for number of ParentTxHashes (0 in this case)
			metaBytes := make([]byte, 25)

			// Fee (8 bytes)
			binary.LittleEndian.PutUint64(metaBytes[0:8], 1000)

			// SizeInBytes (8 bytes)
			binary.LittleEndian.PutUint64(metaBytes[8:16], 250)

			// Flags (1 byte) - no flags set
			metaBytes[16] = 0

			// ParentTxHashesLen (8 bytes) - 0 parent tx hashes
			binary.LittleEndian.PutUint64(metaBytes[17:25], 0)

			return &validator_api.ValidateTransactionResponse{
				Metadata: metaBytes,
			}, nil
		},
	}

	// Setup test client
	client, server := setupTestClient(t, mockClient)
	defer server.Close()

	// Create test transaction and options
	tx := createTestTransaction(t)
	opts := NewDefaultOptions()

	// Call the method under test
	result, err := client.ValidateWithOptions(context.Background(), tx, 100, opts)

	// Assert results
	assert.NoError(t, err)
	assert.NotNil(t, result) // We should get metadata
}

func TestValidateWithOptions_Error(t *testing.T) {
	// Create mock client that returns an error
	mockClient := &MockValidatorAPIClient{
		validateTxFunc: func(ctx context.Context, in *validator_api.ValidateTransactionRequest) (*validator_api.ValidateTransactionResponse, error) {
			return nil, status.Error(codes.InvalidArgument, "invalid transaction")
		},
	}

	// Setup test client
	client, server := setupTestClient(t, mockClient)
	defer server.Close()

	// Create test transaction and options
	tx := createTestTransaction(t)
	opts := NewDefaultOptions()

	// Call the method under test
	result, err := client.ValidateWithOptions(context.Background(), tx, 100, opts)

	// Assert results
	assert.Error(t, err)
	assert.Nil(t, result)
}

func TestValidateWithOptions_HTTPFallback(t *testing.T) {
	// Create mock client that returns a ResourceExhausted error to trigger HTTP fallback
	mockClient := &MockValidatorAPIClient{
		validateTxFunc: func(ctx context.Context, in *validator_api.ValidateTransactionRequest) (*validator_api.ValidateTransactionResponse, error) {
			return nil, status.Error(codes.ResourceExhausted, "message too large")
		},
	}

	// Setup test client
	client, server := setupTestClient(t, mockClient)
	defer server.Close()

	// Create test transaction and options. Height 0 is what every production
	// caller that can reach the fallback actually passes; a non-zero height is
	// now refused before transmission (see nonDefaultValidationOptions).
	tx := createTestTransaction(t)
	opts := NewDefaultOptions()

	// Call the method under test
	result, err := client.ValidateWithOptions(context.Background(), tx, 0, opts)

	// Assert results
	assert.NoError(t, err) // HTTP fallback should succeed
	assert.Nil(t, result)  // HTTP fallback doesn't return metadata
}

func TestHandleValidationError_NotResourceExhausted(t *testing.T) {
	client, server := setupTestClient(t, &MockValidatorAPIClient{})
	defer server.Close()

	// Create a non-ResourceExhausted error
	originalErr := status.Error(codes.Internal, "internal server error")
	tx := createTestTransaction(t)
	opts := NewDefaultOptions()

	// Call the method under test
	resultErr := client.handleValidationError(context.Background(), tx, 100, opts, originalErr)

	// The method should just unwrap and return the original error
	assert.Error(t, resultErr)
	assert.Contains(t, resultErr.Error(), "internal server error")
}

func TestHandleValidationError_HTTPFallbackSuccess(t *testing.T) {
	client, server := setupTestClient(t, &MockValidatorAPIClient{})
	defer server.Close()

	// Create a ResourceExhausted error
	originalErr := status.Error(codes.ResourceExhausted, "message too large")
	tx := createTestTransaction(t)
	opts := NewDefaultOptions()

	// Call the method under test. Height 0: a caller-asserted height cannot be
	// sent over the HTTP fallback any more.
	resultErr := client.handleValidationError(context.Background(), tx, 0, opts, originalErr)

	// The HTTP fallback should succeed and return nil error
	assert.NoError(t, resultErr)
}

func TestHandleValidationError_HTTPServerFail(t *testing.T) {
	// Create client with an invalid HTTP URL to force HTTP failure
	mockClient := &MockValidatorAPIClient{}
	client, server := setupTestClient(t, mockClient)
	server.Close() // Close server to force HTTP failure

	// Create a ResourceExhausted error
	originalErr := status.Error(codes.ResourceExhausted, "message too large")
	tx := createTestTransaction(t)
	opts := NewDefaultOptions()

	// Call the method under test. Height 0 so the error under test is the HTTP
	// failure, not the client-side option refusal.
	resultErr := client.handleValidationError(context.Background(), tx, 0, opts, originalErr)

	// The method should return an error due to HTTP failure
	assert.Error(t, resultErr)
}

func TestHandleValidationError_HTTPFallbackSurfacesVerdict(t *testing.T) {
	// A verdict as the validator produces it: the client-safe reason buried
	// under a wrapper that names node-internal state.
	verdict := errors.NewProcessingError("[Validate][deadbeef] /home/build/services/validator/Validator.go:812 failed",
		errors.NewTxPolicyError("insufficient-fee"))

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		errors.AttachHTTPError(w.Header(), verdict)
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("[handleSingleTx] Failed to process transaction: " + verdict.Error()))
	}))
	t.Cleanup(server.Close)

	validatorHTTPAddr, err := url.Parse(server.URL)
	require.NoError(t, err)

	running := atomic.Bool{}
	running.Store(true)

	client := &Client{
		client:            &MockValidatorAPIClient{},
		logger:            &testLogger{t: t},
		running:           &running,
		validatorHTTPAddr: validatorHTTPAddr,
	}

	resultErr := client.handleValidationError(context.Background(), createTestTransaction(t), 0, NewDefaultOptions(),
		status.Error(codes.ResourceExhausted, "message too large"))

	require.Error(t, resultErr)
	require.True(t, errors.Is(resultErr, errors.ErrTxPolicy), "got %v", resultErr)
	require.Contains(t, resultErr.Error(), "insufficient-fee")
	require.NotContains(t, resultErr.Error(), "message too large",
		"the original gRPC size error must not replace the reconstructed verdict")
	require.NotContains(t, errors.UserMessage(resultErr), "Validator.go:812",
		"the validator's internal chain must not reach the caller")
}

func TestBatchValidation(t *testing.T) {
	// Create mock client that returns batch responses
	mockClient := &MockValidatorAPIClient{
		validateBatchFunc: func(ctx context.Context, in *validator_api.ValidateTransactionBatchRequest) (*validator_api.ValidateTransactionBatchResponse, error) {
			// Example batch response with one success and one error
			terrors := make([]*errors.TError, len(in.Transactions))
			metadata := make([][]byte, len(in.Transactions))

			// First tx successful, second fails
			terrors[0] = nil // Success
			metadata[0] = []byte{1, 2, 3, 4}

			if len(terrors) > 1 {
				// Create a proper TError
				errObj := errors.NewProcessingError("validation failed for tx 2")
				terrors[1] = errors.Wrap(errObj)
				metadata[1] = nil
			}

			return &validator_api.ValidateTransactionBatchResponse{
				Errors:   terrors,
				Metadata: metadata,
			}, nil
		},
	}

	// Setup test client with batching enabled
	client, server := setupTestClient(t, mockClient)
	client.batchSize = 2 // Enable batch mode
	defer server.Close()

	// Create test transaction to get valid transaction data
	tx := createTestTransaction(t)
	txBytes := tx.Bytes()

	// Create test batch with valid transaction data sharing one completion group.
	group := completion.NewGroup(2)
	batch := []*batchItem{
		{
			req: &validator_api.ValidateTransactionRequest{
				TransactionData:      txBytes,
				BlockHeight:          100,
				SkipUtxoCreation:     boolPtr(false),
				AddTxToBlockAssembly: boolPtr(true),
				SkipPolicyChecks:     boolPtr(false),
				CreateConflicting:    boolPtr(false),
			},
			group: group,
		},
		{
			req: &validator_api.ValidateTransactionRequest{
				TransactionData:      txBytes,
				BlockHeight:          100,
				SkipUtxoCreation:     boolPtr(false),
				AddTxToBlockAssembly: boolPtr(true),
				SkipPolicyChecks:     boolPtr(false),
				CreateConflicting:    boolPtr(false),
			},
			group: group,
		},
	}

	// Call the method under test.
	client.sendBatchToValidator(context.Background(), batch)

	// Every item was completed exactly once (a double-Done would have panicked
	// in the dispatcher); read the result slots after the group completes.
	require.NoError(t, group.Wait(context.Background(), 0))
	response1 := batch[0].result
	response2 := batch[1].result

	// Verify results
	assert.NoError(t, response1.err)
	assert.NotNil(t, response1.metaData)

	assert.Error(t, response2.err)
	assert.Nil(t, response2.metaData)
}

func TestBatchValidation_ResourceExhausted(t *testing.T) {
	// Create mock client that returns ResourceExhausted error.
	//
	// The unary stub reports the same oversize, which is what keeps this test on
	// the HTTP arm: an oversized batch is now retried item by item over gRPC
	// first, and only an item that is ALSO too large on its own reaches the HTTP
	// fallback. The gRPC arm is covered by
	// TestBatchOversized_NonDefaultOptionsRetriedOverGRPC.
	mockClient := &MockValidatorAPIClient{
		validateBatchFunc: func(ctx context.Context, in *validator_api.ValidateTransactionBatchRequest) (*validator_api.ValidateTransactionBatchResponse, error) {
			return nil, status.Error(codes.ResourceExhausted, "message too large")
		},
		validateTxFunc: func(ctx context.Context, in *validator_api.ValidateTransactionRequest) (*validator_api.ValidateTransactionResponse, error) {
			return nil, status.Error(codes.ResourceExhausted, "message too large")
		},
	}

	// Setup test client with batching enabled
	client, server := setupTestClient(t, mockClient)
	client.batchSize = 2 // Enable batch mode
	defer server.Close()

	// Create test transaction to get valid transaction data
	tx := createTestTransaction(t)
	txBytes := tx.Bytes()

	// Create test batch with valid transaction data sharing one completion group.
	// Height 0 and default options: the batch fallback funnels through the same
	// validateTransactionViaHTTP as the unary one, which refuses a caller-asserted
	// height before sending. The refusal itself is pinned by
	// TestValidateTransactionViaHTTP_RefusesNonDefaultOptions; this test's subject
	// is the batch plumbing succeeding, which is coverage nothing else provides.
	group := completion.NewGroup(1)
	batch := []*batchItem{
		{
			req: &validator_api.ValidateTransactionRequest{
				TransactionData:      txBytes,
				BlockHeight:          0,
				SkipUtxoCreation:     boolPtr(false),
				AddTxToBlockAssembly: boolPtr(true),
				SkipPolicyChecks:     boolPtr(false),
				CreateConflicting:    boolPtr(false),
			},
			group: group,
		},
	}

	// Call the method under test.
	client.sendBatchToValidator(context.Background(), batch)

	// Read the result slot after the group completes.
	require.NoError(t, group.Wait(context.Background(), 0))
	response := batch[0].result

	// Verify results - HTTP fallback should work
	assert.NoError(t, response.err)
	assert.Nil(t, response.metaData)
}

func TestBatchValidation_DispatcherPanic(t *testing.T) {
	// Create mock client whose ValidateTransactionBatch panics mid-dispatch.
	mockClient := &MockValidatorAPIClient{
		validateBatchFunc: func(ctx context.Context, in *validator_api.ValidateTransactionBatchRequest) (*validator_api.ValidateTransactionBatchResponse, error) {
			panic("boom")
		},
	}

	// Setup test client with batching enabled
	client, server := setupTestClient(t, mockClient)
	client.batchSize = 2 // Enable batch mode
	defer server.Close()

	// Create test transaction to get valid transaction data
	tx := createTestTransaction(t)
	txBytes := tx.Bytes()

	// Create test batch with valid transaction data sharing one completion group.
	group := completion.NewGroup(2)
	batch := []*batchItem{
		{
			req: &validator_api.ValidateTransactionRequest{
				TransactionData:      txBytes,
				BlockHeight:          100,
				SkipUtxoCreation:     boolPtr(false),
				AddTxToBlockAssembly: boolPtr(true),
				SkipPolicyChecks:     boolPtr(false),
				CreateConflicting:    boolPtr(false),
			},
			group: group,
		},
		{
			req: &validator_api.ValidateTransactionRequest{
				TransactionData:      txBytes,
				BlockHeight:          100,
				SkipUtxoCreation:     boolPtr(false),
				AddTxToBlockAssembly: boolPtr(true),
				SkipPolicyChecks:     boolPtr(false),
				CreateConflicting:    boolPtr(false),
			},
			group: group,
		},
	}

	// The whole-batch panic sweep must recover and complete every item so no
	// producer is stranded on group.Wait.
	require.NotPanics(t, func() { client.sendBatchToValidator(context.Background(), batch) })

	require.NoError(t, group.Wait(context.Background(), 0))

	// The sweep is shared (util.SignalBatchPanic); the error text it builds must
	// stay "panic in <fnName>: <recovered>", as the hand-rolled sweep produced.
	for i, item := range batch {
		require.Error(t, item.result.err, "batch item %d must be completed, not stranded", i)
		require.Contains(t, item.result.err.Error(), "panic in sendBatchToValidator")
	}
}

// Helper for creating bool pointers
func boolPtr(b bool) *bool {
	return &b
}

// laneServer is the validator's own gRPC server, behind a real loopback connection, answering
// every validation with a record that holds position and parents' positions: what a remote
// validator at utxostore_laneMigration lanes returns for a transaction it created.
func laneServer(t *testing.T, position uint64, parents ...uint64) validator_api.ValidatorAPIClient {
	t.Helper()

	server := NewServer(ulogger.TestLogger{}, test.CreateBaseTestSettings(t), nil, nil, nil, nil, nil, nil, nil)
	server.validator = &MockValidator{
		ValidateFunc: func(context.Context, *bt.Tx) (*utxometa.Data, error) {
			return &utxometa.Data{Fee: 1000, SizeInBytes: 250, LanePosition: position, ParentLanePositions: parents}, nil
		},
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	srv := grpc.NewServer()
	validator_api.RegisterValidatorAPIServer(srv, server)

	go func() { _ = srv.Serve(lis) }()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)

	t.Cleanup(func() {
		_ = conn.Close()
		srv.Stop()
	})

	return validator_api.NewValidatorAPIClient(conn)
}

// The metadata a remote validator returns does not carry the created record's lane position, so
// the response carries it beside the metadata, and the client puts it back on the record it
// returns, whether the transaction went alone or in a batch. Without it, subtree validation with
// useLocalValidator off left every transaction it validated out of the subtree's lane bitmaps.
func TestValidateWithOptions_ReturnsTheLanePositionOverGRPC(t *testing.T) {
	position := lane.Pack(8, 14)
	parents := []uint64{lane.Pack(1, 2), lane.Pack(1, 3)}
	tx := createTestTransaction(t)

	t.Run("alone", func(t *testing.T) {
		c := &Client{client: laneServer(t, position, parents...), logger: ulogger.TestLogger{}}

		md, err := c.ValidateWithOptions(context.Background(), tx, 100, NewDefaultOptions())
		require.NoError(t, err)
		require.Equal(t, position, md.LanePosition)
		require.Equal(t, parents, md.ParentLanePositions)
	})

	t.Run("in a batch", func(t *testing.T) {
		c := &Client{client: laneServer(t, position, parents...), logger: ulogger.TestLogger{}}

		group := completion.NewGroup(2)
		batch := []*batchItem{
			{req: buildValidateTxRequest(tx.SerializeBytes(), 100, NewDefaultOptions()), group: group},
			{req: buildValidateTxRequest(tx.SerializeBytes(), 100, NewDefaultOptions()), group: group},
		}

		c.sendBatchToValidator(context.Background(), batch)
		require.NoError(t, group.Wait(context.Background(), 0))

		for i, item := range batch {
			require.NoError(t, item.result.err, "item %d", i)
			require.Equal(t, position, item.result.lanePosition, "item %d", i)
			require.Equal(t, parents, item.result.parentPositions, "item %d", i)
		}
	})

	t.Run("through the batcher", func(t *testing.T) {
		c := &Client{client: laneServer(t, position, parents...), logger: ulogger.TestLogger{}, batchSize: 1}
		c.batcher = batcher.New(1, 10*time.Millisecond, func(b []*batchItem) {
			c.sendBatchToValidator(context.Background(), b)
		}, true)
		t.Cleanup(c.batcher.Close)

		md, err := c.ValidateWithOptions(context.Background(), tx, 100, NewDefaultOptions())
		require.NoError(t, err)
		require.Equal(t, position, md.LanePosition)
		require.Equal(t, parents, md.ParentLanePositions)
	})

	t.Run("retried alone after an oversized batch", func(t *testing.T) {
		c := &Client{
			client: &MockValidatorAPIClient{
				validateBatchFunc: func(context.Context, *validator_api.ValidateTransactionBatchRequest) (*validator_api.ValidateTransactionBatchResponse, error) {
					return nil, status.Error(codes.ResourceExhausted, "grpc: received message larger than max")
				},
				validateTxFunc: func(context.Context, *validator_api.ValidateTransactionRequest) (*validator_api.ValidateTransactionResponse, error) {
					return &validator_api.ValidateTransactionResponse{Valid: true, Metadata: validBatchMetadata(), LanePosition: position, ParentLanePositions: parents}, nil
				},
			},
			logger: ulogger.TestLogger{},
		}

		group := completion.NewGroup(1)
		batch := []*batchItem{{req: buildValidateTxRequest(tx.SerializeBytes(), 100, NewDefaultOptions()), group: group}}

		c.sendBatchToValidator(context.Background(), batch)
		require.NoError(t, group.Wait(context.Background(), 0))
		require.NoError(t, batch[0].result.err)
		require.Equal(t, position, batch[0].result.lanePosition)
		require.Equal(t, parents, batch[0].result.parentPositions)
	})

	t.Run("each batch item gets its own position", func(t *testing.T) {
		c := &Client{logger: ulogger.TestLogger{}}

		group := completion.NewGroup(2)
		batch := []*batchItem{{group: group}, {group: group}}

		c.processBatchResponse(batch, &validator_api.ValidateTransactionBatchResponse{
			Errors:                   []*errors.TError{errors.Wrap(nil), errors.Wrap(nil)},
			Metadata:                 [][]byte{validBatchMetadata(), validBatchMetadata()},
			LanePositions:            []uint64{lane.Pack(8, 14), lane.Pack(9, 2)},
			ParentLanePositions:      []uint64{lane.Pack(1, 2), lane.Pack(1, 3), lane.Pack(1, 4)},
			ParentLanePositionCounts: []uint32{2, 1},
		})
		require.NoError(t, group.Wait(context.Background(), 0))
		require.Equal(t, lane.Pack(8, 14), batch[0].result.lanePosition)
		require.Equal(t, lane.Pack(9, 2), batch[1].result.lanePosition)
		require.Equal(t, []uint64{lane.Pack(1, 2), lane.Pack(1, 3)}, batch[0].result.parentPositions)
		require.Equal(t, []uint64{lane.Pack(1, 4)}, batch[1].result.parentPositions)
	})

	t.Run("a batch from a server built before the field", func(t *testing.T) {
		c := &Client{logger: ulogger.TestLogger{}}

		group := completion.NewGroup(1)
		batch := []*batchItem{{group: group}}

		c.processBatchResponse(batch, &validator_api.ValidateTransactionBatchResponse{
			Errors:   []*errors.TError{errors.Wrap(nil)},
			Metadata: [][]byte{validBatchMetadata()},
		})
		require.NoError(t, group.Wait(context.Background(), 0))
		require.NoError(t, batch[0].result.err, "no positions is not an error")
		require.Zero(t, batch[0].result.lanePosition)
		require.Nil(t, batch[0].result.parentPositions)
	})

	t.Run("parent counts that do not add up give none", func(t *testing.T) {
		for _, counts := range [][]uint32{nil, {3}, {1}, {1, 1}} {
			c := &Client{logger: ulogger.TestLogger{}}

			group := completion.NewGroup(1)
			batch := []*batchItem{{group: group}}

			c.processBatchResponse(batch, &validator_api.ValidateTransactionBatchResponse{
				Errors:                   []*errors.TError{errors.Wrap(nil)},
				Metadata:                 [][]byte{validBatchMetadata()},
				ParentLanePositions:      []uint64{lane.Pack(1, 2), lane.Pack(1, 3)},
				ParentLanePositionCounts: counts,
			})
			require.NoError(t, group.Wait(context.Background(), 0))
			require.Nil(t, batch[0].result.parentPositions, "counts %v", counts)
		}
	})
}
