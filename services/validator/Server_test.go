package validator

import (
	"bytes"
	"context"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/validator/validator_api"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	utxosql "github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/test/utils/transactions"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/labstack/echo/v4"
	"github.com/ordishs/gocore"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

var (
	sampleTx, _ = hex.DecodeString("01000000016ec78dc364a3a911b38b32e58e5c228030f172da7d550e699939f6f3771f7f63010000006b483045022100dc6378291c4f8e06a54b0b60701cff7719c985db20537cd16d0350abe2f749660220694d67764dd8501e32190e6209a48103e3c7b202bb8c7682fc4c86e890c58409412103c3e59e22c5a32e54183a43993e8f584f709785f440fbf6f960551cb32041c5a9ffffffff03d0070000000000001976a9149e10b4a781c5be9f67367c3994fb3419aafd358e88ac2a240c00000000001976a914c52f8797b57f0b0cfc5856a5dd4a6f491a41822c88ac00000000000000000a006a075354554b2e434f00000000")
)

// singleParentInpoints builds a TxInpoints with one parent hash and one vout.
// Replaces the pre-packed-layout `subtree.TxInpoints{ParentTxHashes:
// []chainhash.Hash{*txid}, Idxs: [][]uint32{{0}}}` struct-literal pattern.
func singleParentInpoints(parent *chainhash.Hash, vout uint32) subtree.TxInpoints {
	in := &bt.Input{PreviousTxOutIndex: vout}
	if err := in.PreviousTxIDAdd(parent); err != nil {
		panic(err)
	}

	ti, err := subtree.NewTxInpointsFromInputs([]*bt.Input{in})
	if err != nil {
		panic(err)
	}

	return ti
}

func TestHTTPServer_Endpoints(t *testing.T) {
	// Create test context
	ctx := context.Background()

	// Setup the validator server with mocked dependencies
	logger := ulogger.TestLogger{}
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.Policy.MinMiningTxFee = 0
	tSettings.BlockAssembly.Disabled = true

	// Create empty mock implementations
	utxoStore := &utxo.MockUtxostore{}
	blockchainClient := &blockchain.Mock{}

	// Create server instance
	server := NewServer(logger, tSettings, utxoStore, blockchainClient, nil, nil, nil, nil, nil)

	// Create a mock validator to replace the real one
	txid, _ := chainhash.NewHashFromStr("63f7f771376f9f9369e650d7a72d1f0328c2e5582eb3381b913a4a36dc78ec6e")
	mockValidator := &MockValidator{
		ValidateFunc: func(ctx context.Context, tx *bt.Tx) (*meta.Data, error) {
			// Check if this is an invalid transaction by seeing if it has inputs and outputs
			if len(tx.Inputs) == 0 || len(tx.Outputs) == 0 {
				return nil, echo.NewHTTPError(http.StatusBadRequest, "invalid transaction: no inputs or outputs")
			}

			return &meta.Data{
				Fee:         32279815860,
				SizeInBytes: 245,
				TxInpoints:  singleParentInpoints(txid, 0),
			}, nil
		},
	}

	// Replace the real validator with our mock
	server.validator = mockValidator

	// Setup Echo server for testing without starting actual HTTP server
	e := echo.New()
	e.HideBanner = true
	e.POST("/tx", server.handleSingleTx(ctx))
	e.POST("/txs", server.handleMultipleTx(ctx))

	// Create valid transaction for testing
	validTx, err := bt.NewTxFromBytes(sampleTx)
	require.NoError(t, err)

	// Create an invalid transaction (missing inputs/outputs)
	invalidTx := bt.NewTx()

	t.Run("Valid transaction", func(t *testing.T) {
		// Create a request with a valid transaction
		req := httptest.NewRequest(http.MethodPost, "/tx", bytes.NewReader(validTx.ExtendedBytes()))
		rec := httptest.NewRecorder()

		req.Header.Set(echo.HeaderContentType, echo.MIMETextPlain)

		// Execute the request
		c := e.NewContext(req, rec)
		err := server.handleSingleTx(ctx)(c)

		// Assert response
		require.NoError(t, err, "Expected no error")
		require.Equal(t, http.StatusOK, rec.Code, "Expected status code %d, got %d", http.StatusOK, rec.Code)
		require.Equal(t, "OK", rec.Body.String(), "Expected body 'OK', got %q", rec.Body.String())
	})

	t.Run("Invalid transaction", func(t *testing.T) {
		// Create a request with an invalid transaction
		req := httptest.NewRequest(http.MethodPost, "/tx", bytes.NewReader(invalidTx.ExtendedBytes()))
		rec := httptest.NewRecorder()

		req.Header.Set(echo.HeaderContentType, echo.MIMETextPlain)

		// Execute the request
		c := e.NewContext(req, rec)

		// Call the handler directly to see the error
		err := server.handleSingleTx(ctx)(c)

		// For invalid transactions, we should either get an explicit error or a non-200 status code
		if err != nil {
			// If the handler returns an error directly, it's expected behavior
			t.Logf("Handler returned error as expected: %v", err)

			// Check if it's an HTTP error with the expected status code
			httpErr, ok := err.(*echo.HTTPError)
			if ok {
				require.Equal(t, http.StatusBadRequest, httpErr.Code, "Expected status code %d, got %d", http.StatusBadRequest, httpErr.Code)
			}
		} else {
			// If no error was returned, the response code should not be 200 OK
			require.NotEqual(t, http.StatusOK, rec.Code, "Expected status code not to be %d", http.StatusOK)
		}
	})

	t.Run("/txs endpoint - multiple transactions", func(t *testing.T) {
		// Create request with multiple transactions
		var buf bytes.Buffer

		buf.Write(validTx.ExtendedBytes())
		buf.Write(validTx.ExtendedBytes()) // Add another copy

		req := httptest.NewRequest(http.MethodPost, "/txs", &buf)
		rec := httptest.NewRecorder()

		// Process the request
		c := e.NewContext(req, rec)
		err := server.handleMultipleTx(ctx)(c)

		// Verify response
		require.NoError(t, err, "Expected no error")
		require.Equal(t, http.StatusOK, rec.Code, "Expected status code %d, got %d", http.StatusOK, rec.Code)
		require.Equal(t, "OK", rec.Body.String(), "Expected body 'OK', got %q", rec.Body.String())
	})

	// Test with a larger transaction to ensure the HTTP endpoint handles it properly
	t.Run("Large transaction handling", func(t *testing.T) {
		// Create a larger transaction by adding several outputs
		largeTx := validTx.Clone()

		// Add multiple outputs to make it larger than default gRPC message size
		for i := 0; i < 100; i++ {
			err := largeTx.AddP2PKHOutputFromAddress("1CgPCp3E9399ZBukMNmgT4GXwrMZ94Zpyj", 1000)
			require.NoError(t, err)
		}

		req := httptest.NewRequest(http.MethodPost, "/tx", bytes.NewReader(largeTx.ExtendedBytes()))
		rec := httptest.NewRecorder()

		req.Header.Set(echo.HeaderContentType, echo.MIMETextPlain)

		c := e.NewContext(req, rec)
		err := server.handleSingleTx(ctx)(c)

		// Should process successfully despite size
		require.NoError(t, err, "Expected no error")
		require.Equal(t, http.StatusOK, rec.Code, "Expected status code %d, got %d", http.StatusOK, rec.Code)
		require.Equal(t, "OK", rec.Body.String(), "Expected body 'OK', got %q", rec.Body.String())
	})
}

func TestValidatorHTTP_Endpoints(t *testing.T) {
	// Create test context
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Setup test server with mocked dependencies
	logger := ulogger.TestLogger{}
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.Policy.MinMiningTxFee = 0
	tSettings.BlockAssembly.Disabled = true

	// Create empty mock implementations
	utxoStore := &utxo.MockUtxostore{}
	blockchainClient := &blockchain.Mock{}

	// Create server instance
	server := NewServer(logger, tSettings, utxoStore, blockchainClient, nil, nil, nil, nil, nil)

	// Create a mock validator to replace the real one
	txid, _ := chainhash.NewHashFromStr("63f7f771376f9f9369e650d7a72d1f0328c2e5582eb3381b913a4a36dc78ec6e")
	mockValidator := &MockValidator{
		ValidateFunc: func(ctx context.Context, tx *bt.Tx) (*meta.Data, error) {
			return &meta.Data{
				Fee:         32279815860,
				SizeInBytes: 245,
				TxInpoints:  singleParentInpoints(txid, 0),
			}, nil
		},
	}

	// Replace the real validator with our mock
	server.validator = mockValidator

	// Create Echo server for testing
	e := echo.New()
	e.HideBanner = true

	// Register HTTP endpoint handlers
	e.POST("/tx", server.handleSingleTx(ctx))
	e.POST("/txs", server.handleMultipleTx(ctx))

	// Create test transaction
	testTx, err := bt.NewTxFromBytes(sampleTx)
	require.NoError(t, err)

	t.Run("/tx endpoint - single transaction", func(t *testing.T) {
		// Create request with single transaction
		req := httptest.NewRequest(http.MethodPost, "/tx", bytes.NewReader(testTx.ExtendedBytes()))
		rec := httptest.NewRecorder()

		req.Header.Set(echo.HeaderContentType, echo.MIMEOctetStream)

		// Process the request
		c := e.NewContext(req, rec)
		err := server.handleSingleTx(ctx)(c)

		// Verify response
		require.NoError(t, err, "Expected no error")
		require.Equal(t, http.StatusOK, rec.Code, "Expected status code %d, got %d", http.StatusOK, rec.Code)
		require.Equal(t, "OK", rec.Body.String(), "Expected body 'OK', got %q", rec.Body.String())
	})

	t.Run("/txs endpoint - multiple transactions", func(t *testing.T) {
		// Create request with multiple transactions
		var buf bytes.Buffer

		buf.Write(testTx.ExtendedBytes())
		buf.Write(testTx.ExtendedBytes()) // Add another copy

		req := httptest.NewRequest(http.MethodPost, "/txs", &buf)
		rec := httptest.NewRecorder()

		req.Header.Set(echo.HeaderContentType, echo.MIMEOctetStream)

		// Process the request
		c := e.NewContext(req, rec)
		err = server.handleMultipleTx(ctx)(c)

		// Verify response
		require.NoError(t, err, "Expected no error")
		require.Equal(t, http.StatusOK, rec.Code, "Expected status code %d, got %d", http.StatusOK, rec.Code)
		require.Equal(t, "OK", rec.Body.String(), "Expected body 'OK', got %q", rec.Body.String())
	})

	t.Run("Large transaction handling", func(t *testing.T) {
		// Create a large transaction
		largeTx := testTx.Clone()

		// Add multiple outputs to make it large
		for i := 0; i < 100; i++ {
			err := largeTx.AddP2PKHOutputFromAddress("1CgPCp3E9399ZBukMNmgT4GXwrMZ94Zpyj", 1000)
			require.NoError(t, err)
		}

		// Test large transaction via /tx endpoint
		req := httptest.NewRequest(http.MethodPost, "/tx", bytes.NewReader(largeTx.ExtendedBytes()))
		rec := httptest.NewRecorder()

		req.Header.Set(echo.HeaderContentType, echo.MIMEOctetStream)

		c := e.NewContext(req, rec)
		err := server.handleSingleTx(ctx)(c)

		// Verify response - should handle large transactions
		require.NoError(t, err, "Expected no error")
		require.Equal(t, http.StatusOK, rec.Code, "Expected status code %d, got %d", http.StatusOK, rec.Code)
		require.Equal(t, "OK", rec.Body.String(), "Expected body 'OK', got %q", rec.Body.String())
	})
}

func TestHTTPServerIntegration(t *testing.T) {
	// Create test context
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Setup test server with mocked dependencies
	logger := ulogger.TestLogger{}
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.Validator.HTTPListenAddress = "localhost:0" // Use any available port
	tSettings.Validator.HTTPRateLimit = 1000

	utxoStore := &utxo.MockUtxostore{}
	blockchainClient := &blockchain.Mock{}

	// Create server instance
	server := NewServer(logger, tSettings, utxoStore, blockchainClient, nil, nil, nil, nil, nil)

	// Create a mock validator to replace the real one
	txid, _ := chainhash.NewHashFromStr("63f7f771376f9f9369e650d7a72d1f0328c2e5582eb3381b913a4a36dc78ec6e")
	mockValidator := &MockValidator{
		ValidateFunc: func(ctx context.Context, tx *bt.Tx) (*meta.Data, error) {
			return &meta.Data{
				Fee:         32279815860,
				SizeInBytes: 245,
				TxInpoints:  singleParentInpoints(txid, 0),
			}, nil
		},
	}

	// Replace the real validator with our mock
	server.validator = mockValidator

	// Start HTTP server in a separate goroutine
	readyCh := make(chan struct{})
	go func() {
		err := server.startHTTPServer(ctx, "localhost:0")
		if err != nil {
			if err == http.ErrServerClosed {
				server.logger.Infof("http server shutdown")
			} else {
				server.logger.Errorf("failed to start http server: %v", err)
			}
		}

		close(readyCh)
	}()

	// Give server time to start
	<-readyCh
	time.Sleep(100 * time.Millisecond)

	// Test server shutdown (just cancel context since we're not calling the full Start method)
	cancel()
	time.Sleep(100 * time.Millisecond)
}

func TestHTTPServerHandlers(t *testing.T) {
	// Create test context
	ctx := context.Background()

	// Create a mock validator for testing
	txid, _ := chainhash.NewHashFromStr("63f7f771376f9f9369e650d7a72d1f0328c2e5582eb3381b913a4a36dc78ec6e")
	mockValidator := &MockValidator{
		ValidateFunc: func(ctx context.Context, tx *bt.Tx) (*meta.Data, error) {
			return &meta.Data{
				Fee:         32279815860,
				SizeInBytes: 245,
				TxInpoints:  singleParentInpoints(txid, 0),
			}, nil
		},
	}

	// Create a server instance with the mock validator
	server := &Server{
		logger:     &ulogger.TestLogger{},
		validator:  mockValidator,
		settings:   test.CreateBaseTestSettings(t),
		httpServer: echo.New(),
	}

	// Create Echo server for testing
	e := echo.New()
	e.HideBanner = true

	// Register handlers
	e.POST("/tx", server.handleSingleTx(ctx))
	e.POST("/txs", server.handleMultipleTx(ctx))

	// Create test transaction
	testTx, err := bt.NewTxFromBytes(sampleTx)
	if err != nil {
		t.Fatalf("Failed to create test transaction: %v", err)
	}

	t.Run("Single transaction endpoint", func(t *testing.T) {
		// Create request with valid transaction
		req := httptest.NewRequest(http.MethodPost, "/tx", bytes.NewReader(testTx.ExtendedBytes()))
		rec := httptest.NewRecorder()

		// Process request
		c := e.NewContext(req, rec)
		if err := server.handleSingleTx(ctx)(c); err != nil {
			t.Fatalf("Handler returned error: %v", err)
		}

		// Verify response
		require.Equal(t, http.StatusOK, rec.Code, "Expected status OK, got %d", rec.Code)
		require.Equal(t, "OK", rec.Body.String(), "Expected body 'OK', got %q", rec.Body.String())
	})

	t.Run("Multiple transactions endpoint", func(t *testing.T) {
		// Create request with multiple transactions
		var buf bytes.Buffer

		buf.Write(testTx.ExtendedBytes())
		buf.Write(testTx.ExtendedBytes()) // Add another copy

		req := httptest.NewRequest(http.MethodPost, "/txs", &buf)
		rec := httptest.NewRecorder()

		// Process request
		c := e.NewContext(req, rec)
		if err := server.handleMultipleTx(ctx)(c); err != nil {
			t.Fatalf("Handler returned error: %v", err)
		}

		// Verify response
		require.Equal(t, http.StatusOK, rec.Code, "Expected status OK, got %d", rec.Code)
		require.Equal(t, "OK", rec.Body.String(), "Expected body 'OK', got %q", rec.Body.String())
	})
}

// TestServer_Start_FSMContextCancellation verifies graceful shutdown handling
// when the context is cancelled during the FSM wait. The error must be returned
// (not swallowed) and must be a context error so the service manager can
// distinguish it from a real failure.
func TestServer_Start_FSMContextCancellation(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}
	tSettings := test.CreateBaseTestSettings(t)

	utxoStore := &utxo.MockUtxostore{}
	mockBlockchainClient := &blockchain.Mock{}
	mockBlockchainClient.On("WaitUntilFSMTransitionFromIdleState", mock.Anything).Return(context.Canceled)

	server := NewServer(logger, tSettings, utxoStore, mockBlockchainClient, nil, nil, nil, nil, nil)

	readyCh := make(chan struct{})
	err := server.Start(ctx, readyCh)

	require.Error(t, err)
	require.True(t, errors.IsContextError(err), "expected context error, got %v", err)
	mockBlockchainClient.AssertExpectations(t)
}

// TestHandleSingleTxAttachesVerdictHeader pins the server half of the contract
// that lets an HTTP caller classify a rejection.
//
// The response body is a rendered error string, so a caller can print it but
// cannot act on it. Propagation's large-transaction fallback — the only path on
// which a Kafka-wired node answers a submitter synchronously — therefore wrapped
// the whole response as SERVICE_ERROR and reported a permanently invalid
// transaction as a retryable 500. The header carries the public code and message
// across so the caller can tell a verdict from a fault.
func TestHandleSingleTxAttachesVerdictHeader(t *testing.T) {
	ctx := context.Background()
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockAssembly.Disabled = true

	server := NewServer(ulogger.TestLogger{}, tSettings, &utxo.MockUtxostore{}, &blockchain.Mock{}, nil, nil, nil, nil, nil)
	server.validator = &MockValidator{
		ValidateFunc: func(_ context.Context, _ *bt.Tx) (*meta.Data, error) {
			// A verdict as the validator produces it: the client-safe reason
			// under a wrapper that names node-internal state.
			return nil, errors.NewProcessingError("[Validate] error validating transaction",
				errors.NewTxPolicyError("insufficient-fee"))
		},
	}

	tx, err := bt.NewTxFromBytes(sampleTx)
	require.NoError(t, err)

	req := httptest.NewRequest(http.MethodPost, "/tx", bytes.NewReader(tx.ExtendedBytes()))
	req.Header.Set(echo.HeaderContentType, echo.MIMETextPlain)
	rec := httptest.NewRecorder()

	require.NoError(t, server.handleSingleTx(ctx)(echo.New().NewContext(req, rec)))

	verdict := errors.HTTPErrorFrom(rec.Header())
	require.NotNil(t, verdict, "a rejection must carry a machine-readable verdict")
	require.Equal(t, errors.ERR_TX_POLICY, verdict.Code())
	require.Equal(t, "insufficient-fee", verdict.Message())
	require.NotContains(t, verdict.Message(), "error validating transaction",
		"only the public cause crosses, not the wrapper around it")

	// The body and status are unchanged, so a caller that predates the header
	// behaves exactly as before.
	require.Equal(t, http.StatusInternalServerError, rec.Code)
	require.Contains(t, rec.Body.String(), "[handleSingleTx] Failed to process transaction: ")
}

// Issue 2003 on the validator Kafka consumer: CATCHINGBLOCKS, or a utxoset node
// below the checkpoint, drops and commits the message. On a utxoset node it waits
// for the first height read; an unreadable height returns an error, uncommitted.
func TestHandleKafkaTxMessage_RefusedWhileSyncing(t *testing.T) {
	initPrometheusMetrics()
	for _, tt := range []struct {
		name      string
		state     blockchain.FSMStateType
		netting   bool
		height    uint32
		heightErr bool
		refuses   bool
		wantErr   bool
	}{
		{name: "CATCHINGBLOCKS", state: blockchain.FSMStateCATCHINGBLOCKS, refuses: true},
		{name: "RUNNING", state: blockchain.FSMStateRUNNING},
		{name: "IDLE", state: blockchain.FSMStateIDLE},
		{name: "utxoset_restart_at_tip", state: blockchain.FSMStateRUNNING, netting: true, height: 150},
		{name: "utxoset_syncing", state: blockchain.FSMStateCATCHINGBLOCKS, netting: true, height: 150, refuses: true},
		{name: "utxoset_below_checkpoint", state: blockchain.FSMStateIDLE, netting: true, height: 50, refuses: true},
		{name: "utxoset_height_unreadable", state: blockchain.FSMStateRUNNING, netting: true, heightErr: true, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			state := tt.state
			blockchainClient := &blockchain.Mock{}
			t.Cleanup(func() { blockchainClient.AssertExpectations(t) })

			blockchainClient.On("GetFSMCurrentState", mock.Anything).Return(&state, nil)

			tSettings := test.CreateBaseTestSettings(t)
			if tt.netting {
				tSettings = nettingSettings(t)

				var heightErr error
				if tt.heightErr {
					heightErr = errors.NewServiceError("blockchain down")
				}

				// NewServer starts the first height read. A syncing node refuses
				// without waiting for it, so the read may land after the test.
				read := blockchainClient.On("GetBestBlockHeader", mock.Anything).
					Return(&model.BlockHeader{}, &model.BlockHeaderMeta{Height: tt.height}, heightErr)
				if tt.state == blockchain.FSMStateCATCHINGBLOCKS {
					read.Maybe()
				}
			}

			// NewServer builds the gate, so this also checks the wiring.
			server := NewServer(ulogger.TestLogger{}, tSettings, nil, blockchainClient, nil, nil, nil, nil, nil)
			if tt.netting {
				require.Equal(t, uint32(100), server.unminedTxGate.CheckpointHeight())
			}

			validated := 0
			server.validator = &MockValidator{
				ValidateFunc: func(context.Context, *bt.Tx) (*meta.Data, error) {
					validated++
					return &meta.Data{}, nil
				},
			}

			refusedBefore := server.unminedTxGate.RefusedTotal()

			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()

			if tt.wantErr {
				// The consumer stopping cancels its context.
				ctx, cancel = context.WithCancel(context.Background())
				defer cancel()
				time.AfterFunc(300*time.Millisecond, cancel)

				require.Error(t, server.handleKafkaTxMessage(ctx, kafkaTxMessage(t)), "an error leaves the message uncommitted")
				require.Equal(t, 0, validated)
				require.InDelta(t, refusedBefore, server.unminedTxGate.RefusedTotal(), 0, "not refused, so not dropped")

				return
			}

			require.NoError(t, server.handleKafkaTxMessage(ctx, kafkaTxMessage(t)))

			if tt.refuses {
				require.Equal(t, 0, validated, "a refused tx must not reach the validator or the UTXO store")
				require.InDelta(t, refusedBefore+1, server.unminedTxGate.RefusedTotal(), 0)

				return
			}

			require.Equal(t, 1, validated)
			require.InDelta(t, refusedBefore, server.unminedTxGate.RefusedTotal(), 0)
		})
	}
}

// TestValidateTransaction_NotRefusedWhileSyncing is the other half of issue
// 2003: subtree and block validation call this endpoint during catch-up to
// check a block's own transactions, so CATCHINGBLOCKS must not refuse here.
func TestValidateTransaction_NotRefusedWhileSyncing(t *testing.T) {
	initPrometheusMetrics()

	state := blockchain.FSMStateCATCHINGBLOCKS
	blockchainClient := &blockchain.Mock{}
	blockchainClient.On("GetFSMCurrentState", mock.Anything).Return(&state, nil)

	server := NewServer(ulogger.TestLogger{}, test.CreateBaseTestSettings(t), nil, blockchainClient, nil, nil, nil, nil, nil)

	validated := 0
	server.validator = &MockValidator{
		ValidateFunc: func(context.Context, *bt.Tx) (*meta.Data, error) {
			validated++
			return &meta.Data{}, nil
		},
	}

	_, err := server.ValidateTransaction(context.Background(), &validator_api.ValidateTransactionRequest{TransactionData: sampleTx, BlockHeight: 100})
	require.NoError(t, err)
	require.Equal(t, 1, validated)
}

// A Kafka transaction that block assembly refused at its in-memory limit was valid: the node had
// no room for it. It must not count or log as an invalid transaction, once per message, on top of
// the validator's own rate-limited drop warning.
func TestHandleKafkaTxMessage_HeldLimitShedIsNotInvalid(t *testing.T) {
	initPrometheusMetrics()

	logger := &capturingLogger{}

	server := NewServer(logger, test.CreateBaseTestSettings(t), nil, nil, nil, nil, nil, nil, nil)
	server.validator = &MockValidator{
		ValidateFunc: func(context.Context, *bt.Tx) (*meta.Data, error) {
			return nil, heldLimitShed()
		},
	}

	invalidBefore := testutil.ToFloat64(prometheusInvalidTransactions)
	heldBefore := testutil.ToFloat64(prometheusHeldLimitShedTransactions)

	require.NoError(t, server.handleKafkaTxMessage(context.Background(), kafkaTxMessage(t)), "the offset is committed without a second error line")
	require.Equal(t, invalidBefore, testutil.ToFloat64(prometheusInvalidTransactions), "a held shed is not an invalid transaction")
	require.Equal(t, heldBefore+1, testutil.ToFloat64(prometheusHeldLimitShedTransactions), "it is counted on its own")

	for _, line := range logger.lines {
		require.NotContains(t, line, "Invalid tx", "no per-message invalid-tx line for a held shed")
	}
}

// With block assembly at its limit the validator sheds an ingest transaction before it touches the
// UTXO store. The Kafka handler must treat that early shed as it treats block assembly's own: the
// offset is committed, the transaction is not invalid, and it is counted once as a held shed.
func TestHandleKafkaTxMessage_EarlyHeldShedIsNotInvalidAndCountedOnce(t *testing.T) {
	initPrometheusMetrics()

	logger := &capturingLogger{}
	v, spy, baStore, realStore, childTx, parentTx, _ := recoverySetupWithLogger(t, "kafka_early_held_shed", 1)
	v.heldGate = atLimitGate(t)

	server := NewServer(logger, test.CreateBaseTestSettings(t), nil, nil, nil, nil, nil, nil, nil)
	server.validator = v

	invalidBefore := testutil.ToFloat64(prometheusInvalidTransactions)
	heldBefore := testutil.ToFloat64(prometheusHeldLimitShedTransactions)
	droppedBefore := testutil.ToFloat64(prometheusValidatorShedDroppedTotal)

	require.NoError(t, server.handleKafkaTxMessage(context.Background(), kafkaTxMessageFor(t, childTx.ExtendedBytes())), "the offset is committed")
	require.Equal(t, invalidBefore, testutil.ToFloat64(prometheusInvalidTransactions), "a held shed is not an invalid transaction")
	require.Equal(t, heldBefore+1, testutil.ToFloat64(prometheusHeldLimitShedTransactions), "it is counted once, by the handler")
	require.Equal(t, droppedBefore+1, testutil.ToFloat64(prometheusValidatorShedDroppedTotal), "the drop of an ingest transaction is still counted")

	require.Equal(t, 0, baStore.calls, "block assembly was never called")
	require.Equal(t, 0, spy.unspendCalls)
	requireTxAbsent(t, realStore, childTx.TxIDChainHash())
	require.False(t, parentOutpointSpent(t, realStore, parentTx), "the parent was never spent")

	for _, line := range logger.lines {
		require.NotContains(t, line, "Invalid tx", "no per-message invalid-tx line for a held shed")
	}
}

// declaredHugeScriptTx is a 46-byte transaction whose only input declares an
// unlocking script just under go-bt's 1 GiB cap and then ends. A parser that
// allocates the declared length before reading turns these bytes into a 1 GiB
// allocation.
func declaredHugeScriptTx() []byte {
	tx := []byte{0x01, 0x00, 0x00, 0x00, 0x01}    // version, one input
	tx = append(tx, make([]byte, 36)...)          // previous outpoint
	tx = append(tx, 0xfe, 0xff, 0xff, 0xff, 0x3f) // script length (1<<30)-1, then nothing

	return tx
}

// allocatedDuring reports the bytes allocated while fn runs.
func allocatedDuring(fn func()) uint64 {
	var before, after runtime.MemStats

	runtime.GC()
	runtime.ReadMemStats(&before)

	fn()

	runtime.ReadMemStats(&after)

	return after.TotalAlloc - before.TotalAlloc
}

// TestIngestion_DeclaredScriptLengthIsNotAllocated sends the same short
// transaction declaring a near-1-GiB script through every validator ingestion
// path. Each must reject it without allocating the declared length and without
// reaching validation. The bound is far above what a handler allocates and far
// below the gigabyte the declaration asks for.
func TestIngestion_DeclaredScriptLengthIsNotAllocated(t *testing.T) {
	initPrometheusMetrics()

	const bound = 64 << 20

	ctx := context.Background()
	raw := declaredHugeScriptTx()

	validated := 0
	server := &Server{
		logger: &ulogger.TestLogger{},
		validator: &MockValidator{
			ValidateFunc: func(context.Context, *bt.Tx) (*meta.Data, error) {
				validated++
				return &meta.Data{}, nil
			},
		},
		settings:   test.CreateBaseTestSettings(t),
		httpServer: echo.New(),
	}

	e := echo.New()

	t.Run("kafka", func(t *testing.T) {
		msg := kafkaTxMessageFor(t, raw)

		var err error

		allocated := allocatedDuring(func() { err = server.handleKafkaTxMessage(ctx, msg) })

		require.Error(t, err)
		require.Less(t, allocated, uint64(bound))
	})

	t.Run("grpc", func(t *testing.T) {
		req := &validator_api.ValidateTransactionRequest{TransactionData: raw}

		var (
			resp *validator_api.ValidateTransactionResponse
			err  error
		)

		allocated := allocatedDuring(func() { resp, err = server.ValidateTransaction(ctx, req) })

		require.Error(t, err)
		require.False(t, resp.GetValid())
		require.Less(t, allocated, uint64(bound))
	})

	for _, tc := range []struct {
		path    string
		handler echo.HandlerFunc
	}{
		{path: "/tx", handler: server.handleSingleTx(ctx)},
		{path: "/txs", handler: server.handleMultipleTx(ctx)},
	} {
		t.Run("http"+tc.path, func(t *testing.T) {
			rec := httptest.NewRecorder()
			c := e.NewContext(httptest.NewRequest(http.MethodPost, tc.path, bytes.NewReader(raw)), rec)

			var err error

			allocated := allocatedDuring(func() { err = tc.handler(c) })

			require.NoError(t, err)
			require.GreaterOrEqual(t, rec.Code, http.StatusBadRequest, rec.Body.String())
			require.Less(t, allocated, uint64(bound))
		})
	}

	require.Zero(t, validated, "a transaction that does not parse must not reach validation")
}

// nettingSettings returns test settings for a utxoset node on a network whose
// only checkpoint is at height 100.
func nettingSettings(t *testing.T) *settings.Settings {
	t.Helper()

	tSettings := test.CreateBaseTestSettings(t)
	params := *tSettings.ChainCfgParams
	params.Checkpoints = []chaincfg.Checkpoint{{Height: 100}}
	tSettings.ChainCfgParams = &params
	tSettings.UtxoStore.UtxoStore = &url.URL{Scheme: "utxoset", Host: "localhost"}

	return tSettings
}

// TestValidateTransaction_BlockPathSpendsLockedParent sends a block transaction to a remote
// validator over the gRPC request, spending a parent whose two-phase-commit unlock never
// landed. The block path ignores the lock; a request that drops it refuses the block for good.
func TestValidateTransaction_BlockPathSpendsLockedParent(t *testing.T) {
	cases := []struct {
		name         string
		ignoreLocked bool
		wantErr      error
	}{
		{name: "block path: the child spends the locked parent", ignoreLocked: true},
		{name: "lock not ignored: refused as locked", ignoreLocked: false, wantErr: errors.ErrTxLocked},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()

			tSettings := test.CreateBaseTestSettings(t)
			tSettings.Validator.TxLockedMaxRetries = 0

			storeURL, err := url.Parse("sqlitememory:///block_path_locked_parent")
			require.NoError(t, err)

			store, err := utxosql.New(ctx, ulogger.TestLogger{}, tSettings, storeURL)
			require.NoError(t, err)

			t.Cleanup(func() { _ = store.Close(ctx) })

			const height = uint32(101)

			require.NoError(t, store.SetBlockHeight(height-1))
			require.NoError(t, store.SetMedianBlockTime(1700000000))

			txs := transactions.CreateTestTransactionChainWithCount(t, 4)
			parent, child := txs[1], txs[2]

			// The parent was validated and delivered, but its unlock failed: still locked, not mined.
			_, err = store.Create(ctx, parent, height, utxo.WithLocked(true))
			require.NoError(t, err)

			srv := NewServer(ulogger.TestLogger{}, tSettings, store, nil, nil, nil, nil, nil, nil)
			srv.validator = &Validator{
				logger:      ulogger.TestLogger{},
				utxoStore:   store,
				settings:    tSettings,
				txValidator: NewTxValidator(ulogger.TestLogger{}, tSettings),
				stats:       gocore.NewStat("validator"),
			}

			// The options CheckBlockSubtrees validates a block's transactions with.
			opts := ProcessOptions(
				WithSkipPolicyChecks(true),
				WithInBlock(true),
				WithCreateConflicting(true),
				WithIgnoreLocked(tc.ignoreLocked),
				WithCandidateBlockTime(1700000600),
				WithCandidateParentMedianTime(1700000000),
				WithUnconfirmedParentsAtCandidateHeight(true),
				WithAddTXToBlockAssembly(false),
			)

			wire, err := proto.Marshal(buildValidateTxRequest(child.SerializeBytes(), height, opts))
			require.NoError(t, err)

			req := &validator_api.ValidateTransactionRequest{}
			require.NoError(t, proto.Unmarshal(wire, req))

			_, validateErr := srv.ValidateTransaction(ctx, req)

			parentHash := *parent.TxIDChainHash()

			utxoHash, err := util.UTXOHashFromInput(child.Inputs[0])
			require.NoError(t, err)

			spend, getErr := store.GetSpend(ctx, &utxo.Spend{
				TxID:     &parentHash,
				Vout:     child.Inputs[0].PreviousTxOutIndex,
				UTXOHash: utxoHash,
			})
			require.NoError(t, getErr)

			if tc.wantErr != nil {
				require.ErrorIs(t, errors.UnwrapGRPC(validateErr), tc.wantErr)
				require.Nil(t, spend.SpendingData, "a refused child must not spend the parent")

				return
			}

			require.NoError(t, validateErr)
			require.NotNil(t, spend.SpendingData, "the child must have spent the locked parent")
			require.Equal(t, *child.TxIDChainHash(), *spend.SpendingData.TxID)
		})
	}
}
