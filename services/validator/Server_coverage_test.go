package validator

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/validator/validator_api"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"
)

// TestServerInit tests the Init method comprehensively
func TestServerInit(t *testing.T) {
	t.Run("successful init with disabled block assembly", func(t *testing.T) {
		logger := ulogger.TestLogger{}
		tSettings := test.CreateBaseTestSettings(t)
		tSettings.BlockAssembly.Disabled = true
		utxoStore := &utxo.MockUtxostore{}
		blockchainClient := &blockchain.Mock{}

		server := NewServer(logger, tSettings, utxoStore, blockchainClient, nil, nil, nil, nil, nil)

		ctx := context.Background()
		err := server.Init(ctx)
		require.NoError(t, err)
		require.NotNil(t, server.validator)
		require.Equal(t, ctx, server.ctx)
	})

	t.Run("error when block assembly enabled but client nil", func(t *testing.T) {
		logger := ulogger.TestLogger{}
		tSettings := test.CreateBaseTestSettings(t)
		tSettings.BlockAssembly.Disabled = false
		utxoStore := &utxo.MockUtxostore{}
		blockchainClient := &blockchain.Mock{}

		server := NewServer(logger, tSettings, utxoStore, blockchainClient, nil, nil, nil, nil, nil)

		ctx := context.Background()
		err := server.Init(ctx)
		require.Error(t, err)
		require.Contains(t, err.Error(), "blockassembly client is nil while enabled")
	})

	t.Run("successful init with block assembly client", func(t *testing.T) {
		logger := ulogger.TestLogger{}
		tSettings := test.CreateBaseTestSettings(t)
		tSettings.BlockAssembly.Disabled = false
		utxoStore := &utxo.MockUtxostore{}
		blockchainClient := &blockchain.Mock{}
		blockAssemblyClient := &blockassembly.Mock{}

		server := NewServer(logger, tSettings, utxoStore, blockchainClient, nil, nil, nil, nil, blockAssemblyClient)

		ctx := context.Background()
		err := server.Init(ctx)
		require.NoError(t, err)
		require.NotNil(t, server.validator)
	})
}

// TestServerStop tests the Stop method
func TestServerStop(t *testing.T) {
	t.Run("stop with kafka signal", func(t *testing.T) {
		logger := ulogger.TestLogger{}
		tSettings := test.CreateBaseTestSettings(t)
		server := NewServer(logger, tSettings, nil, nil, nil, nil, nil, nil, nil)

		server.kafkaSignal = make(chan os.Signal, 1)

		signalReceived := make(chan bool)
		go func() {
			<-server.kafkaSignal
			signalReceived <- true
		}()

		err := server.Stop(context.Background())
		require.NoError(t, err)

		select {
		case <-signalReceived:
			// Signal received as expected
		case <-time.After(1 * time.Second):
			t.Fatal("kafka signal not received")
		}
	})

	t.Run("stop without kafka signal or consumer", func(t *testing.T) {
		logger := ulogger.TestLogger{}
		tSettings := test.CreateBaseTestSettings(t)
		server := NewServer(logger, tSettings, nil, nil, nil, nil, nil, nil, nil)

		err := server.Stop(context.Background())
		require.NoError(t, err)
	})
}

// TestServerHealth tests the Health method
func TestServerHealth(t *testing.T) {
	t.Run("liveness check", func(t *testing.T) {
		logger := ulogger.TestLogger{}
		tSettings := test.CreateBaseTestSettings(t)
		server := NewServer(logger, tSettings, nil, nil, nil, nil, nil, nil, nil)

		status, msg, err := server.Health(context.Background(), true)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, status)
		require.Equal(t, "OK", msg)
	})

	t.Run("readiness with no dependencies", func(t *testing.T) {
		logger := ulogger.TestLogger{}
		tSettings := test.CreateBaseTestSettings(t)
		tSettings.Validator.GRPCListenAddress = ""
		tSettings.Validator.HTTPListenAddress = ""

		server := NewServer(logger, tSettings, nil, nil, nil, nil, nil, nil, nil)

		status, _, err := server.Health(context.Background(), false)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, status)
	})

	t.Run("readiness with gRPC configured", func(t *testing.T) {
		logger := ulogger.TestLogger{}
		tSettings := test.CreateBaseTestSettings(t)
		tSettings.Validator.GRPCListenAddress = "localhost:8081"
		tSettings.Validator.HTTPListenAddress = ""

		server := NewServer(logger, tSettings, nil, nil, nil, nil, nil, nil, nil)

		status, msg, _ := server.Health(context.Background(), false)
		require.NotEqual(t, http.StatusOK, status)
		require.Contains(t, msg, "gRPC Server")
	})

	t.Run("readiness with HTTP configured", func(t *testing.T) {
		logger := ulogger.TestLogger{}
		tSettings := test.CreateBaseTestSettings(t)
		tSettings.Validator.GRPCListenAddress = ""
		// Use a port that's unlikely to be in use
		tSettings.Validator.HTTPListenAddress = ":18999"

		server := NewServer(logger, tSettings, nil, nil, nil, nil, nil, nil, nil)

		status, msg, _ := server.Health(context.Background(), false)
		// When HTTP server is configured but not started, the health check will fail
		// because it tries to connect to the HTTP server that isn't running
		require.NotEqual(t, http.StatusOK, status)
		require.Contains(t, msg, "HTTP Server")
	})
}

// TestServerHealthGRPC tests the HealthGRPC method
func TestServerHealthGRPC(t *testing.T) {
	logger := ulogger.TestLogger{}
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.Validator.GRPCListenAddress = ""
	tSettings.Validator.HTTPListenAddress = ""

	server := NewServer(logger, tSettings, nil, nil, nil, nil, nil, nil, nil)

	response, err := server.HealthGRPC(context.Background(), &validator_api.EmptyMessage{})
	require.NoError(t, err)
	require.NotNil(t, response)
	require.True(t, response.Ok)
	// The details field contains JSON-formatted health check results
	require.Contains(t, response.Details, "status")
	require.Contains(t, response.Details, "200")
}

// TestServerValidateTransaction tests the ValidateTransaction gRPC method
func TestServerValidateTransaction(t *testing.T) {
	t.Run("valid transaction", func(t *testing.T) {
		logger := ulogger.TestLogger{}
		tSettings := test.CreateBaseTestSettings(t)

		server := NewServer(logger, tSettings, nil, nil, nil, nil, nil, nil, nil)

		txid, _ := chainhash.NewHashFromStr("63f7f771376f9f9369e650d7a72d1f0328c2e5582eb3381b913a4a36dc78ec6e")
		server.validator = &MockValidator{
			ValidateFunc: func(ctx context.Context, tx *bt.Tx) (*meta.Data, error) {
				return &meta.Data{
					Fee:         32279815860,
					SizeInBytes: 245,
					TxInpoints:  singleParentInpoints(txid, 0),
				}, nil
			},
		}

		req := &validator_api.ValidateTransactionRequest{
			TransactionData: sampleTx,
			BlockHeight:     100,
		}

		response, err := server.ValidateTransaction(context.Background(), req)
		require.NoError(t, err)
		require.NotNil(t, response)
		require.True(t, response.Valid)
		require.NotNil(t, response.Txid)
		require.NotNil(t, response.Metadata)
	})

	t.Run("invalid transaction bytes", func(t *testing.T) {
		logger := ulogger.TestLogger{}
		tSettings := test.CreateBaseTestSettings(t)

		server := NewServer(logger, tSettings, nil, nil, nil, nil, nil, nil, nil)

		req := &validator_api.ValidateTransactionRequest{
			TransactionData: []byte("invalid"),
		}

		response, err := server.ValidateTransaction(context.Background(), req)
		require.Error(t, err)
		require.NotNil(t, response)
		require.False(t, response.Valid)
	})

	t.Run("with all validation options", func(t *testing.T) {
		logger := ulogger.TestLogger{}
		tSettings := test.CreateBaseTestSettings(t)

		server := NewServer(logger, tSettings, nil, nil, nil, nil, nil, nil, nil)

		txid, _ := chainhash.NewHashFromStr("63f7f771376f9f9369e650d7a72d1f0328c2e5582eb3381b913a4a36dc78ec6e")
		server.validator = &MockValidator{
			ValidateFunc: func(ctx context.Context, tx *bt.Tx) (*meta.Data, error) {
				return &meta.Data{
					Fee:         32279815860,
					SizeInBytes: 245,
					TxInpoints:  singleParentInpoints(txid, 0),
				}, nil
			},
		}

		skipUtxo := true
		addToBlock := true
		skipPolicy := true
		createConflict := true

		req := &validator_api.ValidateTransactionRequest{
			TransactionData:      sampleTx,
			BlockHeight:          100,
			SkipUtxoCreation:     &skipUtxo,
			AddTxToBlockAssembly: &addToBlock,
			SkipPolicyChecks:     &skipPolicy,
			CreateConflicting:    &createConflict,
		}

		response, err := server.ValidateTransaction(context.Background(), req)
		require.NoError(t, err)
		require.NotNil(t, response)
		require.True(t, response.Valid)
	})

	t.Run("validation error", func(t *testing.T) {
		logger := ulogger.TestLogger{}
		tSettings := test.CreateBaseTestSettings(t)

		server := NewServer(logger, tSettings, nil, nil, nil, nil, nil, nil, nil)

		server.validator = &MockValidator{
			ValidateFunc: func(ctx context.Context, tx *bt.Tx) (*meta.Data, error) {
				return nil, errors.NewServiceError("validation failed")
			},
		}

		req := &validator_api.ValidateTransactionRequest{
			TransactionData: sampleTx,
		}

		response, err := server.ValidateTransaction(context.Background(), req)
		require.Error(t, err)
		require.NotNil(t, response)
		require.False(t, response.Valid)
	})
}

// TestServerValidateTransactionBatch tests batch validation
func TestServerValidateTransactionBatch(t *testing.T) {
	t.Run("successful batch", func(t *testing.T) {
		logger := ulogger.TestLogger{}
		tSettings := test.CreateBaseTestSettings(t)

		server := NewServer(logger, tSettings, nil, nil, nil, nil, nil, nil, nil)

		txid, _ := chainhash.NewHashFromStr("63f7f771376f9f9369e650d7a72d1f0328c2e5582eb3381b913a4a36dc78ec6e")
		server.validator = &MockValidator{
			ValidateFunc: func(ctx context.Context, tx *bt.Tx) (*meta.Data, error) {
				return &meta.Data{
					Fee:         32279815860,
					SizeInBytes: 245,
					TxInpoints:  singleParentInpoints(txid, 0),
				}, nil
			},
		}

		req := &validator_api.ValidateTransactionBatchRequest{
			Transactions: []*validator_api.ValidateTransactionRequest{
				{TransactionData: sampleTx, BlockHeight: 100},
				{TransactionData: sampleTx, BlockHeight: 101},
			},
		}

		response, err := server.ValidateTransactionBatch(context.Background(), req)
		require.NoError(t, err)
		require.NotNil(t, response)
		require.True(t, response.Valid)
		require.Len(t, response.Metadata, 2)
		require.Len(t, response.Errors, 2)
	})

	t.Run("partial failures", func(t *testing.T) {
		logger := ulogger.TestLogger{}
		tSettings := test.CreateBaseTestSettings(t)

		server := NewServer(logger, tSettings, nil, nil, nil, nil, nil, nil, nil)

		var callCount int32
		txid, _ := chainhash.NewHashFromStr("63f7f771376f9f9369e650d7a72d1f0328c2e5582eb3381b913a4a36dc78ec6e")
		server.validator = &MockValidator{
			ValidateFunc: func(ctx context.Context, tx *bt.Tx) (*meta.Data, error) {
				count := atomic.AddInt32(&callCount, 1)
				if count == 1 {
					return &meta.Data{
						Fee:         32279815860,
						SizeInBytes: 245,
						TxInpoints:  singleParentInpoints(txid, 0),
					}, nil
				}
				return nil, errors.NewServiceError("validation error")
			},
		}

		req := &validator_api.ValidateTransactionBatchRequest{
			Transactions: []*validator_api.ValidateTransactionRequest{
				{TransactionData: sampleTx},
				{TransactionData: sampleTx},
			},
		}

		response, err := server.ValidateTransactionBatch(context.Background(), req)
		require.NoError(t, err)
		require.NotNil(t, response)
		require.True(t, response.Valid)
		require.Len(t, response.Errors, 2)

		// Count successes and failures - order is not guaranteed due to parallel processing
		var successCount, failureCount int
		for _, err := range response.Errors {
			if err == nil {
				successCount++
			} else {
				failureCount++
			}
		}
		require.Equal(t, 1, successCount, "Expected exactly one successful validation")
		require.Equal(t, 1, failureCount, "Expected exactly one failed validation")
	})
}

// TestServerGetBlockHeight tests the GetBlockHeight method
func TestServerGetBlockHeight(t *testing.T) {
	t.Run("valid height", func(t *testing.T) {
		logger := ulogger.TestLogger{}
		tSettings := test.CreateBaseTestSettings(t)
		server := NewServer(logger, tSettings, nil, nil, nil, nil, nil, nil, nil)

		server.validator = &MockValidator{BlockHeight: 12345}

		response, err := server.GetBlockHeight(context.Background(), &validator_api.EmptyMessage{})
		require.NoError(t, err)
		require.NotNil(t, response)
		require.Equal(t, uint32(12345), response.Height)
	})

	t.Run("zero height error", func(t *testing.T) {
		logger := ulogger.TestLogger{}
		tSettings := test.CreateBaseTestSettings(t)
		server := NewServer(logger, tSettings, nil, nil, nil, nil, nil, nil, nil)

		server.validator = &MockValidator{BlockHeight: 0}

		response, err := server.GetBlockHeight(context.Background(), &validator_api.EmptyMessage{})
		require.Error(t, err)
		require.Nil(t, response)
		require.Contains(t, err.Error(), "cannot get block height")
	})
}

// TestServerGetMedianBlockTime tests the GetMedianBlockTime method
func TestServerGetMedianBlockTime(t *testing.T) {
	t.Run("valid median time", func(t *testing.T) {
		logger := ulogger.TestLogger{}
		tSettings := test.CreateBaseTestSettings(t)
		server := NewServer(logger, tSettings, nil, nil, nil, nil, nil, nil, nil)

		server.validator = &MockValidator{MedianBlockTime: 1609459200}

		response, err := server.GetMedianBlockTime(context.Background(), &validator_api.EmptyMessage{})
		require.NoError(t, err)
		require.NotNil(t, response)
		require.Equal(t, uint32(1609459200), response.MedianTime)
	})

	t.Run("zero median time error", func(t *testing.T) {
		logger := ulogger.TestLogger{}
		tSettings := test.CreateBaseTestSettings(t)
		server := NewServer(logger, tSettings, nil, nil, nil, nil, nil, nil, nil)

		server.validator = &MockValidator{MedianBlockTime: 0}

		response, err := server.GetMedianBlockTime(context.Background(), &validator_api.EmptyMessage{})
		require.Error(t, err)
		require.Nil(t, response)
		require.Contains(t, err.Error(), "cannot get median block time")
	})
}

// The query-string parameter-extraction suite that used to live here is gone
// with the function it tested: the /tx endpoint no longer reads validation
// options from the query string. http_trust_flags_test.go replaces its
// coverage, asserting that the parameters are ignored rather than parsed.

// TestHandleSingleTx tests single transaction handling edge cases
func TestHandleSingleTx(t *testing.T) {
	t.Run("invalid body", func(t *testing.T) {
		logger := ulogger.TestLogger{}
		tSettings := test.CreateBaseTestSettings(t)
		server := NewServer(logger, tSettings, nil, nil, nil, nil, nil, nil, nil)

		e := echo.New()
		req := httptest.NewRequest(http.MethodPost, "/tx", &failingReader{})
		rec := httptest.NewRecorder()
		c := e.NewContext(req, rec)

		handler := server.handleSingleTx(context.Background())
		err := handler(c)
		require.NoError(t, err) // Handler returns response, not error
		require.Equal(t, http.StatusBadRequest, rec.Code)
		require.Contains(t, rec.Body.String(), "Invalid request body")
	})

	t.Run("validation failure", func(t *testing.T) {
		logger := ulogger.TestLogger{}
		tSettings := test.CreateBaseTestSettings(t)
		server := NewServer(logger, tSettings, nil, nil, nil, nil, nil, nil, nil)

		server.validator = &MockValidator{
			ValidateFunc: func(ctx context.Context, tx *bt.Tx) (*meta.Data, error) {
				return nil, errors.NewServiceError("validation error")
			},
		}

		e := echo.New()
		req := httptest.NewRequest(http.MethodPost, "/tx", strings.NewReader(string(sampleTx)))
		rec := httptest.NewRecorder()
		c := e.NewContext(req, rec)

		handler := server.handleSingleTx(context.Background())
		err := handler(c)
		require.NoError(t, err) // Handler returns response, not error
		require.Equal(t, http.StatusInternalServerError, rec.Code)
		require.Contains(t, rec.Body.String(), "Failed to process transaction")
		require.Contains(t, rec.Body.String(), "validation error")
	})
}

// TestHandleMultipleTx tests multiple transaction handling edge cases
func TestHandleMultipleTx(t *testing.T) {
	t.Run("invalid transaction format", func(t *testing.T) {
		logger := ulogger.TestLogger{}
		tSettings := test.CreateBaseTestSettings(t)
		server := NewServer(logger, tSettings, nil, nil, nil, nil, nil, nil, nil)

		e := echo.New()
		req := httptest.NewRequest(http.MethodPost, "/txs", strings.NewReader("invalid"))
		rec := httptest.NewRecorder()
		c := e.NewContext(req, rec)

		handler := server.handleMultipleTx(context.Background())
		err := handler(c)
		require.NoError(t, err) // Handler returns response, not error
		require.Equal(t, http.StatusBadRequest, rec.Code)
		require.Contains(t, rec.Body.String(), "Invalid request body")
	})
}

// TestStartHTTPServer tests HTTP server initialization
func TestStartHTTPServer(t *testing.T) {
	logger := ulogger.TestLogger{}
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.Validator.HTTPRateLimit = 1000
	server := NewServer(logger, tSettings, nil, nil, nil, nil, nil, nil, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := server.startHTTPServer(ctx, "")
	require.NoError(t, err)
	require.NotNil(t, server.httpServer)

	routes := server.httpServer.Routes()
	hasPostTx := false
	hasPostTxs := false
	hasGetHealth := false

	for _, route := range routes {
		if route.Method == "POST" && route.Path == "/tx" {
			hasPostTx = true
		}
		if route.Method == "POST" && route.Path == "/txs" {
			hasPostTxs = true
		}
		if route.Method == "GET" && route.Path == "/health" {
			hasGetHealth = true
		}
	}

	require.True(t, hasPostTx)
	require.True(t, hasPostTxs)
	require.True(t, hasGetHealth)
}

// TestStartHTTPServerRateLimitKey: a client sending X-Forwarded-For straight to
// the node must not get a fresh bucket per header value, while clients behind a
// trusted proxy keep their own buckets instead of sharing the proxy's.
func TestStartHTTPServerRateLimitKey(t *testing.T) {
	type request struct {
		remoteAddr string
		xff        string
	}

	tests := []struct {
		name           string
		trustedProxies string
		requests       []request
		wantCodes      []int
	}{
		{
			name:      "default: public client rotating X-Forwarded-For shares one bucket",
			requests:  []request{{"198.51.100.7:1111", "192.0.2.1"}, {"198.51.100.7:2222", "192.0.2.2"}},
			wantCodes: []int{http.StatusOK, http.StatusTooManyRequests},
		},
		{
			name:      "default: private proxy gives each forwarded client its own bucket",
			requests:  []request{{"10.0.0.5:1111", "198.51.100.7"}, {"10.0.0.5:2222", "198.51.100.8"}},
			wantCodes: []int{http.StatusOK, http.StatusOK},
		},
		{
			name:      "default: one forwarded client behind a private proxy is still limited",
			requests:  []request{{"10.0.0.5:1111", "198.51.100.7"}, {"10.0.0.6:2222", "198.51.100.7"}},
			wantCodes: []int{http.StatusOK, http.StatusTooManyRequests},
		},
		{
			name:           "CIDRs: listed public proxy gives each forwarded client its own bucket",
			trustedProxies: "203.0.113.0/24",
			requests:       []request{{"203.0.113.5:1111", "198.51.100.7"}, {"203.0.113.5:2222", "198.51.100.8"}},
			wantCodes:      []int{http.StatusOK, http.StatusOK},
		},
		{
			name:           "direct: forwarding headers are ignored, even from a private proxy",
			trustedProxies: "direct",
			requests:       []request{{"10.0.0.5:1111", "198.51.100.7"}, {"10.0.0.5:2222", "198.51.100.8"}},
			wantCodes:      []int{http.StatusOK, http.StatusTooManyRequests},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tSettings := test.CreateBaseTestSettings(t)
			tSettings.Context = t.Name() // util.GetListener caches listeners per settings context
			tSettings.Validator.HTTPRateLimit = 1
			tSettings.HTTPTrustedProxies = tt.trustedProxies
			server := NewServer(ulogger.TestLogger{}, tSettings, nil, nil, nil, nil, nil, nil, nil)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			require.NoError(t, server.startHTTPServer(ctx, ""))

			for i, r := range tt.requests {
				req := httptest.NewRequest(http.MethodGet, "/health", nil)
				req.RemoteAddr = r.remoteAddr
				req.Header.Set(echo.HeaderXForwardedFor, r.xff)

				rec := httptest.NewRecorder()
				server.httpServer.ServeHTTP(rec, req)

				require.Equal(t, tt.wantCodes[i], rec.Code, "request %d", i)
			}
		})
	}
}

// TestStartHTTPServerRejectsInvalidTrustedProxies: a typo in http_trustedProxies
// must stop the server rather than fall back to some other trust rule.
func TestStartHTTPServerRejectsInvalidTrustedProxies(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.HTTPTrustedProxies = "10.0.0.0/8|not-a-cidr"
	server := NewServer(ulogger.TestLogger{}, tSettings, nil, nil, nil, nil, nil, nil, nil)

	err := server.startHTTPServer(context.Background(), "")
	require.Error(t, err)
	require.Contains(t, err.Error(), "http_trustedProxies")
}

// Helper types
type failingReader struct{}

func (f *failingReader) Read(p []byte) (n int, err error) {
	return 0, errors.NewStorageError("read error")
}
