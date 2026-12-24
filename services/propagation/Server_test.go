package propagation

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	bec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-wire"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/internal/banlist"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/propagation/propagation_api"
	"github.com/bsv-blockchain/teranode/services/validator"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob/null"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/factory"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/test/longtest/util/postgres"
	"github.com/bsv-blockchain/teranode/test/utils/aerospike"
	"github.com/bsv-blockchain/teranode/test/utils/transactions"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/testutil"
	"github.com/bsv-blockchain/teranode/util/tracing"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"
)

type panicReadCloser struct{}

func (p *panicReadCloser) Read(b []byte) (int, error) { panic("simulated read panic") }
func (p *panicReadCloser) Close() error               { return nil }

// setupRealValidator creates a real validator with LocalClient blockchain backend
func setupRealValidator(t *testing.T, ctx context.Context) (validator.Interface, utxo.Store) {
	logger := ulogger.TestLogger{}

	tSettings := test.CreateBaseTestSettings(t)
	// Disable block assembly in tests
	tSettings.BlockAssembly.Disabled = true

	// Create UTXO store with memory SQLite
	utxoStore := testutil.NewSQLiteMemoryUTXOStore(ctx, logger, tSettings, t)
	_ = utxoStore.SetBlockHeight(100)
	_ = utxoStore.SetMedianBlockTime(1700000000)

	// Create blockchain client with memory SQLite
	blockchainClient := testutil.NewMemorySQLiteBlockchainClient(logger, tSettings, t)

	// Create real validator with all real dependencies
	validatorInstance, err := validator.New(ctx, logger, tSettings, utxoStore,
		nil, // txMetaKafkaProducerClient - not needed for tests
		nil, // rejectedTxKafkaProducerClient - not needed for tests
		nil, // policyRejectedTxKafkaProducerClient - not needed for tests
		nil, // blockAssemblyClient - disabled in settings
		blockchainClient)
	require.NoError(t, err)

	return validatorInstance, utxoStore
}

// Test_handleMultipleTx_PanicDuringRead verifies the handler's panic recovery
// around tx.ReadFrom by simulating a panic in the request body reader.
func Test_handleMultipleTx_PanicDuringRead(t *testing.T) {
	initPrometheusMetrics()

	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	// clear the default addresses since we're not starting the servers in tests
	tSettings.Propagation.GRPCListenAddress = ""
	tSettings.Propagation.HTTPListenAddress = ""

	ps := &PropagationServer{
		logger:   logger,
		settings: tSettings,
	}

	handler := ps.handleMultipleTx(t.Context())

	// a ReadCloser whose Read panics to trigger the recovery path
	req := httptest.NewRequest(http.MethodPost, "/txs", &panicReadCloser{})
	rec := httptest.NewRecorder()
	c := echo.New().NewContext(req, rec)
	c.SetPath("/txs")

	// handler should not panic. it should recover and aggregate an error
	err := handler(c)
	require.NoError(t, err)
	assert.Equal(t, http.StatusInternalServerError, rec.Code)
	body, rbErr := io.ReadAll(rec.Body)
	require.NoError(t, rbErr)
	assert.Contains(t, string(body), "Failed to process transactions")
}

// Test_handleSingleTx_InvalidBody ensures single-tx HTTP path reports 500 for invalid bytes
func Test_handleSingleTx_InvalidBody(t *testing.T) {
	initPrometheusMetrics()

	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.Propagation.GRPCListenAddress = ""
	tSettings.Propagation.HTTPListenAddress = ""

	ps := &PropagationServer{
		logger:   logger,
		settings: tSettings,
	}

	handler := ps.handleSingleTx(t.Context())

	// invalid tx bytes (bt.NewTxFromBytes will error)
	e := echo.New()
	req := httptest.NewRequest(http.MethodPost, "/tx", bytes.NewReader([]byte{0x01, 0x02, 0x03}))
	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)
	c.SetPath("/tx")

	err := handler(c)
	require.NoError(t, err)
	assert.Equal(t, http.StatusInternalServerError, rec.Code)
	body, rbErr := io.ReadAll(rec.Body)
	require.NoError(t, rbErr)
	assert.Contains(t, string(body), "Failed to process transaction:")
}

// TestProcessTransaction_InvalidBytes validates gRPC method error path on invalid bytes
func TestProcessTransaction_InvalidBytes(t *testing.T) {
	// Initialize tracing for tests
	tracing.SetupMockTracer()

	ctx := context.Background()
	tSettings := test.CreateBaseTestSettings(t)

	// Null tx store is fine; validator not required for parse failure
	txStore, err := null.New(ulogger.TestLogger{})
	require.NoError(t, err)

	ps := &PropagationServer{
		logger:   ulogger.TestLogger{},
		settings: tSettings,
		txStore:  txStore,
	}

	// invalid bytes that cause bt.NewTxFromBytes to return error
	req := &propagation_api.ProcessTransactionRequest{Tx: []byte{0x00, 0x01, 0x02}}
	resp, err := ps.ProcessTransaction(ctx, req)
	assert.Nil(t, resp)
	assert.Error(t, err)
}

// TestPropagationServer_HealthLiveness tests the Health function with liveness checks.
func TestPropagationServer_HealthLiveness(t *testing.T) {
	// Initialize tracing for tests
	tracing.SetupMockTracer()

	// Create a server with minimal dependencies
	tSettings := test.CreateBaseTestSettings(t)
	// Clear the default addresses since we're not starting the servers in tests
	tSettings.Propagation.GRPCListenAddress = ""
	tSettings.Propagation.HTTPListenAddress = ""
	ps := &PropagationServer{
		logger:   ulogger.TestLogger{},
		settings: tSettings,
	}

	// Test liveness check (checkLiveness=true)
	ctx := context.Background()
	status, msg, err := ps.Health(ctx, true)

	// Verify results
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, "OK", msg)
	assert.NoError(t, err)
}

// TestPropagationServerInit tests the Init function of PropagationServer
func TestPropagationServerInit(t *testing.T) {
	// Initialize tracing for tests
	tracing.SetupMockTracer()

	t.Run("successful init", func(t *testing.T) {
		// Create a server with minimal dependencies
		tSettings := test.CreateBaseTestSettings(t)
		tSettings.Propagation.GRPCListenAddress = ""
		tSettings.Propagation.HTTPListenAddress = ""

		ps := &PropagationServer{
			logger:   ulogger.TestLogger{},
			settings: tSettings,
		}

		ctx := context.Background()
		err := ps.Init(ctx)

		// Should succeed with no listeners configured
		assert.NoError(t, err)
	})
}

// TestPropagationServerStop tests the Stop function of PropagationServer
func TestPropagationServerStop(t *testing.T) {
	// Initialize tracing for tests
	tracing.SetupMockTracer()

	t.Run("stop server", func(t *testing.T) {
		// Create a server with minimal dependencies
		tSettings := test.CreateBaseTestSettings(t)
		tSettings.Propagation.GRPCListenAddress = ""
		tSettings.Propagation.HTTPListenAddress = ""

		ps := &PropagationServer{
			logger:   ulogger.TestLogger{},
			settings: tSettings,
		}

		ctx := context.Background()
		err := ps.Stop(ctx)

		// Should succeed
		assert.NoError(t, err)
	})
}

// TestStartUDP6Listeners tests the StartUDP6Listeners function
func TestStartUDP6Listeners(t *testing.T) {
	// Initialize tracing for tests
	tracing.SetupMockTracer()

	t.Run("start with invalid interface", func(t *testing.T) {
		// Create a server with minimal dependencies
		tSettings := test.CreateBaseTestSettings(t)

		ps := &PropagationServer{
			logger:   ulogger.TestLogger{},
			settings: tSettings,
		}

		ctx := context.Background()
		// Pass an invalid interface name
		err := ps.StartUDP6Listeners(ctx, "invalid-interface-999")

		// Should fail with invalid interface
		assert.Error(t, err)
	})
}

// TestProcessTransaction tests the ProcessTransaction gRPC function
func TestProcessTransaction(t *testing.T) {
	// Initialize tracing for tests
	tracing.SetupMockTracer()

	t.Run("process with valid transaction", func(t *testing.T) {
		ctx := context.Background()

		// Create real validator
		validatorInstance, utxoStore := setupRealValidator(t, ctx)

		// Create server
		tSettings := test.CreateBaseTestSettings(t)
		txStore, _ := null.New(ulogger.TestLogger{})
		ps := &PropagationServer{
			logger:    ulogger.TestLogger{},
			settings:  tSettings,
			validator: validatorInstance,
			txStore:   txStore,
		}

		// Create a chain of transactions for testing
		txs := transactions.CreateTestTransactionChainWithCount(t, 3)

		// Add the first transaction (coinbase) to UTXO store
		_, _, err := utxoStore.SpendAndCreate(ctx, txs[0], 1, utxo.WithCreateOnly())
		require.NoError(t, err)

		// Use the second transaction (non-coinbase) for testing
		txBytes := txs[1].ExtendedBytes()

		// Create request
		request := &propagation_api.ProcessTransactionRequest{
			Tx: txBytes,
		}

		// Process transaction
		response, err := ps.ProcessTransaction(ctx, request)

		// Check response
		assert.NoError(t, err)
		assert.NotNil(t, response)
	})
}

// TestPropagationServer_HealthReadiness tests the Health function with readiness checks.
func TestPropagationServer_HealthReadiness(t *testing.T) {
	// Initialize tracing for tests
	tracing.SetupMockTracer()

	t.Run("all dependencies healthy", func(t *testing.T) {
		t.Helper()
		ctx := context.Background()

		// Create real validator with real blockchain client
		validatorInstance, _ := setupRealValidator(t, ctx)

		tSettings := test.CreateBaseTestSettings(t)
		// Use real blockchain client with memory SQLite instead of mock
		mockBlockchainClient := testutil.NewMemorySQLiteBlockchainClient(ulogger.TestLogger{}, tSettings, t)

		// Create mock tx store
		txStore, err := null.New(ulogger.TestLogger{})
		require.NoError(t, err)

		// Create server with healthy dependencies
		validatorURL, _ := url.Parse("http://localhost:8080")
		// Clear the default addresses since we're not starting the servers in tests
		tSettings.Propagation.GRPCListenAddress = ""
		tSettings.Propagation.HTTPListenAddress = ""
		ps := &PropagationServer{
			logger:            ulogger.TestLogger{},
			settings:          tSettings,
			validator:         validatorInstance,
			blockchainClient:  mockBlockchainClient,
			txStore:           txStore,
			validatorHTTPAddr: validatorURL,
		}

		// Test readiness check (checkLiveness=false)
		status, msg, err := ps.Health(ctx, false)

		// Verify results - with real validator, all dependencies are healthy
		assert.Equal(t, http.StatusOK, status)
		assert.NoError(t, err)

		// Validate JSON response
		t.Logf("DEBUG: Health check message: %s", msg)
		var jsonMsg map[string]interface{}
		err = json.Unmarshal([]byte(msg), &jsonMsg)
		require.NoError(t, err, "Message should be valid JSON")
		assert.Contains(t, jsonMsg, "status")
		assert.Contains(t, jsonMsg, "dependencies")
	})

	t.Run("unhealthy dependencies", func(t *testing.T) {
		ctx := context.Background()

		// Create real validator with real blockchain client
		validatorInstance, _ := setupRealValidator(t, ctx)

		tSettings := test.CreateBaseTestSettings(t)
		// Use real blockchain client - it will return healthy status
		mockBlockchainClient := testutil.NewMemorySQLiteBlockchainClient(ulogger.TestLogger{}, tSettings, t)

		// Create mock tx store
		txStore, err := null.New(ulogger.TestLogger{})
		require.NoError(t, err)

		// Create server with one unhealthy dependency
		validatorURL, _ := url.Parse("http://localhost:8080")
		// Clear the default addresses since we're not starting the servers in tests
		tSettings.Propagation.GRPCListenAddress = ""
		tSettings.Propagation.HTTPListenAddress = ""
		ps := &PropagationServer{
			logger:            ulogger.TestLogger{},
			settings:          tSettings,
			validator:         validatorInstance,
			blockchainClient:  mockBlockchainClient,
			txStore:           txStore,
			validatorHTTPAddr: validatorURL,
		}

		// Test readiness check with unhealthy dependency
		status, msg, err := ps.Health(ctx, false)

		// Since we're using real blockchain client, it will be healthy
		// The overall status might still be unhealthy due to validator
		assert.True(t, status == http.StatusOK || status == http.StatusServiceUnavailable)
		assert.NoError(t, err) // Health check should return status, not error

		// Validate JSON response
		t.Logf("Health response message: %s", msg)
		var jsonMsg map[string]interface{}
		err = json.Unmarshal([]byte(msg), &jsonMsg)
		require.NoError(t, err, "Message should be valid JSON")
		assert.Contains(t, jsonMsg, "status")
		assert.Contains(t, jsonMsg, "dependencies")
	})

	t.Run("no dependencies", func(t *testing.T) {
		ctx := context.Background()
		// Create server with no dependencies
		tSettings := test.CreateBaseTestSettings(t)
		// Clear the default addresses since we're not starting the servers in tests
		tSettings.Propagation.GRPCListenAddress = ""
		tSettings.Propagation.HTTPListenAddress = ""
		ps := &PropagationServer{
			logger:   ulogger.TestLogger{},
			settings: tSettings,
			// No validator or blockchainClient
		}

		// Test readiness check (checkLiveness=false)
		status, msg, err := ps.Health(ctx, false)

		// Verify results - should pass with no dependency checks
		// Since no servers or Kafka are configured, no checks run
		assert.Equal(t, http.StatusOK, status)
		assert.NoError(t, err)

		// Validate JSON response
		t.Logf("Health response message: %s", msg)
		var jsonMsg map[string]interface{}
		err = json.Unmarshal([]byte(msg), &jsonMsg)
		require.NoError(t, err, "Message should be valid JSON")

		// Should show healthy status
		assert.Contains(t, jsonMsg, "status")
		assert.Equal(t, "200", jsonMsg["status"])

		deps, ok := jsonMsg["dependencies"].([]interface{})
		assert.True(t, ok, "dependencies should be an array")

		// No dependency checks should run since nothing is configured
		assert.Equal(t, 0, len(deps), "Should have no dependency checks when nothing is configured")
	})

	t.Run("healthy service", func(t *testing.T) {
		ctx := context.Background()

		// Create real validator with real blockchain client
		validatorInstance, _ := setupRealValidator(t, ctx)

		tSettings := test.CreateBaseTestSettings(t)
		// Use real blockchain client with memory SQLite instead of mock
		mockBlockchainClient := testutil.NewMemorySQLiteBlockchainClient(ulogger.TestLogger{}, tSettings, t)

		// Create mock tx store
		txStore, err := null.New(ulogger.TestLogger{})
		require.NoError(t, err)

		// Create server with healthy dependencies
		validatorURL, _ := url.Parse("http://localhost:8080")
		// Clear the default addresses since we're not starting the servers in tests
		tSettings.Propagation.GRPCListenAddress = ""
		tSettings.Propagation.HTTPListenAddress = ""
		ps := &PropagationServer{
			logger:            ulogger.TestLogger{},
			settings:          tSettings,
			validator:         validatorInstance,
			blockchainClient:  mockBlockchainClient,
			txStore:           txStore,
			validatorHTTPAddr: validatorURL,
		}

		// Execute gRPC health check
		response, err := ps.HealthGRPC(ctx, &propagation_api.EmptyMessage{})
		require.NoError(t, err)

		// With real validator, all dependencies are healthy
		assert.True(t, response.Ok)

		// Validate that details contains JSON
		var details map[string]interface{}
		err = json.Unmarshal([]byte(response.Details), &details)
		require.NoError(t, err, "Details should be valid JSON")
		assert.Contains(t, details, "status")
	})
}

// TestPropagationServer_HealthGRPC tests the HealthGRPC function.
func TestPropagationServer_HealthGRPC(t *testing.T) {
	// Initialize tracing for tests
	tracing.SetupMockTracer()

	t.Run("healthy service", func(t *testing.T) {
		ctx := context.Background()

		// Create real validator with real blockchain client
		validatorInstance, _ := setupRealValidator(t, ctx)

		tSettings := test.CreateBaseTestSettings(t)
		// Use real blockchain client with memory SQLite instead of mock
		mockBlockchainClient := testutil.NewMemorySQLiteBlockchainClient(ulogger.TestLogger{}, tSettings, t)

		// Create mock tx store
		txStore, err := null.New(ulogger.TestLogger{})
		require.NoError(t, err)

		// Create server with healthy dependencies
		validatorURL, _ := url.Parse("http://localhost:8080")
		// Clear the default addresses since we're not starting the servers in tests
		tSettings.Propagation.GRPCListenAddress = ""
		tSettings.Propagation.HTTPListenAddress = ""
		ps := &PropagationServer{
			logger:            ulogger.TestLogger{},
			settings:          tSettings,
			validator:         validatorInstance,
			blockchainClient:  mockBlockchainClient,
			txStore:           txStore,
			validatorHTTPAddr: validatorURL,
		}

		// Execute gRPC health check
		response, err := ps.HealthGRPC(ctx, &propagation_api.EmptyMessage{})
		require.NoError(t, err)

		// With real validator, all dependencies are healthy
		assert.True(t, response.Ok)

		// Validate that details contains JSON
		var details map[string]interface{}
		err = json.Unmarshal([]byte(response.Details), &details)
		require.NoError(t, err, "Details should be valid JSON")
		assert.Contains(t, details, "status")
	})

	t.Run("unhealthy service", func(t *testing.T) {
		// Create server with real blockchain client (healthy)
		tSettings := test.CreateBaseTestSettings(t)
		// Use real blockchain client - it will be healthy, but we can test other unhealthy dependencies
		mockBlockchainClient := testutil.NewMemorySQLiteBlockchainClient(ulogger.TestLogger{}, tSettings, t)
		// Clear the default addresses since we're not starting the servers in tests
		tSettings.Propagation.GRPCListenAddress = ""
		tSettings.Propagation.HTTPListenAddress = ""
		ps := &PropagationServer{
			logger:           ulogger.TestLogger{},
			settings:         tSettings,
			blockchainClient: mockBlockchainClient,
		}

		// Test HealthGRPC with unhealthy dependency
		ctx := context.Background()
		response, err := ps.HealthGRPC(ctx, &propagation_api.EmptyMessage{})

		// With real blockchain client, the blockchain will be healthy
		// Health status depends on overall service health
		assert.NoError(t, err)
		assert.NotNil(t, response)
		// Response.Ok may be true or false depending on other dependencies
		assert.NotNil(t, response.Timestamp)
		assert.NotEmpty(t, response.Details)
	})
}

// TestStartHTTPServer tests the HTTP server startup functionality of the propagation service.
// This test validates that the HTTP server can be properly initialized, started, and responds
// to health check requests with appropriate status codes and response formats. It also tests
// rate limiting functionality to ensure the server properly enforces request limits.
func TestStartHTTPServer(t *testing.T) {
	initPrometheusMetrics()

	txStore, err := null.New(ulogger.TestLogger{})
	require.NoError(t, err)

	// Create a mock PropagationServer
	ps := &PropagationServer{
		// Initialize with necessary mock dependencies
		logger:    ulogger.TestLogger{},
		validator: &validator.MockValidator{},
		txStore:   txStore,
		settings: &settings.Settings{
			Propagation: settings.PropagationSettings{
				HTTPRateLimit: 20,
			},
			Policy: &settings.PolicySettings{},
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Start the HTTP server on a random available port
	serverAddr := "localhost:0"
	err = ps.startHTTPServer(ctx, serverAddr)
	require.NoError(t, err)

	// Wait for the server to start and get the actual address
	var actualAddr string

	for i := 0; i < 50; i++ {
		time.Sleep(100 * time.Millisecond)

		listenerAddr := ps.httpServer.ListenerAddr()

		if listenerAddr != nil {
			actualAddr = listenerAddr.String()
			break
		}
	}

	require.NotEmpty(t, actualAddr, "Server failed to start")

	baseURL := fmt.Sprintf("http://%s", actualAddr)

	txHex := "010000000000000000ef01669fb8b6dba279e90e085fdcea3bdc27fb98b1e35e1d54062033f8e1216ac071000000006a4730440220592cbdf8375acaacc1fcec4870331bce6cea8b1668acfcd9dbc3a9bf69edf21802200b7a5f97c50c0e42a0a1b0da819292c4748011e086d7f79618e31916b1008b9d412103501de920437c42b4ef372115e4b63ebab8bce51a019cd24084e97296f8a0dfe0ffffffff806a0100000000001976a914fcde0dd2c418fcd4043a64d31a83e0a17d711cec88ac027d6a0100000000001976a914fcde0dd2c418fcd4043a64d31a83e0a17d711cec88ac00000000000000002c006a2970726f7061676174696f6e207465737420323032352d30332d32345431313a30393a31352e3437305a00000000"
	txData, err := hex.DecodeString(txHex)
	require.NoError(t, err)

	txHex2 := "010000000000000000ef013f868f4142f4bc641e031dfae55ae9de3b471f0717d5b7a7022fb4547df76589000000006b48304502210090604217cb346a2b8fc1777d76180b2c2a0e635c31deda5e18b712f016565d340220391b61facfc424f06ee45f88e8c7d46ee1c62f27cd124cdb77db62335d001cd1412103501de920437c42b4ef372115e4b63ebab8bce51a019cd24084e97296f8a0dfe0ffffffff7d6a0100000000001976a914fcde0dd2c418fcd4043a64d31a83e0a17d711cec88ac027a6a0100000000001976a914fcde0dd2c418fcd4043a64d31a83e0a17d711cec88ac00000000000000002c006a2970726f7061676174696f6e207465737420323032352d30332d32345431313a30393a33392e3039335a00000000"
	txData2, err := hex.DecodeString(txHex2)
	require.NoError(t, err)

	t.Run("Test /tx endpoint", func(t *testing.T) {
		resp, err := http.Post(baseURL+"/tx", "application/octet-stream", bytes.NewBuffer(txData))
		require.NoError(t, err)
		defer resp.Body.Close()

		assert.Equal(t, http.StatusOK, resp.StatusCode)

		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		assert.Equal(t, "OK", string(body))
	})

	t.Run("Test /txs endpoint", func(t *testing.T) {
		resp, err := http.Post(baseURL+"/txs", "application/octet-stream", bytes.NewBuffer(append(txData, txData2...)))
		require.NoError(t, err)

		defer resp.Body.Close()

		assert.Equal(t, http.StatusOK, resp.StatusCode)

		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		assert.Equal(t, "OK", string(body))
	})

	t.Run("Test rate limiting", func(t *testing.T) {
		// The rate limiter allows 20 requests per second
		// Send 25 requests quickly to exceed the limit
		rateLimited := false
		for i := 0; i < 30; i++ {
			resp, err := http.Post(baseURL+"/tx", "application/octet-stream", bytes.NewBuffer(txData))
			require.NoError(t, err)
			defer resp.Body.Close()

			if resp.StatusCode == http.StatusTooManyRequests {
				rateLimited = true
				// Once we hit rate limit, we can stop
				break
			}

			// Add a small delay after 20 requests to ensure we exceed the per-second limit
			if i == 20 {
				time.Sleep(50 * time.Millisecond)
			}
		}

		// Verify that we hit the rate limit at some point
		assert.True(t, rateLimited, "Expected to hit rate limit after sending many requests quickly")
	})
}

// TestStartHTTPServerBanListKey pins which address the ban list checks: a
// banned client must not dodge its ban by sending X-Forwarded-For straight to
// the node, while a ban still reaches a client behind a trusted proxy.
func TestStartHTTPServerBanListKey(t *testing.T) {
	const banned = "198.51.100.66"

	tests := []struct {
		name           string
		trustedProxies string
		remoteAddr     string
		xff            string
		wantCode       int
		wantErr        string
	}{
		{name: "default: banned public client spoofing X-Forwarded-For stays banned", remoteAddr: banned + ":1111", xff: "198.51.100.7", wantCode: http.StatusForbidden},
		{name: "default: public client cannot borrow a banned IP", remoteAddr: "198.51.100.7:1111", xff: banned, wantCode: http.StatusOK},
		{name: "default: private proxy forwarding a banned client", remoteAddr: "10.0.0.5:1111", xff: banned, wantCode: http.StatusForbidden},
		{name: "default: private proxy forwarding another client", remoteAddr: "10.0.0.5:1111", xff: "198.51.100.7", wantCode: http.StatusOK},
		{name: "CIDRs: listed public proxy forwarding a banned client", trustedProxies: "203.0.113.0/24", remoteAddr: "203.0.113.5:1111", xff: banned, wantCode: http.StatusForbidden},
		{name: "CIDRs: unlisted private proxy is the client", trustedProxies: "203.0.113.0/24", remoteAddr: "10.0.0.5:1111", xff: banned, wantCode: http.StatusOK},
		{name: "direct: private proxy is the client", trustedProxies: "direct", remoteAddr: "10.0.0.5:1111", xff: banned, wantCode: http.StatusOK},
		{name: "invalid value fails startup and names the setting", trustedProxies: "10.0.0.0/8|not-a-cidr", wantErr: "http_trustedProxies"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ps := &PropagationServer{
				logger:  ulogger.TestLogger{},
				banList: bannedIPs{banned: true},
				settings: &settings.Settings{
					Context:            t.Name(), // util.GetListener caches listeners per settings context
					HTTPTrustedProxies: tt.trustedProxies,
					Policy:             &settings.PolicySettings{},
				},
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			err := ps.startHTTPServer(ctx, "")
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}

			require.NoError(t, err)

			req := httptest.NewRequest(http.MethodGet, "/health", nil)
			req.RemoteAddr = tt.remoteAddr
			req.Header.Set(echo.HeaderXForwardedFor, tt.xff)

			rec := httptest.NewRecorder()
			ps.httpServer.ServeHTTP(rec, req)

			require.Equal(t, tt.wantCode, rec.Code)
		})
	}
}

// bannedIPs is a ban list that answers IsBanned from a fixed set; the HTTP ban
// middleware calls nothing else.
type bannedIPs map[string]bool

func (b bannedIPs) IsBanned(ip string) bool { return b[ip] }

func (bannedIPs) Add(context.Context, string, time.Time) error { return nil }
func (bannedIPs) Remove(context.Context, string) error         { return nil }
func (bannedIPs) ListBanned() []string                         { return nil }
func (bannedIPs) Subscribe() chan banlist.BanEvent             { return nil }
func (bannedIPs) Unsubscribe(chan banlist.BanEvent)            {}
func (bannedIPs) Init(context.Context) error                   { return nil }
func (bannedIPs) Clear()                                       {}

// Test_handleMultipleTx tests the handleMultipleTx function.
//
// The batch endpoint processes transactions concurrently and the caller
// contract forbids placing both a parent and any of its children in the same
// batch — see ProcessTransactionBatch for the equivalent gRPC pattern. This
// test honours that contract by submitting sibling transactions that each
// spend a different output of a single coinbase. The coinbase is loaded into
// the UTXO store but is itself NOT part of the batch.
func Test_handleMultipleTx(t *testing.T) {
	initPrometheusMetrics()

	t.Run("Test handleMultipleTx with valid sibling transactions", func(t *testing.T) {
		ps, utxoStore := newLocallyValidatingServer(t, ulogger.NewErrorTestLogger(t), "test")

		handler := ps.handleMultipleTx(t.Context())

		const numSiblings = 20

		privKey, pubKey := bec.PrivateKeyFromBytes([]byte("THIS_IS_A_DETERMINISTIC_PRIVATE_KEY"))

		// Coinbase with N outputs — pre-loaded into the UTXO store, not in batch.
		coinbaseTx := transactions.Create(t,
			transactions.WithCoinbaseData(100, "/Test miner/"),
			transactions.WithP2PKHOutputs(numSiblings, 50e6, pubKey),
		)

		_, err := utxoStore.Create(t.Context(), coinbaseTx, 1)
		require.NoError(t, err)

		// N siblings, each spending a different coinbase output. No tx in the
		// batch depends on any other tx in the batch.
		siblings := make([]*bt.Tx, 0, numSiblings)
		txBytes := make([]byte, 0, 1024)

		for i := uint32(0); i < numSiblings; i++ {
			tx := transactions.Create(t,
				transactions.WithPrivateKey(privKey),
				transactions.WithInput(coinbaseTx, i),
				transactions.WithP2PKHOutputs(1, 1000),
			)
			siblings = append(siblings, tx)
			txBytes = append(txBytes, tx.ExtendedBytes()...)
		}

		txsReader := bytes.NewReader(txBytes)

		e := echo.New()
		req := httptest.NewRequest(http.MethodPost, "/txs", txsReader)
		rec := httptest.NewRecorder()
		c := e.NewContext(req, rec)

		c.SetPath("/txs")

		assert.NoError(t, handler(c))
		assert.Equal(t, 200, rec.Code)

		responseBody, err := io.ReadAll(rec.Body)
		require.NoError(t, err)

		assert.Equal(t, "OK", string(responseBody))
	})
}

// newLocallyValidatingServer returns a server that validates in-process, as a
// node with no Kafka validator does, against an empty sqlitememory UTXO store
// named storeName at height 101. logger serves the store, validator and server.
func newLocallyValidatingServer(t *testing.T, logger ulogger.Logger, storeName string) (*PropagationServer, *sql.Store) {
	t.Helper()

	tSettings := test.CreateBaseTestSettings(t)
	// Clear the default addresses since we're not starting the servers in tests
	tSettings.Propagation.GRPCListenAddress = ""
	tSettings.Propagation.HTTPListenAddress = ""
	tSettings.BlockAssembly.Disabled = true

	utxoStoreURL, err := url.Parse("sqlitememory:///" + storeName)
	require.NoError(t, err)

	utxoStore, err := sql.New(t.Context(), logger, tSettings, utxoStoreURL)
	require.NoError(t, err)

	require.NoError(t, utxoStore.SetBlockHeight(101))
	require.NoError(t, utxoStore.SetMedianBlockTime(1700000000))

	validatorInstance, err := validator.New(t.Context(), logger, tSettings, utxoStore, nil, nil, nil, nil, nil)
	require.NoError(t, err)

	return &PropagationServer{logger: logger, validator: validatorInstance, settings: tSettings}, utxoStore
}

// orderedErrValidator returns a Validator whose Validate method fails with an
// error that embeds the tx's txid, so a caller can verify per-tx error order.
type orderedErrValidator struct {
	validator.MockValidator
}

func (m *orderedErrValidator) Validate(_ context.Context, tx *bt.Tx, _ uint32, _ ...validator.Option) (*meta.Data, error) {
	return nil, errors.NewTxInvalidError("validator rejected tx %s", tx.TxIDChainHash().String())
}

// Test_handleMultipleTx_ErrorOrderPreserved verifies that when every tx in a
// batch fails validation, the errors returned in the response body appear in
// the same order as the transactions were submitted, even though processing
// happens concurrently.
func Test_handleMultipleTx_ErrorOrderPreserved(t *testing.T) {
	initPrometheusMetrics()

	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.Propagation.GRPCListenAddress = ""
	tSettings.Propagation.HTTPListenAddress = ""

	txStore, err := null.New(logger)
	require.NoError(t, err)

	ps := &PropagationServer{
		logger:    logger,
		validator: &orderedErrValidator{},
		txStore:   txStore,
		settings:  tSettings,
	}

	handler := ps.handleMultipleTx(t.Context())

	const numSiblings = 32

	_, pubKey := bec.PrivateKeyFromBytes([]byte("THIS_IS_A_DETERMINISTIC_PRIVATE_KEY"))
	privKey, _ := bec.PrivateKeyFromBytes([]byte("THIS_IS_A_DETERMINISTIC_PRIVATE_KEY"))

	coinbaseTx := transactions.Create(t,
		transactions.WithCoinbaseData(100, "/Test miner/"),
		transactions.WithP2PKHOutputs(numSiblings, 50e6, pubKey),
	)

	expectedTxids := make([]string, 0, numSiblings)
	txBytes := make([]byte, 0, 1024)

	for i := uint32(0); i < numSiblings; i++ {
		tx := transactions.Create(t,
			transactions.WithPrivateKey(privKey),
			transactions.WithInput(coinbaseTx, i),
			transactions.WithP2PKHOutputs(1, 1000),
		)
		expectedTxids = append(expectedTxids, tx.TxIDChainHash().String())
		txBytes = append(txBytes, tx.ExtendedBytes()...)
	}

	e := echo.New()
	req := httptest.NewRequest(http.MethodPost, "/txs", bytes.NewReader(txBytes))
	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)
	c.SetPath("/txs")

	require.NoError(t, handler(c))
	// orderedErrValidator rejects every tx with ERR_TX_INVALID, which the batch
	// aggregation now classifies (via httpStatusForTxError) as a client error.
	require.Equal(t, http.StatusBadRequest, rec.Code)

	responseBody, err := io.ReadAll(rec.Body)
	require.NoError(t, err)

	// Every tx fails, so the response should contain numSiblings error lines,
	// each naming its tx's txid, in the same order the txs were submitted.
	body := string(responseBody)
	prev := 0

	for i, txid := range expectedTxids {
		idx := strings.Index(body[prev:], txid)
		require.GreaterOrEqualf(t, idx, 0, "txid for submission %d (%s) not found in response after position %d; body=%q", i, txid, prev, body)
		prev += idx + len(txid)
	}
}

// nonFinalMsg mirrors the actionable non-final reason produced by util/lock_time.go.
const nonFinalMsg = "lock time (1783806110) as timestamp is not less than median block time (1783805456)"

// nonFinalValidator rejects every tx as non-final (UTXO_NON_FINAL -> TX_LOCK_TIME),
// the exact chain the validator produces for a BIP113 non-final transaction.
type nonFinalValidator struct {
	validator.MockValidator
}

func (m *nonFinalValidator) Validate(_ context.Context, _ *bt.Tx, _ uint32, _ ...validator.Option) (*meta.Data, error) {
	return nil, errors.NewUtxoNonFinalError("transaction is not final", errors.NewTxLockTimeError(nonFinalMsg))
}

// verdictValidator returns a caller-supplied error per txid, so a batch can mix a
// non-final rejection with a genuine storage fault and exercise the aggregate
// HTTP status rule in handleMultipleTx.
type verdictValidator struct {
	validator.MockValidator
	errByTxID map[string]error
}

func (m *verdictValidator) Validate(_ context.Context, tx *bt.Tx, _ uint32, _ ...validator.Option) (*meta.Data, error) {
	if err, ok := m.errByTxID[tx.TxIDChainHash().String()]; ok {
		return nil, err
	}

	return nil, errors.NewStorageError("unexpected tx in batch")
}

// batchSiblings builds n sibling txs each spending a distinct output of a single
// coinbase (honouring the no-parent-and-child-in-a-batch contract), returning the
// concatenated extended bytes and the txids in submission order.
func batchSiblings(t *testing.T, n uint32) ([]byte, []string) {
	t.Helper()

	_, pubKey := bec.PrivateKeyFromBytes([]byte("THIS_IS_A_DETERMINISTIC_PRIVATE_KEY"))
	privKey, _ := bec.PrivateKeyFromBytes([]byte("THIS_IS_A_DETERMINISTIC_PRIVATE_KEY"))

	coinbaseTx := transactions.Create(t,
		transactions.WithCoinbaseData(100, "/Test miner/"),
		transactions.WithP2PKHOutputs(int(n), 50e6, pubKey),
	)

	txBytes := make([]byte, 0, 1024)
	txids := make([]string, 0, n)

	for i := uint32(0); i < n; i++ {
		tx := transactions.Create(t,
			transactions.WithPrivateKey(privKey),
			transactions.WithInput(coinbaseTx, i),
			transactions.WithP2PKHOutputs(1, 1000),
		)
		txids = append(txids, tx.TxIDChainHash().String())
		txBytes = append(txBytes, tx.ExtendedBytes()...)
	}

	return txBytes, txids
}

// Test_handleMultipleTx_NonFinalReturns400 verifies that a batch whose txs are
// rejected as non-final reports HTTP 400 (a client error) — not the previous
// hardcoded 500 — with the actionable per-tx reason in the aggregated body.
func Test_handleMultipleTx_NonFinalReturns400(t *testing.T) {
	initPrometheusMetrics()

	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.Propagation.GRPCListenAddress = ""
	tSettings.Propagation.HTTPListenAddress = ""

	txStore, err := null.New(logger)
	require.NoError(t, err)

	ps := &PropagationServer{
		logger:    logger,
		validator: &nonFinalValidator{},
		txStore:   txStore,
		settings:  tSettings,
	}

	handler := ps.handleMultipleTx(t.Context())

	txBytes, _ := batchSiblings(t, 4)

	e := echo.New()
	req := httptest.NewRequest(http.MethodPost, "/txs", bytes.NewReader(txBytes))
	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)
	c.SetPath("/txs")

	require.NoError(t, handler(c))
	require.Equal(t, http.StatusBadRequest, rec.Code)

	body, err := io.ReadAll(rec.Body)
	require.NoError(t, err)
	// The actionable reason surfaces (commit 1) instead of a bare PROCESSING message.
	require.Contains(t, string(body), "TX_LOCK_TIME")
	require.Contains(t, string(body), nonFinalMsg)
}

// Test_handleMultipleTx_StorageErrorReturns500 verifies that when a batch mixes a
// client-side tx rejection (non-final -> 400) with a genuine storage fault, the
// server fault dominates and the aggregate status is 500.
func Test_handleMultipleTx_StorageErrorReturns500(t *testing.T) {
	initPrometheusMetrics()

	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.Propagation.GRPCListenAddress = ""
	tSettings.Propagation.HTTPListenAddress = ""

	txStore, err := null.New(logger)
	require.NoError(t, err)

	txBytes, txids := batchSiblings(t, 2)
	require.Len(t, txids, 2)

	ps := &PropagationServer{
		logger: logger,
		validator: &verdictValidator{
			errByTxID: map[string]error{
				txids[0]: errors.NewUtxoNonFinalError("transaction is not final", errors.NewTxLockTimeError(nonFinalMsg)),
				txids[1]: errors.NewStorageError("simulated store failure"),
			},
		},
		txStore:  txStore,
		settings: tSettings,
	}

	handler := ps.handleMultipleTx(t.Context())

	e := echo.New()
	req := httptest.NewRequest(http.MethodPost, "/txs", bytes.NewReader(txBytes))
	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)
	c.SetPath("/txs")

	require.NoError(t, handler(c))
	// A genuine server fault in the batch dominates the client-side rejection.
	require.Equal(t, http.StatusInternalServerError, rec.Code)

	body, err := io.ReadAll(rec.Body)
	require.NoError(t, err)
	require.Contains(t, string(body), "Failed to process transactions")
	// The client-side rejection reason is still reported alongside.
	require.Contains(t, string(body), nonFinalMsg)
}

// Test_handleMultipleTx_FirstClientErrorStatusWins pins the aggregation rule:
// absent any server fault, the first client-error (4xx) status in submission
// order determines the batch status, even when the rejection classes differ
// (e.g. a 409 conflict and a 400 non-final rejection).
func Test_handleMultipleTx_FirstClientErrorStatusWins(t *testing.T) {
	initPrometheusMetrics()

	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.Propagation.GRPCListenAddress = ""
	tSettings.Propagation.HTTPListenAddress = ""

	txStore, err := null.New(logger)
	require.NoError(t, err)

	conflictErr := func() error { return errors.NewTxLockedError("transaction is locked") }
	nonFinalErr := func() error {
		return errors.NewUtxoNonFinalError("transaction is not final", errors.NewTxLockTimeError(nonFinalMsg))
	}

	tests := []struct {
		name       string
		firstErr   error // returned for the first tx in submission order
		secondErr  error // returned for the second tx in submission order
		wantStatus int
	}{
		{"conflict first yields 409", conflictErr(), nonFinalErr(), http.StatusConflict},
		{"non-final first yields 400", nonFinalErr(), conflictErr(), http.StatusBadRequest},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			txBytes, txids := batchSiblings(t, 2)
			require.Len(t, txids, 2)

			ps := &PropagationServer{
				logger: logger,
				validator: &verdictValidator{
					errByTxID: map[string]error{
						txids[0]: tc.firstErr,
						txids[1]: tc.secondErr,
					},
				},
				txStore:  txStore,
				settings: tSettings,
			}

			handler := ps.handleMultipleTx(t.Context())

			e := echo.New()
			req := httptest.NewRequest(http.MethodPost, "/txs", bytes.NewReader(txBytes))
			rec := httptest.NewRecorder()
			c := e.NewContext(req, rec)
			c.SetPath("/txs")

			require.NoError(t, handler(c))
			require.Equal(t, tc.wantStatus, rec.Code)
		})
	}
}

// siblingTxs builds n sibling txs each spending a distinct output of a single
// coinbase (honouring the no-parent-and-child-in-a-batch contract), returning the
// txs themselves so callers can take individual bytes and txids.
func siblingTxs(t *testing.T, n uint32) []*bt.Tx {
	t.Helper()

	_, pubKey := bec.PrivateKeyFromBytes([]byte("THIS_IS_A_DETERMINISTIC_PRIVATE_KEY"))
	privKey, _ := bec.PrivateKeyFromBytes([]byte("THIS_IS_A_DETERMINISTIC_PRIVATE_KEY"))

	coinbaseTx := transactions.Create(t,
		transactions.WithCoinbaseData(100, "/Test miner/"),
		transactions.WithP2PKHOutputs(int(n), 50e6, pubKey),
	)

	txs := make([]*bt.Tx, 0, n)

	for i := uint32(0); i < n; i++ {
		txs = append(txs, transactions.Create(t,
			transactions.WithPrivateKey(privKey),
			transactions.WithInput(coinbaseTx, i),
			transactions.WithP2PKHOutputs(1, 1000),
		))
	}

	return txs
}

// Test_handleSingleTx_NonFinalReturns400 covers the HTTP /tx surface: a non-final
// tx returns HTTP 400 with the actionable UTXO_NON_FINAL/TX_LOCK_TIME reason in
// the body, not just the outer PROCESSING message.
func Test_handleSingleTx_NonFinalReturns400(t *testing.T) {
	initPrometheusMetrics()

	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.Propagation.GRPCListenAddress = ""
	tSettings.Propagation.HTTPListenAddress = ""

	txStore, err := null.New(logger)
	require.NoError(t, err)

	ps := &PropagationServer{
		logger:    logger,
		validator: &nonFinalValidator{},
		txStore:   txStore,
		settings:  tSettings,
	}

	handler := ps.handleSingleTx(t.Context())

	txBytes := siblingTxs(t, 1)[0].ExtendedBytes()

	e := echo.New()
	req := httptest.NewRequest(http.MethodPost, "/tx", bytes.NewReader(txBytes))
	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)
	c.SetPath("/tx")

	require.NoError(t, handler(c))
	require.Equal(t, http.StatusBadRequest, rec.Code)

	body, err := io.ReadAll(rec.Body)
	require.NoError(t, err)
	// The body carries the allowlisted reason and the id of the transaction it
	// is about, and nothing else: the outer PROCESSING code and the rest of the
	// wrapped chain do not leak into it.
	//
	// The txid is added by failureLine, because the allowlisted cause shadows
	// the "[ProcessTransaction][<txid>]" wrapper that would otherwise carry it —
	// a client correlating responses would otherwise have an anonymous verdict.
	txid := siblingTxs(t, 1)[0].TxID()
	expectedReason := fmt.Sprintf("%s (%d): [ProcessTransaction][%s] %s",
		errors.ERR_TX_LOCK_TIME.String(), errors.ERR_TX_LOCK_TIME, txid, nonFinalMsg)
	require.Equal(t, "Failed to process transaction: "+expectedReason, string(body))
	require.NotContains(t, string(body), "PROCESSING (")
}

// TestProcessTransaction_NonFinalGRPCStatus covers the gRPC ProcessTransaction
// surface: a non-final tx yields the client-error status class (InvalidArgument),
// and both the status message and the attached TError detail carry the allowlisted
// TX_LOCK_TIME reason.
func TestProcessTransaction_NonFinalGRPCStatus(t *testing.T) {
	initPrometheusMetrics()
	tracing.SetupMockTracer()

	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	txStore, err := null.New(logger)
	require.NoError(t, err)

	ps := &PropagationServer{
		logger:    logger,
		validator: &nonFinalValidator{},
		txStore:   txStore,
		settings:  tSettings,
	}

	txBytes := siblingTxs(t, 1)[0].ExtendedBytes()

	_, err = ps.ProcessTransaction(t.Context(), &propagation_api.ProcessTransactionRequest{Tx: txBytes})
	require.Error(t, err)

	st, ok := status.FromError(err)
	require.True(t, ok)
	require.Equal(t, codes.InvalidArgument, st.Code())
	// The status message is EXACTLY the allowlisted reason — no PROCESSING chain
	// text, file paths, or other metadata wrapped around it.
	require.Equal(t, nonFinalMsg, st.Message())

	// The reconstructed public error carries only the allowlisted code+message,
	// with no wrapped chain and no data.
	var unwrapped *errors.Error
	require.True(t, errors.As(errors.UnwrapGRPC(err), &unwrapped))
	require.NotNil(t, unwrapped)
	require.Equal(t, errors.ERR_TX_LOCK_TIME, unwrapped.Code())
	require.Equal(t, nonFinalMsg, unwrapped.Message())
	require.Nil(t, unwrapped.WrappedErr())
	require.Nil(t, unwrapped.Data())

	// Inspect the attached wire-level TError detail directly (same access pattern
	// as errors.UnwrapGRPC): only code+message are present — no file/line/function,
	// data, or wrapped chain leaks.
	require.Len(t, st.Details(), 1)
	anyDetail, ok := st.Details()[0].(*anypb.Any)
	require.True(t, ok, "status detail should be an *anypb.Any")

	var detail errors.TError
	require.NoError(t, anyDetail.UnmarshalTo(&detail))
	require.Equal(t, errors.ERR_TX_LOCK_TIME, detail.Code)
	require.Equal(t, nonFinalMsg, detail.Message)
	require.Empty(t, detail.File)
	require.Zero(t, detail.Line)
	require.Empty(t, detail.Function)
	require.Nil(t, detail.Data)
	require.Nil(t, detail.WrappedError)
}

// TestProcessTransactionBatch_NonFinalPerTxError covers the gRPC
// ProcessTransactionBatch surface: the rejected entry's response.Errors[idx]
// carries the allowlisted TX_LOCK_TIME code+message, while the accepted entry is
// nil.
func TestProcessTransactionBatch_NonFinalPerTxError(t *testing.T) {
	initPrometheusMetrics()
	tracing.SetupMockTracer()

	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	txStore, err := null.New(logger)
	require.NoError(t, err)

	txs := siblingTxs(t, 2)
	acceptedTxID := txs[0].TxIDChainHash().String()
	rejectedTxID := txs[1].TxIDChainHash().String()

	ps := &PropagationServer{
		logger: logger,
		validator: &verdictValidator{
			errByTxID: map[string]error{
				acceptedTxID: nil, // Validate returns (nil, nil) -> accepted
				rejectedTxID: errors.NewUtxoNonFinalError("transaction is not final", errors.NewTxLockTimeError(nonFinalMsg)),
			},
		},
		txStore:  txStore,
		settings: tSettings,
	}

	req := &propagation_api.ProcessTransactionBatchRequest{
		Items: []*propagation_api.BatchTransactionItem{
			{Tx: txs[0].ExtendedBytes()},
			{Tx: txs[1].ExtendedBytes()},
		},
	}

	resp, err := ps.ProcessTransactionBatch(t.Context(), req)
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Len(t, resp.Errors, 2)

	// Accepted entry: nil.
	require.Nil(t, resp.Errors[0])

	// Rejected entry: EXACTLY the allowlisted code+message, and no leaked
	// metadata — no wrapped chain, data, or file/line/function.
	rejected := resp.Errors[1]
	require.NotNil(t, rejected)
	require.Equal(t, errors.ERR_TX_LOCK_TIME, rejected.Code)
	require.Equal(t, nonFinalMsg, rejected.Message)
	require.Nil(t, rejected.WrappedError)
	require.Nil(t, rejected.Data)
	require.Empty(t, rejected.File)
	require.Zero(t, rejected.Line)
	require.Empty(t, rejected.Function)
}

func testProcessTransactionInternal(t *testing.T, utxoStoreURL string) {
	initPrometheusMetrics()

	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	// Clear the default addresses since we're not starting the servers in tests
	tSettings.Propagation.GRPCListenAddress = ""
	tSettings.Propagation.HTTPListenAddress = ""

	// Parse the URL and set it in settings
	parsedURL, err := url.Parse(utxoStoreURL)
	require.NoError(t, err)
	tSettings.UtxoStore.UtxoStore = parsedURL

	txs := transactions.CreateTestTransactionChainWithCount(t, 5)

	utxoStore, err := factory.NewStore(t.Context(), logger, tSettings, "test", false)
	require.NoError(t, err)

	_ = utxoStore.SetBlockHeight(101)
	_ = utxoStore.SetMedianBlockTime(1700000000)

	t.Run("Test sending non extended tx", func(t *testing.T) {
		for _, tx := range txs {
			_ = utxoStore.Delete(t.Context(), tx.TxIDChainHash())
		}

		blockAssemblyClient := blockassembly.NewMock()
		blockAssemblyClient.On("Store", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(true, nil)

		validatorInstance, err := validator.New(t.Context(), logger, tSettings, utxoStore, nil, nil, nil, blockAssemblyClient, nil)
		require.NoError(t, err)

		// Create a PropagationServer
		ps := &PropagationServer{
			logger:    logger,
			validator: validatorInstance,
			settings:  tSettings,
		}

		// Add the first transaction to the store
		_, _, err = utxoStore.SpendAndCreate(t.Context(), txs[1], 1, utxo.WithCreateOnly())
		require.NoError(t, err, "processTransactionInternal should not return an error for valid transaction")

		tx2NotExtended, err := bt.NewTxFromBytes(txs[2].Bytes())
		require.NoError(t, err, "should be able to create a transaction from bytes")

		err = ps.processTransactionInternal(t.Context(), tx2NotExtended)
		require.NoError(t, err, "processTransactionInternal should not return an error for valid transaction")
	})

	t.Run("Test sending tx in parallel", func(t *testing.T) {
		for _, tx := range txs {
			_ = utxoStore.Delete(t.Context(), tx.TxIDChainHash())
		}

		blockAssemblyClient := blockassembly.NewMock()
		blockAssemblyClient.On("Store", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(true, nil)

		validatorInstance, err := validator.New(t.Context(), logger, tSettings, utxoStore, nil, nil, nil, blockAssemblyClient, nil)
		require.NoError(t, err)

		// Create a PropagationServer
		ps := &PropagationServer{
			logger:    logger,
			validator: validatorInstance,
			settings:  tSettings,
		}

		txs := transactions.CreateTestTransactionChainWithCount(t, 5)

		// Add the first transaction to the store
		_, _, err = utxoStore.SpendAndCreate(t.Context(), txs[1], 1, utxo.WithCreateOnly())
		require.NoError(t, err, "processTransactionInternal should not return an error for valid transaction")

		g := errgroup.Group{}

		// Determine parallelism based on store type to avoid hot key issues
		// Aerospike has stricter concurrency limits for the same key in test environments
		numGoroutines := 50 // Default for in-memory/PostgreSQL stores

		// Detect if we're using Aerospike by checking the URL scheme
		if parsedURL.Scheme == "aerospike" {
			// Reduce parallelism significantly for Aerospike to avoid KEY_BUSY errors
			// Still tests deduplication with concurrent requests, just fewer
			numGoroutines = 10
		}

		// Each submission owns its decoded transaction, as real ingress does.
		// Validation re-extends inputs in place; sharing pointers across requests
		// races even though the transactions have identical txids.
		tx2Bytes, tx3Bytes := txs[2].ExtendedBytes(), txs[3].ExtendedBytes()
		for i := 0; i < numGoroutines; i++ {
			tx2, err := bt.NewTxFromBytes(tx2Bytes)
			require.NoError(t, err)
			tx3, err := bt.NewTxFromBytes(tx3Bytes)
			require.NoError(t, err)

			g.Go(func() error {
				if err := ps.processTransactionInternal(t.Context(), tx2); err != nil {
					return err
				}

				return ps.processTransactionInternal(t.Context(), tx3)
			})
		}

		require.NoError(t, g.Wait(), "processTransactionInternal should not return an error for valid transaction")

		// make sure we only added the transaction once to block assembly
		require.Len(t, blockAssemblyClient.Mock.Calls, 2, "processTransactionInternal should only call block assembly once for the same transaction")
	})
}

// Test_processTransactionInternalAerospike tests the processTransactionInternal function using Aerospike as the UTXO store backend.
// This test initializes an Aerospike container, configures the test environment with the Aerospike UTXO store,
// and validates transaction processing functionality against the distributed database backend.
func Test_processTransactionInternalAerospike(t *testing.T) {
	utxoStore, teardown, err := aerospike.InitAerospikeContainer()
	test.SkipIfContainerUnavailable(t, err)

	t.Cleanup(func() {
		_ = teardown()
	})

	testProcessTransactionInternal(t, utxoStore)
}

// Test_processTransactionInternalPostgres tests the processTransactionInternal function using PostgreSQL as the UTXO store backend.
// This test initializes a PostgreSQL container, configures the test environment with the PostgreSQL UTXO store,
// and validates transaction processing functionality against the relational database backend.
func Test_processTransactionInternalPostgres(t *testing.T) {
	container, err := postgres.RunPostgresTestContainer(context.Background(), "propagation-test")
	test.SkipIfContainerUnavailable(t, err)

	defer func() {
		_ = container.Terminate(context.Background())
	}()

	testProcessTransactionInternal(t, container.ConnectionString())
}

// TestPropagationServerCoverage tests additional code paths for complete coverage
func TestPropagationServerCoverage(t *testing.T) {
	// Initialize tracing for tests
	tracing.SetupMockTracer()

	t.Run("Health with self-check enabled", func(t *testing.T) {
		ctx := context.Background()
		tSettings := test.CreateBaseTestSettings(t)
		// Enable self health check with dynamic ports
		grpcPort := getFreePort(t)
		httpPort := getFreePort(t)
		tSettings.Propagation.GRPCListenAddress = fmt.Sprintf("localhost:%d", grpcPort)
		tSettings.Propagation.HTTPListenAddress = fmt.Sprintf("localhost:%d", httpPort)

		ps := &PropagationServer{
			logger:   ulogger.TestLogger{},
			settings: tSettings,
		}

		// Test readiness check with self-check enabled
		status, msg, err := ps.Health(ctx, false)

		// Should return error when trying to check self while servers aren't running
		assert.Equal(t, http.StatusServiceUnavailable, status)
		assert.NoError(t, err)

		// Check that response contains expected strings (avoid JSON parsing issues)
		assert.Contains(t, msg, "status")
		assert.Contains(t, msg, "503")
		assert.Contains(t, msg, "dependencies")
		assert.Contains(t, msg, "gRPC Server")
		assert.Contains(t, msg, "HTTP Server")
	})

	t.Run("Health with validator HTTP check", func(t *testing.T) {
		ctx := context.Background()

		// Create real validator
		validatorInstance, _ := setupRealValidator(t, ctx)

		tSettings := test.CreateBaseTestSettings(t)
		tSettings.Propagation.GRPCListenAddress = ""
		tSettings.Propagation.HTTPListenAddress = ""

		// Set validator HTTP address with dynamic port
		validatorPort := getFreePort(t)
		validatorURL, _ := url.Parse(fmt.Sprintf("http://localhost:%d", validatorPort))

		ps := &PropagationServer{
			logger:            ulogger.TestLogger{},
			settings:          tSettings,
			validator:         validatorInstance,
			validatorHTTPAddr: validatorURL,
		}

		// Test readiness check with validator HTTP
		status, msg, err := ps.Health(ctx, false)

		// May be unhealthy due to unreachable validator HTTP endpoint
		assert.True(t, status == http.StatusOK || status == http.StatusServiceUnavailable)
		assert.NoError(t, err)

		// Check that response contains validator check info
		assert.Contains(t, msg, "status")
		assert.Contains(t, msg, "dependencies")
		// Validator check should appear
		assert.Contains(t, msg, "ValidatorClient")
	})

	t.Run("Health with blockchain client", func(t *testing.T) {
		ctx := context.Background()
		tSettings := test.CreateBaseTestSettings(t)

		// Create real blockchain client
		blockchainClient := testutil.NewMemorySQLiteBlockchainClient(ulogger.TestLogger{}, tSettings, t)

		tSettings.Propagation.GRPCListenAddress = ""
		tSettings.Propagation.HTTPListenAddress = ""

		ps := &PropagationServer{
			logger:           ulogger.TestLogger{},
			settings:         tSettings,
			blockchainClient: blockchainClient,
		}

		// Test readiness check with blockchain client
		status, msg, err := ps.Health(ctx, false)

		// Should be healthy with real blockchain client
		assert.Equal(t, http.StatusOK, status)
		assert.NoError(t, err)

		// Check that response contains blockchain check info
		assert.Contains(t, msg, "status")
		assert.Contains(t, msg, "200")
		assert.Contains(t, msg, "dependencies")
		assert.Contains(t, msg, "BlockchainClient")
	})

	t.Run("Health with tx store", func(t *testing.T) {
		ctx := context.Background()
		tSettings := test.CreateBaseTestSettings(t)

		// Create tx store
		txStore, err := null.New(ulogger.TestLogger{})
		require.NoError(t, err)

		tSettings.Propagation.GRPCListenAddress = ""
		tSettings.Propagation.HTTPListenAddress = ""

		ps := &PropagationServer{
			logger:   ulogger.TestLogger{},
			settings: tSettings,
			txStore:  txStore,
		}

		// Test readiness check with tx store
		status, msg, err := ps.Health(ctx, false)

		// Should be healthy with null tx store
		assert.Equal(t, http.StatusOK, status)
		assert.NoError(t, err)

		// Check that response contains tx store check info
		assert.Contains(t, msg, "status")
		assert.Contains(t, msg, "200")
		assert.Contains(t, msg, "dependencies")
		assert.Contains(t, msg, "TxStore")
	})

	t.Run("Health with all dependencies unhealthy", func(t *testing.T) {
		ctx := context.Background()
		tSettings := test.CreateBaseTestSettings(t)

		// Configure multiple dependencies that will be unhealthy with dynamic ports
		grpcPort := getFreePort(t)
		httpPort := getFreePort(t)
		tSettings.Propagation.GRPCListenAddress = fmt.Sprintf("localhost:%d", grpcPort)
		tSettings.Propagation.HTTPListenAddress = fmt.Sprintf("localhost:%d", httpPort)

		// Create validator with unreachable HTTP address
		validatorInstance, _ := setupRealValidator(t, ctx)
		validatorPort := getFreePort(t)
		validatorURL, _ := url.Parse(fmt.Sprintf("http://localhost:%d", validatorPort))

		ps := &PropagationServer{
			logger:            ulogger.TestLogger{},
			settings:          tSettings,
			validator:         validatorInstance,
			validatorHTTPAddr: validatorURL,
		}

		// Test readiness check with multiple unhealthy dependencies
		status, msg, err := ps.Health(ctx, false)

		// Should be unhealthy
		assert.Equal(t, http.StatusServiceUnavailable, status)
		assert.NoError(t, err)

		// Check that response contains multiple dependency errors
		assert.Contains(t, msg, "status")
		assert.Contains(t, msg, "503")
		assert.Contains(t, msg, "dependencies")
		// Should have multiple server checks
		assert.Contains(t, msg, "gRPC Server")
		assert.Contains(t, msg, "HTTP Server")
	})
}

// TestTxSanityChecks tests the transaction sanity checks.
func TestTxSanityChecks(t *testing.T) {
	tracing.SetupMockTracer()
	initPrometheusMetrics()

	tSettings := test.CreateBaseTestSettings(t)
	ps := &PropagationServer{
		logger:   ulogger.TestLogger{},
		settings: tSettings,
	}

	t.Run("valid transaction version 1", func(t *testing.T) {
		// Create a transaction chain with version 1 transaction
		txs := transactions.CreateTestTransactionChainWithCount(t, 3)
		tx := txs[1] // Non-coinbase transaction
		tx.Version = 1

		err := ps.txSanityChecks(tx)
		assert.NoError(t, err)
	})

	t.Run("valid transaction version 2", func(t *testing.T) {
		// Create a transaction chain with version 2 transaction
		txs := transactions.CreateTestTransactionChainWithCount(t, 3)
		tx := txs[1] // Non-coinbase transaction
		tx.Version = 2

		err := ps.txSanityChecks(tx)
		assert.NoError(t, err)
	})

	t.Run("no inputs", func(t *testing.T) {
		// Transaction with no inputs
		tx := bt.NewTx()
		tx.Version = 1
		err := tx.AddP2PKHOutputFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1000)
		require.NoError(t, err)

		err = ps.txSanityChecks(tx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "no inputs")
	})

	t.Run("no outputs", func(t *testing.T) {
		// Transaction with no outputs
		tx := bt.NewTx()
		tx.Version = 1
		tx.Inputs = append(tx.Inputs, &bt.Input{PreviousTxOutIndex: 0})

		err := ps.txSanityChecks(tx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "no outputs")
	})

	// Note: Size check is now performed in processTransaction BEFORE parsing
	// to avoid wasting CPU on oversized transactions. See TestProcessTransaction_ExceedsMaxSize.
}

// TestProcessTransaction_ExceedsMaxSize tests that oversized transactions are rejected
// BEFORE parsing to save CPU cycles.
func TestProcessTransaction_ExceedsMaxSize(t *testing.T) {
	tracing.SetupMockTracer()
	initPrometheusMetrics()

	tSettings := test.CreateBaseTestSettings(t)
	// Set a small max tx size for testing
	tSettings.Policy.SetMaxTxSizePolicy(100)

	ps := &PropagationServer{
		logger:   ulogger.TestLogger{},
		settings: tSettings,
	}

	// Create a transaction chain and use one with real data (will be > 100 bytes)
	txs := transactions.CreateTestTransactionChainWithCount(t, 3)
	tx := txs[1]

	req := &propagation_api.ProcessTransactionRequest{
		Tx: tx.ExtendedBytes(),
	}

	parsed, err := ps.processTransaction(context.Background(), req)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "exceeds maximum allowed size")
	// Rejected on size before the body is ever parsed, so there is no
	// transaction to hand back for the caller to name.
	assert.Nil(t, parsed)
}

// TestCheckDuplicateInputs tests the duplicate input detection.
func TestCheckDuplicateInputs(t *testing.T) {
	tracing.SetupMockTracer()
	initPrometheusMetrics()

	tSettings := test.CreateBaseTestSettings(t)
	ps := &PropagationServer{
		logger:   ulogger.TestLogger{},
		settings: tSettings,
	}

	t.Run("no duplicate inputs", func(t *testing.T) {
		// Create a test transaction chain - second tx has valid input referencing first tx
		txs := transactions.CreateTestTransactionChainWithCount(t, 3)
		tx := txs[1]

		err := ps.checkDuplicateInputs(tx)
		assert.NoError(t, err)
	})

	t.Run("duplicate input detected", func(t *testing.T) {
		// Create a transaction chain to get a valid input
		txs := transactions.CreateTestTransactionChainWithCount(t, 3)
		tx := txs[1]

		// Duplicate the first input to create a duplicate input scenario
		tx.Inputs = append(tx.Inputs, tx.Inputs[0])

		err := ps.checkDuplicateInputs(tx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "duplicate input found")
	})
}

// TestParseAllowedSources tests the IP/CIDR parsing for UDP allowlist.
func TestParseAllowedSources(t *testing.T) {
	t.Run("empty list", func(t *testing.T) {
		nets, err := parseAllowedSources([]string{})
		require.NoError(t, err)
		assert.Len(t, nets, 0)
	})

	t.Run("single IPv4", func(t *testing.T) {
		nets, err := parseAllowedSources([]string{"192.168.1.1"})
		require.NoError(t, err)
		assert.Len(t, nets, 1)
		// Check it's a /32
		ones, bits := nets[0].Mask.Size()
		assert.Equal(t, 32, ones)
		assert.Equal(t, 32, bits)
	})

	t.Run("single IPv6", func(t *testing.T) {
		nets, err := parseAllowedSources([]string{"2001:db8::1"})
		require.NoError(t, err)
		assert.Len(t, nets, 1)
		// Check it's a /128
		ones, bits := nets[0].Mask.Size()
		assert.Equal(t, 128, ones)
		assert.Equal(t, 128, bits)
	})

	t.Run("CIDR notation", func(t *testing.T) {
		nets, err := parseAllowedSources([]string{"10.0.0.0/8"})
		require.NoError(t, err)
		assert.Len(t, nets, 1)
		ones, bits := nets[0].Mask.Size()
		assert.Equal(t, 8, ones)
		assert.Equal(t, 32, bits)
	})

	t.Run("mixed list", func(t *testing.T) {
		nets, err := parseAllowedSources([]string{"192.168.1.1", "10.0.0.0/16", "2001:db8::/32"})
		require.NoError(t, err)
		assert.Len(t, nets, 3)
	})

	t.Run("invalid IP", func(t *testing.T) {
		_, err := parseAllowedSources([]string{"not-an-ip"})
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "invalid IP or CIDR")
	})

	t.Run("whitespace handling", func(t *testing.T) {
		nets, err := parseAllowedSources([]string{" 192.168.1.1 ", "  ", ""})
		require.NoError(t, err)
		assert.Len(t, nets, 1)
	})
}

// TestIsIPAllowed tests the IP allowlist checking logic.
func TestIsIPAllowed(t *testing.T) {
	t.Run("empty allowlist allows all", func(t *testing.T) {
		ip := net.ParseIP("192.168.1.100")
		assert.True(t, isIPAllowed(ip, nil))
		assert.True(t, isIPAllowed(ip, []*net.IPNet{}))
	})

	t.Run("exact IP match", func(t *testing.T) {
		nets, _ := parseAllowedSources([]string{"192.168.1.100"})
		assert.True(t, isIPAllowed(net.ParseIP("192.168.1.100"), nets))
		assert.False(t, isIPAllowed(net.ParseIP("192.168.1.101"), nets))
	})

	t.Run("CIDR range match", func(t *testing.T) {
		nets, _ := parseAllowedSources([]string{"10.0.0.0/8"})
		assert.True(t, isIPAllowed(net.ParseIP("10.0.0.1"), nets))
		assert.True(t, isIPAllowed(net.ParseIP("10.255.255.255"), nets))
		assert.False(t, isIPAllowed(net.ParseIP("11.0.0.1"), nets))
	})

	t.Run("IPv6 CIDR match", func(t *testing.T) {
		nets, _ := parseAllowedSources([]string{"2001:db8::/32"})
		assert.True(t, isIPAllowed(net.ParseIP("2001:db8::1"), nets))
		assert.True(t, isIPAllowed(net.ParseIP("2001:db8:ffff::1"), nets))
		assert.False(t, isIPAllowed(net.ParseIP("2001:db9::1"), nets))
	})

	t.Run("multiple allowed sources", func(t *testing.T) {
		nets, _ := parseAllowedSources([]string{"192.168.1.0/24", "10.0.0.1"})
		assert.True(t, isIPAllowed(net.ParseIP("192.168.1.50"), nets))
		assert.True(t, isIPAllowed(net.ParseIP("10.0.0.1"), nets))
		assert.False(t, isIPAllowed(net.ParseIP("10.0.0.2"), nets))
		assert.False(t, isIPAllowed(net.ParseIP("192.168.2.1"), nets))
	})
}

func TestProcessTransaction_BatchHandlerLimit(t *testing.T) {
	tracing.SetupMockTracer()
	initPrometheusMetrics()

	t.Run("rejects with Unavailable when handler pool is full", func(t *testing.T) {
		tSettings := test.CreateBaseTestSettings(t)
		txStore, _ := null.New(ulogger.TestLogger{})

		// Create a handler pool of size 1 and fill it
		handlerPool := make(chan struct{}, 1)
		handlerPool <- struct{}{} // fill the single slot

		ps := &PropagationServer{
			logger:           ulogger.TestLogger{},
			settings:         tSettings,
			txStore:          txStore,
			batchHandlerPool: handlerPool,
		}

		ctx := context.Background()
		req := &propagation_api.ProcessTransactionRequest{Tx: []byte{0x00}}
		resp, err := ps.ProcessTransaction(ctx, req)

		require.Nil(t, resp)
		require.Error(t, err)

		st, ok := status.FromError(err)
		require.True(t, ok)
		assert.Equal(t, codes.Unavailable, st.Code())
		assert.Contains(t, st.Message(), "server at capacity")
	})

	t.Run("admits request when handler pool has capacity", func(t *testing.T) {
		ctx := context.Background()
		validatorInstance, utxoStore := setupRealValidator(t, ctx)

		tSettings := test.CreateBaseTestSettings(t)
		txStore, _ := null.New(ulogger.TestLogger{})

		ps := &PropagationServer{
			logger:           ulogger.TestLogger{},
			settings:         tSettings,
			txStore:          txStore,
			validator:        validatorInstance,
			batchHandlerPool: make(chan struct{}, 1), // capacity of 1, empty
		}

		txs := transactions.CreateTestTransactionChainWithCount(t, 3)
		_, _, err := utxoStore.SpendAndCreate(ctx, txs[0], 1, utxo.WithCreateOnly())
		require.NoError(t, err)

		req := &propagation_api.ProcessTransactionRequest{Tx: txs[1].ExtendedBytes()}
		resp, err := ps.ProcessTransaction(ctx, req)

		assert.NoError(t, err)
		assert.NotNil(t, resp)
	})

	t.Run("no limit when pool is nil", func(t *testing.T) {
		ctx := context.Background()
		validatorInstance, utxoStore := setupRealValidator(t, ctx)

		tSettings := test.CreateBaseTestSettings(t)
		txStore, _ := null.New(ulogger.TestLogger{})

		ps := &PropagationServer{
			logger:           ulogger.TestLogger{},
			settings:         tSettings,
			txStore:          txStore,
			validator:        validatorInstance,
			batchHandlerPool: nil, // disabled
		}

		txs := transactions.CreateTestTransactionChainWithCount(t, 3)
		_, _, err := utxoStore.SpendAndCreate(ctx, txs[0], 1, utxo.WithCreateOnly())
		require.NoError(t, err)

		req := &propagation_api.ProcessTransactionRequest{Tx: txs[1].ExtendedBytes()}
		resp, err := ps.ProcessTransaction(ctx, req)

		assert.NoError(t, err)
		assert.NotNil(t, resp)
	})
}

func TestProcessTransactionBatch_BatchHandlerLimit(t *testing.T) {
	tracing.SetupMockTracer()
	initPrometheusMetrics()

	t.Run("rejects batch with Unavailable when handler pool is full", func(t *testing.T) {
		tSettings := test.CreateBaseTestSettings(t)
		txStore, _ := null.New(ulogger.TestLogger{})

		handlerPool := make(chan struct{}, 1)
		handlerPool <- struct{}{} // fill the single slot

		ps := &PropagationServer{
			logger:           ulogger.TestLogger{},
			settings:         tSettings,
			txStore:          txStore,
			batchHandlerPool: handlerPool,
		}

		ctx := context.Background()
		req := &propagation_api.ProcessTransactionBatchRequest{
			Items: []*propagation_api.BatchTransactionItem{
				{Tx: []byte{0x00}},
			},
		}
		resp, err := ps.ProcessTransactionBatch(ctx, req)

		require.Nil(t, resp)
		require.Error(t, err)

		st, ok := status.FromError(err)
		require.True(t, ok)
		assert.Equal(t, codes.Unavailable, st.Code())
		assert.Contains(t, st.Message(), "server at capacity")
	})
}

func TestProcessTransactionBatch_BatchConcurrencyLimit(t *testing.T) {
	tracing.SetupMockTracer()
	initPrometheusMetrics()

	t.Run("limits concurrent tx-processing goroutines", func(t *testing.T) {
		ctx := context.Background()
		validatorInstance, utxoStore := setupRealValidator(t, ctx)

		tSettings := test.CreateBaseTestSettings(t)
		txStore, _ := null.New(ulogger.TestLogger{})

		// Concurrency limit of 1 — only one goroutine at a time
		ps := &PropagationServer{
			logger:          ulogger.TestLogger{},
			settings:        tSettings,
			txStore:         txStore,
			validator:       validatorInstance,
			batchWorkerPool: make(chan struct{}, 1),
		}

		// Create transactions
		txs := transactions.CreateTestTransactionChainWithCount(t, 4)
		_, _, err := utxoStore.SpendAndCreate(ctx, txs[0], 1, utxo.WithCreateOnly())
		require.NoError(t, err)

		// Process a batch — should succeed even with concurrency limit of 1
		req := &propagation_api.ProcessTransactionBatchRequest{
			Items: []*propagation_api.BatchTransactionItem{
				{Tx: txs[1].ExtendedBytes()},
				{Tx: txs[2].ExtendedBytes()},
			},
		}
		resp, err := ps.ProcessTransactionBatch(ctx, req)

		require.NoError(t, err)
		require.NotNil(t, resp)
		assert.Len(t, resp.Errors, 2)
	})

	t.Run("no limit when pool is nil", func(t *testing.T) {
		ctx := context.Background()
		validatorInstance, utxoStore := setupRealValidator(t, ctx)

		tSettings := test.CreateBaseTestSettings(t)
		txStore, _ := null.New(ulogger.TestLogger{})

		ps := &PropagationServer{
			logger:          ulogger.TestLogger{},
			settings:        tSettings,
			txStore:         txStore,
			validator:       validatorInstance,
			batchWorkerPool: nil, // disabled
		}

		txs := transactions.CreateTestTransactionChainWithCount(t, 4)
		_, _, err := utxoStore.SpendAndCreate(ctx, txs[0], 1, utxo.WithCreateOnly())
		require.NoError(t, err)

		req := &propagation_api.ProcessTransactionBatchRequest{
			Items: []*propagation_api.BatchTransactionItem{
				{Tx: txs[1].ExtendedBytes()},
				{Tx: txs[2].ExtendedBytes()},
			},
		}
		resp, err := ps.ProcessTransactionBatch(ctx, req)

		require.NoError(t, err)
		require.NotNil(t, resp)
		assert.Len(t, resp.Errors, 2)
	})
}

// TestPropagationServer_Start_FSMContextCancellation verifies graceful shutdown
// handling when the context is cancelled during the FSM wait. The error must be
// returned (not swallowed) and must be a context error so the service manager
// can distinguish it from a real failure.
func TestPropagationServer_Start_FSMContextCancellation(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.Propagation.GRPCListenAddress = ""
	tSettings.Propagation.HTTPListenAddress = ""
	tSettings.Propagation.IPv6Addresses = ""

	mockBlockchainClient := &blockchain.Mock{}
	mockBlockchainClient.On("WaitUntilFSMTransitionFromIdleState", mock.Anything).Return(context.Canceled)

	ps := New(logger, tSettings, nil, nil, mockBlockchainClient, nil, nil)

	readyCh := make(chan struct{})
	err := ps.Start(ctx, readyCh)

	require.Error(t, err)
	require.True(t, errors.IsContextError(err), "expected context error, got %v", err)
	mockBlockchainClient.AssertExpectations(t)
}

// TestProcessTransaction_RefusedWhileSyncing pins issue 2003 on propagation:
// in CATCHINGBLOCKS a transaction is refused with 503 and the UTXO store never
// sees it, while RUNNING and a cached IDLE both accept it. IDLE accepts because
// it is what a healthy node at the tip reads while the blockchain service
// restarts.
func TestProcessTransaction_RefusedWhileSyncing(t *testing.T) {
	tracing.SetupMockTracer()
	initPrometheusMetrics()

	for _, tt := range []struct {
		state   blockchain.FSMStateType
		refuses bool
	}{
		{blockchain.FSMStateCATCHINGBLOCKS, true},
		{blockchain.FSMStateRUNNING, false},
		{blockchain.FSMStateIDLE, false},
	} {
		t.Run(tt.state.String(), func(t *testing.T) {
			ctx := context.Background()

			validatorInstance, utxoStore := setupRealValidator(t, ctx)

			state := tt.state
			blockchainClient := &blockchain.Mock{}
			blockchainClient.On("GetFSMCurrentState", mock.Anything).Return(&state, nil)

			txStore, err := null.New(ulogger.TestLogger{})
			require.NoError(t, err)

			ps := &PropagationServer{
				logger:        ulogger.TestLogger{},
				settings:      test.CreateBaseTestSettings(t),
				validator:     validatorInstance,
				txStore:       txStore,
				unminedTxGate: blockchain.NewUnminedTxGate(ulogger.TestLogger{}, blockchainClient, nil, blockchain.UnminedTxRoutePropagation),
			}

			txs := transactions.CreateTestTransactionChainWithCount(t, 3)
			_, _, err = utxoStore.SpendAndCreate(ctx, txs[0], 1, utxo.WithCreateOnly())
			require.NoError(t, err)

			refusedBefore := ps.unminedTxGate.RefusedTotal()

			_, err = ps.processTransaction(ctx, &propagation_api.ProcessTransactionRequest{Tx: txs[1].ExtendedBytes()})

			_, getErr := utxoStore.Get(ctx, txs[1].TxIDChainHash())

			if tt.refuses {
				require.ErrorIs(t, err, errors.ErrServiceUnavailable)
				require.Equal(t, http.StatusServiceUnavailable, httpStatusForTxError(err))
				require.ErrorIs(t, getErr, errors.ErrTxNotFound, "a refused tx must not reach the UTXO store")
				require.InDelta(t, refusedBefore+1, ps.unminedTxGate.RefusedTotal(), 0)

				return
			}

			require.NoError(t, err)
			require.NoError(t, getErr, "an accepted tx is in the UTXO store")
			require.InDelta(t, refusedBefore, ps.unminedTxGate.RefusedTotal(), 0)
		})
	}
}

// errorCountingLogger counts ERROR-level lines, so a test can assert that a
// path logs, or does not log, at that level.
type errorCountingLogger struct {
	ulogger.TestLogger
	errorLines atomic.Int32
}

func (l *errorCountingLogger) Errorf(_ string, _ ...interface{}) {
	l.errorLines.Add(1)
}

func (l *errorCountingLogger) WithTraceContext(_ context.Context) ulogger.Logger {
	return l
}

// newGatedPropagationServer returns a server whose gate reads the given FSM
// state and whose validator rejects every transaction it reaches as invalid.
func newGatedPropagationServer(t *testing.T, state blockchain.FSMStateType, logger ulogger.Logger) *PropagationServer {
	t.Helper()

	blockchainClient := &blockchain.Mock{}
	blockchainClient.On("GetFSMCurrentState", mock.Anything).Return(&state, nil)

	txStore, err := null.New(ulogger.TestLogger{})
	require.NoError(t, err)

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.Propagation.GRPCListenAddress = ""
	tSettings.Propagation.HTTPListenAddress = ""

	return &PropagationServer{
		logger:        logger,
		settings:      tSettings,
		validator:     &orderedErrValidator{},
		txStore:       txStore,
		unminedTxGate: blockchain.NewUnminedTxGate(ulogger.TestLogger{}, blockchainClient, nil, blockchain.UnminedTxRoutePropagation),
	}
}

// TestHandleMultipleTx_RefusedWhileSyncing pins the /txs status for issue
// 2003: a batch the gate refuses answers 503, the retry-later signal, and not
// the 500 that other server faults force. In RUNNING the same batch reaches the
// validator, so the status is the validator's 400.
func TestHandleMultipleTx_RefusedWhileSyncing(t *testing.T) {
	tracing.SetupMockTracer()
	initPrometheusMetrics()

	txs := transactions.CreateTestTransactionChainWithCount(t, 4)

	body := make([]byte, 0, 1024)
	for _, tx := range txs[1:] {
		body = append(body, tx.ExtendedBytes()...)
	}

	for _, tt := range []struct {
		state      blockchain.FSMStateType
		wantStatus int
	}{
		{blockchain.FSMStateCATCHINGBLOCKS, http.StatusServiceUnavailable},
		{blockchain.FSMStateRUNNING, http.StatusBadRequest},
	} {
		t.Run(tt.state.String(), func(t *testing.T) {
			ps := newGatedPropagationServer(t, tt.state, ulogger.TestLogger{})

			refusedBefore := ps.unminedTxGate.RefusedTotal()

			req := httptest.NewRequest(http.MethodPost, "/txs", bytes.NewReader(body))
			rec := httptest.NewRecorder()
			c := echo.New().NewContext(req, rec)
			c.SetPath("/txs")

			require.NoError(t, ps.handleMultipleTx(t.Context())(c))
			require.Equal(t, tt.wantStatus, rec.Code, "body=%q", rec.Body.String())

			wantRefused := refusedBefore
			if tt.state == blockchain.FSMStateCATCHINGBLOCKS {
				wantRefused += float64(len(txs) - 1)
			}

			require.InDelta(t, wantRefused, ps.unminedTxGate.RefusedTotal(), 0)
		})
	}
}

// The gRPC and UDP intakes write no ERROR line for a syncing refusal or a plain
// missing parent, which have their own bounded lines; real failures, a node
// fault under a missing parent included, still write theirs.
func TestProcessTransactionGRPC_SyncRefusalNotLoggedPerTx(t *testing.T) {
	tracing.SetupMockTracer()
	initPrometheusMetrics()

	txs := transactions.CreateTestTransactionChainWithCount(t, 4)

	items := make([]*propagation_api.BatchTransactionItem, 0, len(txs)-1)
	for _, tx := range txs[1:] {
		items = append(items, &propagation_api.BatchTransactionItem{Tx: tx.ExtendedBytes()})
	}

	for _, tt := range []struct {
		name       string
		state      blockchain.FSMStateType
		validator  validator.Interface // nil keeps the gated server's invalid-tx validator
		wantCode   errors.ERR
		wantErrors int32
		// wantUDPErrors counts ProcessTransaction's line and the UDP worker's own,
		// which skips a repeat of a line ProcessTransaction already wrote.
		wantUDPErrors int32
	}{
		{"syncing", blockchain.FSMStateCATCHINGBLOCKS, nil, errors.ERR_SERVICE_UNAVAILABLE, 0, 0},
		// One line from ProcessTransaction plus one per batch item.
		{"invalid", blockchain.FSMStateRUNNING, nil, errors.ERR_TX_INVALID, int32(1 + len(items)), 2},
		// Missing parents go to the bounded line instead.
		{"missing parent", blockchain.FSMStateRUNNING, NewMockValidatorForTxTest(errors.NewTxMissingParentError("parent not in utxo store")), errors.ERR_TX_MISSING_PARENT, 0, 0},
		// Unless a DAH-grace fault rides under it: that is the node's, and keeps its ERROR line.
		{"missing parent over a storage fault", blockchain.FSMStateRUNNING, NewMockValidatorForTxTest(errors.NewTxMissingParentError("DAH grace undecided", errors.NewStorageError("meta read failed"))), errors.ERR_TX_MISSING_PARENT, int32(1 + len(items)), 1},
		{"missing parent over a service fault", blockchain.FSMStateRUNNING, NewMockValidatorForTxTest(errors.NewTxMissingParentError("DAH grace undecided", errors.NewServiceUnavailableError("blockchain unavailable"))), errors.ERR_TX_MISSING_PARENT, int32(1 + len(items)), 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			logger := &errorCountingLogger{}
			ps := newGatedPropagationServer(t, tt.state, logger)

			if tt.validator != nil {
				ps.validator = tt.validator
			}

			_, err := ps.ProcessTransaction(t.Context(), &propagation_api.ProcessTransactionRequest{Tx: txs[1].ExtendedBytes()})
			require.Error(t, err)
			// The UDP listener keys its own skip on this, through the gRPC wrapping.
			require.True(t, errors.Is(err, errors.New(tt.wantCode, "")), "gRPC error must keep code %s: %v", tt.wantCode, err)

			resp, err := ps.ProcessTransactionBatch(t.Context(), &propagation_api.ProcessTransactionBatchRequest{Items: items})
			require.NoError(t, err)
			require.Len(t, resp.Errors, len(items))

			for idx, txErr := range resp.Errors {
				require.NotNil(t, txErr, "item %d", idx)
				require.Equal(t, tt.wantCode, txErr.Code, "item %d", idx)
			}

			require.Equal(t, tt.wantErrors, logger.errorLines.Load())

			logger.errorLines.Store(0)
			ps.processUDPTransaction(t.Context(), txs[1].ExtendedBytes())
			require.Equal(t, tt.wantUDPErrors, logger.errorLines.Load(), "UDP worker")
		})
	}
}

// datagramParser is the least PropagationServer parseDatagram runs on.
func datagramParser() *PropagationServer {
	return &PropagationServer{logger: ulogger.TestLogger{}}
}

// datagramHeader is a 24-byte wire header for command cmd declaring a payload of
// length bytes, with no payload after it.
func datagramHeader(cmd string, length uint32) []byte {
	hdr := make([]byte, wire.MessageHeaderSize)
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(wire.MainNet))
	copy(hdr[4:16], cmd)
	binary.LittleEndian.PutUint32(hdr[16:20], length)

	return hdr
}

// go-wire's buffered read allocates the length a header declares before it reads
// a byte of payload, capped only by the message type's limit, which the legacy
// service raises to 4 GB in an all-in-one process. A datagram is at most
// maxDatagramSize bytes and is already in memory, so a declared length above what
// it carries is refused before go-wire sees it. The error is the pre-check's, not
// go-wire's, which proves the allocating read never ran.
func TestParseDatagram_ADeclaredLengthAboveTheDatagramIsRefused(t *testing.T) {
	for _, tc := range []struct {
		name   string
		length uint32
	}{
		{name: "30 MB in a 24-byte datagram", length: 30_000_000},
		{name: "one byte more than carried", length: 1},
		{name: "the extended-format marker", length: 0xffffffff},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := datagramParser().parseDatagram(datagramHeader(wire.CmdExtendedTx, tc.length))
			require.Error(t, err)
			require.True(t, errors.Is(err, errors.ErrInvalidArgument), "want the pre-check's error, got %v", err)
		})
	}
}

func TestParseDatagram_AShortDatagramIsRefused(t *testing.T) {
	_, _, err := datagramParser().parseDatagram(make([]byte, wire.MessageHeaderSize-1))
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.ErrInvalidArgument), "want the pre-check's error, got %v", err)
}

func TestParseDatagram_AnExtendedTransactionDecodes(t *testing.T) {
	tx := wire.NewMsgExtendedTx(1)
	tx.AddTxIn(wire.NewExtendedTxIn(wire.NewOutPoint(&chainhash.Hash{0x01}, 0), []byte{0x51}, 1000, []byte{0x51}))
	tx.AddTxOut(wire.NewTxOut(900, []byte{0x51}))

	var buf bytes.Buffer
	require.NoError(t, wire.WriteMessage(&buf, tx, wire.ProtocolVersion, wire.MainNet))
	require.LessOrEqual(t, buf.Len(), maxDatagramSize)

	msg, _, err := datagramParser().parseDatagram(buf.Bytes())
	require.NoError(t, err)

	got, ok := msg.(*wire.MsgExtendedTx)
	require.True(t, ok, "want *wire.MsgExtendedTx, got %T", msg)
	require.Equal(t, tx.TxHash(), got.TxHash())
}

// New must hand its settings to the unmined transaction gate, or the checkpoint
// rule is off on this intake.
func TestNew_UnminedTxGateTakesSettings(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	params := *tSettings.ChainCfgParams
	params.Checkpoints = []chaincfg.Checkpoint{{Height: 100}}
	tSettings.ChainCfgParams = &params
	tSettings.UtxoStore.UtxoStore = &url.URL{Scheme: "utxoset", Host: "localhost"}

	// The gate starts its first height read when it is built.
	client := &blockchain.Mock{}
	client.On("GetBestBlockHeader", mock.Anything).Return(nil, nil, errors.NewServiceError("blockchain down")).Maybe()

	ps := New(ulogger.TestLogger{}, tSettings, nil, nil, client, nil, nil)
	require.Equal(t, uint32(100), ps.unminedTxGate.CheckpointHeight())
}
