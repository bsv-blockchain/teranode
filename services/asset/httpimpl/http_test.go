package httpimpl

import (
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/asset/repository"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/labstack/echo/v4"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// MockRepository is a mock implementation of repository.Interface
type MockRepository struct {
	mock.Mock
}

func TestShouldSkipGzipForLargeBinaryAssetResponse(t *testing.T) {
	const hash = "0000000000000000000000000000000000000000000000000000000000000001"

	tests := []struct {
		name   string
		method string
		target string
		route  string
		want   bool
	}{
		{
			name:   "raw subtree binary",
			method: http.MethodGet,
			target: "/api/v1/subtree/" + hash,
			route:  "/api/v1/subtree/:hash",
			want:   true,
		},
		{
			name:   "subtree hex remains compressible",
			method: http.MethodGet,
			target: "/api/v1/subtree/" + hash + "/hex",
			route:  "/api/v1/subtree/:hash/hex",
			want:   false,
		},
		{
			name:   "subtree json remains compressible",
			method: http.MethodGet,
			target: "/api/v1/subtree/" + hash + "/json",
			route:  "/api/v1/subtree/:hash/json",
			want:   false,
		},
		{
			name:   "subtree data binary",
			method: http.MethodGet,
			target: "/api/v1/subtree_data/" + hash,
			route:  "/api/v1/subtree_data/:hash",
			want:   true,
		},
		{
			name:   "subtree transactions binary",
			method: http.MethodPost,
			target: "/api/v1/subtree/" + hash + "/txs",
			route:  "/api/v1/subtree/:hash/txs",
			want:   true,
		},
		{
			name:   "subtree transactions json remains compressible",
			method: http.MethodGet,
			target: "/api/v1/subtree/" + hash + "/txs/json",
			route:  "/api/v1/subtree/:hash/txs/json",
			want:   false,
		},
		{
			name:   "block subtrees json remains compressible",
			method: http.MethodGet,
			target: "/api/v1/block/" + hash + "/subtrees/json",
			route:  "/api/v1/block/:hash/subtrees/json",
			want:   false,
		},
		{
			name:   "falls back to request path before route is set",
			method: http.MethodGet,
			target: "/api/v1/subtree/" + hash,
			want:   true,
		},
	}

	e := echo.New()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(tt.method, tt.target, nil)
			c := e.NewContext(req, httptest.NewRecorder())
			c.SetPath(tt.route)

			require.Equal(t, tt.want, shouldSkipGzipForLargeBinaryAssetResponse(c))
		})
	}
}

// Health mocks the Health method
func (m *MockRepository) Health(ctx context.Context, checkLiveness bool) (int, string, error) {
	args := m.Called(ctx, checkLiveness)
	return args.Int(0), args.String(1), args.Error(2)
}

// BlockchainClient mocks the BlockchainClient method
func (m *MockRepository) BlockchainClient() blockchain.ClientI {
	args := m.Called()
	return args.Get(0).(blockchain.ClientI)
}

// TestNew tests the New function
func TestNew(t *testing.T) {
	t.Run("Without dashboard", func(t *testing.T) {
		// Create a test logger
		logger := ulogger.TestLogger{}

		// Create test settings
		testSettings := &settings.Settings{
			Asset: settings.AssetSettings{
				APIPrefix:         "/api/v1",
				EchoDebug:         true,
				SignHTTPResponses: false,
			},
			Dashboard: settings.DashboardSettings{
				Enabled: false,
			},
			SecurityLevelHTTP: 0, // HTTP mode
		}

		// Create a mock repository
		mockRepo := new(MockRepository)
		mockBlockchainClient := &blockchain.Mock{}
		mockRepo.On("BlockchainClient").Return(mockBlockchainClient)
		mockRepo.On("Health", mock.Anything, false).Return(http.StatusOK, "OK", nil)

		// Create a repository wrapper with our mock
		repoWrapper := &repository.Repository{}

		// Call the function to be tested
		httpServer, err := New(logger, testSettings, repoWrapper, nil)

		// Assert that the HTTP server was created successfully
		assert.NoError(t, err)
		assert.NotNil(t, httpServer)
		assert.Equal(t, logger, httpServer.logger)
		assert.Equal(t, testSettings, httpServer.settings)
		assert.NotNil(t, httpServer.e)
		assert.False(t, httpServer.startTime.IsZero())
		assert.Nil(t, httpServer.privKey)
	})

	t.Run("With dashboard enabled", func(t *testing.T) {
		// Create a test logger
		logger := ulogger.TestLogger{}

		// Create test settings with dashboard enabled and RPC auth configured
		testSettings := &settings.Settings{
			Asset: settings.AssetSettings{
				APIPrefix:         "/api/v1",
				EchoDebug:         true,
				SignHTTPResponses: false,
			},
			Dashboard: settings.DashboardSettings{
				Enabled: true,
			},
			RPC: settings.RPCSettings{
				RPCUser: "bitcoin",
				RPCPass: "bitcoin",
			},
			SecurityLevelHTTP: 0, // HTTP mode
		}

		// Create a mock repository
		mockRepo := new(MockRepository)
		mockBlockchainClient := &blockchain.Mock{}
		mockRepo.On("BlockchainClient").Return(mockBlockchainClient)
		mockRepo.On("Health", mock.Anything, false).Return(http.StatusOK, "OK", nil)

		// Create a repository wrapper with our mock
		repoWrapper := &repository.Repository{}

		// Call the function to be tested
		httpServer, err := New(logger, testSettings, repoWrapper, nil)

		// Assert that the HTTP server was created successfully
		assert.NoError(t, err)
		assert.NotNil(t, httpServer)

		// Test dashboard authentication endpoints
		e := httpServer.e

		// First test OPTIONS request to check CORS headers
		optionsReq := httptest.NewRequest(http.MethodOptions, "/api/auth/check", nil)
		optionsReq.Header.Set("Origin", "http://localhost:8090")
		optionsReq.Header.Set("Access-Control-Request-Method", "GET")
		optionsReq.Header.Set("Access-Control-Request-Headers", "Authorization")

		optionsRec := httptest.NewRecorder()

		e.ServeHTTP(optionsRec, optionsReq)

		// Test CORS headers. With no asset_corsAllowOrigins configured the
		// origin is still reflected, but credentials are refused: reflecting an
		// arbitrary origin and allowing credentials is what exposed the admin
		// routes on this listener to a hostile same-site origin. See
		// TestAssetCORSConfig_ExplicitAllowlistIsStrict for the credentialed case.
		corsHeaders := optionsRec.Header()
		assert.Equal(t, "http://localhost:8090", corsHeaders.Get("Access-Control-Allow-Origin"))
		assert.Empty(t, corsHeaders.Get("Access-Control-Allow-Credentials"))
		assert.Contains(t, corsHeaders.Get("Access-Control-Allow-Methods"), "GET")
		assert.Contains(t, corsHeaders.Get("Access-Control-Allow-Headers"), "Authorization")

		// Now test authentication endpoint without credentials
		req := httptest.NewRequest(http.MethodGet, "/api/auth/check", nil)
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, req)
		assert.Equal(t, http.StatusUnauthorized, rec.Code) // Should return 401 when not authenticated
	})
}

// TestGetBlockByHeightRouteRegistered verifies that http.go actually wires the
// GetBlockByHeight handler up to routes under the API prefix (binary, hex, and
// json variants), mirroring the by-hash triplet. GetBlockByHeight itself already
// has thorough handler-level tests in GetBlock_test.go; this test exists to catch
// the case where the handler exists but is never registered on the router.
func TestGetBlockByHeightRouteRegistered(t *testing.T) {
	logger := ulogger.TestLogger{}

	testSettings := &settings.Settings{
		Asset: settings.AssetSettings{
			APIPrefix: "/api/v1",
		},
		Dashboard: settings.DashboardSettings{
			Enabled: false,
		},
		SecurityLevelHTTP: 0, // HTTP mode
	}

	mockBlockchainClient := &blockchain.Mock{}
	mockBlockchainClient.On("GetBlockByHeight", mock.Anything, uint32(0)).Return(testBlock, nil)
	// GetBlockByHeight(JSON) also looks up height+1 for the "nextblock" field.
	mockBlockchainClient.On("GetBlockByHeight", mock.Anything, uint32(1)).Return(nil, errors.ErrNotFound)

	repo, err := repository.NewRepository(logger, testSettings, nil, nil, mockBlockchainClient, nil, nil, nil, nil, nil)
	require.NoError(t, err)

	httpServer, err := New(logger, testSettings, repo, nil)
	require.NoError(t, err)
	require.NotNil(t, httpServer)

	e := httpServer.e

	t.Run("binary", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/block/height/0", nil)
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, req)

		require.Equal(t, http.StatusOK, rec.Code)
		assert.Equal(t, "application/octet-stream", rec.Header().Get("Content-Type"))
		assert.Equal(t, testBlockBytes, rec.Body.Bytes())
	})

	t.Run("hex", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/block/height/0/hex", nil)
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, req)

		require.Equal(t, http.StatusOK, rec.Code)
		assert.Equal(t, hex.EncodeToString(testBlockBytes), rec.Body.String())
	})

	t.Run("json", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/block/height/0/json", nil)
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, req)

		require.Equal(t, http.StatusOK, rec.Code)
		assert.Equal(t, "application/json", rec.Header().Get("Content-Type"))
	})
}

// TestNew_PeerAuthBodyCapTracksBatchSize — http.go must wire the peer-auth
// verifier's signed-body cap to subtreevalidation_missingTransactionsBatchSize
// via resolveMaxSignedBodyBytes, not construct it with the package default.
// Reverting that wiring back to a plain newPeerAuthVerifier(...) call leaves
// every other test in this package green, since none of them raise the batch
// size, so this exercises the actual New()/peerAuth construction path.
func TestNew_PeerAuthBodyCapTracksBatchSize(t *testing.T) {
	logger := ulogger.TestLogger{}

	const batchSize = 65536 // 65536*32 = 2MiB, above the 1MiB default floor

	testSettings := &settings.Settings{
		Asset: settings.AssetSettings{
			APIPrefix: "/api/v1",
		},
		SubtreeValidation: settings.SubtreeValidationSettings{
			MissingTransactionsBatchSize: batchSize,
		},
		Dashboard:         settings.DashboardSettings{Enabled: false},
		SecurityLevelHTTP: 0,
	}

	repo, err := repository.NewRepository(logger, testSettings, nil, nil, nil, nil, nil, nil, &registryStubP2PClient{}, nil)
	require.NoError(t, err)

	httpServer, err := New(logger, testSettings, repo, nil)
	require.NoError(t, err)
	require.NotNil(t, httpServer)

	require.NotNil(t, httpServer.peerAuth, "a non-nil P2P client must produce a peer-auth verifier")
	require.Equal(t, resolveMaxSignedBodyBytes(batchSize), httpServer.peerAuth.maxSignedBodyBytes,
		"New() must resolve the signed-body cap from subtreevalidation_missingTransactionsBatchSize, not the package default")
	require.Greater(t, httpServer.peerAuth.maxSignedBodyBytes, int64(defaultMaxSignedBodyBytes),
		"a raised batch size must actually grow the cap past the default floor")
}

// TestNewWithSigningEnabled tests the New function with response signing enabled
func TestNewWithSigningEnabled(t *testing.T) {
	// Create a test logger
	logger := ulogger.TestLogger{}

	// Generate a test Ed25519 key pair
	_, privKey, _ := ed25519.GenerateKey(nil)
	privKeyHex := hex.EncodeToString(privKey)

	// Create test settings with signing enabled
	testSettings := &settings.Settings{
		Asset: settings.AssetSettings{
			APIPrefix:         "/api/v1",
			EchoDebug:         true,
			SignHTTPResponses: true,
		},
		P2P: settings.P2PSettings{
			PrivateKey: privKeyHex,
		},
		Dashboard: settings.DashboardSettings{
			Enabled: false,
		},
		SecurityLevelHTTP: 0, // HTTP mode
	}

	// Create a mock repository
	mockRepo := new(MockRepository)
	mockBlockchainClient := &blockchain.Mock{}
	mockRepo.On("BlockchainClient").Return(mockBlockchainClient)
	mockRepo.On("Health", mock.Anything, false).Return(http.StatusOK, "OK", nil)

	// Create a repository wrapper with our mock
	repoWrapper := &repository.Repository{}

	// Call the function to be tested
	httpServer, err := New(logger, testSettings, repoWrapper, nil)

	// Assert that the HTTP server was created successfully
	assert.NoError(t, err)
	assert.NotNil(t, httpServer)
	assert.NotNil(t, httpServer.privKey)
}

// TestAdaptStdHandler tests the AdaptStdHandler function
func TestAdaptStdHandler(t *testing.T) {
	// Create a test handler
	handlerCalled := false
	testHandler := func(w http.ResponseWriter, r *http.Request) {
		handlerCalled = true

		w.WriteHeader(http.StatusOK)
		n, err := w.Write([]byte("Test response"))
		assert.NoError(t, err)
		assert.Equal(t, 13, n)
	}

	// Adapt the handler
	adaptedHandler := AdaptStdHandler(testHandler)

	// Create a test Echo context
	e := echo.New()
	req := httptest.NewRequest(http.MethodGet, "/test", nil)
	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)

	// Call the adapted handler
	err := adaptedHandler(c)

	// Assert that the handler was called and returned the expected response
	assert.NoError(t, err)
	assert.True(t, handlerCalled)
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "Test response", rec.Body.String())
}

// TestSign tests the Sign function
func TestSign(t *testing.T) {
	// Generate a test Ed25519 key pair
	pubKey, privKey, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)

	// Convert to libp2p key
	privLibp2pKey, err := crypto.UnmarshalEd25519PrivateKey(privKey)
	require.NoError(t, err)

	// Create a test HTTP server with the private key
	httpServer := &HTTP{
		logger:    ulogger.TestLogger{},
		privKey:   privLibp2pKey,
		startTime: time.Now(),
	}

	// Create a test Echo response
	e := echo.New()
	req := httptest.NewRequest(http.MethodGet, "/test", nil)
	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)

	// Test data to sign
	testData := []byte("test data to sign")

	// Call the Sign function
	err = httpServer.Sign(c.Response(), testData)
	assert.NoError(t, err)

	// Get the signature from the response header
	signature := rec.Header().Get("X-Signature")
	assert.NotEmpty(t, signature)

	// Decode the signature
	signatureBytes, err := hex.DecodeString(signature)
	require.NoError(t, err)

	// Verify the signature
	assert.True(t, ed25519.Verify(pubKey, testData, signatureBytes))
}

// TestAccessLogMiddleware tests the accessLogMiddleware function
// TestNew_TrustedProxyCIDRsFailsClosed — the M2 fail-closed semantics: when
// asset_trustedProxyCIDRs is non-empty but no valid CIDRs are parsed, New()
// must return an error rather than silently falling back to "trust loopback +
// RFC1918". Mixed valid/invalid input also fails because partial application
// almost always indicates a typo.
func TestNew_TrustedProxyCIDRsFailsClosed(t *testing.T) {
	mkSettings := func(cidrs string) *settings.Settings {
		return &settings.Settings{
			Asset: settings.AssetSettings{
				APIPrefix:         "/api/v1",
				TrustedProxyCIDRs: cidrs,
			},
			Dashboard:         settings.DashboardSettings{Enabled: false},
			SecurityLevelHTTP: 0,
		}
	}

	mkRepo := func() *repository.Repository {
		repo := new(MockRepository)
		repo.On("BlockchainClient").Return(&blockchain.Mock{})
		repo.On("Health", mock.Anything, false).Return(http.StatusOK, "OK", nil)
		return &repository.Repository{}
	}

	t.Run("all entries invalid → error", func(t *testing.T) {
		_, err := New(ulogger.TestLogger{}, mkSettings("not-a-cidr|also-not-a-cidr"), mkRepo(), nil)
		require.Error(t, err, "all-invalid CIDR list must fail New()")
		require.Contains(t, err.Error(), "asset_trustedProxyCIDRs",
			"error must name the offending setting so operators know what to fix")
	})

	t.Run("mixed valid + invalid → error", func(t *testing.T) {
		_, err := New(ulogger.TestLogger{}, mkSettings("10.0.0.0/8|not-a-cidr"), mkRepo(), nil)
		require.Error(t, err, "mixed valid/invalid CIDR list must fail New() rather than silently applying only the valid subset")
	})

	t.Run("all entries valid → no error", func(t *testing.T) {
		srv, err := New(ulogger.TestLogger{}, mkSettings("10.0.0.0/8|192.168.0.0/16"), mkRepo(), nil)
		require.NoError(t, err)
		require.NotNil(t, srv)
	})

	t.Run("empty setting → no error (uses Echo defaults)", func(t *testing.T) {
		srv, err := New(ulogger.TestLogger{}, mkSettings(""), mkRepo(), nil)
		require.NoError(t, err)
		require.NotNil(t, srv)
	})
}

// TestNew_TrustedProxyCIDRsCoverScheme pins that asset_trustedProxyCIDRs decides
// whose X-Forwarded-Proto counts, not only whose X-Forwarded-For. Since echo
// v4.16.0 Context.Scheme uses Echo#SchemeExtractor, which is separate from
// Echo#IPExtractor; without it a TLS-terminating proxy on a public address gets
// a ws:// dashboard WebSocket URL, which the browser blocks on an HTTPS page.
// The trusted peer is public on purpose: echo's default checker already trusts
// private and loopback peers, so only a public one tells the two apart.
func TestNew_TrustedProxyCIDRsCoverScheme(t *testing.T) {
	tSettings := &settings.Settings{
		Asset: settings.AssetSettings{
			APIPrefix:         "/api/v1",
			TrustedProxyCIDRs: "203.0.113.0/24",
		},
		Dashboard: settings.DashboardSettings{
			Enabled:       true,
			WebSocketPath: "/connection/websocket",
		},
		SecurityLevelHTTP: 0,
	}

	srv, err := New(ulogger.TestLogger{}, tSettings, &repository.Repository{}, nil)
	require.NoError(t, err)

	tests := []struct {
		name       string
		remoteAddr string
		wantPrefix string
	}{
		{name: "listed public proxy", remoteAddr: "203.0.113.5:443", wantPrefix: "wss://"},
		{name: "unlisted public peer", remoteAddr: "198.51.100.7:443", wantPrefix: "ws://"},
		// A configured list drops echo's blanket private-network trust, for the
		// scheme as for the client IP.
		{name: "unlisted private peer", remoteAddr: "10.0.0.7:443", wantPrefix: "ws://"},
		{name: "loopback peer", remoteAddr: "127.0.0.1:443", wantPrefix: "wss://"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/api/config/websocket", nil)
			req.Host = "node.example.com"
			req.RemoteAddr = tt.remoteAddr
			req.TLS = nil
			req.Header.Set("X-Forwarded-Proto", "https")

			rec := httptest.NewRecorder()
			srv.e.ServeHTTP(rec, req)

			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

			var body struct {
				WebsocketURL string `json:"websocketUrl"`
			}
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
			require.Equal(t, tt.wantPrefix+"node.example.com/connection/websocket", body.WebsocketURL)
		})
	}
}

// captureLogger records Errorf calls so tests can assert on what was logged.
// Other methods are no-ops. Only used by the customHTTPErrorHandler test.
type captureLogger struct {
	ulogger.TestLogger
	mu     sync.Mutex
	errors []string
}

func (l *captureLogger) Errorf(format string, args ...interface{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.errors = append(l.errors, fmt.Sprintf(format, args...))
}

// TestCustomHTTPErrorHandler_DoesNotLogQueryString — H5 fix in the access log
// also has to apply to the error path; query strings on 4xx/5xx are precisely
// the values you don't want in logs (auth tokens in URLs, search terms, etc.).
func TestCustomHTTPErrorHandler_DoesNotLogQueryString(t *testing.T) {
	logger := &captureLogger{}
	handler := customHTTPErrorHandler(logger, &settings.Settings{})

	e := echo.New()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/search?q=SECRET_QUERY_STRING&token=DEADBEEF", nil)
	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)
	c.SetPath("/api/v1/search")

	handler(echo.NewHTTPError(http.StatusBadRequest, "boom"), c)

	require.Len(t, logger.errors, 1)
	logged := logger.errors[0]
	require.NotContains(t, logged, "SECRET_QUERY_STRING",
		"query-string value must not appear in error logs")
	require.NotContains(t, logged, "DEADBEEF",
		"query-string token must not appear in error logs")
	require.NotContains(t, logged, "?",
		"raw RequestURI (path?query) must not be logged; use the route pattern instead")
	require.Contains(t, logged, "/api/v1/search",
		"route pattern (without query) should still be logged for diagnostics")
}

func TestAccessLogMiddleware(t *testing.T) {
	logger := ulogger.TestLogger{}

	mw := accessLogMiddleware(logger)

	e := echo.New()
	req := httptest.NewRequest(http.MethodGet, "/test", nil)
	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)

	testHandler := func(c echo.Context) error {
		return c.String(http.StatusOK, "Test response")
	}

	handler := mw(testHandler)
	err := handler(c)

	assert.NoError(t, err)
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "Test response", rec.Body.String())
}

// TestHTTPInit tests the Init method
func TestHTTPInit(t *testing.T) {
	// Create a test HTTP server
	httpServer := &HTTP{
		logger:    ulogger.TestLogger{},
		startTime: time.Now(),
	}

	// Call the Init method
	err := httpServer.Init(context.Background())

	// Assert that the method returned no error
	assert.NoError(t, err)
}

// TestHTTPStop tests the Stop method
func TestHTTPStop(t *testing.T) {
	// Create a test HTTP server
	httpServer := &HTTP{
		logger:    ulogger.TestLogger{},
		e:         echo.New(),
		startTime: time.Now(),
	}

	// Call the Stop method
	err := httpServer.Stop(context.Background())

	// Assert that the method returned no error
	assert.NoError(t, err)
}

// TestStartHTTPS tests the Start method with HTTPS configuration
func TestStartHTTPS(t *testing.T) {
	// Create a test logger
	logger := ulogger.TestLogger{}

	// Create test settings with HTTPS enabled
	testSettings := &settings.Settings{
		SecurityLevelHTTP: 1, // HTTPS mode
		ServerCertFile:    "test-cert.pem",
		ServerKeyFile:     "test-key.pem",
	}

	// Create a test HTTP server
	httpServer := &HTTP{
		logger:   logger,
		settings: testSettings,
		e:        echo.New(),
	}

	// Create a context that can be canceled
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Call cancel immediately to ensure the server doesn't actually try to start
	cancel()

	// Call the Start method with a test address
	err := httpServer.Start(ctx, "localhost:0")

	// We expect an error since we're not actually starting the server
	// The exact error may vary depending on the implementation
	assert.Error(t, err)
}

// TestStartHTTPSMissingCertFile tests the Start method with HTTPS configuration but missing cert file
func TestStartHTTPSMissingCertFile(t *testing.T) {
	// Create a test logger
	logger := ulogger.TestLogger{}

	// Create test settings with HTTPS enabled but missing cert file
	testSettings := &settings.Settings{
		SecurityLevelHTTP: 1,  // HTTPS mode
		ServerCertFile:    "", // Missing cert file
		ServerKeyFile:     "test-key.pem",
	}

	// Create a test HTTP server
	httpServer := &HTTP{
		logger:   logger,
		settings: testSettings,
		e:        echo.New(),
	}

	// Call the Start method with a test address
	err := httpServer.Start(context.Background(), "localhost:0")

	// Assert that the method returns an error about missing cert file
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "server_certFile is required")
}

// TestStartHTTPSMissingKeyFile tests the Start method with HTTPS configuration but missing key file
func TestStartHTTPSMissingKeyFile(t *testing.T) {
	// Create a test logger
	logger := ulogger.TestLogger{}

	// Create test settings with HTTPS enabled but missing key file
	testSettings := &settings.Settings{
		SecurityLevelHTTP: 1, // HTTPS mode
		ServerCertFile:    "test-cert.pem",
		ServerKeyFile:     "", // Missing key file
	}

	// Create a test HTTP server
	httpServer := &HTTP{
		logger:   logger,
		settings: testSettings,
		e:        echo.New(),
	}

	// Call the Start method with a test address
	err := httpServer.Start(context.Background(), "localhost:0")

	// Assert that the method returns an error about missing key file
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "server_keyFile is required")
}

// TestAddHTTPHandler tests the AddHTTPHandler method
func TestAddHTTPHandler(t *testing.T) {
	// Create a test Echo instance
	e := echo.New()

	// Create a test HTTP server
	httpServer := &HTTP{
		logger:    ulogger.TestLogger{},
		e:         e,
		startTime: time.Now(),
	}

	// Create a test handler
	testHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		n, err := w.Write([]byte("Test response"))
		assert.NoError(t, err)
		assert.Equal(t, 13, n)
	})

	// Call the AddHTTPHandler method
	err := httpServer.AddHTTPHandler("/test", testHandler)

	// Assert that the method returned no error
	assert.NoError(t, err)

	// Test that the handler was added correctly
	req := httptest.NewRequest(http.MethodGet, "/test", nil)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "Test response", rec.Body.String())
}

// TestClientIPWithoutExtractor: an HTTP built without New has no IPExtractor;
// ClientIP must then return the connection peer, never a forwarding header.
func TestClientIPWithoutExtractor(t *testing.T) {
	for name, h := range map[string]*HTTP{"no echo": {}, "echo without extractor": {e: echo.New()}} {
		t.Run(name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			req.RemoteAddr = "10.0.0.5:1111"
			req.Header.Set(echo.HeaderXForwardedFor, "198.51.100.7")
			req.Header.Set(echo.HeaderXRealIP, "198.51.100.8")

			require.Equal(t, "10.0.0.5", h.ClientIP(req))
		})
	}
}
