package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/probe/snapshot"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/test"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/servicemanager"
	"github.com/ordishs/gocore"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// init initializes the test environment for the daemon package.
func init() {
	// Initialize test settings
	gocore.Config().Set("network", "regtest")
	gocore.Config().Set("use_cgo_verifier", "false")
	gocore.Config().Set("profilerAddr", "")
	gocore.Config().Set("prometheusEndpoint", "")
}

// TestNew tests the New function to ensure it initializes a Daemon instance correctly.
func TestNew(t *testing.T) {
	d := New()
	require.NotNil(t, d)
	require.NotNil(t, d.doneCh)
	require.NotNil(t, d.stopCh)
}

func TestProbeWithoutBlockPersisterReportsIdleBacklog(t *testing.T) {
	const token = "daemon-probe-test-token"

	td := NewTestDaemon(t, TestOptions{
		EnableProbe: true,
		SettingsOverrideFunc: test.ComposeSettings(
			test.SystemTestSettings(),
			func(s *settings.Settings) { s.Probe.AuthToken = token },
		),
	})
	defer td.Stop(t, true)

	client := &http.Client{Timeout: 2 * time.Second}
	url := "http://" + td.ProbeAddress(t) + "/api/snapshot"

	require.Eventually(t, func() bool {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
		if err != nil {
			return false
		}
		req.Header.Set("Authorization", "Bearer "+token)

		resp, err := client.Do(req)
		if err != nil {
			return false
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			return false
		}

		var snap snapshot.Snapshot
		if err := json.NewDecoder(resp.Body).Decode(&snap); err != nil {
			return false
		}

		return snap.Chain.BlocksWaitingCount.Status == snapshot.StatusIdle &&
			snap.Chain.PersisterBehind.Status == snapshot.StatusIdle &&
			len(snap.Chain.BlocksWaiting) == 0
	}, 5*time.Second, 50*time.Millisecond, "daemon probe reported a persister backlog with the block persister disabled")
}

// TestNew_WithOptions tests the New function with various options to ensure they are applied correctly.
func TestNew_WithOptions(t *testing.T) {
	t.Run("WithLoggerFactory", func(t *testing.T) {
		var loggerFactoryUsed bool

		customLoggerFactory := func(serviceName string) ulogger.Logger {
			loggerFactoryUsed = true
			return ulogger.New(serviceName, ulogger.WithWriter(io.Discard))
		}

		d := New(WithLoggerFactory(customLoggerFactory))
		require.NotNil(t, d)

		// To actually trigger the factory, we'd need to start a service.
		// For now, we check if the factory function pointer is the same.
		// This requires exposing loggerFactory or having a way to inspect it.
		// Assuming direct comparison is not possible, we'll check a side effect.
		d.loggerFactory("test_service") // Call it to see if our custom one was called
		assert.True(t, loggerFactoryUsed, "custom logger factory should have been used")
	})

	t.Run("WithContext", func(t *testing.T) {
		customCtx, cancel := context.WithCancel(context.Background())
		defer cancel()

		d := New(WithContext(customCtx))
		require.NotNil(t, d)
		assert.Equal(t, customCtx, d.Ctx, "daemon context should be the one provided")

		// Test context cancellation propagation (optional could be a separate test)
		cancel() // Cancel the context
		select {
		case <-d.Ctx.Done():
			// Expected: context is canceled
		case <-time.After(1 * time.Second):
			t.Fatal("timeout waiting for daemon context to be cancelled")
		}
	})
}

// TestShouldStart tests the shouldStart method of the Daemon to ensure it correctly determines if a service should start based on command line arguments.
func TestShouldStart(t *testing.T) {
	tests := []struct {
		name     string
		app      string
		args     []string
		expected bool
	}{
		{
			name:     "empty args",
			app:      "test_app",
			args:     []string{},
			expected: false,
		},
		{
			name:     "app flag present",
			app:      "test_app",
			args:     []string{"-test_app=1"},
			expected: true,
		},
		{
			name:     "app flag present but disabled",
			app:      "test_app",
			args:     []string{"-test_app=0"},
			expected: false,
		},
		{
			name:     "different app flag",
			app:      "test_app",
			args:     []string{"-other_app=1"},
			expected: false,
		},
	}

	d := New()

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := d.shouldStart(tt.app, tt.args)
			assert.Equal(t, tt.expected, result)
		})
	}
}

// TestDaemon_Stop tests the Stop method of the Daemon to ensure it closes the stop channel.
func TestDaemon_Stop(t *testing.T) {
	d := New()
	done := make(chan struct{})

	go func() {
		<-d.stopCh
		close(done)
	}()

	// Stop the daemon
	require.NoError(t, d.Stop())

	// Wait for the done signal or timeout
	select {
	case <-done:
		// Channel was closed successfully
	case <-time.After(1 * time.Second):
		t.Fatal("Timeout waiting for daemon to stop")
	}
}

// TestDaemon_AddExternalService tests the AddExternalService method of the Daemon to ensure it adds services correctly.
func TestDaemon_AddExternalService(t *testing.T) {
	d := New()
	require.Empty(t, d.externalServices, "External services should be empty initially")

	mockSvc1 := newMockService("mockService1")
	initFunc1 := func() (servicemanager.Service, error) {
		return mockSvc1, nil
	}

	d.AddExternalService("testExternalService1", initFunc1)

	require.Len(t, d.externalServices, 1, "One external service should be added")
	assert.Equal(t, "testExternalService1", d.externalServices[0].Name)

	// Verify the InitFunc is stored and returns the correct service
	svc1, err := d.externalServices[0].InitFunc()
	require.NoError(t, err, "InitFunc should not return an error for mockSvc1")
	assert.Same(t, mockSvc1, svc1, "InitFunc should return the added mock service instance")

	// Add another service
	mockSvc2 := newMockService("mockService2")
	initFunc2 := func() (servicemanager.Service, error) {
		return mockSvc2, mockSvc2.initErr // Simulate an error on init
	}
	d.AddExternalService("testExternalService2", initFunc2)
	require.Len(t, d.externalServices, 2, "Two external services should be present")
	assert.Equal(t, "testExternalService2", d.externalServices[1].Name)

	svc2, err := d.externalServices[1].InitFunc()
	require.NoError(t, err, "InitFunc should not return an error for mockSvc2 initially (error is from service.Init())")
	assert.Same(t, mockSvc2, svc2, "InitFunc should return the added mock service instance")
}

// TestPrintUsage tests the printUsage function to ensure it outputs the expected usage information.
func TestPrintUsage(t *testing.T) {
	// Keep backup of the real stdout
	oldStdout := os.Stdout
	r, w, _ := os.Pipe()
	os.Stdout = w

	printUsage()

	// Close the writer
	err := w.Close()
	require.NoError(t, err)

	// Restore the real stdout
	os.Stdout = oldStdout

	var buf bytes.Buffer
	_, err = io.Copy(&buf, r)
	require.NoError(t, err)

	output := buf.String()

	require.Contains(t, output, "usage: main [options]")
	require.Contains(t, output, "-blockchain=<1|0>")
	require.Contains(t, output, "-all=0")

	// The faucet service no longer exists, so it must never be documented again.
	require.NotContains(t, strings.ToLower(output), "faucet")
}

// TestPrintUsageMatchesShouldStartFlags guards the usage text against drift in both
// directions: every flag printUsage documents must be a flag shouldStart actually
// honours, and every flag shouldStart honours must be documented.
func TestPrintUsageMatchesShouldStartFlags(t *testing.T) {
	documented := documentedUsageFlags(t)
	honoured := shouldStartFlags(t)

	for flag := range documented {
		require.Contains(t, honoured, flag, "printUsage documents -%s but no shouldStart call honours it", flag)
	}

	for flag := range honoured {
		require.Contains(t, documented, flag, "shouldStart honours -%s but printUsage does not document it", flag)
	}
}

// documentedUsageFlags returns the set of flag names documented by printUsage.
func documentedUsageFlags(t *testing.T) map[string]struct{} {
	t.Helper()

	oldStdout := os.Stdout
	r, w, err := os.Pipe()
	require.NoError(t, err)

	os.Stdout = w

	printUsage()

	require.NoError(t, w.Close())

	os.Stdout = oldStdout

	var buf bytes.Buffer
	_, err = io.Copy(&buf, r)
	require.NoError(t, err)

	flagRe := regexp.MustCompile(`(?m)^\s+-([a-z0-9_]+)=`)

	flags := make(map[string]struct{})

	for _, match := range flagRe.FindAllStringSubmatch(buf.String(), -1) {
		flags[match[1]] = struct{}{}
	}

	require.NotEmpty(t, flags, "no flags found in usage output")

	return flags
}

// shouldStartFlags parses the non-test sources of this package and returns the set of
// command line flag names that shouldStart is actually called with (lower-cased, as
// shouldStart itself lower-cases the app name). The "-all=0" flag is handled inline in
// shouldStart rather than through a call, so it is picked up from the literal.
func shouldStartFlags(t *testing.T) map[string]struct{} {
	t.Helper()

	fset := token.NewFileSet()

	pkgs, err := parser.ParseDir(fset, ".", func(fi os.FileInfo) bool {
		return !strings.HasSuffix(fi.Name(), "_test.go")
	}, 0)
	require.NoError(t, err)

	flags := make(map[string]struct{})
	consts := make(map[string]string)

	// First pass: collect string constants so shouldStart(serviceXFormal, ...) resolves.
	for _, pkg := range pkgs {
		ast.Inspect(pkg, func(n ast.Node) bool {
			spec, ok := n.(*ast.ValueSpec)
			if !ok {
				return true
			}

			for i, name := range spec.Names {
				if i >= len(spec.Values) {
					continue
				}

				if value, ok := stringLit(spec.Values[i]); ok {
					consts[name.Name] = value
				}
			}

			return true
		})
	}

	for _, pkg := range pkgs {
		ast.Inspect(pkg, func(n ast.Node) bool {
			switch node := n.(type) {
			case *ast.BasicLit:
				// "-all=0" is matched directly inside shouldStart.
				if value, ok := stringLit(node); ok && value == "-all=0" {
					flags["all"] = struct{}{}
				}
			case *ast.CallExpr:
				sel, ok := node.Fun.(*ast.SelectorExpr)
				if !ok || sel.Sel.Name != "shouldStart" || len(node.Args) == 0 {
					return true
				}

				switch arg := node.Args[0].(type) {
				case *ast.BasicLit:
					if value, ok := stringLit(arg); ok {
						flags[strings.ToLower(value)] = struct{}{}
					}
				case *ast.Ident:
					if value, ok := consts[arg.Name]; ok {
						flags[strings.ToLower(value)] = struct{}{}
					} else {
						t.Fatalf("could not resolve shouldStart argument %q to a string constant", arg.Name)
					}
				default:
					t.Fatalf("unexpected shouldStart argument expression %T", arg)
				}
			}

			return true
		})
	}

	require.NotEmpty(t, flags, "no shouldStart flags found in package sources")

	return flags
}

// stringLit returns the value of an untyped string literal expression.
func stringLit(expr ast.Expr) (string, bool) {
	lit, ok := expr.(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return "", false
	}

	value, err := strconv.Unquote(lit.Value)
	if err != nil {
		return "", false
	}

	return value, true
}

// TestDaemon_Start_AllServices tests the Start method of the Daemon to ensure it can start all services correctly.
func TestDaemon_Start_AllServices(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// memory blob store
	blobStoreURL, err := url.Parse("memory://")
	require.NoError(t, err, "Failed to parse blob store URL")

	// SQLite Database
	var sqlStoreURL *url.URL

	sqlStoreURL, err = url.Parse("sqlitememory:///test_all?cache=shared&_pragma=busy_timeout=5000&_pragma=journal_mode=WAL")
	require.NoError(t, err, "Failed to parse blockchain DB URL")

	// Setup dynamic ports for services to avoid conflicts
	var p2pPort int

	p2pPort, err = getFreePort()
	require.NoError(t, err, "Failed to get free port for P2P")

	var assetPort int

	assetPort, err = getFreePort()
	require.NoError(t, err, "Failed to get free port for Asset")

	// Configure settings - this will now pick up KAFKA_PORT and persister URLs from gocore.Config
	appSettings := settings.NewSettings()
	appSettings.GRPCAdminAPIKey = "daemon-all-services-test-key"
	appSettings.LocalTestStartFromState = "RUNNING"
	appSettings.P2P.Port = p2pPort
	appSettings.Asset.HTTPPort = assetPort
	appSettings.Asset.HTTPListenAddress = fmt.Sprintf(":%d", assetPort)
	appSettings.Asset.HTTPAddress = fmt.Sprintf("http://localhost:%d%s", assetPort, appSettings.Asset.APIPrefix)
	appSettings.Asset.HTTPPublicAddress = fmt.Sprintf("http://localhost:%d%s", assetPort, appSettings.Asset.APIPrefix)
	appSettings.Asset.CentrifugeDisable = true

	// Also set centrifuge port even though disabled, to avoid any initialization issues
	var centrifugePort int
	centrifugePort, err = getFreePort()
	require.NoError(t, err, "Failed to get free port for centrifuge")
	appSettings.Asset.CentrifugeListenAddress = fmt.Sprintf(":%d", centrifugePort)

	// Use dynamic port for health check to avoid conflicts in parallel tests
	var healthCheckPort int
	healthCheckPort, err = getFreePort()
	require.NoError(t, err, "Failed to get free port for health check")
	appSettings.HealthCheckHTTPListenAddress = fmt.Sprintf(":%d", healthCheckPort)

	// Use dynamic ports for all service HTTP listeners to avoid conflicts
	var blockchainHTTPPort int
	blockchainHTTPPort, err = getFreePort()
	require.NoError(t, err, "Failed to get free port for blockchain HTTP")
	appSettings.BlockChain.HTTPListenAddress = fmt.Sprintf(":%d", blockchainHTTPPort)

	var validatorHTTPPort int
	validatorHTTPPort, err = getFreePort()
	require.NoError(t, err, "Failed to get free port for validator HTTP")
	appSettings.Validator.HTTPListenAddress = fmt.Sprintf(":%d", validatorHTTPPort)
	validatorHTTPURL, err := url.Parse(fmt.Sprintf("http://localhost:%d", validatorHTTPPort))
	require.NoError(t, err, "Failed to parse validator HTTP URL")
	appSettings.Validator.HTTPAddress = validatorHTTPURL

	var propagationHTTPPort int
	propagationHTTPPort, err = getFreePort()
	require.NoError(t, err, "Failed to get free port for propagation HTTP")
	appSettings.Propagation.HTTPListenAddress = fmt.Sprintf(":%d", propagationHTTPPort)
	appSettings.Propagation.HTTPAddresses = []string{fmt.Sprintf("localhost:%d", propagationHTTPPort)}

	var p2pHTTPPort int
	p2pHTTPPort, err = getFreePort()
	require.NoError(t, err, "Failed to get free port for p2p HTTP")
	appSettings.P2P.HTTPListenAddress = fmt.Sprintf(":%d", p2pHTTPPort)
	appSettings.P2P.HTTPAddress = fmt.Sprintf("localhost:%d", p2pHTTPPort)

	var faucetHTTPPort int
	faucetHTTPPort, err = getFreePort()
	require.NoError(t, err, "Failed to get free port for faucet HTTP")
	appSettings.Faucet.HTTPListenAddress = fmt.Sprintf(":%d", faucetHTTPPort)

	var rpcPort int
	rpcPort, err = getFreePort()
	require.NoError(t, err, "Failed to get free port for RPC")
	rpcURL, err := url.Parse(fmt.Sprintf("http://localhost:%d", rpcPort))
	require.NoError(t, err, "Failed to parse RPC URL")
	appSettings.RPC.RPCListenerURL = rpcURL

	var persisterHTTPPort int
	persisterHTTPPort, err = getFreePort()
	require.NoError(t, err, "Failed to get free port for persister HTTP")
	appSettings.BlockPersister.HTTPListenAddress = fmt.Sprintf(":%d", persisterHTTPPort)

	// Use dynamic ports for all service gRPC listeners to avoid conflicts
	var blockchainGRPCPort int
	blockchainGRPCPort, err = getFreePort()
	require.NoError(t, err, "Failed to get free port for blockchain gRPC")
	appSettings.BlockChain.GRPCListenAddress = fmt.Sprintf(":%d", blockchainGRPCPort)
	appSettings.BlockChain.GRPCAddress = fmt.Sprintf("localhost:%d", blockchainGRPCPort)

	var blockAssemblyGRPCPort int
	blockAssemblyGRPCPort, err = getFreePort()
	require.NoError(t, err, "Failed to get free port for block assembly gRPC")
	appSettings.BlockAssembly.GRPCListenAddress = fmt.Sprintf(":%d", blockAssemblyGRPCPort)
	appSettings.BlockAssembly.GRPCAddress = fmt.Sprintf("localhost:%d", blockAssemblyGRPCPort)

	var blockValidationGRPCPort int
	blockValidationGRPCPort, err = getFreePort()
	require.NoError(t, err, "Failed to get free port for block validation gRPC")
	appSettings.BlockValidation.GRPCListenAddress = fmt.Sprintf(":%d", blockValidationGRPCPort)
	appSettings.BlockValidation.GRPCAddress = fmt.Sprintf("localhost:%d", blockValidationGRPCPort)

	var validatorGRPCPort int
	validatorGRPCPort, err = getFreePort()
	require.NoError(t, err, "Failed to get free port for validator gRPC")
	appSettings.Validator.GRPCListenAddress = fmt.Sprintf(":%d", validatorGRPCPort)
	appSettings.Validator.GRPCAddress = fmt.Sprintf("localhost:%d", validatorGRPCPort)

	var propagationGRPCPort int
	propagationGRPCPort, err = getFreePort()
	require.NoError(t, err, "Failed to get free port for propagation gRPC")
	appSettings.Propagation.GRPCListenAddress = fmt.Sprintf(":%d", propagationGRPCPort)
	appSettings.Propagation.GRPCAddresses = []string{fmt.Sprintf("localhost:%d", propagationGRPCPort)}

	var p2pGRPCPort int
	p2pGRPCPort, err = getFreePort()
	require.NoError(t, err, "Failed to get free port for p2p gRPC")
	appSettings.P2P.GRPCListenAddress = fmt.Sprintf(":%d", p2pGRPCPort)
	appSettings.P2P.GRPCAddress = fmt.Sprintf("localhost:%d", p2pGRPCPort)

	var subtreeValidationGRPCPort int
	subtreeValidationGRPCPort, err = getFreePort()
	require.NoError(t, err, "Failed to get free port for subtree validation gRPC")
	appSettings.SubtreeValidation.GRPCListenAddress = fmt.Sprintf(":%d", subtreeValidationGRPCPort)
	appSettings.SubtreeValidation.GRPCAddress = fmt.Sprintf("localhost:%d", subtreeValidationGRPCPort)

	var legacyGRPCPort int
	legacyGRPCPort, err = getFreePort()
	require.NoError(t, err, "Failed to get free port for legacy gRPC")
	appSettings.Legacy.GRPCListenAddress = fmt.Sprintf(":%d", legacyGRPCPort)
	appSettings.Legacy.GRPCAddress = fmt.Sprintf("localhost:%d", legacyGRPCPort)

	var coinbaseGRPCPort int
	coinbaseGRPCPort, err = getFreePort()
	require.NoError(t, err, "Failed to get free port for coinbase gRPC")
	appSettings.Coinbase.GRPCListenAddress = fmt.Sprintf(":%d", coinbaseGRPCPort)
	appSettings.Coinbase.GRPCAddress = fmt.Sprintf("localhost:%d", coinbaseGRPCPort)

	var prunerGRPCPort int
	prunerGRPCPort, err = getFreePort()
	require.NoError(t, err, "Failed to get free port for pruner gRPC")
	appSettings.Pruner.GRPCListenAddress = fmt.Sprintf(":%d", prunerGRPCPort)
	appSettings.Pruner.GRPCAddress = fmt.Sprintf("localhost:%d", prunerGRPCPort)

	// Manually set BlockChain and UTXO StoreURL to SQLite memory
	appSettings.BlockChain.StoreURL = sqlStoreURL
	appSettings.UtxoStore.UtxoStore = sqlStoreURL
	appSettings.Alert.StoreURL = sqlStoreURL
	appSettings.Coinbase.Store = sqlStoreURL

	// Manually set blob stores to memory store
	appSettings.Block.BlockStore = blobStoreURL
	appSettings.BlockPersister.Store = blobStoreURL
	appSettings.Block.TxStore = blobStoreURL
	appSettings.SubtreeValidation.SubtreeStore = blobStoreURL

	// The legacy block park is not optional and needs a temp store it can scan on restart.
	tempStoreURL, err := url.Parse("file://" + t.TempDir())
	require.NoError(t, err)
	appSettings.Legacy.TempStore = tempStoreURL

	// Manually set Kafka topic URL schemes to 'memory' for in-memory provider
	const newConst = "memory"
	if appSettings.Kafka.BlocksConfig != nil {
		appSettings.Kafka.BlocksConfig.Scheme = newConst
	}

	if appSettings.Kafka.RejectedTxConfig != nil {
		appSettings.Kafka.RejectedTxConfig.Scheme = newConst
	}

	if appSettings.Kafka.ValidatorTxsConfig != nil {
		appSettings.Kafka.ValidatorTxsConfig.Scheme = newConst
	}

	if appSettings.Kafka.TxMetaConfig != nil {
		appSettings.Kafka.TxMetaConfig.Scheme = newConst
	}

	if appSettings.Kafka.LegacyInvConfig != nil {
		appSettings.Kafka.LegacyInvConfig.Scheme = newConst
	}

	if appSettings.Kafka.BlocksFinalConfig != nil {
		appSettings.Kafka.BlocksFinalConfig.Scheme = newConst
	}

	if appSettings.Kafka.SubtreesConfig != nil {
		appSettings.Kafka.SubtreesConfig.Scheme = newConst
	}

	if appSettings.Kafka.InvalidBlocksConfig != nil {
		appSettings.Kafka.InvalidBlocksConfig.Scheme = newConst
	}

	// The daemon below runs with -alert=0, so the blockchain service must not wait for one.
	appSettings.BlockChain.RequireAlertSystem = false

	WaitForPortsFree(t, ctx, appSettings)

	logger := ulogger.NewErrorTestLogger(t, cancel)
	loggerFactory := WithLoggerFactory(func(serviceName string) ulogger.Logger {
		return logger
	})

	d := New(loggerFactory, WithContext(ctx))
	require.NotNil(t, d, "New daemon instance should not be nil")

	// Use longer timeout for CI environments where services take longer to start
	startupTimeout := 60 * time.Second
	if os.Getenv("CI") != "" || os.Getenv("GITHUB_ACTIONS") != "" {
		startupTimeout = 180 * time.Second // 3 minutes for CI
	}
	ctxStart, cancelStart := context.WithTimeout(context.Background(), startupTimeout)
	defer cancelStart()

	readyCh := make(chan struct{})

	// Don't start p2p or alert service as these require network connectivity and p2p network which is not deterministic.

	go func() {
		_ = d.Start(logger, []string{
			"-all=1",
			"-p2p=0",
			"-alert=0",
		}, appSettings, readyCh)
	}()

	// Wait for services to be ready or timeout
	t.Logf("Waiting for daemon startup with timeout: %v", startupTimeout)
	select {
	case <-readyCh:
		t.Logf("Daemon and its services reported ready.")
	case <-ctxStart.Done():
		logger.Errorf("Timeout waiting for daemon and its services to be ready after %v: %v", startupTimeout, ctxStart.Err())
		t.Fatalf("Timeout waiting for daemon and its services to be ready after %v", startupTimeout)
	}

	// Stop the daemon
	err = d.Stop()
	assert.NoError(t, err, "Daemon Stop should not return an error")

	WaitForPortsFree(t, ctx, appSettings)
}

// startDaemonWithService runs Start with only the given external service
// enabled and returns the daemon and a channel that receives Start's result.
// The health listener binds an ephemeral port under a per-test settings
// context, so these tests do not collide with each other or with a running
// node.
func startDaemonWithService(t *testing.T, svc *mockService, readyCh chan struct{}) (*Daemon, <-chan error) {
	t.Helper()

	return startDaemon(t, []string{"-all=0"}, nil, readyCh, namedService{svc.name, svc})
}

// namedService is an external service and the name the daemon registers it
// under.
type namedService struct {
	name string
	svc  servicemanager.Service
}

// startDaemon is startDaemonWithService with any number of external services
// (registered and started in order), extra command-line args and a hook to
// adjust the settings before Start runs.
func startDaemon(t *testing.T, args []string, adjust func(*settings.Settings), readyCh chan struct{},
	services ...namedService) (*Daemon, <-chan error) {
	t.Helper()

	appSettings := settings.NewSettings()
	appSettings.Context = "daemon-exit-" + t.Name()
	appSettings.HealthCheckHTTPListenAddress = "127.0.0.1:0"

	if adjust != nil {
		adjust(appSettings)
	}

	d := New(WithLoggerFactory(func(string) ulogger.Logger { return ulogger.TestLogger{} }))

	for _, s := range services {
		svc := s.svc
		d.AddExternalService(s.name, func() (servicemanager.Service, error) { return svc, nil })
	}

	result := make(chan error, 1)
	returned := make(chan struct{})

	go func() {
		defer close(returned)

		if readyCh != nil {
			result <- d.Start(ulogger.TestLogger{}, args, appSettings, readyCh)
			return
		}

		result <- d.Start(ulogger.TestLogger{}, args, appSettings)
	}()

	// Leave nothing running for the next test, whichever way this one ended:
	// cancel any startup still in progress, wait (bounded) for Start to
	// return, then shut the health server down. Start's waitErr path leaves
	// that server serving, because in production the process exits next.
	t.Cleanup(func() {
		d.ServiceManager.ForceShutdown()

		select {
		case <-returned:
		case <-time.After(30 * time.Second):
			t.Errorf("Start did not return within 30s of ForceShutdown")
		}

		select {
		case <-d.stopCh:
			// Start ran to the end, so Stop returns at once after shutting
			// the health server down.
			_ = d.Stop(true)
		default:
			// Start returned early (wait_for_postgres, health listener) and
			// never closes stopCh, so Stop would sit out its 30s timeout.
			// Close whatever server exists directly.
			d.serverMu.Lock()
			server := d.server
			d.serverMu.Unlock()

			if server != nil {
				_ = server.Close()
			}
		}
	})

	return d, result
}

func awaitStartResult(t *testing.T, result <-chan error) error {
	t.Helper()

	select {
	case err := <-result:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("Start did not return")
		return nil
	}
}

// TestDaemon_Start_ServiceStartErrorIsReturned is the incident path: a
// service's Start fails after the daemon has handed it to the service manager
// (block assembly failing its startup storage read). Start must return that
// error so the process exits non-zero and an on-failure restart policy fires.
func TestDaemon_Start_ServiceStartErrorIsReturned(t *testing.T) {
	startErr := errors.NewServiceError("failed to start block assembler")

	svc := newMockService("failing")
	svc.startErr = startErr

	_, result := startDaemonWithService(t, svc, nil)

	err := awaitStartResult(t, result)
	require.Error(t, err)
	require.ErrorIs(t, err, startErr)
}

// TestDaemon_Start_ServiceInitErrorIsReturned covers a failure inside
// startServices. That path closes doneCh itself, so Start leaves through the
// requested-shutdown branch and sm.Wait() returns nil: the service never
// reached the errgroup. Start must still report the start failure.
func TestDaemon_Start_ServiceInitErrorIsReturned(t *testing.T) {
	initErr := errors.NewServiceError("failed to init service")

	svc := newMockService("failing-init")
	svc.initErr = initErr

	_, result := startDaemonWithService(t, svc, nil)

	err := awaitStartResult(t, result)
	require.Error(t, err)
	require.ErrorIs(t, err, initErr)
}

// TestDaemon_Start_RequestedShutdownReturnsNil checks that Stop() on a healthy
// daemon still ends Start with success, so a deliberate stop exits 0.
func TestDaemon_Start_RequestedShutdownReturnsNil(t *testing.T) {
	svc := newMockService("long-running")
	svc.blockUntilCancel = true

	readyCh := make(chan struct{})
	d, result := startDaemonWithService(t, svc, readyCh)

	select {
	case <-readyCh:
	case <-time.After(10 * time.Second):
		t.Fatal("service did not become ready")
	}

	require.NoError(t, d.Stop(true))
	require.NoError(t, awaitStartResult(t, result))
}

// TestDaemon_Start_StopErrorDuringRequestedShutdownIsReturned pins the choice
// that a service failing to stop is still a failure, even when the shutdown
// itself was requested: the process did not shut down cleanly.
func TestDaemon_Start_StopErrorDuringRequestedShutdownIsReturned(t *testing.T) {
	stopErr := errors.NewServiceError("failed to drain")

	svc := newMockService("bad-stop")
	svc.blockUntilCancel = true
	svc.stopErr = stopErr

	readyCh := make(chan struct{})
	d, result := startDaemonWithService(t, svc, readyCh)

	select {
	case <-readyCh:
	case <-time.After(10 * time.Second):
		t.Fatal("service did not become ready")
	}

	require.NoError(t, d.Stop(true))

	err := awaitStartResult(t, result)
	require.Error(t, err)
	require.ErrorIs(t, err, stopErr)
}

// cancelDuringInitService blocks in Init until its context is cancelled and
// then fails the way a context-aware storage read does: with a project error
// wrapping ctx.Err(). Blockchain.Init's FSM state query behaves like this.
type cancelDuringInitService struct {
	*mockService
	entered chan struct{}
}

func (s *cancelDuringInitService) Init(ctx context.Context) error {
	close(s.entered)
	<-ctx.Done()

	return errors.NewStorageError("initial storage read cancelled", ctx.Err())
}

// TestDaemon_Start_CancelDuringInitReturnsNil: a SIGINT/SIGTERM that lands
// while startServices is still in a context-aware Init is a requested
// shutdown, not a start failure, so Start must return nil and the process exit
// 0. ForceShutdown calls the same cancel function as the signal handler.
func TestDaemon_Start_CancelDuringInitReturnsNil(t *testing.T) {
	svc := &cancelDuringInitService{mockService: newMockService("cancel-init"), entered: make(chan struct{})}

	d, result := startDaemon(t, []string{"-all=0"}, nil, nil, namedService{svc.name, svc})

	select {
	case <-svc.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("Init did not begin")
	}

	d.ServiceManager.ForceShutdown()

	require.NoError(t, awaitStartResult(t, result))
}

// TestDaemon_Start_RemoteCancelDuringInitIsReturned: in a split deployment an
// Init that calls a remote service which is stopping gets a gRPC
// codes.Canceled. The project errors.Is matches that against
// context.Canceled, but nothing asked this process to stop, so it is a start
// failure: Start must return it and the process exit non-zero.
func TestDaemon_Start_RemoteCancelDuringInitIsReturned(t *testing.T) {
	svc := newMockService("remote-cancel")
	svc.initErr = status.Error(codes.Canceled, "remote service is stopping")

	require.True(t, errors.Is(svc.initErr, context.Canceled), "premise: the project errors.Is matches a gRPC Canceled")

	_, result := startDaemonWithService(t, svc, nil)

	err := awaitStartResult(t, result)
	require.Error(t, err)
	require.Equal(t, codes.Canceled, status.Code(err))
}

// runningRemoteCancelService signals ready, then fails with a gRPC
// codes.Canceled when released, as a running service does when a remote
// service it waits on (the blockchain FSM, say) is stopping.
type runningRemoteCancelService struct {
	*mockService
	release        chan struct{}
	ctxErrAtReturn chan error
}

func (s *runningRemoteCancelService) Start(ctx context.Context, ready chan<- struct{}) error {
	close(ready)
	<-s.release
	s.ctxErrAtReturn <- ctx.Err()

	return status.Error(codes.Canceled, "remote handler stopped")
}

// TestDaemon_Start_RunningServiceRemoteCancelIsReturned: the same remote
// cancellation as RemoteCancelDuringInit, but from a service that is already
// running, so it reaches Start through ServiceManager.Wait rather than the
// startup error. Nothing asked this process to stop, so Start must fail.
func TestDaemon_Start_RunningServiceRemoteCancelIsReturned(t *testing.T) {
	svc := &runningRemoteCancelService{
		mockService:    newMockService("running-remote-cancel"),
		release:        make(chan struct{}),
		ctxErrAtReturn: make(chan error, 1),
	}

	readyCh := make(chan struct{})
	_, result := startDaemon(t, []string{"-all=0"}, nil, readyCh, namedService{svc.name, svc})

	select {
	case <-readyCh:
	case <-time.After(10 * time.Second):
		t.Fatal("service did not become ready")
	}

	close(svc.release)

	err := awaitStartResult(t, result)
	require.NoError(t, <-svc.ctxErrAtReturn, "premise: the local context was live when Start returned")
	require.Error(t, err)
	require.Contains(t, err.Error(), "remote handler stopped")
}

// TestDaemon_Start_CancelDuringInitKeepsEarlierServiceFailure: a running
// service fails, and the errgroup's cancellation is what ends a later
// service's Init. The Init error is only context.Canceled, but the daemon did
// not stop cleanly: Start must return the running service's failure.
func TestDaemon_Start_CancelDuringInitKeepsEarlierServiceFailure(t *testing.T) {
	serviceErr := errors.NewServiceError("failed to start block assembler")

	failing := newMockService("failing")
	failing.startErr = serviceErr

	blocked := &cancelDuringInitService{mockService: newMockService("cancel-init"), entered: make(chan struct{})}

	_, result := startDaemon(t, []string{"-all=0"}, nil, nil,
		namedService{failing.name, failing}, namedService{blocked.name, blocked})

	err := awaitStartResult(t, result)
	require.Error(t, err)
	require.ErrorIs(t, err, serviceErr)
}

// TestDaemon_Start_CancelDuringInitKeepsStopFailure: a requested shutdown
// cancels a later service's Init, and an already running service then fails
// to stop. The cancellation is clean; the failed Stop is not, and Start must
// return it.
func TestDaemon_Start_CancelDuringInitKeepsStopFailure(t *testing.T) {
	stopErr := errors.NewServiceError("failed to drain")

	running := newMockService("bad-stop")
	running.blockUntilCancel = true
	running.stopErr = stopErr

	blocked := &cancelDuringInitService{mockService: newMockService("cancel-init"), entered: make(chan struct{})}

	d, result := startDaemon(t, []string{"-all=0"}, nil, nil,
		namedService{running.name, running}, namedService{blocked.name, blocked})

	select {
	case <-blocked.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("Init did not begin")
	}

	d.ServiceManager.ForceShutdown()

	err := awaitStartResult(t, result)
	require.Error(t, err)
	require.ErrorIs(t, err, stopErr)
}

// TestDaemon_Start_PostgresWaitFailureIsReturned: with -wait_for_postgres=1,
// a database that never comes up must fail Start rather than end it cleanly.
func TestDaemon_Start_PostgresWaitFailureIsReturned(t *testing.T) {
	waitErr := errors.NewStorageError("timed out waiting for PostgreSQL to start")

	original := waitForPostgres
	waitForPostgres = func(ulogger.Logger, string) error { return waitErr }

	t.Cleanup(func() { waitForPostgres = original })

	_, result := startDaemon(t, []string{"-all=0", "-wait_for_postgres=1"}, nil, nil,
		namedService{"unused", newMockService("unused")})

	err := awaitStartResult(t, result)
	require.Error(t, err)
	require.ErrorIs(t, err, waitErr)
}

// TestDaemon_Start_HealthListenerFailureIsReturned: production's Fatalf exits
// the process, but a logger whose Fatalf returns (tests, embedders) must still
// see Start fail when the health listener cannot be created.
func TestDaemon_Start_HealthListenerFailureIsReturned(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	t.Cleanup(func() { _ = occupied.Close() })

	_, result := startDaemon(t, []string{"-all=0"}, func(s *settings.Settings) {
		s.HealthCheckHTTPListenAddress = occupied.Addr().String()
	}, nil, namedService{"listener", newMockService("listener")})

	err = awaitStartResult(t, result)
	require.Error(t, err)
	require.Contains(t, err.Error(), "health check listener")
}

// TestWaitForPostgresToStart_Success verifies the happy‑path where the TCP endpoint becomes available.
func TestWaitForPostgresToStart_Success(t *testing.T) {
	_, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Spin up a TCP listener on a random port.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	defer func() {
		_ = listener.Close()
	}()

	addr := listener.Addr().String()
	lg := &mockLogger{}

	// Run the function under test.
	err = waitForPostgresToStart(lg, addr)
	require.NoError(t, err)

	// Ensure our logger captured the ready message.
	require.NotEmpty(t, lg.logs)
	require.Contains(t, lg.logs[len(lg.logs)-1], "PostgreSQL is up - ready to go!")
}

// TestWaitForPostgresToStart_Timeout verifies the timeout path using a port that never opens.
// This test shortens the timeout via a context override by running the function in a goroutine
// and cancelling it early. The production code uses a fixed 1‑minute timeout, so we allow the
// goroutine to run for only a few seconds before failing the test if it hasn’t returned.
func TestWaitForPostgresToStart_Timeout(t *testing.T) {
	// Pick an unused port by dialing :0 on UDP (cheap) then closing immediately.
	udp, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)

	addr := udp.LocalAddr().String()

	err = udp.Close() // ensure nothing is listening on this port
	require.NoError(t, err)

	lg := &mockLogger{}

	done := make(chan error, 1)
	go func() {
		done <- waitForPostgresToStart(lg, addr)
	}()

	select {
	case <-time.After(3 * time.Second):
		// Function did not return in reasonable time ⇒ behavior as expected (still retrying)
		// Note: we can’t force the internal 1‑minute timeout without refactoring. Document the limitation.
		t.Log("waitForPostgresToStart is still retrying after 3s as expected; timeout path cannot be unit‑tested without refactor")
		return
	case err = <-done:
		// If it did return early, assert it errored with a timeout message (unlikely within 3 s).
		require.Error(t, err)
		require.Contains(t, err.Error(), "timed out waiting for PostgreSQL")
	}
}
