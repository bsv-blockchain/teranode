package util

import (
	"context"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"os"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/k8sresolver"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/grpc-ecosystem/go-grpc-middleware/providers/prometheus"
	prometheusgolang "github.com/prometheus/client_golang/prometheus"
	"github.com/sercand/kuberesolver/v6"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/status"
)

const (
	oneGigabyte = 1024 * 1024 * 1024
	// Define context keys
	authenticatedKey contextKey = "authenticated"

	apiKeyHeader = "x-api-key"

	// Default retry configuration
	defaultRetryBackoff = 100 * time.Millisecond

	errMsgReadKeyPair    = "failed to read key pair"
	errMsgReadCaCertFile = "failed to read ca cert file"
)

// contextKey is a custom type for context keys to avoid collisions.
// Using a custom type prevents accidental key collisions when storing values in contexts.
type contextKey string

// PasswordCredentials -----------------------------------------------
// The PasswordCredentials type and the receivers it implements, allow
// us to use the grpc.WithPerRPCCredentials() dial option to pass
// credentials to downstream middleware
type PasswordCredentials map[string]string

// NewPassCredentials creates a new PasswordCredentials instance from a map of key-value pairs.
// These credentials are passed as metadata with each gRPC request for downstream authentication.
func NewPassCredentials(m map[string]string) PasswordCredentials {
	return m
}

// GetRequestMetadata retrieves the request metadata for the gRPC call.
func (pc PasswordCredentials) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return pc, nil
}

// RequireTransportSecurity indicates whether the credentials require transport security.
func (PasswordCredentials) RequireTransportSecurity() bool {
	return false
}

// ---------------------------------------------------------------------

// ConnectionOptions contains configuration parameters for establishing gRPC client connections,
// including security settings, authentication, retries, and message size limits.
type ConnectionOptions struct {
	MaxMessageSize   int                 // Max message size in bytes
	SecurityLevel    int                 // 0 = insecure, 1 = TLS without server cert verification (client side: MITM-vulnerable), 2 = secure with client cert
	CertFile         string              // CA cert file if SecurityLevel > 0
	CaCertFile       string              // CA cert file if SecurityLevel > 0
	KeyFile          string              // Client key file if SecurityLevel > 1
	MaxRetries       int                 // Total number of attempts including the initial call (e.g. 3 = 1 initial + 2 retries)
	RetryBackoff     time.Duration       // Backoff between retries
	Credentials      PasswordCredentials // Credentials to pass to downstream middleware (optional)
	MaxConnectionAge time.Duration       // The maximum amount of time a connection may exist before it will be closed by sending a GoAway
	APIKey           string              // API key for authentication
	CallerName       string              // Name of the calling service for retry metrics (e.g. "validator", "propagation")
}

// grpcClientRetriesTotal tracks gRPC client retry attempts by caller service and status code.
// This counter increments each time a gRPC call is retried (not on the initial attempt),
// providing visibility into retry pressure across service-to-service communication.
// Constructed at package-level var initialization so the pointer is available before any
// gRPC client goroutine runs. Registered with Prometheus in RegisterPrometheusMetrics().
var grpcClientRetriesTotal = prometheusgolang.NewCounterVec(
	prometheusgolang.CounterOpts{
		Namespace: "teranode",
		Name:      "grpc_client_retries_total",
		Help:      "Total number of gRPC client retry attempts by caller service and status code",
	},
	[]string{"grpc_caller", "grpc_code"},
)

// grpcPanicsRecoveredTotal counts handler panics recovered by
// CreatePanicRecoveryUnaryInterceptor / CreatePanicRecoveryStreamInterceptor.
// The caller already gets an Internal error for these, so the counter is not
// about the caller - it is what makes a recovered panic observable by an
// operator instead of only appearing as a log line among many.
var grpcPanicsRecoveredTotal = prometheusgolang.NewCounterVec(
	prometheusgolang.CounterOpts{
		Namespace: "teranode",
		Name:      "grpc_panics_recovered_total",
		Help:      "Total number of gRPC handler panics recovered by the panic recovery interceptor, by service and method",
	},
	[]string{"grpc_service", "grpc_method"},
)

// grpcAuthRejectionsTotal counts requests rejected by either admin API key
// auth path: CreateAuthInterceptor (protected-method list, unary) and the
// RequireAuthByDefault interceptors (every method except the public list,
// unary and stream). A rejection means missing metadata, a missing API key,
// or an API key that does not match. The two paths are mutually exclusive in
// StartGRPCServer, so a request is counted at most once.
// A misconfigured/mismatched admin API key across services makes every
// protected RPC fail while HealthGRPC and Health stay green, so this counter
// is the signal an operator watches during a rollout to notice that case.
var grpcAuthRejectionsTotal = prometheusgolang.NewCounterVec(
	prometheusgolang.CounterOpts{
		Namespace: "teranode",
		Name:      "grpc_auth_rejections_total",
		Help:      "Total number of gRPC requests rejected by the admin API key auth interceptors (protected-method and require-by-default paths, unary and stream), by method",
	},
	[]string{"grpc_method"},
)

// ---------------------------------------------------------------------

func init() {
	// The secret sauce
	resolver.SetDefaultScheme("dns")
}

// GetGRPCClient creates a new gRPC client connection with the specified options.
// Handles TLS configuration, authentication, retries, metrics, and tracing based on settings.
// Returns a connection that should be closed by the caller when no longer needed.
func GetGRPCClient(_ context.Context, address string, connectionOptions *ConnectionOptions, tSettings *settings.Settings) (*grpc.ClientConn, error) {
	if address == "" {
		return nil, errors.NewInvalidArgumentError("address is required")
	}

	if connectionOptions.MaxMessageSize == 0 {
		connectionOptions.MaxMessageSize = oneGigabyte
	}

	// Get GRPC tuning parameters from settings (respects HighThroughputMode)
	grpcSettings := &tSettings.GRPC

	opts := []grpc.DialOption{
		// grpc.WithDefaultServiceConfig(`{"loadBalancingPolicy":"round_robin"}`),
		grpc.WithDefaultServiceConfig(`{"loadBalancingConfig": [{"round_robin":{}}]}`),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallSendMsgSize(connectionOptions.MaxMessageSize),
			grpc.MaxCallRecvMsgSize(connectionOptions.MaxMessageSize),
		),
		grpc.WithDisableServiceConfig(),

		// HTTP/2 flow control windows - larger values allow more data in-flight
		// Values are determined by grpc_high_throughput_mode setting
		grpc.WithInitialWindowSize(grpcSettings.GetInitialWindowSize()),
		grpc.WithInitialConnWindowSize(grpcSettings.GetInitialConnWindowSize()),

		// Read/write buffer sizes - larger values reduce syscall overhead
		grpc.WithReadBufferSize(grpcSettings.GetReadBufferSize()),
		grpc.WithWriteBufferSize(grpcSettings.GetWriteBufferSize()),
	}

	if connectionOptions.SecurityLevel == 0 {
		securityLevel := tSettings.SecurityLevelGRPC
		connectionOptions.SecurityLevel = securityLevel
	}

	tlsCredentials, err := loadTLSCredentials(connectionOptions, false)
	if err != nil {
		return nil, err
	}

	opts = append(opts, grpc.WithTransportCredentials(tlsCredentials))

	// Add client-side keepalive for faster detection of dead connections
	// This complements application-level heartbeat by detecting transport-level issues
	// Note: Time must be >= server's MinTime enforcement policy
	opts = append(opts, grpc.WithKeepaliveParams(keepalive.ClientParameters{
		Time:                time.Duration(grpcSettings.KeepaliveTime) * time.Second,
		Timeout:             time.Duration(grpcSettings.KeepaliveTimeout) * time.Second,
		PermitWithoutStream: grpcSettings.PermitWithoutStream,
	}))

	// Preallocate interceptor slices with reasonable capacity
	unaryClientInterceptors := make([]grpc.UnaryClientInterceptor, 0, 3)
	streamClientInterceptors := make([]grpc.StreamClientInterceptor, 0, 3)

	if connectionOptions.APIKey != "" {
		unaryClientInterceptors = append(unaryClientInterceptors,
			func(ctx context.Context, method string, req, reply interface{}, cc *grpc.ClientConn,
				invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
				ctx = metadata.AppendToOutgoingContext(ctx, apiKeyHeader, connectionOptions.APIKey)
				return invoker(ctx, method, req, reply, cc, opts...)
			})

		streamClientInterceptors = append(streamClientInterceptors,
			func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn,
				method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
				ctx = metadata.AppendToOutgoingContext(ctx, apiKeyHeader, connectionOptions.APIKey)
				return streamer(ctx, desc, cc, method, opts...)
			})
	}

	// add tracing, which is configured and enabled in the config
	if tSettings.TracingEnabled {
		opts = append(opts, grpc.WithStatsHandler(otelgrpc.NewClientHandler()))
	}

	prometheusGRPCMetrics := tSettings.UsePrometheusGRPCMetrics
	if prometheusGRPCMetrics {
		prometheusClientMetrics := prometheus.NewClientMetrics(
			prometheus.WithClientStreamSendHistogram(),
			prometheus.WithClientStreamRecvHistogram(),
			prometheus.WithClientHandlingTimeHistogram(),
		)

		unaryClientInterceptors = append(unaryClientInterceptors, prometheusClientMetrics.UnaryClientInterceptor())
		streamClientInterceptors = append(streamClientInterceptors, prometheusClientMetrics.StreamClientInterceptor())

		prometheusRegisterClientOnce.Do(func() {
			prometheusgolang.MustRegister(prometheusClientMetrics)
		})
	}

	if len(unaryClientInterceptors) > 0 {
		opts = append(opts, grpc.WithChainUnaryInterceptor(unaryClientInterceptors...))
	}

	if len(streamClientInterceptors) > 0 {
		opts = append(opts, grpc.WithChainStreamInterceptor(streamClientInterceptors...))
	}

	if connectionOptions.Credentials != nil {
		opts = append(opts, grpc.WithPerRPCCredentials(connectionOptions.Credentials))
	}

	// Retry interceptor...
	if connectionOptions.MaxRetries > 0 {
		if connectionOptions.RetryBackoff == 0 {
			connectionOptions.RetryBackoff = defaultRetryBackoff
		}

		opts = append(opts, grpc.WithChainUnaryInterceptor(retryInterceptor(connectionOptions.MaxRetries, connectionOptions.RetryBackoff, connectionOptions.CallerName)))
	}

	conn, err := grpc.NewClient(address, opts...)
	if err != nil {
		return nil, errors.NewServiceError("error dialing grpc service at %s", address, err)
	}

	return conn, nil
}

var prometheusRegisterServerOnce sync.Once
var prometheusRegisterClientOnce sync.Once

var prometheusMetrics = prometheus.NewServerMetrics(
	prometheus.WithServerHandlingTimeHistogram(),
)

// getGRPCServer creates a new gRPC server with the specified options.
// Configures message size limits, keepalive parameters, TLS credentials, and interceptors
// for metrics and tracing based on settings. This is a private helper function used internally.
//
// Parameters:
//   - connectionOptions: Configuration for the server connection
//   - opts: Additional gRPC server options to apply
//   - tSettings: Settings for enabling features like tracing and metrics
//
// Returns:
//   - *grpc.Server: Configured gRPC server instance
//   - error: Configuration error if TLS setup or other initialization fails
func getGRPCServer(connectionOptions *ConnectionOptions, opts []grpc.ServerOption, tSettings *settings.Settings) (*grpc.Server, error) {
	if connectionOptions.MaxMessageSize == 0 {
		connectionOptions.MaxMessageSize = oneGigabyte
	}

	// Get GRPC tuning parameters from settings (respects HighThroughputMode)
	grpcSettings := &tSettings.GRPC

	opts = append(opts,
		grpc.MaxSendMsgSize(connectionOptions.MaxMessageSize),
		grpc.MaxRecvMsgSize(connectionOptions.MaxMessageSize),

		// HTTP/2 flow control and buffer settings - values determined by grpc_high_throughput_mode
		grpc.InitialWindowSize(grpcSettings.GetInitialWindowSize()),
		grpc.InitialConnWindowSize(grpcSettings.GetInitialConnWindowSize()),
		grpc.ReadBufferSize(grpcSettings.GetReadBufferSize()),
		grpc.WriteBufferSize(grpcSettings.GetWriteBufferSize()),
		grpc.MaxConcurrentStreams(grpcSettings.GetMaxConcurrentStreams()),
	)

	// Server keepalive parameters for connection management
	serverParams := keepalive.ServerParameters{
		MaxConnectionIdle:     time.Duration(grpcSettings.MaxConnectionIdleSeconds) * time.Second,
		MaxConnectionAgeGrace: 30 * time.Second, // Allow 30 seconds for pending RPCs to complete after MaxConnectionAge
		Time:                  60 * time.Second, // Server pings client every 60 seconds if no activity
		Timeout:               time.Duration(grpcSettings.KeepaliveTimeout) * time.Second,
	}
	if connectionOptions.MaxConnectionAge > 0 {
		serverParams.MaxConnectionAge = connectionOptions.MaxConnectionAge
	}
	opts = append(opts, grpc.KeepaliveParams(serverParams))

	// Enforcement policy allows clients to send pings at the configured rate
	// This prevents ENHANCE_YOUR_CALM / "too_many_pings" errors from client keepalives
	opts = append(opts, grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
		MinTime:             time.Duration(grpcSettings.ServerMinPingTime) * time.Second,
		PermitWithoutStream: grpcSettings.PermitWithoutStream,
	}))

	// Interceptors.  The order may be important here.
	unaryInterceptors := make([]grpc.UnaryServerInterceptor, 0, 2)
	streamInterceptors := make([]grpc.StreamServerInterceptor, 0, 2)

	if tSettings.TracingEnabled {
		opts = append(opts, grpc.StatsHandler(otelgrpc.NewServerHandler()))
	}

	prometheusGRPCMetrics := tSettings.UsePrometheusGRPCMetrics
	if prometheusGRPCMetrics {
		unaryInterceptors = append(unaryInterceptors, prometheusMetrics.UnaryServerInterceptor())
		streamInterceptors = append(streamInterceptors, prometheusMetrics.StreamServerInterceptor())
	}

	if len(unaryInterceptors) > 0 {
		opts = append(opts, grpc.ChainUnaryInterceptor(unaryInterceptors...))
	}

	if len(streamInterceptors) > 0 {
		opts = append(opts, grpc.ChainStreamInterceptor(streamInterceptors...))
	}

	tlsCredentials, err := loadTLSCredentials(connectionOptions, true)
	if err != nil {
		return nil, err
	}

	opts = append(opts, grpc.Creds(tlsCredentials))

	server := grpc.NewServer(opts...)

	if prometheusGRPCMetrics && prometheusMetrics != nil {
		prometheusMetrics.InitializeMetrics(server)
	}

	return server, nil
}

// RegisterPrometheusMetrics registers gRPC metrics with the global Prometheus registry.
// This should be called once during application startup to enable gRPC metrics collection.
// Server interceptor metrics and the client retry counter are registered here;
// client interceptor metrics are registered separately in GetGRPCClient via prometheusRegisterClientOnce.
func RegisterPrometheusMetrics() {
	prometheusRegisterServerOnce.Do(func() {
		prometheusgolang.MustRegister(prometheusMetrics)
		prometheusgolang.MustRegister(grpcClientRetriesTotal)
		prometheusgolang.MustRegister(grpcPanicsRecoveredTotal)
		prometheusgolang.MustRegister(grpcAuthRejectionsTotal)
	})
}

// RetryTransient runs call as the retry interceptor GetGRPCClient installs runs a one-message call:
// up to maxAttempts times (at least once, if ctx has not ended) while it fails with codes.Unavailable or
// codes.DeadlineExceeded, retryBackoff apart (100 ms when zero, as GetGRPCClient defaults it),
// counted in grpc_client_retries_total under callerName. It is for a streaming call, which the
// interceptor does not cover.
func RetryTransient(ctx context.Context, maxAttempts int, retryBackoff time.Duration, callerName string, call func(context.Context) error) error {
	maxAttempts = max(maxAttempts, 1)

	if retryBackoff == 0 {
		retryBackoff = defaultRetryBackoff
	}

	invoker := func(ctx context.Context, _ string, _, _ interface{}, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
		return call(ctx)
	}

	return retryInterceptor(maxAttempts, retryBackoff, callerName)(ctx, "", nil, nil, nil, invoker)
}

// retryInterceptor creates a gRPC unary client interceptor that implements retry logic
// for transient errors. It retries requests that fail with codes.Unavailable or
// codes.DeadlineExceeded, with a fixed backoff delay between attempts.
//
// Retries stop as soon as the caller's context is cancelled or its deadline passes.
// Callers bound their own deadlines (for example settings.RPC.ClientCallTimeout, 5s by
// default), and those deadlines are not ours to override: without this check the loop
// spent grpc_max_retries * grpc_retry_backoff — 40 * 250ms = ~10s at the defaults —
// retrying a call whose caller had already given up (#1538). The error returned in that
// case is a gRPC status derived from the context error, so callers that branch on
// status.Code(err) see DeadlineExceeded/Canceled exactly as they would from a direct call.
//
// A codes.DeadlineExceeded raised by the *server* on a context that still has time left
// is still retried: that is a genuine transient failure, not the caller's own deadline.
//
// Parameters:
//   - maxAttempts: Total number of attempts including the initial call (e.g. 3 means 1 initial + 2 retries).
//     The grpc_client_retries_total metric increments only for actual retries (up to maxAttempts-1 per call).
//   - retryBackoff: Time to wait between retry attempts
//   - callerName: Service name label for the grpc_client_retries_total Prometheus counter
//
// Returns:
//   - grpc.UnaryClientInterceptor: Interceptor function that wraps requests with retry logic
func retryInterceptor(maxAttempts int, retryBackoff time.Duration, callerName string) grpc.UnaryClientInterceptor {
	return func(
		ctx context.Context,
		method string,
		req, reply interface{},
		cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker,
		opts ...grpc.CallOption,
	) error {
		var err error

		for i := 0; i < maxAttempts; i++ {
			// A previous attempt exhausted the caller's deadline, or the caller
			// gave up between attempts. Report that rather than the last transient
			// status, which would misreport a local timeout as a remote failure.
			if ctxErr := ctx.Err(); ctxErr != nil {
				return status.FromContextError(ctxErr).Err()
			}

			err = invoker(ctx, method, req, reply, cc, opts...)
			if err == nil {
				return nil
			}

			// Check if we can retry (e.g., codes.Unavailable, codes.DeadlineExceeded)
			if status.Code(err) != codes.Unavailable && status.Code(err) != codes.DeadlineExceeded {
				break
			}

			// Check again if the caller's context ended after the invoker call but before the potential retry.
			// This closes the final-attempt gap: with maxAttempts=1 and a cancel during the invoke,
			// the interceptor must return Canceled, not Unavailable.
			if ctxErr := ctx.Err(); ctxErr != nil {
				return status.FromContextError(ctxErr).Err()
			}

			// Only count and sleep if there is a subsequent attempt
			if i < maxAttempts-1 {
				grpcClientRetriesTotal.WithLabelValues(callerName, status.Code(err).String()).Inc()

				// Back off, but return promptly if the caller's context ends during
				// the wait. A bare time.Sleep ignores cancellation, so it kept the
				// retry loop alive for its full budget past the deadline.
				timer := time.NewTimer(retryBackoff)
				select {
				case <-ctx.Done():
					timer.Stop()

					return status.FromContextError(ctx.Err()).Err()
				case <-timer.C:
				}
			}
		}

		return err
	}
}

// loadTLSCredentials configures TLS transport credentials based on the specified security level.
// Supports four security levels:
//   - Level 0: No security (insecure connection)
//   - Level 1: TLS with no client certificate required. NOTE: on the client side this enables
//     InsecureSkipVerify, so the server certificate is NOT verified (vulnerable to MITM). Use only
//     in trusted/controlled networks where an operator has explicitly opted in via security_level_grpc.
//   - Level 2: TLS with any client certificate accepted
//   - Level 3: TLS with client certificate required and verified
//
// The function behaves differently for client vs server configurations, loading appropriate
// certificates and CA trust stores as needed.
//
// Parameters:
//   - connectionData: Connection options containing security level and certificate paths
//   - isServer: True if configuring server credentials, false for client credentials
//
// Returns:
//   - credentials.TransportCredentials: Configured TLS credentials
//   - error: Configuration error if certificate loading or validation fails
func loadTLSCredentials(connectionData *ConnectionOptions, isServer bool) (credentials.TransportCredentials, error) {
	switch connectionData.SecurityLevel {
	case 0:
		// No security
		return insecure.NewCredentials(), nil

	case 1:
		// No client cert
		if isServer {
			cert, err := tls.LoadX509KeyPair(connectionData.CertFile, connectionData.KeyFile)
			if err != nil {
				return nil, errors.NewConfigurationError(errMsgReadKeyPair, err)
			}

			return credentials.NewTLS(&tls.Config{
				Certificates: []tls.Certificate{cert},
				ClientAuth:   tls.NoClientCert,
				MinVersion:   tls.VersionTLS12,
			}), nil
		} else {
			// SecurityLevel 1 (client): encrypt the channel without verifying the server
			// certificate. This is a deliberate, operator-opted-in mode (security_level_grpc=1,
			// not the default) for trusted/controlled networks; it is MITM-exploitable by design.
			return credentials.NewTLS(&tls.Config{
				//nolint:gosec // G402: InsecureSkipVerify is an intentional, config-gated security level. (gosec)
				InsecureSkipVerify: true,
			}), nil
		}
	case 2:
		// Any client cert
		if isServer {
			cert, err := tls.LoadX509KeyPair(connectionData.CertFile, connectionData.KeyFile)
			if err != nil {
				return nil, errors.NewConfigurationError(errMsgReadKeyPair, err)
			}

			return credentials.NewTLS(&tls.Config{
				Certificates: []tls.Certificate{cert},
				ClientAuth:   tls.RequireAnyClientCert,
				MinVersion:   tls.VersionTLS12,
			}), nil
		} else {
			// Load the server's CA certificate from disk
			caCert, err := os.ReadFile(connectionData.CaCertFile)
			if err != nil {
				return nil, errors.NewConfigurationError(errMsgReadCaCertFile, err)
			}

			caCertPool := x509.NewCertPool()
			caCertPool.AppendCertsFromPEM(caCert)

			cert, err := tls.LoadX509KeyPair(connectionData.CertFile, connectionData.KeyFile)
			if err != nil {
				return nil, errors.NewConfigurationError(errMsgReadKeyPair, err)
			}

			return credentials.NewTLS(&tls.Config{
				Certificates: []tls.Certificate{cert},
				RootCAs:      caCertPool,
				MinVersion:   tls.VersionTLS12,
			}), nil
		}
	case 3:
		// Require client cert
		if isServer {
			// Load the server's CA certificate from disk
			caCert, err := os.ReadFile(connectionData.CaCertFile)
			if err != nil {
				return nil, errors.NewConfigurationError(errMsgReadCaCertFile, err)
			}

			caCertPool := x509.NewCertPool()
			caCertPool.AppendCertsFromPEM(caCert)

			cert, err := tls.LoadX509KeyPair(connectionData.CertFile, connectionData.KeyFile)
			if err != nil {
				return nil, errors.NewConfigurationError(errMsgReadKeyPair, err)
			}

			return credentials.NewTLS(&tls.Config{
				Certificates: []tls.Certificate{cert},
				ClientAuth:   tls.RequireAndVerifyClientCert,
				ClientCAs:    caCertPool,
				MinVersion:   tls.VersionTLS12,
			}), nil
		} else {
			// Load the server's CA certificate from disk
			caCert, err := os.ReadFile(connectionData.CaCertFile)
			if err != nil {
				return nil, errors.NewConfigurationError(errMsgReadCaCertFile, err)
			}

			caCertPool := x509.NewCertPool()
			caCertPool.AppendCertsFromPEM(caCert)

			cert, err := tls.LoadX509KeyPair(connectionData.CertFile, connectionData.KeyFile)
			if err != nil {
				return nil, errors.NewConfigurationError(errMsgReadKeyPair, err)
			}

			return credentials.NewTLS(&tls.Config{
				Certificates: []tls.Certificate{cert},
				RootCAs:      caCertPool,
				MinVersion:   tls.VersionTLS12,
			}), nil
		}
	}

	return nil, errors.NewConfigurationError("securityLevel must be 0, 1, 2 or 3")
}

// InitGRPCResolver configures the gRPC resolver based on the environment.
// It supports different resolver configurations:
//   - k8s: the in-repo pkg/k8sresolver, as default scheme
//   - kubernetes: the upstream in-cluster resolver, registered under scheme k8s
//   - default: Standard gRPC resolver
//
// The two Kubernetes cases run DIFFERENT implementations under the same
// scheme name: the registry is a map keyed by scheme, so registering twice
// (which this function used to do in the kubernetes case) silently keeps
// only the last builder. Production contexts select kubernetes, so the
// in-repo resolver runs today only where the k8s case is configured -
// nothing in settings.conf or deploy/ does. Wiring the in-repo resolver
// into production, or retiring the package, is open question 57; until
// then this function must not pretend otherwise.
//
// Parameters:
//   - logger: Logger for resolver configuration messages
//   - grpcResolver: The resolver type to configure
func InitGRPCResolver(logger ulogger.Logger, grpcResolver string) {
	switch grpcResolver {
	case "k8s":
		logger.Infof("Using in-repo k8s resolver for clients")
		resolver.Register(k8sresolver.NewBuilder(logger))
		resolver.SetDefaultScheme("k8s")
	case "kubernetes":
		logger.Infof("Using upstream kubernetes in-cluster resolver for clients")
		// Registers builder(s) for scheme "k8s" itself. Registering the
		// in-repo builder here first was a silent overwrite: same scheme
		// key, map assignment, the in-repo resolver was constructed and
		// discarded on every start.
		kuberesolver.RegisterInClusterWithSchema("k8s")
	default:
		logger.Infof("Using default resolver for clients")
	}
}

// CreateAuthInterceptor creates a gRPC interceptor that handles authentication for protected methods.
// It validates API keys in request metadata and only applies authentication to specified methods.
// Non-protected methods bypass authentication entirely.
func CreateAuthInterceptor(apiKey string, protectedMethods map[string]bool) grpc.UnaryServerInterceptor {
	apiKeyBytes := []byte(apiKey)
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		// Skip authentication for non-protected methods
		if !protectedMethods[info.FullMethod] {
			return handler(ctx, req)
		}

		// Extract metadata from context
		md, ok := metadata.FromIncomingContext(ctx)
		if !ok {
			grpcAuthRejectionsTotal.WithLabelValues(info.FullMethod).Inc()
			return nil, status.Error(codes.Unauthenticated, "missing metadata")
		}

		// Get API key from metadata
		keys := md.Get(apiKeyHeader)
		if len(keys) == 0 {
			grpcAuthRejectionsTotal.WithLabelValues(info.FullMethod).Inc()
			return nil, status.Error(codes.Unauthenticated, "missing API key")
		}

		// Compare equal-length keys in constant time. Different lengths are
		// rejected immediately, so this does not hide the configured key length.
		if subtle.ConstantTimeCompare([]byte(keys[0]), apiKeyBytes) != 1 {
			grpcAuthRejectionsTotal.WithLabelValues(info.FullMethod).Inc()
			return nil, status.Error(codes.Unauthenticated, "invalid API key")
		}

		// Add authentication info to context for logging
		newCtx := context.WithValue(ctx, authenticatedKey, true)

		// Proceed with the handler
		return handler(newCtx, req)
	}
}

// CreatePanicRecoveryUnaryInterceptor returns a unary server interceptor that
// turns a panicking handler into an Internal gRPC error instead of letting the
// panic unwind through grpc-go, which does not recover handler panics and would
// take the whole process down. A malformed request that trips a bug in a single
// handler must not be able to kill a service that owns chain state.
func CreatePanicRecoveryUnaryInterceptor(logger ulogger.Logger, serviceName string) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp interface{}, err error) {
		defer func() {
			if r := recover(); r != nil {
				grpcPanicsRecoveredTotal.WithLabelValues(serviceName, info.FullMethod).Inc()

				if logger != nil {
					logger.Errorf("[%s] panic recovered in %s: %v - %s", serviceName, info.FullMethod, r, singleLineStack())
				}

				resp = nil
				err = status.Error(codes.Internal, "internal error")
			}
		}()

		return handler(ctx, req)
	}
}

// CreatePanicRecoveryStreamInterceptor is the streaming counterpart of
// CreatePanicRecoveryUnaryInterceptor.
func CreatePanicRecoveryStreamInterceptor(logger ulogger.Logger, serviceName string) grpc.StreamServerInterceptor {
	return func(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
		defer func() {
			if r := recover(); r != nil {
				grpcPanicsRecoveredTotal.WithLabelValues(serviceName, info.FullMethod).Inc()

				if logger != nil {
					logger.Errorf("[%s] panic recovered in %s: %v - %s", serviceName, info.FullMethod, r, singleLineStack())
				}

				err = status.Error(codes.Internal, "internal error")
			}
		}()

		return handler(srv, ss)
	}
}

// singleLineStack renders the current stack trace on one line, so a recovered
// panic still produces a single-line log message per the logging convention.
func singleLineStack() string {
	return strings.ReplaceAll(string(debug.Stack()), "\n", " | ")
}
