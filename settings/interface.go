package settings

import (
	"fmt"
	"math"
	"net/url"
	"time"

	"github.com/bsv-blockchain/go-chaincfg"
)

// listen mode constants
const (
	ListenModeFull       = "full"
	ListenModeListenOnly = "listen_only"
	ListenModeSilent     = "silent"
)

// Settings is the main configuration structure containing all Teranode settings.
// Individual settings categories are defined in separate files for organization.

// Pruner block trigger mode constants
const (
	PrunerBlockTriggerOnBlockPersisted = "OnBlockPersisted" // Trigger on BlockPersisted notifications (default)
	PrunerBlockTriggerOnBlockMined     = "OnBlockMined"     // Trigger on Block notifications with mined_set=true
)

type Settings struct {
	Commit                       string   `key:"-"` // Runtime-computed from build info
	Version                      string   `key:"-"` // Runtime-computed from build info
	Context                      string   `key:"-"` // Runtime-computed from config context
	IsAllInOneMode               bool     `key:"-"` // Runtime-computed: true if daemon is running multiple services in a single process
	ServiceName                  string   `key:"SERVICE_NAME" desc:"Service name identifier" default:"teranode" category:"Global" usage:"Used for logging and identification" type:"string" longdesc:"### Purpose\nIdentifies which Teranode service (blockchain, validator, p2p, etc.) generated each log entry or trace span.\n\n### How It Works\n- Embedded in OpenTelemetry traces via semconv.ServiceNameKey\n- Appears in all log messages\n- Used by util/tracing/otel.go during tracer initialization\n\n### Recommendations\n- Use descriptive names like **teranode-validator** or **teranode-blockchain** for easier debugging\n- Default value **teranode** is suitable for single-service deployments"`
	TracingEnabled               bool     `key:"tracing_enabled" desc:"Enable OpenTelemetry distributed tracing" default:"false" category:"Global" usage:"Enable for debugging request flows across services" type:"bool" longdesc:"### Purpose\nMaster switch for OpenTelemetry distributed tracing across all Teranode services.\n\n### How It Works\n- When enabled, initializes OTLP HTTP exporter in daemon/daemon_services.go and util/tracing/otel.go\n- Sends trace data to TracingCollectorURL (typically Jaeger)\n- Captures request flows across gRPC boundaries, Kafka message processing, and database operations\n- When disabled, all tracing operations become no-ops via atomic flag check for zero performance overhead\n\n### Recommendations\n- **true** - Enable for debugging microservice interactions and performance bottlenecks\n- **false** (default) - Disable when tracing infrastructure is not available"`
	TracingSampleRate            float64  `key:"tracing_SampleRate" desc:"Percentage of requests to trace (0.0 to 1.0)" default:"0.01" category:"Global" usage:"Lower values reduce overhead; 0.01 = 1% of requests" type:"float64" longdesc:"### Purpose\nControls what fraction of requests generate trace spans for distributed tracing.\n\n### How It Works\nImplemented via sdktrace.TraceIDRatioBased() in util/tracing/otel.go. Impact is minimal when disabled but increases linearly with sample rate.\n\n### Values\n- **0.0** - No tracing\n- **0.01** (default) - 1% of requests\n- **1.0** - Trace everything\n\n### Trade-offs\n| Setting | Benefit | Drawback |\n|---------|---------|----------|\n| Lower (0.001-0.01) | Reduced overhead and storage costs | Fewer traces for debugging |\n| Higher (0.1-1.0) | Comprehensive debugging data | Increased collector load and storage |\n\n### Recommendations\n- **0.01** (default) - Good balance for production\n- Increase temporarily during active debugging sessions"`
	TracingCollectorURL          *url.URL `key:"tracing_collector_url" desc:"OpenTelemetry collector endpoint for trace data" default:"http://localhost:4318" category:"Global" usage:"Point to your OTLP-compatible collector" type:"url" longdesc:"### Purpose\nSpecifies the OTLP HTTP endpoint URL for sending OpenTelemetry trace data.\n\n### How It Works\n- Configured in util/tracing/otel.go via otlptracehttp.WithEndpoint()\n- Traces are batched and sent every second via sdktrace.WithBatchTimeout()\n- Connection errors during initialization are logged but do not prevent service startup\n- Invalid URLs cause tracer initialization to fail with \"failed to create OTLP exporter\" error\n\n### Format\n**http(s)://host:port** - OTLP-compatible collector endpoint.\n\n### Examples\n- **http://localhost:4318** - Local Jaeger collector (default)\n- **https://tempo.internal:4318** - Grafana Tempo\n- **https://api.honeycomb.io:443** - Honeycomb\n\n### Recommendations\n- Use your OTLP-compatible observability backend (Jaeger, Grafana Tempo, Honeycomb)\n- Default is suitable for local development only"`
	ClientName                   string   `key:"clientName" desc:"Client identifier for peer connections" default:"defaultClientName" category:"Global" usage:"Identifies this node to other peers" type:"string" longdesc:"### Purpose\nProvides a human-readable identifier for this Teranode instance in peer-to-peer communications.\n\n### How It Works\n- Used by services/p2p/Server.go to populate ClientName field in peer handshake messages\n- Visible in peer lists via Asset HTTP API /peers endpoint\n- Appears in P2P service responses\n\n### Examples\n- **miner-01** - Mining node identifier\n- **validator-west** - Regional validator\n- **archive-node-1** - Archive node\n\n### Recommendations\n- Use unique names per node for easier debugging\n- Default value **defaultClientName** is suitable for single-node testing only"`
	DataFolder                   string   `key:"dataFolder" desc:"Base directory for storing blockchain data files" default:"data" category:"Global" usage:"Ensure sufficient disk space and appropriate permissions" type:"string" longdesc:"### Purpose\nRoot directory for all persistent Teranode data storage, essential for state persistence across restarts.\n\n### How It Works\nEach service creates subdirectories within this folder:\n- data/blockchain/ - Blockchain state\n- data/utxo/ - UTXO data\n\nContents include SQLite databases, file-based blob stores, and checkpoint files.\n\n### Format\nAbsolute or relative path. Relative paths are resolved from the working directory.\n\n### Recommendations\n- Must have write permissions for the process user\n- For production, point to a dedicated volume with sufficient capacity for blockchain growth (TBs)\n- **data** (default) - Suitable for development only"`
	SecurityLevelHTTP            int      `key:"securityLevelHTTP" desc:"HTTP security level (0=HTTP, non-zero=HTTPS)" default:"0" category:"Global" usage:"Set to 1 or higher and provide certificates for HTTPS" type:"int" longdesc:"### Purpose\nControls HTTP transport security for Asset HTTP server and P2P WebSocket connections.\n\n### How It Works\nUsed by services/asset/httpimpl/http.go and services/p2p/Server.go to determine whether to call e.Server.Serve() (HTTP) or e.Server.ServeTLS() (HTTPS).\n\n### Values\n- **0** - Plain HTTP (insecure)\n- **1 or higher** - HTTPS with TLS encryption\n\n### Security\nWhen set to non-zero, both ServerCertFile and ServerKeyFile must be provided and valid, otherwise service startup fails with certificate errors.\n\n### Recommendations\n- **Production**: Always use HTTPS (non-zero) to encrypt sensitive blockchain data and API credentials in transit\n- **Development**: HTTP (0) is acceptable for local testing only"`
	ServerCertFile               string   `key:"server_certFile" desc:"Path to TLS certificate file for HTTPS" default:"" category:"Global" usage:"Required when securityLevelHTTP > 0" type:"string" longdesc:"### Purpose\nSpecifies the file path to PEM-encoded TLS certificate used for HTTPS connections.\n\n### How It Works\nReferenced by services/asset/httpimpl/http.go during Start() for HTTPS server initialization. Used in conjunction with ServerKeyFile to establish TLS sessions.\n\n### Format\nAbsolute or relative path to PEM-encoded certificate file.\n\n### Recommendations\n- Required when SecurityLevelHTTP is non-zero\n- File must be readable by the Teranode process\n- Certificate sources: Let's Encrypt (production), Internal PKI, or self-signed (testing only)\n\n### Warning\nStartup fails with \"server_certFile is required for HTTPS\" error if missing when HTTPS is enabled."`
	ServerKeyFile                string   `key:"server_keyFile" desc:"Path to TLS private key file for HTTPS" default:"" category:"Global" usage:"Required when securityLevelHTTP > 0" type:"string" longdesc:"### Purpose\nSpecifies the file path to PEM-encoded TLS private key corresponding to ServerCertFile.\n\n### How It Works\nUsed by services/asset/httpimpl/http.go during HTTPS server startup via e.Server.ServeTLS().\n\n### Format\nAbsolute or relative path to PEM-encoded private key file.\n\n### Security\n- Private key must remain confidential\n- File permissions should be restrictive (600 or 400)\n- Compromise of this key allows man-in-the-middle attacks on HTTPS connections\n- For production, store securely and rotate periodically\n\n### Warning\nStartup fails with \"server_keyFile is required for HTTPS\" error if missing when HTTPS is enabled."`
	Logger                       string   `key:"logger" desc:"Logger configuration string" default:"" category:"Global" usage:"Leave empty for default logging behavior" type:"string" longdesc:"### Purpose\nReserved logger configuration string for advanced logging setup.\n\n### How It Works\nWhen empty, logging is initialized via ulogger package with standard zerolog-based output to stdout/stderr. Default logging behavior is configured via LogLevel, PrettyLogs, and JSONLogging settings.\n\n### Recommendations\n- Leave empty to use default logging behavior\n- May support future logger-specific configurations like custom formatters, output destinations, and log routing rules"`
	LogLevel                     string   `key:"logLevel" desc:"Application log level (DEBUG, INFO, WARN, ERROR, FATAL)" default:"INFO" category:"Global" usage:"Lower levels generate more logs" type:"string" longdesc:"### Purpose\nControls global logging verbosity across all Teranode services.\n\n### How It Works\nConfigured via gocore.Config() and checked by ulogger throughout the codebase. Debug subsystem flags (debug_all, debug_file, etc.) require DEBUG level to emit output.\n\n### Values\n- **DEBUG** - Most verbose: detailed operation traces, database queries, cache hits/misses, gRPC calls\n- **INFO** (default) - Normal operations, transactions, blocks\n- **WARN** - Warnings and potential issues\n- **ERROR** - Error conditions\n- **FATAL** - Least verbose: critical failures only\n\n### Trade-offs\n| Setting | Benefit | Drawback |\n|---------|---------|----------|\n| DEBUG | Detailed traces for troubleshooting | High log volume, may impact performance |\n| INFO | Balanced operational visibility | Less detail for debugging |\n| WARN+ | Minimal log volume | May miss important context |\n\n### Recommendations\n- **Production**: Use INFO with selective DEBUG for troubleshooting\n- **Development**: DEBUG for detailed traces"`
	PrettyLogs                   bool     `key:"prettyLogs" desc:"Enable human-readable log formatting" default:"true" category:"Global" usage:"Useful for development; disable in production for structured logs" type:"bool" longdesc:"### Purpose\nEnables human-readable, color-coded log formatting for local development and debugging.\n\n### How It Works\n- When enabled, logs are formatted with colors, indentation, and readable timestamps via zerolog ConsoleWriter\n- When disabled, logs use compact machine-readable format without colors\n- Cannot be changed at runtime - requires service restart\n\n### Values\n- **true** (default) - Human-readable formatting with colors\n- **false** - Compact machine-readable format\n\n### Warning\nMutually exclusive with JSONLogging - enabling both results in undefined behavior.\n\n### Recommendations\n- **Development**: Enable for better readability\n- **Production**: Disable for consistent parsing by log aggregation tools (ELK, Splunk, Grafana Loki)"`
	JSONLogging                  bool     `key:"jsonLogging" desc:"Enable JSON-formatted log output" default:"false" category:"Global" usage:"Recommended for production log aggregation systems" type:"bool" longdesc:"### Purpose\nEnables structured JSON log output for production log aggregation and analysis systems.\n\n### How It Works\nEach log line is a JSON object with fields: level, msg, timestamp, service, and context-specific fields. Implemented in ulogger package via gocore.Config jsonLogging setting. Cannot be changed at runtime.\n\n### Values\n- **true** - JSON-formatted output for machine parsing\n- **false** (default) - Standard text output\n\n### Warning\nMutually exclusive with PrettyLogs - enabling both results in undefined behavior.\n\n### Recommendations\n- **Production**: Enable for log processing pipelines (Elasticsearch, Loki, Splunk, CloudWatch Logs)\n- **Development**: Disable for human readability"`
	Debug                        DebugSettings
	ProfilerAddr                 string `key:"profilerAddr" desc:"Address for pprof profiler server" default:"" category:"Global" usage:"Enable for runtime profiling (e.g., localhost:6060)" type:"string" longdesc:"### Purpose\nSpecifies the TCP address for Go pprof HTTP profiling server, essential for diagnosing performance issues, memory leaks, and goroutine deadlocks.\n\n### How It Works\nWhen set, starts an HTTP server exposing at /debug/pprof/: CPU profiles, memory profiles, goroutine dumps, and other runtime diagnostics. Used by daemon/daemon_services.go startProfilerAndMetrics(). The memory analyzer at /debug/memory is registered only when this address is loopback-bound (localhost, 127.0.0.1, ::1); on any other bind it answers 404 because its output lists exact process address mappings.\n\n### Format\n**host:port** or **:port** for binding.\n\n### Examples\n- **localhost:6060** - Localhost only (recommended)\n- **:6060** - All interfaces\n- **empty** - Profiling disabled (default)\n\n### Security\nProfiler exposes internal process state - bind to localhost in production or use firewall rules to restrict access. /debug/memory (plain-text exact address mappings, ASLR-relevant) is not served on a non-loopback bind; pprof proto profiles still embed the mapping table, so restrict the whole listener where possible."`
	BlockProfileRate             int    `key:"profiler_blockProfileRate" desc:"Rate for runtime block profiling (ns per sample)" default:"0" category:"Global" usage:"Enable to capture goroutine blocking events" type:"int" longdesc:"### Purpose\nEnables runtime block profiling so /debug/pprof/block reports goroutine blocking events (channel sends/recvs, mutex waits, system calls).\n\n### How It Works\nThe value is passed to runtime.SetBlockProfileRate. With rate r, a blocking event lasting d nanoseconds is sampled with probability d/r (events shorter than r are sampled at rate d/r). Sampling overhead is small.\n\n### Values\n- **0** (default) - Disabled\n- **1000000** (1ms granularity) - Recommended for production debugging\n- **1** - Sample every event (high overhead, only for short investigations)\n\n### Recommendations\nLeave at 0 in normal production; enable when investigating wait-time hotspots that CPU profiles cannot reveal."`
	MutexProfileFraction         int    `key:"profiler_mutexProfileFraction" desc:"Fraction for runtime mutex contention profiling" default:"0" category:"Global" usage:"Enable to capture mutex contention" type:"int" longdesc:"### Purpose\nEnables runtime mutex contention profiling so /debug/pprof/mutex reports mutex waiters.\n\n### How It Works\nThe value is passed to runtime.SetMutexProfileFraction. On average 1 in every f mutex contention events is reported. Higher = lower sampling, less overhead.\n\n### Values\n- **0** (default) - Disabled\n- **100** - Recommended for production debugging (1 in 100 events sampled)\n- **1** - Sample every event (high overhead)\n\n### Recommendations\nLeave at 0 in normal production; enable when investigating per-mutex contention identified by goroutine dumps."`
	StatsPrefix                  string `key:"stats_prefix" desc:"Prefix for metrics names" default:"gocore" category:"Global" usage:"Used to namespace metrics in monitoring systems" type:"string" longdesc:"### Purpose\nNamespace prefix for gocore stats metrics to avoid naming collisions when running multiple Teranode instances.\n\n### How It Works\nPrepended to all metric names exposed via gocore stats system (/stats endpoint). Used by cmd/seeder/seeder.go when registering stats handlers. Does not affect Prometheus metrics, which use different labeling.\n\n### Examples\n- **node1** - Metrics appear as node1.stat_name\n- **gocore** (default) - Metrics appear as gocore.stat_name\n\n### Recommendations\n- Use in multi-instance deployments to distinguish metrics from different nodes\n- Override to an empty string for no prefix"`
	PrometheusEndpoint           string `key:"prometheusEndpoint" desc:"Endpoint path for Prometheus metrics" default:"" category:"Global" usage:"Standard Prometheus scraping endpoint" type:"string" longdesc:"### Purpose\nHTTP endpoint path for Prometheus metrics scraping.\n\n### How It Works\nWhen ProfilerAddr is set, Prometheus handler exposes: gRPC call counts (if UsePrometheusGRPCMetrics enabled), database pool stats, Kafka producer/consumer metrics, and custom business metrics. Scraped periodically by Prometheus server for time-series monitoring and alerting.\n\n### Format\nHTTP path starting with /.\n\n### Values\n- **empty** (default) - Prometheus metrics endpoint not mounted\n- **/metrics** - Standard Prometheus convention\n\n### Recommendations\n- Set to /metrics to enable scraping\n- Non-standard values require Prometheus scrape_configs adjustment"`
	HealthCheckHTTPListenAddress string `key:"health_check_httpListenAddress" desc:"Health check HTTP listen address" default:":8000" category:"Global" usage:"Endpoint for health checks (e.g., :8080/health)" type:"string" longdesc:"### Purpose\nSpecifies the TCP listen address for dedicated health check HTTP endpoint, essential for container orchestration and load balancer health monitoring.\n\n### How It Works\nUsed by daemon/daemon.go to start a lightweight HTTP server via util.GetListener() that responds to health check requests (typically at /health).\n\n### Format\n- **:port** - Listen on all interfaces\n- **host:port** - Listen on specific interface\n- **:8000** (default)\n\n### Recommendations\n- Essential for Kubernetes liveness/readiness probes and Docker healthchecks\n- Separate from main service ports to allow health checks during service degradation\n\n### Security\nShould be accessible from orchestration platform but not publicly exposed."`
	UseDatadogProfiler           bool   `key:"use_datadog_profiler" desc:"Enable Datadog profiler integration" default:"false" category:"Global" usage:"Requires Datadog agent and configuration" type:"bool" longdesc:"### Purpose\nEnables Datadog continuous profiler integration for production performance monitoring.\n\n### How It Works\nInitializes Datadog profiler in daemon/daemon_services.go via datadogProfiler() collecting: CPU profiles, heap allocations, goroutine counts, and mutex contention data. Minimal overhead (typically <1%).\n\n### Values\n- **true** - Enable Datadog profiling (requires Datadog agent)\n- **false** (default) - Profiling disabled\n\n### Requirements\nWhen enabled, requires Datadog agent running and proper DD_* environment variables: DD_SERVICE, DD_ENV, DD_VERSION, DD_AGENT_HOST.\n\n### Recommendations\n- **Production**: Enable for observability (complements Prometheus metrics with code-level insights)\n- **Development**: Leave disabled unless testing Datadog integration"`
	LocalTestStartFromState      string `key:"local_test_start_from_state" desc:"Load initial state from file for testing" default:"" category:"Global" usage:"Used for testing specific blockchain states" type:"string" longdesc:"### Purpose\nFile path to blockchain state snapshot for initializing test environments with specific blockchain heights and UTXO sets.\n\n### How It Works\nWhen set, blockchain service loads serialized state from this file during initialization. Enables testing of specific blockchain conditions without replaying entire chain history: deep reorgs, large UTXO sets, specific consensus scenarios.\n\n### Format\nAbsolute or relative path to serialized state file.\n\n### Values\n- **empty** (default) - Start from genesis\n- **path/to/state** - Load from snapshot file\n\n### Warning\nUsed exclusively in testing scenarios. Should always be empty in production deployments."`
	PostgresCheckAddress         string `key:"postgres_check_address" desc:"PostgreSQL health check address" default:"localhost:5432" category:"Postgres" usage:"Used for database connection validation" type:"string" longdesc:"### Purpose\nPostgreSQL server address used for database connectivity health checks during startup.\n\n### How It Works\nUsed by daemon/daemon.go waitForPostgresToStart() when -wait_for_postgres=1 command-line flag is provided. Service initialization blocks until successful connection, preventing startup failures when PostgreSQL starts slower than Teranode. Timeout and retry logic ensure graceful handling of temporary unavailability.\n\n### Format\n**host:port** (e.g., localhost:5432 or postgres.example.com:5432)\n\n### Recommendations\n- Essential for containerized deployments (Docker Compose, Kubernetes) where startup order is not guaranteed\n- Should match the actual PostgreSQL host used by Blockchain store and other services"`
	Postgres                     PostgresSettings
	UseCgoVerifier               bool             `key:"use_cgo_verifier" desc:"Use CGO-based transaction verifier" default:"true" category:"Global" usage:"Faster verification but requires CGO" type:"bool" longdesc:"### Purpose\nEnables CGO-based Bitcoin transaction signature verification using optimized C libraries (libsecp256k1).\n\n### How It Works\n- When enabled, uses faster C implementation for ECDSA signature verification (typically 3-5x faster than pure Go)\n- When disabled, falls back to pure Go implementation (slower but eliminates CGO dependency)\n\n### Values\n- **true** (default) - Use CGO-based verifier (faster, requires CGO)\n- **false** - Use pure Go verifier (portable)\n\n### Trade-offs\n| Setting | Benefit | Drawback |\n|---------|---------|----------|\n| Enabled | 3-5x faster verification | Requires CGO, complicates cross-compilation |\n| Disabled | Portable, deterministic builds | Slower verification |\n\n### Recommendations\n- **Production**: Enable for high-throughput nodes\n- **Development**: Disable if encountering CGO build/runtime issues"`
	GRPCResolver                 string           `key:"grpc_resolver" desc:"gRPC resolver scheme" default:"" category:"Global" usage:"Used for service discovery (dns, passthrough)" type:"string" longdesc:"### Purpose\nSpecifies the gRPC name resolution scheme for service discovery in distributed deployments.\n\n### How It Works\nUsed by util/grpc_helper.go GetGRPCClient() to resolve service addresses. Affects all gRPC client connections across all services. When empty (the default), effectively resolves to dns via resolver.SetDefaultScheme().\n\n### Values\n- **empty** (default) - Effectively dns: standard DNS resolution (supports SRV records for load balancing)\n- **passthrough** - Address used as-is without resolution\n- **kubernetes** - Integrates with k8s service discovery\n- Custom resolvers for service mesh integration (Consul, Etcd, etc.)\n\n### Recommendations\n- **empty/dns** - Suitable for most deployments\n- **passthrough** - When using explicit IP addresses or service mesh proxies"`
	GRPCMaxRetries               int              `key:"grpc_max_retries" desc:"Maximum gRPC retry attempts" default:"40" category:"Global" usage:"Applies to all gRPC client calls" type:"int" longdesc:"### Purpose\nControls the maximum number of retry attempts for failed gRPC calls across all service-to-service communications.\n\n### How It Works\nApplied by util/grpc_helper.go GetGRPCClient() to all gRPC clients (blockchain, validator, propagation, p2p, blockvalidation, blockassembly). Retries on connection errors, timeouts, and unavailable status. No retries on invalid request, auth failure, or other application errors. Individual services may override with service-specific settings.\n\n### Trade-offs\n| Setting | Benefit | Drawback |\n|---------|---------|----------|\n| Higher | Increased resilience to transient failures | May delay error reporting |\n| Lower | Faster failure detection | Reduced tolerance for temporary issues |\n\n### Recommendations\n- **40** (default) - Tolerates extended peer/service unavailability (e.g. during restarts or rolling deploys)\n- Increase further for very unreliable networks\n- Decrease for faster failure detection"`
	GRPCRetryBackoff             time.Duration    `key:"grpc_retry_backoff" desc:"gRPC retry backoff duration" default:"250ms" category:"Global" usage:"Exponential backoff starting duration" type:"duration" longdesc:"### Purpose\nSets the initial backoff duration between gRPC retry attempts, used for exponential backoff calculation.\n\n### How It Works\nWhen a gRPC call fails with retryable error: client waits this duration before first retry, then duration doubles for subsequent retries (exponential backoff). Applied via util/grpc_helper.go to all gRPC clients. Works in conjunction with GRPCMaxRetries to define total retry window.\n\n### Trade-offs\n| Setting | Benefit | Drawback |\n|---------|---------|----------|\n| Lower | Faster recovery from transient failures | Risk overwhelming recovering services |\n| Higher | Reduced server load during issues | Increased perceived latency |\n\n### Recommendations\n- **250ms** (default) - Good balance for most environments\n- Increase for services with longer recovery times"`
	SecurityLevelGRPC            int              `key:"security_level_grpc" desc:"gRPC security level (0=insecure, non-zero=TLS)" default:"0" category:"Global" usage:"Set to 1 or higher for TLS" type:"int" longdesc:"### Purpose\nControls TLS encryption for all inter-service gRPC communications.\n\n### How It Works\nImplemented in util/grpc_helper.go GetGRPCClient() which creates insecure.NewCredentials() for value 0 or credentials.NewTLS() for non-zero values. When non-zero, requires certificate configuration.\n\n### Values\n- **0** (default) - Insecure plaintext connections\n- **1 or higher** - TLS encryption for gRPC channels\n\n### Recommendations\n- **Production**: Use TLS (non-zero) when gRPC traffic crosses untrusted networks\n- **Internal cluster**: May use plaintext (0) for performance if network is isolated\n\n### Security\nPlaintext connections expose all inter-service communication to network-level eavesdropping."`
	UsePrometheusGRPCMetrics     bool             `key:"use_prometheus_grpc_metrics" desc:"Enable Prometheus metrics for gRPC" default:"true" category:"Global" usage:"Adds gRPC call metrics to Prometheus" type:"bool" longdesc:"### Purpose\nEnables Prometheus metrics collection for all gRPC method calls across all services.\n\n### How It Works\nInstruments gRPC clients and servers with method-level metrics: call counts, durations, error rates, and message sizes. Implemented via grpc-ecosystem/go-grpc-middleware/providers/prometheus in util/grpc_helper.go. Metrics exposed via PrometheusEndpoint for Prometheus scraping with labels: service, method, status_code.\n\n### Values\n- **true** (default) - Enable gRPC metrics collection\n- **false** - Metrics disabled\n\n### Recommendations\n- Enable for monitoring inter-service communication health, identifying slow methods, and detecting error spikes\n- Minimal overhead when enabled"`
	GRPCEnableReflection         bool             `key:"grpc_enable_reflection" desc:"Enable gRPC server reflection" default:"false" category:"Global" usage:"Opt in for development diagnostics" type:"bool" longdesc:"Disabled by default on all shared gRPC servers. Enable only for development diagnostics. Blockchain reflection requires the service API key."`
	GRPCAdminAPIKey              string           `redact:"true" key:"grpc_admin_api_key" desc:"Shared gRPC service API key" default:"" category:"Global" usage:"Required by Blockchain and its clients" type:"string" longdesc:"### Purpose\nShared credential for Blockchain RPCs and protected P2P/Legacy operations.\n\n### Blockchain\nRequired in every environment, including development. Empty, placeholder and weak keys (under 16 characters) cause a startup configuration error. All unary and streaming methods except HealthGRPC require x-api-key. HTTP invalidate/revalidate require authenticated POST requests; /health remains public.\n\n### Deployment\nGenerate a random secret of 32+ characters and supply the same value to all services and CLI clients through the environment or a secret store. Never commit credentials. A key set in a settings file is masked in the startup settings dumps but held in clear in the file. Upgrade credential-capable clients first and Blockchain last, or perform a coordinated restart.\n\n### Transport\nThe key travels in plaintext at security_level_grpc=0. Use verified TLS across untrusted networks; level 3 verifies client certificates too.\n\n### Other services\nP2P and Legacy retain their existing random-key fail-closed behavior for unset or placeholder admin keys."`
	BlobHTTPAuthToken            string           `redact:"true" key:"blob_httpAuthToken" desc:"Shared secret the HTTP blob store client presents on writes" default:"" category:"Global" usage:"Must match the blob server's blockpersister_httpAuthToken" type:"string" longdesc:"### Purpose\nToken the HTTP blob store client presents on POST, PATCH and DELETE for every http:// blob store (tx, subtree, temp, block, block-persister, pruner and external stores).\n\n### How It Works\nSent as 'Authorization: Bearer <token>' on mutating requests only; GET and HEAD carry no credential. Stores built by the daemon and its services pass this value explicitly, so each settings context resolves its own token. Standalone tools that do not pass it fall back to reading blob_httpAuthToken in the process settings context.\n\n### Values\n- **empty** (default) - No credential is sent; a blob server with a token configured refuses every write with 401\n- **random string** - Must equal the server's blockpersister_httpAuthToken\n\n### Recommendations\n- Set it in the environment. A value in a settings file is masked in the startup dump but held in clear in the file; never put it in the committed settings.conf.\n- Never place the token in a blob store URL: store URLs are logged verbatim, and a URL carrying an authToken query parameter is rejected."`
	ChainCfgParams               *chaincfg.Params `key:"-"` // Runtime-derived; exported separately as the "network" setting
	Policy                       *PolicySettings
	Kafka                        KafkaSettings
	Aerospike                    AerospikeSettings
	Alert                        AlertSettings
	Asset                        AssetSettings
	Block                        BlockSettings
	BlockPersister               BlockPersisterSettings
	BlockAssembly                BlockAssemblySettings
	BlockChain                   BlockChainSettings
	BlockValidation              BlockValidationSettings
	// AdaptiveFetch is a single, top-level configuration shared by both
	// blockvalidation and subtreevalidation. It is deliberately defined once
	// at the root of Settings (rather than embedded in each service's struct)
	// so that ExportMetadata() emits each adaptive_fetch_* key exactly once.
	AdaptiveFetch              AdaptiveFetchSettings
	Validator                  ValidatorSettings
	Region                     RegionSettings
	Advertising                AdvertisingSettings
	UtxoStore                  UtxoStoreSettings
	P2P                        P2PSettings
	Coinbase                   CoinbaseSettings
	SubtreeValidation          SubtreeValidationSettings
	Legacy                     LegacySettings
	Propagation                PropagationSettings
	RPC                        RPCSettings
	Faucet                     FaucetSettings
	Dashboard                  DashboardSettings
	Pruner                     PrunerSettings
	Probe                      ProbeSettings
	GCTuning                   GCTuningSettings
	GRPC                       GRPCSettings
	GlobalBlockHeightRetention uint32        `key:"global_blockHeightRetention" desc:"Number of blocks to retain data for (default: ~2 days)" default:"288" category:"Global" usage:"Higher values use more storage but allow deeper reorgs" type:"uint32" longdesc:"### Purpose\nControls the default number of blocks to retain data for across all services before pruning.\n\n### How It Works\nUsed as base value for service-specific retention calculations via UtxoStore.BlockHeightRetentionAdjustment and SubtreeValidation.BlockHeightRetentionAdjustment. Services call GetUtxoStoreBlockHeightRetention() and GetSubtreeValidationBlockHeightRetention() which add adjustments to this global value. The utxoset store applies the UTXO store adjustment as well. Affects old blocks, transactions, UTXO history, and Merkle tree data.\n\n### Values\n- **288** (default) - Approximately 2 days of blockchain history (with 10-minute block target)\n- Higher values for deeper reorg support\n\n### Trade-offs\n| Setting | Benefit | Drawback |\n|---------|---------|----------|\n| Higher | Deeper reorg handling, longer data availability | More storage consumption |\n| Lower | Reduced storage requirements | Limited reorg depth |\n\n### Recommendations\n- **288** (default) - Suitable for most deployments\n- Increase for archive nodes or environments requiring deeper history"`
	BatcherDrainMode           bool          `key:"batcher_drainMode" desc:"Enable drain mode for all go-batcher instances" default:"false" category:"Global" usage:"Reduces per-item latency by draining all available items immediately" type:"bool" longdesc:"### Purpose\nEnables drain mode across all go-batcher instances in the system, fundamentally changing batching behavior for lower latency.\n\n### How It Works\nWhen enabled, the batcher worker drains all currently-available items from the channel (up to the size cap) and fires immediately, instead of accumulating to the size threshold or waiting for the timeout. This produces adaptive batch sizes that naturally scale with throughput: at low throughput, batches are small with near-zero latency; at high throughput, batches grow larger as more items queue during processing.\n\n### Values\n- **false** (default) - Standard batching: waits for size or timeout\n- **true** - Drain mode: processes all available items immediately\n\n### Recommendations\n- Enable for high-throughput deployments where per-item latency matters\n- Size becomes a max cap, timeout becomes an irrelevant safety net"`
	BatcherBackground          bool          `key:"batcher_background" desc:"Enable background (async) batch callback execution" default:"true" category:"Global" usage:"Batch callbacks run in goroutines, worker never blocks on I/O" type:"bool" longdesc:"### Purpose\nControls whether batch callbacks execute asynchronously in separate goroutines (true) or synchronously in the single worker goroutine (false).\n\n### How It Works\nWhen true, the batcher worker spawns a goroutine (or dispatches to a worker pool) for each batch callback, then immediately starts assembling the next batch. When false, the worker blocks until the callback completes before processing more items.\n\n### Values\n- **true** (default) - Concurrent batch execution; worker never blocks on Aerospike/gRPC round-trips\n- **false** - Serial execution; only one batch in-flight at a time per batcher\n\n### Recommendations\n- Keep true for production. Pair with utxostore_batcherMaxConcurrent to cap parallelism.\n- Only set false for debugging or when strict ordering of batch callbacks is required."`
	ServiceManagerStopTimeout  time.Duration `key:"service_manager_stopTimeout" desc:"Per-service graceful Stop() timeout during daemon shutdown" default:"30s" category:"Global" usage:"Must be long enough for Kafka flushes and batcher drains" type:"duration" longdesc:"### Purpose\nBounds how long the ServiceManager waits for each service's Stop() during shutdown, applied per service in reverse registration order.\n\n### How It Works\nUsed by util/servicemanager.ServiceManager.Wait(); each Stop() runs under a context with this timeout. A too-short value cuts off Kafka producer flushes and go-batcher drains mid-shutdown, losing queued work.\n\n### Values\n- **30s** (default) - Conservative window that accommodates Kafka flushes and batcher drains\n\n### Recommendations\n- Keep at or above the default; increase for deployments with large in-flight batches."`
}

// GetUtxoStoreBlockHeightRetention calculates the effective block height retention for UTXO store
// by adding the adjustment to the global value. Returns 0 if the result would be negative.
func (s *Settings) GetUtxoStoreBlockHeightRetention() uint32 {
	result := int64(s.GlobalBlockHeightRetention) + int64(s.UtxoStore.BlockHeightRetentionAdjustment)
	if result < 0 {
		return 0
	}

	return uint32(result)
}

// LaneDepth is how deep a main-chain block must be before the lane index folds its rows into
// the floors. The floor anchor, how far back the stored floors are kept (twice this), and the
// depth at which the pruner's lane rule calls a position settled all read it, so they cannot
// disagree. It is the larger of the UTXO store retention (GetUtxoStoreBlockHeightRetention) and
// the coinbase maturity: at retention 288 and maturity 100 it is 288, at retention 8 it is 100.
// With utxostore_allowRetentionBelowReorgDepth on it is the retention alone, 8 there, for a
// network that never forks deeper than that (LaneDepthLowered). A retention of 0 keeps data for
// good, so it never lowers the depth. It is never 0.
func (s *Settings) LaneDepth() uint32 {
	depth, _ := s.laneDepth()

	return depth
}

// LaneDepthLowered returns a warning when utxostore_allowRetentionBelowReorgDepth lowers LaneDepth
// below the coinbase maturity, naming both values, and "" otherwise.
func (s *Settings) LaneDepthLowered() string {
	depth, maturity := s.laneDepth()
	if depth >= maturity {
		return ""
	}

	return fmt.Sprintf("utxostore_allowRetentionBelowReorgDepth lowers the lane index depth to the UTXO store retention %d, below the coinbase maturity %d: the index folds, the floors anchor and the pruner's lane rule settles at %d blocks, so a reorg deeper than %d blocks fails", depth, maturity, depth, depth)
}

// laneDepthBeforeRetention is the fixed lane depth before it followed the UTXO store retention
// (lane.DefaultSettleDepth): a floor writer still running that release anchors this far below its tip.
const laneDepthBeforeRetention = 100

// LaneLateRowDepth is how far below the highest stored block a block must be for a lane map row
// inserted for it to be late (stores/blockchain/sql markLateRows): the UTXO store retention, or the
// lane depth when the retention is 0, and at most 100, the fixed depth floor writers used before the
// lane depth followed the retention. Every live floor writer anchors at least this far below its
// tip, at any lane depth, with or without utxostore_allowRetentionBelowReorgDepth, during a rolling
// upgrade too; a floor stored earlier at a shallower anchor is caught by markLateRows' own check.
func (s *Settings) LaneLateRowDepth() uint32 {
	depth := s.GetUtxoStoreBlockHeightRetention()
	if depth == 0 {
		depth = s.LaneDepth()
	}

	return min(depth, laneDepthBeforeRetention)
}

// laneDepth is LaneDepth and the coinbase maturity it was judged against.
func (s *Settings) laneDepth() (depth, maturity uint32) {
	if s.ChainCfgParams != nil && s.ChainCfgParams.CoinbaseMaturity > 0 {
		maturity = uint32(s.ChainCfgParams.CoinbaseMaturity)
	}

	retention := s.GetUtxoStoreBlockHeightRetention()

	// The package's own max takes ints, so the comparisons are written out.
	depth = retention
	if retention < maturity && (!s.UtxoStore.AllowRetentionBelowReorgDepth || retention == 0) {
		depth = maturity
	}

	if depth == 0 {
		depth = 1
	}

	return depth, maturity
}

// GetUtxoStoreSpentDeleteRetention is how many blocks past its stamp height a fully spent UTXO
// record is kept: the UTXO store retention plus utxostore_unminedTxRetention, or 0 when the
// retention is 0 and pruning is off. A child that spent the record while unmined and was mined
// within the unmined retention keeps its parent for the full retention after it is mined; a
// child unmined for longer has the pruner preserve the parent instead, while preservation is on.
func (s *Settings) GetUtxoStoreSpentDeleteRetention() uint32 {
	retention := s.GetUtxoStoreBlockHeightRetention()
	if retention == 0 {
		return 0
	}

	// Capped at half the height range, so a block height plus the result never wraps a uint32
	// and turns a long retention into an immediate delete. A retention already above the cap is
	// returned as it is: the pad never shortens it.
	padded := uint64(retention) + uint64(s.UtxoStore.UnminedTxRetention)
	if padded > math.MaxUint32/2 {
		if retention > math.MaxUint32/2 {
			return retention
		}

		return math.MaxUint32 / 2
	}

	return uint32(padded)
}

// GetSubtreeValidationBlockHeightRetention calculates the effective block height retention for subtree validation
// by adding the adjustment to the global value. Returns 0 if the result would be negative.
func (s *Settings) GetSubtreeValidationBlockHeightRetention() uint32 {
	result := int64(s.GlobalBlockHeightRetention) + int64(s.SubtreeValidation.BlockHeightRetentionAdjustment)
	if result < 0 {
		return 0
	}

	return uint32(result)
}
