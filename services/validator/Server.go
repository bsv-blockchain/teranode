/*
Package validator implements BSV Blockchain transaction validation functionality.

The validator package is a critical component of the Teranode architecture that handles
transaction validation according to Bitcoin consensus rules. It enforces transaction
rules, manages UTXO state transitions, and ensures that only valid transactions are
accepted into the mempool and blocks.

Key features of the validator package include:
- Comprehensive transaction validation against Bitcoin consensus rules
- Script verification through GoBDK (bitcoin-sv's script interpreter)
- Integration with UTXO store for input/output tracking and double-spend prevention
- Batch processing capability for efficient validation of transaction groups
- Support for both synchronous (RPC) and asynchronous (Kafka) validation paths
- Integration with block assembly for transaction inclusion in mining templates

This file implements the validator server component, providing gRPC endpoints
for transaction validation services and managing the interaction between
different validation components. The server handles validation requests, manages
health checking, and coordinates with other services like blockchain and UTXO store.
*/
package validator

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/validator/validator_api"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/clientip"
	"github.com/bsv-blockchain/teranode/util/health"
	"github.com/bsv-blockchain/teranode/util/kafka"
	kafkamessage "github.com/bsv-blockchain/teranode/util/kafka/kafka_message"
	"github.com/bsv-blockchain/teranode/util/tracing"
	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	"github.com/ordishs/gocore"
	"golang.org/x/sync/errgroup"
	"golang.org/x/time/rate"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Server implements the validator gRPC service and manages validation operations.
// It acts as the primary coordinator for transaction validation requests, integrating
// with multiple components (UTXO store, blockchain, Kafka) to provide a complete
// validation service. The Server handles both synchronous API requests and asynchronous
// message processing through Kafka.
type Server struct {
	// UnsafeValidatorAPIServer embeds the base gRPC server implementation for the validator API,
	// providing the foundational gRPC service methods that can be overridden by this Server implementation.
	// This embedding pattern allows the Server to implement the validator API interface while maintaining
	// flexibility for custom method implementations and middleware integration.
	validator_api.UnsafeValidatorAPIServer

	// validator is the core validation engine that implements the Interface contract for transaction validation.
	// This component handles all validation logic including consensus rule enforcement, script execution,
	// and UTXO verification. It serves as the primary business logic layer for the validation service.
	validator Interface

	// logger provides structured logging capabilities for the validator server, enabling comprehensive
	// monitoring and debugging of validation operations. All server activities, errors, and performance
	// metrics are logged through this component for operational visibility.
	logger ulogger.Logger

	// settings contains the complete configuration for the validator service, including validation parameters,
	// network settings, database connections, and operational thresholds. These settings control the
	// behavior of all validation operations and service integrations.
	settings *settings.Settings

	// utxoStore provides direct access to the UTXO database for transaction input validation and
	// double-spend prevention. This store is used to verify transaction inputs, check UTXO availability,
	// and maintain the current state of unspent transaction outputs across the blockchain.
	utxoStore utxo.Store

	// kafkaSignal is a channel used to coordinate graceful shutdown of Kafka-related components.
	// When a shutdown signal is received, this channel notifies all Kafka consumers and producers
	// to complete their current operations and terminate cleanly.
	kafkaSignal chan os.Signal

	// stats collects performance metrics for the validator service, including request counts,
	// processing times, and error rates. These metrics are used for monitoring and optimization.
	stats *gocore.Stat

	// ctx is the server's main context used for operation management and cancellation.
	// This context is used to manage the lifecycle of the server and its components.
	ctx context.Context

	// blockchainClient connects to the blockchain service for block-related operations,
	// including block height retrieval, chain state verification, and FSM synchronization.
	// This client is used to ensure the validator service remains synchronized with the blockchain.
	blockchainClient blockchain.ClientI

	// consumerClient receives validation requests via Kafka, providing an asynchronous
	// validation path for high-throughput processing. This client is used to consume
	// Kafka messages and trigger validation operations.
	consumerClient kafka.KafkaConsumerGroupI

	// txMetaKafkaProducerClient publishes transaction metadata to Kafka, enabling
	// downstream processing and analytics. This producer is used to send transaction
	// metadata to Kafka topics for further processing.
	txMetaKafkaProducerClient kafka.KafkaAsyncProducerI

	// rejectedTxKafkaProducerClient publishes rejected transaction information to Kafka,
	// providing visibility into validation failures and error conditions. This producer
	// is used to send rejected transaction data to Kafka topics for monitoring and analysis.
	rejectedTxKafkaProducerClient kafka.KafkaAsyncProducerI

	// policyRejectedTxKafkaProducerClient publishes policy-rejected transactions, usually
	// but not always consensus-valid, to Kafka. Subtree validation pods consume these to cache raw tx bytes.
	policyRejectedTxKafkaProducerClient kafka.KafkaAsyncProducerI

	// blockAssemblyClient connects to the block assembly service for mining integration,
	// enabling the validator service to participate in block template generation and
	// transaction inclusion in mining operations. This client is used to interact with
	// the block assembly service and coordinate transaction inclusion.
	blockAssemblyClient blockassembly.ClientI

	// httpServer handles HTTP API requests for transaction validation, providing a
	// synchronous validation path for clients. This server is used to process HTTP
	// requests and return validation results.
	httpServer *echo.Echo

	// consumerMu guards consumerCtx and consumerCancel. Start writes them and Stop
	// reads them; the service manager sequences the two today, but relying on that is
	// an unsynchronised cross-goroutine access that -race is right to flag, and the
	// mutex costs nothing on a per-service-lifecycle path.
	consumerMu sync.Mutex

	// backpressureOffWarned latches the one warning that Kafka backpressure is off while block
	// assembly enforces an in-memory transaction limit.
	backpressureOffWarned atomic.Bool

	// consumerCtx is a cancellable child of the Start context that the Kafka
	// message handler passes into ValidateWithOptions. Cancelling it aborts an
	// in-place block-assembly handoff retry (WaitForBlockAssembly) promptly at
	// shutdown, regardless of caller ordering, so a wedged block assembly can
	// never keep a consumer goroutine spinning past Stop. Guarded by consumerMu.
	consumerCtx context.Context

	// consumerCancel cancels consumerCtx; called first in Stop, before the
	// consumer is closed, and also on any early Start failure so the context is
	// never left live after Start gives up. Guarded by consumerMu.
	//
	// It is the ONLY handle on consumerCtx, which is why setConsumerContext
	// cancels the pair it replaces rather than overwriting both fields.
	consumerCancel context.CancelFunc

	// unminedTxGate drops every transaction taken from the validator Kafka topic
	// while the node syncs (issue 2003). Only the Kafka consumer consults it: the
	// gRPC and HTTP endpoints also serve block and subtree validation during
	// catch-up, which must go on validating a block's own transactions. nil
	// accepts everything.
	unminedTxGate *blockchain.UnminedTxGate

	// fetchPauser shares the Kafka consumer between the backpressure controller
	// and the unmined transaction gate, each pausing it for its own reason.
	// NewServer arms it when it is given a consumer.
	fetchPauser *fetchPauser
}

// setConsumerContext installs the consumer context and its cancel function,
// cancelling the pair it replaces.
func (v *Server) setConsumerContext(ctx context.Context, cancel context.CancelFunc) {
	v.consumerMu.Lock()
	previous := v.consumerCancel
	v.consumerCtx = ctx
	v.consumerCancel = cancel
	v.consumerMu.Unlock()

	// Installing a second context must not orphan the first: its cancel function is
	// the only handle on it, so overwriting the field would leave whatever is bound
	// to it — the Kafka handler, the backpressure controller goroutine — running with
	// nothing able to stop it short of the parent context dying. Called outside the
	// lock because cancelConsumer takes the same mutex.
	if previous != nil {
		previous()
	}
}

// consumerContext returns the consumer context, or nil before Start has installed one.
func (v *Server) consumerContext() context.Context {
	v.consumerMu.Lock()
	defer v.consumerMu.Unlock()

	return v.consumerCtx
}

// cancelConsumer cancels the consumer context if one is installed. Idempotent: the
// cancel function is cleared under the lock, so a double Stop — or a Stop after an
// early Start failure already cancelled it — is a no-op rather than a second call.
func (v *Server) cancelConsumer() {
	v.consumerMu.Lock()
	cancel := v.consumerCancel
	v.consumerCancel = nil
	v.consumerMu.Unlock()

	if cancel != nil {
		cancel()
	}
}

// NewServer creates and initializes a new validator server instance with the specified components.
// This function initializes Prometheus metrics and configures the server with all required
// dependencies for transaction validation. It does not start any background processes
// or establish connections - that happens in the Init and Start methods.
//
// Parameters:
//   - logger: Logger instance for server operations and error reporting
//   - tSettings: Configuration settings for the validator service
//   - utxoStore: UTXO database interface for transaction input validation
//   - blockchainClient: Interface to blockchain operations for block height and chain state
//   - consumerClient: Kafka consumer client for receiving validation requests
//   - txMetaKafkaProducerClient: Kafka producer for publishing transaction metadata
//   - rejectedTxKafkaProducerClient: Kafka producer for publishing rejected transactions
//   - blockAssemblyClient: Client for block assembly service integration
//
// Returns:
//   - *Server: Initialized server instance ready for Init() and Start() calls
func NewServer(logger ulogger.Logger, tSettings *settings.Settings, utxoStore utxo.Store,
	blockchainClient blockchain.ClientI, consumerClient kafka.KafkaConsumerGroupI,
	txMetaKafkaProducerClient kafka.KafkaAsyncProducerI, rejectedTxKafkaProducerClient kafka.KafkaAsyncProducerI,
	policyRejectedTxKafkaProducerClient kafka.KafkaAsyncProducerI,
	blockAssemblyClient blockassembly.ClientI) *Server {
	initPrometheusMetrics()

	v := &Server{
		logger:                              logger,
		settings:                            tSettings,
		utxoStore:                           utxoStore,
		stats:                               gocore.NewStat("validator"),
		blockchainClient:                    blockchainClient,
		consumerClient:                      consumerClient,
		txMetaKafkaProducerClient:           txMetaKafkaProducerClient,
		rejectedTxKafkaProducerClient:       rejectedTxKafkaProducerClient,
		policyRejectedTxKafkaProducerClient: policyRejectedTxKafkaProducerClient,
		blockAssemblyClient:                 blockAssemblyClient,
		unminedTxGate:                       blockchain.NewUnminedTxGate(logger, blockchainClient, tSettings, blockchain.UnminedTxRouteValidatorKafka),
	}

	// Armed here, before Start, so the consumer is shared with the gate before
	// it delivers a message or the backpressure controller starts.
	if consumerClient != nil {
		v.armFetchPauser(consumerClient)
	}

	return v
}

// Health performs health checks on the validator service and its dependencies.
// This function serves as the foundation for both liveness and readiness checks
// used in Kubernetes and other container orchestration systems. When used as a
// liveness check (checkLiveness=true), it only verifies basic service operation.
// When used as a readiness check (checkLiveness=false), it performs comprehensive
// dependency checks to ensure the service can properly handle validation requests.
//
// Parameters:
//   - ctx: Context for the health check operation, used for cancellation and timeouts
//   - checkLiveness: If true, performs only basic service liveness checks without dependency validation
//     If false, performs full readiness check including all service dependencies
//
// Returns:
//   - int: HTTP status code indicating health status (200=healthy, other codes=unhealthy)
//   - string: Detailed health status message including component-specific information
//   - error: Any errors encountered during health check, nil if healthy
func (v *Server) Health(ctx context.Context, checkLiveness bool) (int, string, error) {
	if checkLiveness {
		// Add liveness checks here. Don't include dependency checks.
		// If the service is stuck return http.StatusServiceUnavailable
		// to indicate a restart is needed
		return http.StatusOK, "OK", nil
	}

	var brokersURL []string
	if v.consumerClient != nil { // tests may not set this
		brokersURL = v.consumerClient.BrokersURL()
	}

	// Add readiness checks here. Include dependency checks.
	// If any dependency is not ready, return http.StatusServiceUnavailable
	// If all dependencies are ready, return http.StatusOK
	// A failed dependency check does not imply the service needs restarting
	checks := make([]health.Check, 0, 7)

	// Check if the gRPC server is actually listening and accepting requests
	// Only check if the address is configured (not empty)
	if v.settings.Validator.GRPCListenAddress != "" {
		checks = append(checks, health.Check{
			Name: "gRPC Server",
			Check: health.CheckGRPCServerWithSettings(v.settings.Validator.GRPCListenAddress, v.settings, func(ctx context.Context, conn *grpc.ClientConn) error {
				client := validator_api.NewValidatorAPIClient(conn)
				_, err := client.HealthGRPC(ctx, &validator_api.EmptyMessage{})
				return err
			}),
		})
	}

	// Check if the HTTP server is actually listening and accepting requests
	if v.settings.Validator.HTTPListenAddress != "" {
		addr := v.settings.Validator.HTTPListenAddress
		if strings.HasPrefix(addr, ":") {
			addr = "localhost" + addr
		}
		checks = append(checks, health.Check{
			Name:  "HTTP Server",
			Check: health.CheckHTTPServer(fmt.Sprintf("http://%s", addr), "/health"),
		})
	}

	checks = append(checks, health.Check{Name: "Kafka", Check: kafka.HealthChecker(ctx, brokersURL)})

	if v.blockchainClient != nil {
		checks = append(checks, health.Check{Name: "BlockchainClient", Check: v.blockchainClient.Health})
		checks = append(checks, health.Check{Name: "FSM", Check: blockchain.CheckFSM(v.blockchainClient)})
	}

	if v.utxoStore != nil {
		checks = append(checks, health.Check{Name: "UTXOStore", Check: v.utxoStore.Health})
	}

	if v.validator != nil {
		checks = append(checks, health.Check{Name: "Validator", Check: v.validator.Health})
	}

	return health.CheckAll(ctx, checkLiveness, checks)
}

// HealthGRPC implements the gRPC health check endpoint for the validator service.
// This method provides the gRPC interface for health checking and is part of the
// validator_api.ValidatorAPIServer interface implementation. It records metrics
// for monitoring purposes and delegates the actual health check to the Health method.
// This endpoint supports Kubernetes readiness probes and service mesh health checking.
//
// Parameters:
//   - ctx: Context for the health check operation, used for cancellation and timeouts
//   - _: Empty message parameter (unused), required by the gRPC interface contract
//
// Returns:
//   - *validator_api.HealthResponse: Health check response containing status and details
//     The Ok field indicates overall health (true=healthy)
//   - error: Any errors encountered during health check, wrapped appropriately for gRPC
func (v *Server) HealthGRPC(ctx context.Context, _ *validator_api.EmptyMessage) (*validator_api.HealthResponse, error) {
	prometheusHealth.Add(1)

	// Add context value to prevent circular dependency when checking gRPC server health
	ctx = context.WithValue(ctx, "skip-grpc-self-check", true)
	status, details, err := v.Health(ctx, false)

	return &validator_api.HealthResponse{
		Ok:      status == http.StatusOK,
		Details: details,
	}, errors.WrapGRPC(err)
}

// Init initializes the validator server and sets up the core validation engine.
// This method must be called before Start() and after NewServer(). It creates the
// core validator component and performs necessary setup operations. The method
// validates configuration requirements, particularly ensuring the blockassembly
// client is properly configured if block assembly is enabled.
//
// Parameters:
//   - ctx: Context for initialization, stored for the server's lifetime and used for cancellation
//
// Returns:
//   - error: Any initialization errors, including configuration issues or dependency failures
//     Returns ServiceError if blockassembly is enabled but the client is nil
func (v *Server) Init(ctx context.Context) (err error) {
	v.ctx = ctx

	if v.blockAssemblyClient == nil && !v.settings.BlockAssembly.Disabled {
		return errors.NewServiceError("[Init] blockassembly client is nil while enabled in the validator", nil)
	}

	v.validator, err = New(ctx, v.logger, v.settings, v.utxoStore, v.txMetaKafkaProducerClient, v.rejectedTxKafkaProducerClient, v.policyRejectedTxKafkaProducerClient, v.blockAssemblyClient, v.blockchainClient)
	if err != nil {
		return errors.NewServiceError("[Init] could not create validator", err)
	}

	return nil
}

// Start begins the validator server operation and registers handlers for validation requests.
// This method initiates all background processing, including Kafka consumer setup, HTTP API servers,
// and synchronization with the blockchain FSM. It waits for the blockchain FSM to transition
// from IDLE state before becoming fully operational, ensuring chain state consistency.
//
// Start is typically called after Init() and runs until the context is cancelled or
// an unrecoverable error occurs. It signals readiness through the readyCh channel
// once all components are ready to accept validation requests.
//
// Parameters:
//   - ctx: Context for server operation, used to manage the server lifecycle and cancellation
//   - readyCh: Channel used to signal when the server is ready to accept requests
//
// Returns:
//   - error: Any startup errors, including FSM transition failures, Kafka setup issues,
//     or HTTP server initialization problems
func (v *Server) Start(ctx context.Context, readyCh chan<- struct{}) (retErr error) {
	var closeOnce sync.Once
	defer closeOnce.Do(func() { close(readyCh) })

	// Blocks until the FSM transitions from the IDLE state
	err := v.blockchainClient.WaitUntilFSMTransitionFromIdleState(ctx)
	if err != nil {
		if errors.IsContextError(err) {
			v.logger.Infof("[Validator] Shutting down during FSM wait")
			return err
		}
		v.logger.Errorf("[Validator] Failed to wait for FSM transition from IDLE state: %s", err)
		return err
	}

	// Derive a cancellable context the Kafka handler observes, so the in-place
	// block-assembly handoff retry (WaitForBlockAssembly) aborts promptly at
	// shutdown even if Stop is called without cancelling the Start context.
	consumerCtx, consumerCancel := context.WithCancel(ctx)
	v.setConsumerContext(consumerCtx, consumerCancel)

	// Any failure below returns without Stop necessarily being called, so cancel here
	// rather than leaking the context and whatever it is keeping alive.
	defer func() {
		if retErr != nil {
			v.cancelConsumer()
		}
	}()

	kafkaMessageHandler := func(msg *kafka.KafkaMessage) error {
		return v.handleKafkaTxMessage(consumerCtx, msg)
	}

	if v.consumerClient != nil {
		v.consumerClient.Start(consumerCtx, kafkaMessageHandler, kafka.WithLogErrorAndMoveOn())
	}

	// Arm the queue-age-driven Kafka backpressure controller (disabled by default;
	// safe no-op when disabled or when a client is nil). It binds itself to the
	// consumer context, so it shares by construction the lifetime of the consumer it
	// controls: Stop's consumerCancel is what ends the controller goroutine and runs
	// its resume-on-exit, and a Start/Stop cycle therefore leaks no goroutine.
	//
	// Stop cancels before closing the consumer so the resume-on-exit has a chance to
	// reach a live client, but nothing joins the controller goroutine, so that is an
	// ordering preference and not a guarantee. It does not need to be one: pause state
	// is client-local and dies with the client — franz-go's on the kgo.Client that
	// closeClient closes, the in-memory arm's on the consumer group object built per
	// consumer — so a resume that lands after Close changes nothing a later Start could
	// observe. What makes the late call SAFE rather than merely pointless is the closed
	// guard in KafkaConsumerGroup.setFetchPaused.
	v.startKafkaBackpressure(ctx)

	if err = v.startHTTPServer(ctx, v.settings.Validator.HTTPListenAddress); err != nil {
		return err
	}

	//  Start gRPC server - this will block
	if err := util.StartGRPCServer(ctx, v.logger, v.settings, "validator", v.settings.Validator.GRPCListenAddress, func(server *grpc.Server) {
		validator_api.RegisterValidatorAPIServer(server, v)
		closeOnce.Do(func() { close(readyCh) })
	}, nil); err != nil {
		return err
	}

	return nil
}

// handleKafkaTxMessage validates one transaction taken from the validator Kafka topic.
func (v *Server) handleKafkaTxMessage(consumerCtx context.Context, msg *kafka.KafkaMessage) error {
	var kafkaMsg kafkamessage.KafkaTxValidationTopicMessage
	if err := proto.Unmarshal(msg.Value, &kafkaMsg); err != nil {
		v.logger.Errorf("Failed to unmarshal kafka message: %v", err)

		return err
	}

	tx, err := bt.NewTxFromBytes(kafkaMsg.Tx)
	if err != nil {
		prometheusInvalidTransactions.Inc()
		v.logger.Errorf("[Validator] failed to parse transaction from bytes: %v", err)

		return err
	}

	// A syncing node stores no unmined transaction (issue 2003). The message is
	// dropped, and nil commits its offset: a transaction held until RUNNING would
	// be hours old when the node caught up. Propagation refuses at its own intake,
	// so this catches what was already on the topic when the sync began.
	//
	// Propagation acknowledged each message before queueing it, so the gate must
	// judge by a height it has read, not by not knowing one yet: a validator
	// restarted at the tip would otherwise drop its backlog. An error here leaves
	// the message uncommitted for redelivery once the Kafka wrapper sees its own
	// context cancelled; bsv-blockchain/teranode#2379 tracks the narrow window
	// at shutdown where it does not yet.
	refused, err := v.unminedTxGate.RefusesAfterCheckpointAnswer(consumerCtx, tx.TxIDChainHash())
	if err != nil {
		return err
	}

	if refused {
		return nil
	}

	height := kafkaMsg.Height

	options := kafkaValidationOptions(kafkaMsg.Options)

	// should not pass in a height when validating from Kafka, should just be current utxo store height
	if _, err = v.validator.ValidateWithOptions(consumerCtx, tx, height, options); err != nil {
		// The tx was accepted, spent and created; only the unlock failed. It is already
		// logged and counted in the validator, and the lock heals when the tx is mined.
		if errors.Is(err, errors.ErrTxUnlockFailed) {
			return nil
		}

		// A shed at block assembly's in-memory limit is not an invalid tx either: the
		// validator unwound a valid transaction because the node had no room for it.
		// It is counted on its own, and the validator already logged the drop at a
		// bounded rate, so nil commits the offset without an error line per message.
		if blockassembly.IsHeldLimitShed(err) {
			prometheusHeldLimitShedTransactions.Inc()
			v.warnBackpressureOffWithLimit(consumerCtx)

			return nil
		}

		// ErrTxMissingParent here means the tx merely arrived before its
		// parent on this Kafka topic's 32 concurrent partitions - it is not
		// evidence of an attack or a malformed tx, so count it separately
		// from prometheusInvalidTransactions to keep that counter usable as
		// a signal for genuinely invalid/attack traffic.
		if errors.Is(err, errors.ErrTxMissingParent) {
			prometheusMissingParentTransactions.Inc()
		} else {
			prometheusInvalidTransactions.Inc()
		}

		v.logger.Errorf("[Validator] Invalid tx: %s", err)

		return err
	}

	return nil
}

// optionsFromKafkaMessage converts the wire-level KafkaTxValidationOptions into
// the validator's internal Options, treating a nil options message the same as
// one whose fields are all absent/false.
//
// KafkaTxValidationOptions is an optional-presence proto3 message field
// (kafka_messages.proto), so a producer that omits it entirely - including a
// foreign or crafted producer on the validatortxs topic, which is not
// authenticated - unmarshals with kafkaMsg.Options == nil. The in-tree
// producer (propagation's validateTransactionViaKafka) always populates
// Options from validator.NewDefaultOptions(), so falling back to those same
// defaults here means an omitted Options field can never be more permissive
// than what the trusted producer already sends.
func optionsFromKafkaMessage(opts *kafkamessage.KafkaTxValidationOptions) *Options {
	if opts == nil {
		return NewDefaultOptions()
	}

	return &Options{
		SkipUtxoCreation:     opts.SkipUtxoCreation,
		AddTXToBlockAssembly: opts.AddTXToBlockAssembly,
		SkipPolicyChecks:     opts.SkipPolicyChecks,
		CreateConflicting:    opts.CreateConflicting,
	}
}

// kafkaValidationOptions builds the Options passed to ValidateWithOptions for a
// message received on the validatortxs Kafka topic. It starts from
// optionsFromKafkaMessage's nil-safe extraction of the wire-level fields, then
// always sets WaitForBlockAssembly.
//
// WaitForBlockAssembly is NOT carried on the wire (KafkaTxValidationOptions has
// no such field) - it is a property of this ingest path, not of the message
// content: a queue-full shed on the block-assembly handoff must not advance the
// Kafka offset past an un-handed-off tx, so the handoff is retried in place,
// bounded by validator_blockAssemblyShedRetryTimeout and then unwound and
// dropped (propagation has already returned success to its caller), rather than
// retried forever. Applying it here, after optionsFromKafkaMessage, means it is
// set unconditionally for every Kafka-sourced tx regardless of whether Options
// was present on the wire.
func kafkaValidationOptions(opts *kafkamessage.KafkaTxValidationOptions) *Options {
	options := optionsFromKafkaMessage(opts)
	options.WaitForBlockAssembly = true

	return options
}

// Stop gracefully shuts down the validator server and all associated components.
// This method performs an orderly shutdown of all server resources, including Kafka
// producers/consumers and any background tasks. It sends termination signals to Kafka
// components and ensures proper cleanup of all connections.
//
// The method should be called when the service is being terminated to ensure proper
// cleanup and prevent resource leaks. It is typically called as part of service
// shutdown orchestration.
//
// Parameters:
//   - ctx: Context bounding the shutdown; producer stops are raced against it so a wedged broker can't stall shutdown
//
// Returns:
//   - error: Any shutdown errors encountered during the cleanup process
//     Returns nil if shutdown is successful or if no cleanup was necessary
func (v *Server) Stop(ctx context.Context) error {
	if v.kafkaSignal != nil {
		v.kafkaSignal <- syscall.SIGTERM
	}

	// Cancel the consumer context first so any in-flight ingest handoff retry aborts,
	// and so the backpressure controller's resume-on-exit runs while the client is
	// still open. Nothing joins that goroutine, so the ordering is a preference rather
	// than a guarantee; the closed guard in the consumer is what makes a late
	// pause/resume safe. See the note in Start.
	v.cancelConsumer()

	if v.consumerClient != nil {
		// close the kafka consumer gracefully
		if err := v.consumerClient.Close(); err != nil {
			v.logger.Errorf("[BlockValidation] failed to close kafka consumer gracefully: %v", err)
		}
	}

	// DC15: drain the tx-meta batcher BEFORE stopping the txmeta producer below,
	// so queued tx-meta is flushed INTO the producer first; then the producer
	// flushes to Kafka. The batcher lives on the concrete *Validator (same
	// package); type-assert so non-*Validator Interface impls (test doubles) are
	// skipped. Bounded drain (go-batcher v2.0.4 Close blocks + is idempotent).
	if val, ok := v.validator.(*Validator); ok && val.txmetaKafkaBatcher != nil {
		util.DrainBatcher(v.logger, "validator_txmeta_batcher", util.DefaultBatcherDrainTimeout, val.txmetaKafkaBatcher.Close)
	}

	// DC11: stop the async producers so their final flush runs during shutdown
	// instead of racing process exit. Each Stop() is raced against ctx so a wedged
	// broker flush can't block past the bounded Stop() window — the outstanding
	// Stop() finishes the flush later if it can. Each is nil-guarded and
	// non-fatal; failures are logged and shutdown continues.
	kafka.StopProducerCtx(ctx, v.logger, "validator txmeta", v.txMetaKafkaProducerClient)
	kafka.StopProducerCtx(ctx, v.logger, "validator rejectedTx", v.rejectedTxKafkaProducerClient)
	kafka.StopProducerCtx(ctx, v.logger, "validator policy-rejected tx", v.policyRejectedTxKafkaProducerClient)

	return nil
}

// ValidateTransaction implements the gRPC endpoint for validating a single Bitcoin transaction.
// This method is part of the validator_api.ValidatorAPIServer interface and serves as the
// public API entry point for transaction validation requests. It delegates the actual
// validation logic to validateTransaction and wraps any returned errors in gRPC format.
//
// Parameters:
//   - ctx: Context for the validation operation, used for cancellation and tracing
//   - req: ValidateTransactionRequest containing the transaction data and validation options
//
// Returns:
//   - *validator_api.ValidateTransactionResponse: Validation results including success status
//   - error: Any validation errors wrapped appropriately for gRPC transmission
func (v *Server) ValidateTransaction(ctx context.Context, req *validator_api.ValidateTransactionRequest) (*validator_api.ValidateTransactionResponse, error) {
	response, err := v.validateTransaction(ctx, req)
	return response, errors.WrapGRPC(err)
}

// optionsFromValidateRequest projects a gRPC ValidateTransactionRequest's
// optional flag fields into the in-process Options struct. Defined as a
// package-level helper so the projection logic is independently testable —
// pins the round-trip from the validator client's request build through to
// the server-side option mapping, preventing the field-by-field mapping from
// silently drifting between sides.
//
// The (*Options, error) signature is retained for caller stability even though
// every field is now a scalar optional that cannot fail to project; the error
// is always nil.
func optionsFromValidateRequest(req *validator_api.ValidateTransactionRequest) (*Options, error) {
	opts := NewDefaultOptions()

	if req.SkipUtxoCreation != nil {
		opts.SkipUtxoCreation = *req.SkipUtxoCreation
	}

	if req.AddTxToBlockAssembly != nil {
		opts.AddTXToBlockAssembly = *req.AddTxToBlockAssembly
	}

	if req.SkipPolicyChecks != nil {
		opts.SkipPolicyChecks = *req.SkipPolicyChecks
	}

	if req.CreateConflicting != nil {
		opts.CreateConflicting = *req.CreateConflicting
	}

	if req.SkipTxmetaPublishing != nil {
		opts.SkipTxMetaPublishing = *req.SkipTxmetaPublishing
	}

	if req.InBlock != nil {
		opts.InBlock = *req.InBlock
	}

	if req.CandidateBlockTime != nil {
		opts.CandidateBlockTime = *req.CandidateBlockTime
	}

	if req.CandidateParentMedianTime != nil {
		opts.CandidateParentMedianTime = *req.CandidateParentMedianTime
	}

	if req.UnconfirmedParentsAtCandidateHeight != nil {
		opts.UnconfirmedParentsAtCandidateHeight = *req.UnconfirmedParentsAtCandidateHeight
	}

	if req.SkipScriptValidation != nil {
		opts.SkipScriptValidation = *req.SkipScriptValidation
	}

	if req.OutpointOnlySpend != nil {
		opts.OutpointOnlySpend = *req.OutpointOnlySpend
	}

	if req.IgnoreLocked != nil {
		opts.IgnoreLocked = *req.IgnoreLocked
	}

	if req.CandidateForkStartHeight != nil {
		opts.CandidateForkStartHeight = *req.CandidateForkStartHeight
	}

	opts.CandidateForkMTPs = req.CandidateForkMtps

	if req.CandidateBaseId != nil {
		opts.CandidateBaseID = *req.CandidateBaseId
		opts.CandidateBaseSet = true
	}

	if req.CandidateParentHash != nil {
		parent, err := chainhash.NewHash(req.CandidateParentHash)
		if err != nil {
			return nil, errors.NewInvalidArgumentError("candidate parent hash", err)
		}

		opts.CandidateParent = parent
	}

	return opts, nil
}

// isProtobufContentType reports whether the request's Content-Type indicates
// a protobuf body. Tolerant of charset/quality parameters (e.g.
// "application/x-protobuf; charset=binary"); a strict prefix match would be
// brittle against well-behaved HTTP intermediaries that may append params.
func isProtobufContentType(contentType string) bool {
	ct := strings.TrimSpace(strings.ToLower(contentType))
	if ct == "" {
		return false
	}
	// Strip params after the media-type token.
	if idx := strings.Index(ct, ";"); idx >= 0 {
		ct = strings.TrimSpace(ct[:idx])
	}
	return ct == "application/x-protobuf" || ct == "application/protobuf"
}

// validateTransaction performs the internal validation logic for a single transaction.
// This method handles the core transaction validation workflow, including performance
// monitoring, transaction parsing, and interaction with the validator component.
// It supports validation with configurable options and handles various error conditions.
//
// Parameters:
//   - ctx: Context for the validation operation, used for tracing and cancellation
//   - req: ValidateTransactionRequest containing transaction data and validation options
//
// Returns:
//   - *validator_api.ValidateTransactionResponse: Validation results with status and details
//   - error: Detailed validation error if validation fails, nil on success
func (v *Server) validateTransaction(ctx context.Context, req *validator_api.ValidateTransactionRequest) (*validator_api.ValidateTransactionResponse, error) {
	ctx, _, deferFn := tracing.Tracer("validator").Start(ctx, "ValidateTransaction",
		tracing.WithParentStat(v.stats),
		tracing.WithHistogram(prometheusValidateTransaction),
		tracing.WithDebugLogMessage(v.logger, "[ValidateTransaction] called"),
	)
	defer deferFn()

	transactionData := req.GetTransactionData()

	tx, err := bt.NewTxFromBytes(transactionData)
	if err != nil {
		prometheusInvalidTransactions.Inc()

		return &validator_api.ValidateTransactionResponse{
			Valid: false,
		}, errors.NewTxError("error reading transaction data", err)
	}

	// set the tx hash, so it doesn't have to be recalculated
	tx.SetTxHash(tx.TxIDChainHash())

	validationOptions, err := optionsFromValidateRequest(req)
	if err != nil {
		prometheusInvalidTransactions.Inc()
		return &validator_api.ValidateTransactionResponse{Valid: false}, err
	}

	// Pre-warm the MTP store for BIP68 validation before running transaction validation.
	// EnsureMTPLoaded is a no-op when BIP68 is not yet active for this blockHeight.
	if err := v.validator.EnsureMTPLoaded(ctx, req.BlockHeight); err != nil {
		return nil, err
	}

	txMetaData, err := v.validator.ValidateWithOptions(ctx, tx, req.BlockHeight, validationOptions)
	if err != nil {
		// an accepted tx whose unlock failed is not an invalid tx
		if !errors.Is(err, errors.ErrTxUnlockFailed) {
			prometheusInvalidTransactions.Inc()
		}

		return &validator_api.ValidateTransactionResponse{
			Valid: false,
			Txid:  tx.TxIDChainHash().CloneBytes(),
		}, err
	}

	prometheusTransactionSize.Observe(float64(len(transactionData)))

	txMetaBytes, err := txMetaData.Bytes()
	if err != nil {
		return &validator_api.ValidateTransactionResponse{
			Valid: false,
			Txid:  tx.TxIDChainHash().CloneBytes(),
		}, errors.NewProcessingError("failed to serialize transaction metadata", err)
	}

	return &validator_api.ValidateTransactionResponse{
		Valid:    true,
		Txid:     tx.TxIDChainHash().CloneBytes(),
		Metadata: txMetaBytes,
		// Bytes does not carry the lane position, so it goes beside it: subtree validation puts it
		// in the subtree's lane bitmaps at utxostore_laneMigration shadow.
		LanePosition: txMetaData.LanePosition,
		// Nor the parents' positions, which the validator sets only at lanes.
		ParentLanePositions: txMetaData.ParentLanePositions,
	}, nil
}

// ValidateTransactionBatch implements the gRPC endpoint for batch validation of multiple Bitcoin transactions.
// This method provides significant performance optimization over individual validation by processing
// multiple transactions in parallel using Go's errgroup. It maintains transaction order in the
// response to match the request order, allowing clients to correlate results with submissions.
//
// The method creates a goroutine for each transaction to be validated, collecting metadata and
// error information for each. Unlike single transaction validation, this method always returns
// a success status at the batch level - individual transaction validation results are included
// in the response arrays.
//
// Parameters:
//   - ctx: Context for the batch validation operation, used for cancellation and tracing
//   - req: ValidateTransactionBatchRequest containing multiple transactions to validate
//
// Returns:
//   - *validator_api.ValidateTransactionBatchResponse: Batch validation results including:
//   - Individual transaction metadata
//   - Error details for each transaction
//   - error: Batch-level errors (rare, typically nil as transaction-specific errors are in the response)
func (v *Server) ValidateTransactionBatch(ctx context.Context, req *validator_api.ValidateTransactionBatchRequest) (*validator_api.ValidateTransactionBatchResponse, error) {
	ctx, _, deferFn := tracing.Tracer("validator").Start(ctx, "ValidateTransactionBatch",
		tracing.WithParentStat(v.stats),
		tracing.WithHistogram(prometheusTransactionValidateBatch),
		tracing.WithDebugLogMessage(v.logger, "[ValidateTransactionBatch] called for %d transactions", len(req.GetTransactions())),
	)
	defer deferFn()

	// Pre-warm the MTP store for BIP68 validation before spawning per-transaction goroutines.
	// All transactions in a block share the same blockHeight; loading the store here (serially)
	// means the concurrent goroutines below look up MTPs by array reads under a read lock,
	// with no per-transaction gRPC calls unless the store does not hold the candidate's base.
	if len(req.GetTransactions()) > 0 {
		if err := v.validator.EnsureMTPLoaded(ctx, req.GetTransactions()[0].GetBlockHeight()); err != nil {
			return nil, err
		}
	}

	g, gCtx := errgroup.WithContext(ctx)

	// we create a slice for all transactions we just batched, in the same order as we got them
	metaData := make([][]byte, len(req.GetTransactions()))
	lanePositions := make([]uint64, len(req.GetTransactions()))
	parentPositions := make([][]uint64, len(req.GetTransactions()))
	errReasons := make([]*errors.TError, len(req.GetTransactions()))

	for idx, reqItem := range req.GetTransactions() {
		idx, reqItem := idx, reqItem

		g.Go(func() error {
			validatorResponse, err := v.validateTransaction(gCtx, reqItem)
			// A failing item returns (nil, err) — e.g. an MTP load failure — so read
			// metadata through the nil-safe generated accessor: no response means
			// empty metadata at this index, with the error recorded alongside it.
			metaData[idx] = validatorResponse.GetMetadata()
			lanePositions[idx] = validatorResponse.GetLanePosition()
			parentPositions[idx] = validatorResponse.GetParentLanePositions()
			errReasons[idx] = errors.Wrap(err)

			// Never return an error because we don't want to cancel the context for other transactions in the batch.
			return nil
		})
	}

	// wait for all transactions to be validated, never returns error
	_ = g.Wait()

	response := &validator_api.ValidateTransactionBatchResponse{
		// Valid is always true at the batch level by design — callers must
		// inspect per-item Errors. The field is retained for wire compatibility.
		Valid:         true,
		Errors:        errReasons,
		Metadata:      metaData,
		LanePositions: lanePositions,
	}

	// The parents' positions go as one list and each transaction's count of them; neither field is
	// set when no transaction has any, as below utxostore_laneMigration lanes.
	if flat := slices.Concat(parentPositions...); len(flat) > 0 {
		response.ParentLanePositions = flat
		response.ParentLanePositionCounts = make([]uint32, len(parentPositions))

		for i, positions := range parentPositions {
			response.ParentLanePositionCounts[i] = uint32(len(positions)) // nolint:gosec // one transaction's parents
		}
	}

	return response, nil
}

// GetBlockHeight implements the gRPC endpoint for retrieving the current blockchain height.
// This method provides a critical service for clients needing to know the current chain state,
// which is essential for transaction validation, block template generation, and determining
// transaction finality. The block height is retrieved from the validator component, which
// maintains synchronization with the blockchain service.
//
// If the block height cannot be retrieved or is zero (indicating potential initialization issues),
// the method returns an appropriate error. This helps prevent validation against an outdated
// or uninitialized chain state.
//
// Parameters:
//   - ctx: Context for the operation, used for tracing and cancellation
//   - _: Empty message parameter (unused), required by the gRPC interface contract
//
// Returns:
//   - *validator_api.GetBlockHeightResponse: Response containing the current block height
//   - error: Returns Internal error if block height is 0 or cannot be retrieved
func (v *Server) GetBlockHeight(ctx context.Context, _ *validator_api.EmptyMessage) (*validator_api.GetBlockHeightResponse, error) {
	_, _, deferFn := tracing.Tracer("validator").Start(ctx, "GetBlockHeight",
		tracing.WithParentStat(v.stats),
		tracing.WithDebugLogMessage(v.logger, "[GetBlockHeight] called"),
	)
	defer deferFn()

	blockHeight := v.validator.GetBlockHeight()
	if blockHeight == 0 {
		return nil, status.Errorf(codes.Internal, "cannot get block height: %d", blockHeight)
	}

	return &validator_api.GetBlockHeightResponse{
		Height: blockHeight,
	}, nil
}

// GetMedianBlockTime implements the gRPC endpoint for retrieving the median time of recent blocks.
// This method provides access to the median timestamp of the last several blocks, which is
// a critical value for time-based transaction features like nLockTime. Using median time
// instead of current time helps prevent timestamp manipulation and provides a more stable
// reference for time-based script conditions.
//
// The median time is calculated based on the timestamps of the last 11 blocks (Bitcoin consensus
// rule). If the median time cannot be retrieved or is zero (indicating potential initialization
// issues), the method returns an appropriate error.
//
// Parameters:
//   - ctx: Context for the operation, used for tracing and cancellation
//   - _: Empty message parameter (unused), required by the gRPC interface contract
//
// Returns:
//   - *validator_api.GetMedianBlockTimeResponse: Response containing the median block time as Unix timestamp
//   - error: Returns Internal error if median time is 0 or cannot be retrieved
func (v *Server) GetMedianBlockTime(ctx context.Context, _ *validator_api.EmptyMessage) (*validator_api.GetMedianBlockTimeResponse, error) {
	_, _, deferFn := tracing.Tracer("validator").Start(ctx, "GetMedianBlockTime",
		tracing.WithParentStat(v.stats),
		tracing.WithDebugLogMessage(v.logger, "[GetMedianBlockTime] called"),
	)
	defer deferFn()

	medianTime := v.validator.GetMedianBlockTime()
	if medianTime == 0 {
		return nil, status.Errorf(codes.Internal, "cannot get median block time: %d", medianTime)
	}

	return &validator_api.GetMedianBlockTimeResponse{
		MedianTime: medianTime,
	}, nil
}

// httpStatusForTxError maps a transaction-processing error to an HTTP status.
// A block-assembly overload shed surfaces as ErrThresholdExceeded and is a
// retryable 503 Service Unavailable, not a 500: the transaction is durably
// stored and a resubmit re-drives the handoff once block assembly has room.
// Every other error stays a 500.
func httpStatusForTxError(err error) int {
	if errors.Is(err, errors.ErrThresholdExceeded) {
		return http.StatusServiceUnavailable
	}

	return http.StatusInternalServerError
}

// handleSingleTx handles a single transaction request on the /tx endpoint.
// This method implements an HTTP handler for validating a single Bitcoin transaction
// submitted via POST request. It reads the raw transaction bytes from the request body
// and delegates to the core validation logic via validateTransaction.
//
// The endpoint carries transaction bytes only. It accepts NO validation options:
// the query string is not read at all, and a protobuf body that asks for anything
// other than plain mempool-submission semantics is rejected with 400. The gRPC API
// is the only transport that can express these options; this endpoint is
// unauthenticated, so a caller assertion here is not a trust basis for a
// consensus-affecting flag. The gRPC listener is not itself authenticated on the
// shipped profile either (security_level_grpc defaults to 0 and no auth
// interceptor is installed), so this removes the HTTP route rather than removing
// the capability from unauthenticated callers.
//
// Parameters:
//   - ctx: Context for the handler operation, passed through to validation
//
// Returns:
//   - echo.HandlerFunc: HTTP handler function that processes transaction validation requests
//     and returns appropriate status codes and responses:
//   - 200 OK: Transaction is valid
//   - 400 Bad Request: Invalid request body, or a request asking for non-default
//     validation options
//   - 500 Internal Server Error: Validation failed with specific reason
func (v *Server) handleSingleTx(ctx context.Context) echo.HandlerFunc {
	return func(c echo.Context) error {
		body, err := io.ReadAll(c.Request().Body)
		if err != nil {
			return c.String(http.StatusBadRequest, "[handleSingleTx] Invalid request body")
		}

		// The /tx endpoint supports two body shapes, discriminated by Content-Type:
		//   - application/x-protobuf: body is a serialised ValidateTransactionRequest.
		//     Only the transaction bytes are honoured; any non-default validation
		//     option in the body is a 400 (see nonDefaultValidationOptions).
		//   - any other Content-Type (legacy, including application/octet-stream):
		//     body is the raw tx bytes. Kept for backward compatibility with
		//     non-protobuf callers; the request is projected to height 0 and
		//     default options, so the server derives the height itself. The two
		//     shapes differ deliberately in what they do with an option they cannot
		//     express: a protobuf body carrying a non-default one is REJECTED with a
		//     400 naming the field, while this shape DROPS any query parameter,
		//     because it predates the protobuf body and exists for callers that
		//     cannot send one. Whether it should reject instead is a behaviour
		//     change, and is not made here.
		var req *validator_api.ValidateTransactionRequest
		if isProtobufContentType(c.Request().Header.Get("Content-Type")) {
			req = &validator_api.ValidateTransactionRequest{}
			if err := proto.Unmarshal(body, req); err != nil {
				return c.String(http.StatusBadRequest, "[handleSingleTx] failed to unmarshal protobuf body: "+err.Error())
			}

			// Reject, never strip. A stripped request would be validated under
			// default semantics — SkipPolicyChecks, InBlock and the candidate
			// times silently gone — which is a consensus divergence, strictly
			// worse than a hard failure. 400 rather than 403 because nothing is
			// authenticated: the request is simply not expressible here.
			if reason := nonDefaultValidationOptions(req); reason != "" {
				return c.String(http.StatusBadRequest,
					"[handleSingleTx] the HTTP endpoint accepts transaction bytes only; "+
						reason+" must be sent over the validator gRPC API")
			}
		} else {
			// Use the shared request builder so the legacy /tx path produces the
			// same wire shape as every other producer. Height 0 makes the
			// validator derive the height from its own chain state rather than
			// honouring a caller assertion.
			req = buildValidateTxRequest(body, 0, NewDefaultOptions())
		}

		// Process the transaction and return appropriate response.
		//
		// The verdict also goes out as a machine-readable header. The body below
		// is a rendered error string: a caller can print it but cannot classify
		// it, so propagation's large-transaction fallback used to wrap whatever
		// came back as SERVICE_ERROR and report a permanently invalid transaction
		// to its own client as a retryable 500. errors.AttachHTTPError carries the
		// public code and message across instead, and leaves the status and body
		// untouched for callers that predate it.
		response, err := v.validateTransaction(ctx, req)
		if errors.Is(err, errors.ErrTxUnlockFailed) {
			return c.String(http.StatusOK, "OK")
		}

		if err != nil {
			errors.AttachHTTPError(c.Response().Header(), err)
			return c.String(httpStatusForTxError(err), "[handleSingleTx] Failed to process transaction: "+err.Error())
		}

		if !response.Valid {
			return c.String(http.StatusInternalServerError, "[handleSingleTx] Failed to process transaction: "+response.Reason)
		}

		return c.String(http.StatusOK, "OK")
	}
}

// handleMultipleTx handles multiple transactions on the /txs endpoint.
// This method implements an HTTP handler for validating a stream of Bitcoin transactions
// submitted via POST request. It reads transactions sequentially from the request body
// until EOF, validating each one in order. This allows clients to submit transaction
// batches in a single HTTP request for more efficient processing.
//
// The handler supports proper transaction ordering by processing transactions in sequence,
// which is important when later transactions depend on outputs from earlier ones in the
// same batch. Like handleSingleTx it carries transaction bytes only: the query string is
// not read, every transaction is validated at height 0 with default options, and there is
// no body shape through which a caller could ask for anything else.
//
// Unlike the gRPC batch validation endpoint, this HTTP handler processes transactions
// sequentially and will stop at the first validation failure, returning an error response.
// This fail-fast behavior helps identify issues in transaction chains quickly.
//
// Parameters:
//   - ctx: Context for the handler operation, passed through to validation
//
// Returns:
//   - echo.HandlerFunc: HTTP handler function that processes transaction validation requests
//     and returns appropriate status codes and responses:
//   - 200 OK: All transactions are valid
//   - 400 Bad Request: Invalid request body or transaction format
//   - 500 Internal Server Error: Validation failed with specific reason
func (v *Server) handleMultipleTx(ctx context.Context) echo.HandlerFunc {
	return func(c echo.Context) error {
		// Plain mempool-submission semantics for every transaction in the stream.
		// Hoisted out of the loop: it is the same value for every request, and no
		// caller input contributes to it.
		opts := NewDefaultOptions()

		// Read transactions with the bt reader in a loop
		for {
			tx := &bt.Tx{}

			// Read transaction from request body
			_, err := tx.ReadFrom(c.Request().Body)
			if err != nil {
				// End of stream is expected and not an error
				if err == io.EOF {
					break
				}

				return c.String(http.StatusBadRequest, "[handleMultipleTx] Invalid request body: "+err.Error())
			}

			// Use the shared request builder — same rationale as handleSingleTx.
			req := buildValidateTxRequest(tx.SerializeBytes(), 0, opts)

			response, err := v.validateTransaction(ctx, req)
			if errors.Is(err, errors.ErrTxUnlockFailed) {
				continue
			}

			if err != nil {
				return c.String(httpStatusForTxError(err), "[handleMultipleTx] Failed to process transaction: "+err.Error())
			}

			if !response.Valid {
				return c.String(http.StatusInternalServerError, "[handleMultipleTx] Failed to process transaction: "+response.Reason)
			}
		}

		return c.String(http.StatusOK, "OK")
	}
}

// startHTTPServer initializes and starts the HTTP server for transaction processing.
// This method configures and launches an Echo web server that provides HTTP REST endpoints
// for transaction validation. The server supports both single transaction validation and
// batch transaction processing through dedicated endpoints, with configurable rate limiting
// and connection timeouts for production reliability.
//
// The server implements several endpoints:
// - POST /tx: Single transaction validation endpoint
// - POST /txs: Batch transaction validation endpoint
// - GET /health: Simple health check endpoint
// - Any other path: Returns 404 Not Found
//
// Rate limiting and timeout configuration is applied based on the validator settings,
// allowing customization for different deployment scenarios. The actual server start
// operation is delegated to startAndMonitorHTTPServer for background operation.
//
// Parameters:
//   - ctx: Context for the server operation, used for cancellation and lifecycle management
//   - httpAddresses: Comma-separated list of address:port combinations to listen on
//
// Returns:
//   - error: Any server initialization errors, nil on success
func (v *Server) startHTTPServer(ctx context.Context, httpAddresses string) error {
	// Initialize Echo server with settings
	v.httpServer = echo.New()
	v.httpServer.Debug = false
	v.httpServer.HideBanner = true

	// The rate limiter keys on c.RealIP(), which this decides.
	if err := clientip.Configure(v.httpServer, v.settings.HTTPTrustedProxies, "http_trustedProxies"); err != nil {
		return errors.NewConfigurationError("[Validator] invalid trusted proxy configuration", err)
	}

	// Configure middleware and timeouts
	v.httpServer.Use(middleware.RateLimiter(middleware.NewRateLimiterMemoryStore(rate.Limit(v.settings.Validator.HTTPRateLimit))))

	if v.settings.Validator.HTTPBodyLimit != "" {
		v.httpServer.Use(middleware.BodyLimit(v.settings.Validator.HTTPBodyLimit))
	}

	v.httpServer.Server.ReadTimeout = 5 * time.Second
	v.httpServer.Server.ReadHeaderTimeout = 5 * time.Second
	v.httpServer.Server.WriteTimeout = 10 * time.Second
	v.httpServer.Server.IdleTimeout = 120 * time.Second

	// Register route handlers
	v.httpServer.POST("/tx", v.handleSingleTx(ctx))
	v.httpServer.POST("/txs", v.handleMultipleTx(ctx))

	// add a health endpoint that simply returns "OK"
	v.httpServer.GET("/health", func(c echo.Context) error {
		return c.String(http.StatusOK, "OK")
	})

	// add a 404 handler with a message for unknown routes
	v.httpServer.Any("/*", func(c echo.Context) error {
		return c.String(http.StatusNotFound, "Unknown route")
	})

	// Start server and handle shutdown
	v.startAndMonitorHTTPServer(ctx, httpAddresses)

	return nil
}

// startAndMonitorHTTPServer starts the HTTP server and monitors for shutdown.
// This method launches the HTTP server in a non-blocking manner using goroutines,
// allowing the main server thread to continue execution. It implements a graceful
// shutdown mechanism that monitors the provided context for cancellation signals
// and performs proper cleanup when shutdown is requested.
//
// The implementation uses two separate goroutines:
// 1. The first goroutine starts the HTTP server and handles any startup errors
// 2. The second goroutine monitors the context for cancellation and triggers shutdown
//
// This approach ensures that the validator service remains responsive during startup
// and can handle both normal shutdown scenarios and error conditions properly.
//
// Parameters:
//   - ctx: Context for server lifecycle management, cancellation signals shutdown
//   - httpAddresses: Comma-separated list of address:port combinations to listen on
func (v *Server) startAndMonitorHTTPServer(ctx context.Context, httpAddresses string) {
	// Get listener using util.GetListener
	listener, address, _, err := util.GetListener(v.settings.Context, "validator", "http://", httpAddresses)
	if err != nil {
		v.logger.Errorf("failed to get listener: %v", err)
		return
	}

	v.logger.Infof("[Validator] HTTP server listening on %s", address)
	v.httpServer.Listener = listener

	// Start the server
	go func() {
		if err := v.httpServer.Server.Serve(listener); err != nil {
			if err == http.ErrServerClosed {
				v.logger.Infof("http server shutdown")
			} else {
				v.logger.Errorf("failed to start http server: %v", err)
			}
		}
		// Clean up the listener when server stops
		util.RemoveListener(v.settings.Context, "validator", "http://")
	}()

	// Monitor for context cancellation
	go func() {
		<-ctx.Done()

		_ = v.httpServer.Shutdown(context.Background())
	}()
}
