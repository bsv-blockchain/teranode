// Package subtreevalidation provides functionality for validating subtrees in a blockchain context.
// It handles the validation of transaction subtrees, manages transaction metadata caching,
// and interfaces with blockchain and validation services.
package subtreevalidation

import (
	"context"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/adaptivefetch"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/pkg/urlutil"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/blockchain/blockchain_api"
	"github.com/bsv-blockchain/teranode/services/subtreevalidation/subtreevalidation_api"
	"github.com/bsv-blockchain/teranode/services/validator"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/txmetacache"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/expiringmap"
	"github.com/bsv-blockchain/teranode/util/health"
	"github.com/bsv-blockchain/teranode/util/kafka"
	kafkamessage "github.com/bsv-blockchain/teranode/util/kafka/kafka_message"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/tracing"
	"github.com/ordishs/gocore"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Server implements the subtree validation service and provides functionality for
// validating transaction subtrees within the blockchain.
//
// The Server is the central component of the subtreevalidation package, managing the complete
// lifecycle of subtree validation including transaction validation, storage, and integration
// with other Teranode services. It implements both the gRPC API endpoints and the core
// validation logic.
//
// The Server employs several design patterns:
// - Dependency Injection: All dependencies are provided through the constructor
// - Repository Pattern: Abstraction of storage operations behind interfaces
// - Service Layer: Clear separation between API and business logic
// - Concurrent Processing: Parallel validation of transactions where possible
//
// Thread safety is maintained through careful synchronization primitive usage and
// atomic operations where appropriate.
type Server struct {
	// UnimplementedSubtreeValidationAPIServer embeds the auto-generated gRPC server base
	subtreevalidation_api.UnimplementedSubtreeValidationAPIServer

	// logger handles all logging operations for the service
	logger ulogger.Logger

	// settings contains the configuration parameters for the service
	// including connection details, timeouts, and operational modes
	settings *settings.Settings

	// subtreeStore manages persistent storage of subtrees
	// This blob store is used to save and retrieve complete subtree structures
	subtreeStore blob.Store

	// txStore manages transaction storage
	// This blob store is used to save and retrieve individual transactions
	txStore blob.Store

	// utxoStore manages the Unspent Transaction Output (UTXO) state
	// It's used during transaction validation to verify input spending
	utxoStore utxo.Store

	// validatorClient provides transaction validation services
	// It's used to validate transactions against consensus rules
	validatorClient validator.Interface

	// subtreeCount tracks the number of subtrees processed
	// Uses atomic operations for thread-safe access
	subtreeCount atomic.Int32

	// stats tracks operational statistics for monitoring and diagnostics
	stats *gocore.Stat

	// prioritySubtreeCheckActiveMap tracks active priority subtree checks
	// Maps subtree hash strings to boolean values indicating check status
	prioritySubtreeCheckActiveMap map[string]bool

	// prioritySubtreeCheckActiveMapLock protects concurrent access to the priority map
	prioritySubtreeCheckActiveMapLock sync.Mutex

	// blockchainClient interfaces with the blockchain service
	// Used to retrieve block information and validate chain state
	blockchainClient blockchain.ClientI

	// subtreeConsumerClient consumes subtree-related Kafka messages
	// Handles incoming subtree validation requests from other services
	subtreeConsumerClient kafka.KafkaConsumerGroupI

	// txmetaConsumerClient consumes transaction metadata Kafka messages
	// Processes transaction metadata updates from other services
	txmetaConsumerClient kafka.KafkaConsumerGroupI

	// policyRejectedTxConsumerClient consumes policy-rejected transaction messages.
	// These are transactions our validator rejected on policy grounds, usually but not
	// always consensus-valid, so they are validated in full when used.
	// Raw tx bytes are cached locally so subtree validation can avoid HTTP fetches.
	policyRejectedTxConsumerClient kafka.KafkaConsumerGroupI

	// policyRejectedTxCache stores raw transaction bytes for policy-rejected transactions
	// keyed by tx hash. Checked before requesting missing txs from other miners.
	policyRejectedTxCache *txPolicyRejectedCache

	// keptAsideTxCache holds descendants of conflicting txs kept aside by subtree validation.
	// They are only context-free checked, so they have their own byte budget and cannot
	// evict the txs the validators rejected.
	keptAsideTxCache *txPolicyRejectedCache

	// invalidSubtreeKafkaProducer publishes invalid subtree events to Kafka
	invalidSubtreeKafkaProducer kafka.KafkaAsyncProducerI

	// conflictingTxKafkaProducer publishes kept-aside descendants of conflicting txs on the
	// policy-rejected topic, so every subtree validator learns them
	conflictingTxKafkaProducer kafka.KafkaAsyncProducerI

	// invalidSubtreeLock is used to synchronize access to the invalid subtree producer
	invalidSubtreeLock sync.Mutex

	// invalidSubtreeDeDuplicateMap is used to de-duplicate invalid subtree messages
	invalidSubtreeDeDuplicateMap *expiringmap.ExpiringMap[string, struct{}]

	// bestBlockHeader is used to store the current best block header
	bestBlockHeader atomic.Pointer[model.BlockHeader]

	// bestBlockHeaderMeta is used to store the current best block header metadata
	bestBlockHeaderMeta atomic.Pointer[model.BlockHeaderMeta]

	// currentBlockIDsMap is used to store the current block IDs for the current best block height
	currentBlockIDsMap atomic.Pointer[map[uint32]bool]

	// p2pClient interfaces with the P2P service
	// Used to report successful subtree fetches to improve peer reputation
	p2pClient P2PClientI

	// quorum manages distributed locking for subtree validation
	quorum *Quorum

	// adaptiveFetch tracks whether subtreeData downloads should be skipped
	// when transactions are expected to already be in the local UTXO store via propagation.
	adaptiveFetch *adaptivefetch.State

	// peerProbePool and blockProbePool limit txmeta cache-probe workers across
	// all concurrent peer-subtree and block-validation lookups respectively;
	// see probeTxMetaCache.
	peerProbePool  probePool
	blockProbePool probePool

	// peerSubtreeAdmission bounds how many peer subtrees are validated at
	// once; see subtreesHandler.
	peerSubtreeAdmission admissionGate

	// skippedSubtrees keeps peer subtrees announced while the node was catching up, for
	// validation once it is RUNNING again.
	skippedSubtrees skippedSubtrees

	// failedPeerSubtrees keeps the hash and DataHub URL of each peer subtree that failed
	// validation, with the code of the failure, for subtreevalidation_failedSubtreeNegativeCacheTTL;
	// a re-announcement of that hash with that URL in the window is skipped. Nil when the cache is
	// off. See recordFailedPeerSubtree.
	failedPeerSubtrees *expiringmap.ExpiringMap[failedPeerSubtreeKey, string]

	// replaySubtreeFn replaces the validation of a replayed subtree, after its admission, age and
	// RUNNING checks; nil in production.
	replaySubtreeFn func(ctx context.Context, hash *chainhash.Hash, baseURL *url.URL, peerID string) error

	// watcherReplayCalledFn is called by a RUNNING watcher after its replay call returns; nil in
	// production.
	watcherReplayCalledFn func()
}

// New creates a new Server instance with the provided dependencies.
//
// This factory function constructs and initializes a fully configured subtree validation service,
// injecting all required dependencies. It follows the dependency injection pattern to ensure
// testability and proper separation of concerns.
//
// The method ensures that the service is configured with proper stores, clients, and settings
// before it's made available for use. It also initializes internal tracking structures and
// statistics for monitoring.
//
// Parameters:
//   - ctx: Context for cancellation and tracing
//   - logger: Structured logger for operational and debug messages
//   - tSettings: Configuration settings for the service
//   - subtreeStore: Blob store for persistent subtree storage
//   - txStore: Blob store for transaction storage
//   - utxoStore: Store for UTXO set management
//   - validatorClient: Client for transaction validation services
//   - blockchainClient: Client for blockchain interaction
//   - subtreeConsumerClient: Kafka consumer for subtree-related messages
//   - txmetaConsumerClient: Kafka consumer for transaction metadata messages
//
// Returns:
//   - *Server: Fully initialized server instance ready for starting
//   - error: Any error encountered during initialization
func New(
	ctx context.Context,
	logger ulogger.Logger,
	tSettings *settings.Settings,
	subtreeStore blob.Store,
	txStore blob.Store,
	utxoStore utxo.Store,
	validatorClient validator.Interface,
	blockchainClient blockchain.ClientI,
	subtreeConsumerClient kafka.KafkaConsumerGroupI,
	txmetaConsumerClient kafka.KafkaConsumerGroupI,
	policyRejectedTxConsumerClient kafka.KafkaConsumerGroupI,
	p2pClient P2PClientI,
) (*Server, error) {
	u := &Server{
		logger:                            logger,
		settings:                          tSettings,
		subtreeStore:                      subtreeStore,
		txStore:                           txStore,
		utxoStore:                         utxoStore,
		validatorClient:                   validatorClient,
		subtreeCount:                      atomic.Int32{},
		stats:                             gocore.NewStat("subtreevalidation"),
		prioritySubtreeCheckActiveMap:     map[string]bool{},
		prioritySubtreeCheckActiveMapLock: sync.Mutex{},
		blockchainClient:                  blockchainClient,
		subtreeConsumerClient:             subtreeConsumerClient,
		txmetaConsumerClient:              txmetaConsumerClient,
		policyRejectedTxConsumerClient:    policyRejectedTxConsumerClient,
		invalidSubtreeDeDuplicateMap:      expiringmap.New[string, struct{}](time.Minute * 1),
		failedPeerSubtrees:                newFailedPeerSubtreeCache(tSettings.SubtreeValidation.FailedSubtreeNegativeCacheTTL),
		p2pClient:                         p2pClient,
	}

	var err error

	// Initialize adaptive fetch state machine
	bootstrap, bootstrapErr := adaptivefetch.ParseBootstrapMode(tSettings.AdaptiveFetch.BootstrapMode)
	if bootstrapErr != nil {
		// Fall back to pessimistic (always fetch, no auto-transition) rather
		// than auto — a config typo must not silently enable optimistic mode.
		logger.Warnf("[SubtreeValidation] unknown adaptive_fetch_bootstrap_mode %q, falling back to pessimistic: %v",
			tSettings.AdaptiveFetch.BootstrapMode, bootstrapErr)
		bootstrap = adaptivefetch.ModePessimistic
	}
	af, afErr := adaptivefetch.New(adaptivefetch.Config{
		WindowSize:                tSettings.AdaptiveFetch.WindowSize,
		PessToOptHitRateThreshold: tSettings.AdaptiveFetch.PessToOptHitRateThreshold,
		OptToPessMissThreshold:    tSettings.AdaptiveFetch.OptToPessMissThreshold,
		OptToPessAvgMissThreshold: tSettings.AdaptiveFetch.OptToPessAvgMissThreshold,
		BootstrapMode:             bootstrap,
	}, "subtreevalidation", prometheus.DefaultRegisterer)
	if afErr != nil {
		// Fall back to hardcoded defaults but force BootstrapMode to
		// ModePessimistic — a typo in numeric adaptive_fetch_* values
		// must not silently re-enable optimistic skipping just because
		// DefaultConfig() ships with ModeAuto for direct package callers.
		safeFallback := adaptivefetch.DefaultConfig()
		safeFallback.BootstrapMode = adaptivefetch.ModePessimistic
		logger.Errorf("[SubtreeValidation] adaptive_fetch config invalid (%v) — using hardcoded defaults pinned to pessimistic", afErr)

		var fallbackErr error
		if af, fallbackErr = adaptivefetch.New(safeFallback, "subtreevalidation", prometheus.DefaultRegisterer); fallbackErr != nil {
			// DefaultConfig() always passes validation, so this is unreachable
			// in practice — but never swallow it. af stays nil; the gate's
			// nil-receiver methods are safe and behave pessimistically (always
			// fetch subtreeData), so the service degrades safely.
			logger.Errorf("[SubtreeValidation] adaptive_fetch fallback construction failed (%v) — adaptive fetch disabled, always fetching subtreeData", fallbackErr)
		}
	}
	u.adaptiveFetch = af

	quorumPath := tSettings.SubtreeValidation.QuorumPath
	if quorumPath == "" {
		err = errors.NewConfigurationError("No subtree_quorum_path specified")
		return nil, err
	}

	u.quorum, err = NewQuorum(
		u.logger,
		u.subtreeStore,
		quorumPath,
		WithAbsoluteTimeout(tSettings.SubtreeValidation.QuorumAbsoluteTimeout),
	)

	if err != nil {
		return nil, err
	}

	// create a caching tx meta store
	if tSettings.SubtreeValidation.TxMetaCacheEnabled {
		bucketType := resolveTxMetaCacheBucketType(logger, tSettings.SubtreeValidation.TxMetaCacheBucketType)
		logger.Infof("Using cached version of tx meta store (bucket type: %s)", tSettings.SubtreeValidation.TxMetaCacheBucketType)

		var err error

		u.utxoStore, err = txmetacache.NewTxMetaCache(ctx, tSettings, logger, utxoStore, bucketType)
		if err != nil {
			// carrying on would leave the service with a nil store
			return nil, errors.NewServiceError("failed to create tx meta cache", err)
		}
	} else {
		u.utxoStore = utxoStore
	}

	if tSettings.SubtreeValidation.TxPolicyRejectedCacheEnabled {
		maxMB := tSettings.SubtreeValidation.TxPolicyRejectedCacheMaxMB
		if maxMB <= 0 {
			maxMB = 64
		}
		u.policyRejectedTxCache = newTxPolicyRejectedCache(maxMB * 1024 * 1024)
		u.keptAsideTxCache = newTxPolicyRejectedCache(maxMB * 1024 * 1024)
		logger.Infof("Policy-rejected tx cache enabled (max %d MB)", maxMB)
	}

	// Initialize Kafka producer for invalid subtrees if configured
	if tSettings.Kafka.InvalidSubtrees != "" {
		logger.Infof("Initializing Kafka producer for invalid subtrees topic: %s", tSettings.Kafka.InvalidSubtrees)

		var err error

		u.invalidSubtreeKafkaProducer, err = initialiseInvalidSubtreeKafkaProducer(ctx, logger, tSettings)
		if err != nil {
			logger.Errorf("Failed to create Kafka producer for invalid subtrees: %v", err)
		} else {
			u.invalidSubtreeKafkaProducer.Start(ctx, make(chan *kafka.Message, 100))
		}
	} else {
		logger.Infof("No Kafka topic configured for invalid subtrees")
	}

	// Kept-aside descendants of conflicting txs go on the topic the validators publish their
	// conflicting rejections on, so a subtree validator that sees their children knows them.
	if tSettings.Kafka.TxPolicyRejectedConfig != nil {
		conflictingTxKafkaProducer, err := kafka.NewKafkaAsyncProducerFromURL(ctx, logger, tSettings.Kafka.TxPolicyRejectedConfig, &tSettings.Kafka)
		if err != nil {
			logger.Errorf("Failed to create Kafka producer for kept-aside conflicting txs: %v", err)
		} else {
			u.conflictingTxKafkaProducer = conflictingTxKafkaProducer
			u.conflictingTxKafkaProducer.Start(ctx, make(chan *kafka.Message, 1_000))
		}
	}

	// get and set the initial best block
	if err = u.updateBestBlock(ctx); err != nil {
		logger.Errorf("[SubtreeValidation] failed to get initial best block: %s", err)
	}

	if u.blockchainClient != nil {
		go u.blockchainSubscriptionListener(ctx)
	}

	return u, nil
}

func (u *Server) blockchainSubscriptionListener(ctx context.Context) {
	ctxLogger := u.logger.WithTraceContext(ctx)
	var (
		subscribeCtx    context.Context
		subscribeCancel context.CancelFunc
	)

	for {
		select {
		case <-ctx.Done():
			ctxLogger.Warnf("[SubtreeValidation:blockchainSubscriptionListener] exiting setMined goroutine: %s", ctx.Err())
			return
		default:
			ctxLogger.Infof("[SubtreeValidation:blockchainSubscriptionListener] subscribing to blockchain for setTxMined signal")

			subscribeCtx, subscribeCancel = context.WithCancel(ctx)

			blockchainSubscription, err := u.blockchainClient.Subscribe(subscribeCtx, blockchain.SubscriberSubtreeValidation)
			if err != nil {
				ctxLogger.Errorf("[SubtreeValidation:blockchainSubscriptionListener] failed to subscribe to blockchain: %s", err)

				// Cancel context before retrying to prevent leak
				subscribeCancel()

				// backoff for 5 seconds and try again, but stop immediately if the
				// caller's context is cancelled rather than blocking the shutdown
				// path for up to 5 seconds.
				select {
				case <-ctx.Done():
					ctxLogger.Warnf("[SubtreeValidation:blockchainSubscriptionListener] exiting during backoff: %s", ctx.Err())
					return
				case <-time.After(5 * time.Second):
				}

				continue
			}

		subscriptionLoop:
			for {
				select {
				case <-ctx.Done():
					subscribeCancel()
					return

				case notification, ok := <-blockchainSubscription:
					if !ok {
						// Channel closed, reconnect
						ctxLogger.Warnf("[SubtreeValidation:blockchainSubscriptionListener] subscription channel closed, reconnecting")
						subscribeCancel()

						select {
						case <-ctx.Done():
							ctxLogger.Warnf("[SubtreeValidation:blockchainSubscriptionListener] exiting during reconnect delay: %s", ctx.Err())
							return
						case <-time.After(1 * time.Second):
						}

						break subscriptionLoop
					}

					if notification == nil {
						continue
					}

					if notification.Type == model.NotificationType_Block {
						cHash := chainhash.Hash(notification.Hash)
						ctxLogger.Infof("[SubtreeValidation:blockchainSubscriptionListener] received Block notification: %s", cHash.String())

						// get the best block header, we might have just added an invalid block that we do not want to count
						if err = u.updateBestBlock(ctx); err != nil {
							// Check if context was cancelled - if so, exit gracefully
							if ctx.Err() != nil {
								ctxLogger.Infof("[SubtreeValidation:blockchainSubscriptionListener] context cancelled, stopping listener")
								subscribeCancel()
								return
							}
							ctxLogger.Errorf("[SubtreeValidation:blockchainSubscriptionListener] failed to update best block: %s", err)
						}

						// A block can arrive before any peer subtree message after a catchup.
						u.replaySkippedSubtreesIfRunning(ctx)
					}
				}
			}
		}
	}
}

func (u *Server) updateBestBlock(ctx context.Context) error {
	bestBlockHeader, bestBlockHeaderMeta, err := u.blockchainClient.GetBestBlockHeader(ctx)
	if err != nil {
		return errors.NewProcessingError("[SubtreeValidation:blockchainSubscriptionListener] failed to get best block header: %s", err)
	}

	u.bestBlockHeader.Store(bestBlockHeader)
	u.bestBlockHeaderMeta.Store(bestBlockHeaderMeta)
	u.subtreeStore.SetCurrentBlockHeight(bestBlockHeaderMeta.Height)

	ids, err := u.blockchainClient.GetBlockHeaderIDs(ctx, bestBlockHeader.Hash(), uint64(u.settings.GetUtxoStoreBlockHeightRetention()*2))
	if err != nil {
		return errors.NewProcessingError("[SubtreeValidation:blockchainSubscriptionListener] failed to get block header IDs", err)
	}

	blockIDsMap := make(map[uint32]bool, len(ids))
	for _, id := range ids {
		blockIDsMap[id] = true
	}

	u.currentBlockIDsMap.Store(&blockIDsMap)

	return nil
}

// Health checks the health status of the service and its dependencies.
//
// This method implements the standard Teranode health check interface used across all services
// for consistent monitoring, alerting, and orchestration. It provides both readiness and
// liveness checking capabilities to support different operational scenarios.
//
// The method performs checks appropriate to the service's role, including:
// - Verifying store access for subtree, transaction, and UTXO data
// - Checking connections to dependent services (validator, blockchain)
// - Validating Kafka consumer health
// - Ensuring internal state consistency
//
// Parameters:
//   - ctx: Context for cancellation and tracing
//   - checkLiveness: If true, performs only basic liveness checks; if false, includes
//     more thorough readiness checks
//
// Returns:
//   - int: HTTP status code representing health (200 for healthy, other codes for issues)
//   - string: Human-readable description of the current health state
//   - error: Detailed error information if the service is unhealthy
func (u *Server) Health(ctx context.Context, checkLiveness bool) (int, string, error) {
	if checkLiveness {
		// Add liveness checks here. Don't include dependency checks.
		// If the service is stuck return http.StatusServiceUnavailable
		// to indicate a restart is needed
		return http.StatusOK, "OK", nil
	}

	var brokersURL []string
	if u.txmetaConsumerClient != nil { // tests may not set this
		brokersURL = u.txmetaConsumerClient.BrokersURL()
	}

	// Add readiness checks here. Include dependency checks.
	// If any dependency is not ready, return http.StatusServiceUnavailable
	// If all dependencies are ready, return http.StatusOK
	// A failed dependency check does not imply the service needs restarting
	checks := make([]health.Check, 0, 6)

	// Check if the gRPC server is actually listening and accepting requests
	// Only check if the address is configured (not empty)
	if u.settings.SubtreeValidation.GRPCListenAddress != "" {
		checks = append(checks, health.Check{
			Name: "gRPC Server",
			Check: health.CheckGRPCServerWithSettings(u.settings.SubtreeValidation.GRPCListenAddress, u.settings, func(ctx context.Context, conn *grpc.ClientConn) error {
				client := subtreevalidation_api.NewSubtreeValidationAPIClient(conn)
				_, err := client.HealthGRPC(ctx, &subtreevalidation_api.EmptyMessage{})
				return err
			}),
		})
	}

	checks = append(checks, health.Check{Name: "Kafka", Check: kafka.HealthChecker(ctx, brokersURL)})

	if u.blockchainClient != nil {
		checks = append(checks, health.Check{Name: "BlockchainClient", Check: u.blockchainClient.Health})
		checks = append(checks, health.Check{Name: "FSM", Check: blockchain.CheckFSM(u.blockchainClient)})
	}

	if u.subtreeStore != nil {
		checks = append(checks, health.Check{Name: "SubtreeStore", Check: u.subtreeStore.Health})
	}

	if u.utxoStore != nil {
		checks = append(checks, health.Check{Name: "UTXOStore", Check: u.utxoStore.Health})
	}

	return health.CheckAll(ctx, checkLiveness, checks)
}

// HealthGRPC implements the gRPC health check endpoint.
func (u *Server) HealthGRPC(ctx context.Context, _ *subtreevalidation_api.EmptyMessage) (*subtreevalidation_api.HealthResponse, error) {
	startTime := time.Now()
	defer func() {
		prometheusHealth.Observe(float64(time.Since(startTime).Microseconds()) / 1_000_000)
	}()

	// Add context value to prevent circular dependency when checking gRPC server health
	ctx = context.WithValue(ctx, "skip-grpc-self-check", true)
	status, details, err := u.Health(ctx, false)

	return &subtreevalidation_api.HealthResponse{
		Ok:        status == http.StatusOK,
		Details:   details,
		Timestamp: timestamppb.Now(),
	}, errors.WrapGRPC(err)
}

// Init initializes the server metrics and performs any necessary setup.
//
// This method completes the initialization process by setting up components that
// require runtime initialization rather than construction-time setup. It's called
// after New() but before Start() to ensure all systems are properly initialized.
//
// The initialization is designed to be idempotent and can be safely called multiple times,
// though typically it's only called once after construction and before starting the service.
//
// Parameters:
//   - ctx: Context for cancellation and tracing
//
// Returns:
//   - error: Any error encountered during initialization
func (u *Server) Init(ctx context.Context) (err error) {
	InitPrometheusMetrics()

	return nil
}

func (u *Server) GetUutxoStore() utxo.Store {
	return u.utxoStore
}

func (u *Server) SetUutxoStore(s utxo.Store) {
	u.utxoStore = s
}

// Start initializes and starts the server components including Kafka consumers and gRPC server.
//
// This method launches all the operational components of the subtree validation service,
// including:
// - Kafka consumers for subtree and transaction metadata messages
// - The gRPC server for API access
// - Any background workers or timers required for operation
//
// The method implements a safe startup sequence to ensure all components are properly
// initialized before the service is marked as ready. It also handles proper error propagation
// if any component fails to start.
//
// Once all components are successfully started, the method signals readiness through the
// provided channel and then blocks until the context is canceled or an error occurs. This
// design allows the caller to coordinate the startup of multiple services.
//
// Parameters:
//   - ctx: Context for cancellation and coordination
//   - readyCh: Channel to signal when the service is fully started and ready for requests
//
// Returns:
//   - error: Any error encountered during startup or operation
func (u *Server) Start(ctx context.Context, readyCh chan<- struct{}) error {
	var closeOnce sync.Once
	defer closeOnce.Do(func() { close(readyCh) })

	// Blocks until the FSM transitions from the IDLE state
	err := u.blockchainClient.WaitUntilFSMTransitionFromIdleState(ctx)
	if err != nil {
		if errors.IsContextError(err) {
			u.logger.Infof("[Subtree Validation Service] Shutting down during FSM wait")
			return err
		}
		u.logger.Errorf("[Subtree Validation Service] Failed to wait for FSM transition from IDLE state: %s", err)
		return err
	}

	// Arm the adaptive-fetch gate the first time the node reaches RUNNING.
	// Until then the gate stays pinned pessimistic so a cold-start IBD never
	// skips subtreeData. Once RUNNING the configured bootstrap behaviour
	// applies and the latch never re-locks (a later catch-up burst may use
	// optimistic mode). Best-effort: on shutdown (ctx cancelled) we leave it
	// pessimistic. FSM knowledge lives here so pkg/adaptivefetch stays FSM-free.
	go func() {
		if err := u.blockchainClient.WaitForFSMtoTransitionToGivenState(ctx, blockchain.FSMStateRUNNING); err != nil {
			u.logger.Infof("[SubtreeValidation] adaptive-fetch staying pessimistic; FSM did not reach RUNNING: %v", err)
			return
		}
		u.logger.Infof("[SubtreeValidation] FSM reached RUNNING; arming adaptive-fetch (optimism now permitted per bootstrap mode)")
		u.adaptiveFetch.Arm()
	}()

	// start kafka consumers
	u.subtreeConsumerClient.Start(ctx, u.subtreeMessageHandler(ctx), kafka.WithLogErrorAndMoveOn())
	u.txmetaConsumerClient.Start(ctx, u.txmetaMessageHandler(ctx), kafka.WithLogErrorAndMoveOn())

	if u.policyRejectedTxConsumerClient != nil && u.policyRejectedTxCache != nil {
		u.policyRejectedTxConsumerClient.Start(ctx, u.policyRejectedTxMessageHandler(ctx), kafka.WithLogErrorAndMoveOn())
	}

	// this will block
	if err := util.StartGRPCServer(ctx, u.logger, u.settings, "subtreevalidation", u.settings.SubtreeValidation.GRPCListenAddress, func(server *grpc.Server) {
		subtreevalidation_api.RegisterSubtreeValidationAPIServer(server, u)
		closeOnce.Do(func() { close(readyCh) })
	}, nil); err != nil {
		return err
	}

	return nil
}

// Stop gracefully shuts down the server components including Kafka consumers.
//
// This method ensures a clean and orderly shutdown of all service components,
// allowing in-progress operations to complete when possible and releasing
// all resources properly. It follows a consistent shutdown sequence that:
// 1. Stops accepting new requests
// 2. Waits for in-progress operations to complete (with reasonable timeouts)
// 3. Closes connections and releases resources
//
// The method is designed to be called when the service needs to be terminated,
// either for normal shutdown or in response to system signals.
//
// Parameters:
//   - ctx: Context bounding the shutdown; the invalid-subtree producer stop is raced against it so a wedged broker can't stall shutdown
//
// Returns:
//   - error: Any error encountered during shutdown
func (u *Server) Stop(ctx context.Context) error {
	// close the kafka consumers gracefully
	if u.subtreeConsumerClient != nil {
		if err := u.subtreeConsumerClient.Close(); err != nil {
			u.logger.Errorf("[BlockValidation] failed to close kafka consumer gracefully: %v", err)
		}
	}

	if u.txmetaConsumerClient != nil {
		if err := u.txmetaConsumerClient.Close(); err != nil {
			u.logger.Errorf("[BlockValidation] failed to close kafka consumer gracefully: %v", err)
		}
	}

	// Stop the async invalid-subtree producer, raced against ctx so a wedged broker
	// flush can't block past the bounded Stop() window — the outstanding Stop()
	// finishes the flush later if it can.
	kafka.StopProducerCtx(ctx, u.logger, "subtreevalidation invalid-subtree", u.invalidSubtreeKafkaProducer)
	kafka.StopProducerCtx(ctx, u.logger, "subtreevalidation conflicting-tx", u.conflictingTxKafkaProducer)

	if u.policyRejectedTxConsumerClient != nil {
		if err := u.policyRejectedTxConsumerClient.Close(); err != nil {
			u.logger.Errorf("[SubtreeValidation] failed to close policy-rejected tx kafka consumer: %v", err)
		}
	}

	if u.invalidSubtreeDeDuplicateMap != nil {
		u.invalidSubtreeDeDuplicateMap.Stop()
	}

	if u.failedPeerSubtrees != nil {
		u.failedPeerSubtrees.Stop()
	}

	return nil
}

// CheckSubtreeFromBlock validates a subtree and its transactions based on the provided request.
//
// This method is the primary gRPC API endpoint for subtree validation, responsible for
// coordinating the validation process for an entire subtree of interdependent transactions.
// It ensures that all transactions in the subtree adhere to consensus rules and can be
// added to the blockchain.
//
// The method implements several important features:
// - Distributed locking to prevent duplicate validation of the same subtree
// - Retry logic for lock acquisition with exponential backoff
// - Support for both legacy and current validation paths for backward compatibility
// - Proper resource cleanup even in error conditions
// - Structured error responses with appropriate gRPC status codes
//
// Validation includes checking that:
// - All transactions in the subtree are valid according to consensus rules
// - All transaction inputs refer to unspent outputs or other transactions in the subtree
// - No double-spending conflicts exist within the subtree or with existing chain state
// - Transactions satisfy all policy rules (fees, standardness, etc.)
//
// Parameters:
//   - ctx: Context for cancellation and tracing, with appropriate deadlines
//   - request: Contains subtree hash, base URL for retrieving missing transactions,
//     block height, and block hash information
//
// Returns:
//   - *CheckSubtreeFromBlockResponse: Response indicating validation success or failure
//   - error: Any error encountered during validation with appropriate gRPC status codes
//
// The method will retry lock acquisition for up to 20 seconds with exponential backoff,
// making it resilient to temporary contention when multiple services attempt to validate
// the same subtree simultaneously.
func (u *Server) CheckSubtreeFromBlock(ctx context.Context, request *subtreevalidation_api.CheckSubtreeFromBlockRequest) (*subtreevalidation_api.CheckSubtreeFromBlockResponse, error) {
	subtreeBlessed, err := u.checkSubtreeFromBlock(ctx, request)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &subtreevalidation_api.CheckSubtreeFromBlockResponse{
		Blessed: subtreeBlessed,
	}, nil
}

// checkSubtreeFromBlock is the internal implementation of subtree validation logic.
//
// This method contains the core business logic for validating a subtree, separated from
// the API-level concerns handled by the public CheckSubtreeFromBlock method. The separation
// allows for cleaner testing and better separation of concerns.
//
// The method expects the subtree to be stored in the subtree store with a special extension
// (.subtreeToCheck instead of .subtree) to differentiate between validated and unvalidated
// subtrees. This prevents the validation service from mistakenly treating an unvalidated
// subtree as already validated.
//
// The validation process includes:
// 1. Retrieving the subtree data from storage
// 2. Parsing the subtree structure
// 3. Checking for existing transaction metadata
// 4. Retrieving and validating missing transactions
// 5. Verifying transaction dependencies and ordering
// 6. Confirming all transactions meet consensus rules
//
// Parameters:
//   - ctx: Context for cancellation and tracing
//   - request: Contains subtree hash, base URL, and block information
//
// Returns:
//   - bool: True if the subtree is valid and can be added to the blockchain
//   - error: Detailed error information if validation fails
//
// This method is called internally by CheckSubtreeFromBlock after acquiring the
// appropriate locks to prevent duplicate processing.
func (u *Server) checkSubtreeFromBlock(ctx context.Context, request *subtreevalidation_api.CheckSubtreeFromBlockRequest) (ok bool, err error) {
	// INFO, not DEBUG: this span passes its error to deferFn, and an INFO span
	// with a non-nil error logs at ERROR (util/tracing, logTraceMessage). The
	// only production caller is cross-process over gRPC, so demoting this to
	// DEBUG would leave a failing subtreevalidation replica logging nothing at
	// all about its own failure.
	ctx, _, deferFn := tracing.Tracer("subtreevalidation").Start(ctx, "checkSubtree",
		tracing.WithParentStat(u.stats),
		tracing.WithHistogram(prometheusSubtreeValidationCheckSubtree),
		tracing.WithLogMessage(u.logger, "[checkSubtree] called for subtree %s (block %s / height %d)", util.ReverseAndHexEncodeSlice(request.Hash), util.ReverseAndHexEncodeSlice(request.BlockHash), request.BlockHeight),
	)
	defer func() {
		deferFn(err)
	}()

	if request.BaseUrl == "" {
		return false, errors.NewInvalidArgumentError("[CheckSubtree] Missing base URL in request")
	}

	// BaseUrl is peer-supplied; reject obvious SSRF targets early for a clean error.
	// The "legacy" sentinel has no http/https scheme, so ValidateURL returns nil for it
	// (only http/https URLs are inspected) and the legacy path is unaffected. The dial-time
	// guard in util.ssrfDialContext remains the backstop for DNS-resolved private addresses.
	if err := util.ValidateURL(request.BaseUrl); err != nil {
		return false, errors.NewInvalidArgumentError("[CheckSubtree] invalid base URL", err)
	}

	var (
		hash              *chainhash.Hash
		blockHash         *chainhash.Hash
		previousBlockHash *chainhash.Hash
	)

	hash, err = chainhash.NewHash(request.Hash)
	if err != nil {
		return false, errors.NewProcessingError("[CheckSubtree] Failed to parse subtree hash from request", err)
	}

	blockHash, err = chainhash.NewHash(request.BlockHash)
	if err != nil {
		return false, errors.NewProcessingError("[CheckSubtree] Failed to parse block hash from request", err)
	}

	previousBlockHash, err = chainhash.NewHash(request.PreviousBlockHash)
	if err != nil {
		return false, errors.NewProcessingError("[CheckSubtree] Failed to parse previous block hash from request", err)
	}

	u.logger.Debugf("[CheckSubtree] Received priority subtree message for %s:%s from %s", blockHash.String(), hash.String(), request.BaseUrl)
	defer u.logger.Debugf("[CheckSubtree] Finished processing priority subtree message for %s:%s from %s", blockHash.String(), hash.String(), request.BaseUrl)

	u.prioritySubtreeCheckActiveMapLock.Lock()
	u.prioritySubtreeCheckActiveMap[hash.String()] = true
	u.prioritySubtreeCheckActiveMapLock.Unlock()

	defer func() {
		u.prioritySubtreeCheckActiveMapLock.Lock()
		delete(u.prioritySubtreeCheckActiveMap, hash.String())
		u.prioritySubtreeCheckActiveMapLock.Unlock()
	}()

	// Note we are not giving up, we either need to see the file exists or we get the lock
	gotLock, exists, releaseLockFunc, err := u.quorum.TryLockIfNotExistsWithTimeout(ctx, hash, fileformat.FileTypeSubtree)
	if err != nil {
		return false, errors.NewError("[CheckSubtree] error getting lock for Subtree %s", hash.String(), err)
	}
	defer releaseLockFunc()

	if exists {
		u.logger.Infof("[CheckSubtree] Priority subtree request no longer needed as subtree now exists for %s from %s", hash.String(), request.BaseUrl)

		return true, nil
	}

	if !gotLock {
		return false, errors.NewError("[CheckSubtree] failed to get lock for subtree %s due to timeout", hash.String())
	}

	// The chain the already-mined checks judge lane positions on, at lanes, loaded on first use and
	// reused for every transaction of the subtree.
	laneChain := lanereader.Current().ParentJudge(ctx, *previousBlockHash)

	// get the previous block headers on this chain and pass into the validation
	blockHeaderIDs, err := u.blockchainClient.GetBlockHeaderIDs(ctx, previousBlockHash, uint64(u.settings.GetUtxoStoreBlockHeightRetention()*2))
	if err != nil {
		return false, errors.NewProcessingError("[CheckSubtree] Failed to get block headers from blockchain client", err)
	}

	blockIds := make(map[uint32]bool, len(blockHeaderIDs))

	for _, blockID := range blockHeaderIDs {
		blockIds[blockID] = true
	}

	u.logger.Infof("[CheckSubtree] Processing priority subtree message for %s from %s", hash.String(), request.BaseUrl)

	// Post-CSV candidate-parent MTP for the validator's consensus-path finality
	// check (Options.CandidateParentMedianTime). Without this, two peer-priority
	// handlers processing the same subtree under different tip-MTP snapshots
	// could diverge on the finality decision. The request carries the previous
	// block hash, so the candidate-parent MTP is locally derivable here — see
	// fetchCandidateParentMedianTime for the parent-chain-walk sourcing rule
	// and the chain re-anchor + walkParentChain fallback that closes the
	// reorg-race window. Pre-CSV (CandidateBlockTime) still cannot be
	// populated on this path because the request does not carry the candidate
	// block's own header timestamp.
	var candidateParentMedianTime uint32
	if request.BlockHeight >= uint32(u.settings.ChainCfgParams.CSVHeight) {
		candidateParentMedianTime, err = u.fetchCandidateParentMedianTime(ctx, previousBlockHash)
		if err != nil {
			return false, errors.NewProcessingError("[CheckSubtree] candidate-parent MTP", err)
		}
	}

	// BIP68 coin times along the candidate's own branch, for a candidate whose parent is off
	// the current chain (fetchCandidateForkMTPs).
	candidateFork, err := u.fetchCandidateForkMTPs(ctx, previousBlockHash, request.BlockHeight)
	if err != nil {
		return false, errors.NewProcessingError("[CheckSubtree] candidate branch coin times", err)
	}

	// blockValidatorOptions are the options both branches below validate the subtree's
	// transactions with; the legacy branch adds to them. Each call returns a new slice.
	blockValidatorOptions := func() []validator.Option {
		return append([]validator.Option{
			validator.WithSkipPolicyChecks(true),
			validator.WithInBlock(true),
			validator.WithCreateConflicting(true),
			validator.WithIgnoreLocked(true),
			validator.WithCandidateParentMedianTime(candidateParentMedianTime),
		}, append(candidateFork.options(), laneChainOptions(laneChain)...)...)
	}

	// Check if the base URL is "legacy", which indicates that the subtree is coming from a block from the legacy service.
	if request.BaseUrl == "legacy" {
		// read from legacy store
		subtreeReader, err := u.subtreeStore.GetIoReader(
			ctx,
			hash[:],
			fileformat.FileTypeSubtreeToCheck,
		)
		if err != nil {
			return false, errors.NewStorageError("[getSubtreeTxHashes][%s] failed to get subtree from store", hash.String(), err)
		}

		subtree, err := subtreepkg.NewSubtreeFromReader(subtreeReader)
		_ = subtreeReader.Close() // close the reader after use
		if err != nil {
			return false, errors.NewProcessingError("[CheckSubtree] Failed to create subtree from bytes", err)
		}

		txHashes := make([]chainhash.Hash, subtree.Length())

		for i := 0; i < subtree.Length(); i++ {
			txHashes[i] = subtree.Nodes[i].Hash
		}

		v := ValidateSubtree{
			SubtreeHash:   *hash,
			BaseURL:       request.BaseUrl,
			TxHashes:      txHashes,
			AllowFailFast: false,
			FromBlock:     true,
		}

		// CheckSubtree responds to peer subtree-validation requests. The request
		// does not carry the candidate block's own header timestamp, so
		// Options.CandidateBlockTime (pre-CSV finality source) stays zero —
		// the validator skips pre-CSV consensus finality in that case, matching
		// the prior behaviour. Options.CandidateParentMedianTime (post-CSV) is
		// populated above from the request's PreviousBlockHash so two
		// peer-priority handlers processing the same subtree cannot diverge
		// on tip-MTP snapshots.
		// WithUnconfirmedParentsAtCandidateHeight is set UNCONDITIONALLY for
		// the legacy branch — deliberately NOT gated on FSM state. A legacy
		// block tx spending a same-block parent finds that parent in the
		// UTXO store with empty BlockHeights (SetMinedMulti only runs after
		// block acceptance), and the consensus-mode sentinel would make BDK
		// reject the legitimate block with bad-txns-unconfirmed-input-in-block.
		// This wedged testnet sync twice: at 1730003 while in the legacy-sync
		// FSM state (since removed; catch-up now runs under CATCHINGBLOCKS —
		// the first post-checkpoint block with an in-block tx chain), and at
		// 1740437 during RUNNING — a node restarts with its FSM restored to
		// RUNNING and catches up a few blocks over the legacy bridge
		// (handleBlockMsg → HandleBlockDirect runs in every FSM state), so
		// an FSM gate here re-wedges exactly the blocks it was meant to fix.
		// On a node whose only peers are legacy nodes there is no
		// CheckBlockSubtrees fallback path either.
		//
		// The candidate height IS the parent's true height on this branch:
		// netsync's waitForPreviousBlockMined guarantees all prior-block
		// parents are mined-set before validation starts, so an unconfirmed
		// parent is a same-block parent. Per-request, no shared state — safe
		// with multiple subtreevalidation instances.
		//
		// CONSENSUS SAFETY: fail-open at tx level — a parent that is
		// unconfirmed and NOT in the block (floater) is no longer rejected
		// here; the membership backstop is block validation's
		// checkParentsExistOnChain (BlockIncompleteError in
		// validOrderAndBlessed — retry semantics, the block is never
		// accepted while the floater stays unmined), which legacy netsync
		// runs on every block before acceptance. MUST NOT be set on the
		// peer-facing branch below.
		//
		// Block assembly interaction (why the flag is safe with assembly
		// enabled in RUNNING): a floater child blessed at the candidate
		// height and added to assembly is the same transaction policy-mode
		// admission would have accepted into assembly anyway (policy
		// substitutes tip+1 for unconfirmed parents). Block assembly drops a
		// tx validated at a height under other transaction rules than tip+1;
		// see feedsBlockAssembly.
		// Accepted-block txs are mined-removed from assembly as always.
		validatorOptions := append(blockValidatorOptions(), validator.WithUnconfirmedParentsAtCandidateHeight(true))

		currentState, err := u.blockchainClient.GetFSMCurrentState(ctx)
		if err != nil {
			return false, errors.NewProcessingError("[CheckSubtree] Failed to get FSM current state", err)
		}

		// While catching up blocks, disable adding transactions to block
		// assembly: bulk-history txs do not belong in our template. In
		// RUNNING, assembly stays enabled so txs from a legacy-bridge block
		// survive in the mempool if the block loses a reorg, unless the block
		// is above tip+1. See feedsBlockAssembly.
		feeds, err := u.feedsBlockAssembly(ctx, *currentState == blockchain.FSMStateRUNNING, request.BlockHeight)
		if err != nil {
			return false, errors.NewProcessingError("[CheckSubtree] Failed to decide block assembly feed", err)
		}

		if !feeds {
			validatorOptions = append(validatorOptions, validator.WithAddTXToBlockAssembly(false))
		}

		// Call the validateSubtreeInternal method
		// making sure to skip policy checks, since we are validating a block that has already been mined
		if _, err = u.ValidateSubtreeInternal(
			ctx,
			v,
			request.BlockHeight,
			blockIds, laneChain,
			validatorOptions...,
		); err != nil {
			return false, errors.NewProcessingError("[CheckSubtree] Failed to validate legacy subtree %s", hash.String(), err)
		}

		u.logger.Debugf("[CheckSubtree] Finished processing priority legacy subtree message for %s from %s", hash.String(), request.BaseUrl)

		return true, nil
	}

	// This line is only reached when the base URL is not "legacy"
	v := ValidateSubtree{
		SubtreeHash:   *hash,
		BaseURL:       request.BaseUrl,
		AllowFailFast: false,
		FromBlock:     true,
	}

	peerValidatorOptions := blockValidatorOptions()

	// The same gate as the legacy branch: the block's txs feed block assembly only when the
	// node is RUNNING and the block is not above tip+1 (feedsBlockAssembly).
	peerState, err := u.blockchainClient.GetFSMCurrentState(ctx)
	if err != nil {
		return false, errors.NewProcessingError("[CheckSubtree] Failed to get FSM current state", err)
	}

	peerFeeds, err := u.feedsBlockAssembly(ctx, *peerState == blockchain.FSMStateRUNNING, request.BlockHeight)
	if err != nil {
		return false, errors.NewProcessingError("[CheckSubtree] Failed to decide block assembly feed", err)
	}

	if !peerFeeds {
		peerValidatorOptions = append(peerValidatorOptions, validator.WithAddTXToBlockAssembly(false))
	}

	// Call the ValidateSubtreeInternal method
	// Options.CandidateBlockTime intentionally not populated (no candidate
	// block header in the peer-facing request); Options.CandidateParentMedianTime
	// IS populated from the request's PreviousBlockHash — see the legacy
	// branch above for the rationale.
	if _, err = u.ValidateSubtreeInternal(
		ctx,
		v,
		request.BlockHeight,
		blockIds, laneChain,
		peerValidatorOptions...,
	); err != nil {
		return false, errors.NewProcessingError("[CheckSubtree] Failed to validate subtree %s", hash.String(), err)
	}

	u.logger.Debugf("[CheckSubtree] Finished processing priority subtree message for %s from %s", hash.String(), request.BaseUrl)

	return true, nil
}

// resolveTxMetaCacheBucketType maps the subtreevalidation_txMetaCacheBucketType
// setting (string) to the txmetacache.BucketType enum. Unknown values fall
// back to Unallocated and log a warning so a typo never silently changes the
// deployed allocator on a flag-day style flip.
func resolveTxMetaCacheBucketType(logger ulogger.Logger, raw string) txmetacache.BucketType {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "unallocated":
		return txmetacache.Unallocated
	case "preallocated":
		return txmetacache.Preallocated
	case "trimmed":
		return txmetacache.Trimmed
	case "native":
		return txmetacache.Native
	case "pointer":
		return txmetacache.Pointer
	case "lockfree":
		return txmetacache.Lockfree
	default:
		logger.Warnf("[SubtreeValidation] unknown txMetaCacheBucketType %q; falling back to unallocated", raw)
		return txmetacache.Unallocated
	}
}

// initialiseInvalidSubtreeKafkaProducer creates a Kafka producer for invalid subtree events
func initialiseInvalidSubtreeKafkaProducer(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings) (*kafka.KafkaAsyncProducer, error) {
	logger.Infof("Initializing Kafka producer for invalid subtrees topic: %s", tSettings.Kafka.InvalidSubtrees)
	logger.Infof("InvalidBlocksConfig: %s", urlutil.Redact(tSettings.Kafka.InvalidBlocksConfig))
	logger.Infof("InvalidSubtreesConfig: %s", urlutil.Redact(tSettings.Kafka.InvalidSubtreesConfig))

	invalidSubtreeKafkaProducer, err := kafka.NewKafkaAsyncProducerFromURL(ctx, logger, tSettings.Kafka.InvalidSubtreesConfig, &tSettings.Kafka)
	if err != nil {
		return nil, err
	}

	return invalidSubtreeKafkaProducer, nil
}

// publishInvalidSubtree publishes an invalid subtree event to Kafka. peerID
// identifies the peer whose DataHub (peerURL) served the offending bytes and
// may be empty when the caller only knows the URL.
func (u *Server) publishInvalidSubtree(ctx context.Context, subtreeHash, peerURL, peerID, reason string) {
	ctxLogger := u.logger.WithTraceContext(ctx)
	if u.invalidSubtreeKafkaProducer == nil {
		return
	}

	if u.blockchainClient != nil {
		var (
			state *blockchain.FSMStateType
			err   error
		)

		if state, err = u.blockchainClient.GetFSMCurrentState(ctx); err != nil {
			ctxLogger.Errorf("[publishInvalidSubtree] failed to publish invalid subtree - error getting blockchain FSM state: %v", err)

			return
		}

		if *state != blockchain_api.FSMStateType_RUNNING {
			// ignore notifications unless caught up (IDLE can follow a STOP mid-catchup)
			return
		}
	}

	u.invalidSubtreeLock.Lock()
	defer u.invalidSubtreeLock.Unlock()

	// de-duplicate the subtree hash to avoid flooding Kafka with the same message
	if _, ok := u.invalidSubtreeDeDuplicateMap.Get(subtreeHash); ok {
		ctxLogger.Debugf("[publishInvalidSubtree] Skipping duplicate invalid subtree %s from peer %s (url %s) to Kafka: %s", subtreeHash, peerID, peerURL, reason)

		return
	}

	u.invalidSubtreeDeDuplicateMap.Set(subtreeHash, struct{}{})

	ctxLogger.Infof("[publishInvalidSubtree] publishing invalid subtree %s from peer %s (url %s) to Kafka: %s", subtreeHash, peerID, peerURL, reason)

	msg := &kafkamessage.KafkaInvalidSubtreeTopicMessage{
		SubtreeHash: subtreeHash,
		PeerUrl:     peerURL,
		PeerId:      peerID,
		Reason:      reason,
	}

	msgBytes, err := proto.Marshal(msg)
	if err != nil {
		ctxLogger.Errorf("[publishInvalidSubtree] failed to marshal invalid subtree message: %v", err)
		return
	}

	kafkaMsg := &kafka.Message{
		Key:   []byte(subtreeHash),
		Value: msgBytes,
	}
	u.invalidSubtreeKafkaProducer.Publish(kafkaMsg)
}
