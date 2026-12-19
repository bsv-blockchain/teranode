// Package blockchain provides functionality for managing the Bitcoin blockchain within the Teranode system.
//
// The blockchain package is responsible for:
// - Maintaining the blockchain data structure and state management
// - Processing new blocks and managing the chain selection logic
// - Providing access to blockchain data via gRPC and HTTP APIs
// - Managing the blockchain's finite state machine (FSM) for different operational modes
// - Supporting subscriptions and notifications for blockchain events
// - Publishing block data to Kafka for downstream services
// - Handling block validation and revalidation requests
//
// This package serves as the central source of truth for blockchain state in the Teranode
// system and integrates with other services like blockvalidation and blockpersister.
// It implements a resilient state management system using a finite state machine pattern
// that can recover from interruptions and maintain consistency across service restarts.
package blockchain

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	safeconversion "github.com/bsv-blockchain/go-safe-conversion"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/urlutil"
	"github.com/bsv-blockchain/teranode/services/blockchain/blockchain_api"
	"github.com/bsv-blockchain/teranode/services/p2p/peerregistry"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	blobstoreoptions "github.com/bsv-blockchain/teranode/stores/blob/options"
	blobstoretypes "github.com/bsv-blockchain/teranode/stores/blob/storetypes"
	blockchain_store "github.com/bsv-blockchain/teranode/stores/blockchain"
	blockchainoptions "github.com/bsv-blockchain/teranode/stores/blockchain/options"
	blockchain_sql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/clientip"
	"github.com/bsv-blockchain/teranode/util/health"
	"github.com/bsv-blockchain/teranode/util/kafka"
	kafkamessage "github.com/bsv-blockchain/teranode/util/kafka/kafka_message"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lane/audit"
	"github.com/bsv-blockchain/teranode/util/lane/backfill"
	"github.com/bsv-blockchain/teranode/util/tracing"
	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	"github.com/looplab/fsm"
	"github.com/ordishs/gocore"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const errStoreNoBlobDeletion = "blockchain store does not support blob deletion"

// subscriber represents a subscription to blockchain notifications.
//
// subscriber encapsulates the connection to a client interested in blockchain events,
// providing a mechanism for sending notifications about new blocks, state changes,
// and other blockchain events. It maintains the gRPC stream connection until the
// client disconnects or the subscription is explicitly terminated.
//
// This struct enables the publish-subscribe pattern where multiple services can
// receive real-time updates about blockchain state changes without polling.
// subscriberBufferSize is the cap of each subscriber's pending-notification
// channel. When this fills, the subscriber is too slow to keep up and is
// evicted via deadSubscriptions to prevent backpressure on the broadcast loop.
//
// At normal block cadence (~1 notification per block) plus ~6 heartbeats/min,
// 64 messages is roughly 9 minutes of buffer before eviction — short enough
// that operators see the disconnect promptly, long enough to tolerate brief
// consumer lag during reorgs.
const subscriberBufferSize = 64

type subscriber struct {
	subscription blockchain_api.BlockchainAPI_SubscribeServer // The gRPC subscription server
	source       string                                       // Source identifier of the subscription
	done         chan struct{}                                // Channel to signal when subscription is done
	pending      chan *blockchain_api.Notification            // Per-subscriber delivery buffer (issue #872)
}

// Blockchain represents the main blockchain service structure.
//
// The Blockchain struct is the central component of the blockchain service, responsible
// for maintaining the Bitcoin blockchain state and providing access to blockchain data.
// It manages the lifecycle of blocks from addition to storage, handles subscriptions for
// notifications about blockchain events, and coordinates with other services through
// both synchronous (gRPC/HTTP) and asynchronous (Kafka) communication channels.
//
// The service uses a finite state machine (FSM) to manage its operational state,
// allowing it to handle different modes of operation such as normal processing,
// synchronization, and recovery scenarios. This design provides resilience and
// ensures consistent behavior across service restarts.
//
// Concurrency is managed through multiple channels and mutex-protected data structures,
// enabling safe parallel processing of blockchain operations while maintaining data integrity.
type Blockchain struct {
	blockchain_api.UnimplementedBlockchainAPIServer
	blockchain_api.UnimplementedPeerRegistryServiceServer
	addBlockChan                  chan *blockchain_api.AddBlockRequest // Channel for adding blocks
	store                         blockchain_store.Store               // Storage interface for blockchain data
	peerRegistryStore             blob.Store                           // Blob store for peer-registry persistence (nil = disabled)
	logger                        ulogger.Logger                       // Logger instance
	settings                      *settings.Settings                   // Configuration settings
	newSubscriptions              chan subscriber                      // Channel for new subscriptions
	deadSubscriptions             chan subscriber                      // Channel for ended subscriptions
	subscribers                   map[subscriber]bool                  // Active subscribers map
	subscribersMu                 sync.RWMutex                         // Mutex for subscribers map
	notifications                 chan *blockchain_api.Notification    // Channel for notifications
	newBlock                      chan struct{}                        // Channel signaling new block events
	difficulty                    *Difficulty                          // Difficulty calculation instance
	blocksFinalKafkaAsyncProducer kafka.KafkaAsyncProducerI            // Kafka producer for final blocks
	kafkaChan                     chan *kafka.Message                  // Channel for Kafka messages
	stats                         *gocore.Stat                         // Statistics tracking
	finiteStateMachine            *fsm.FSM                             // FSM for blockchain state
	fsmMu                         sync.Mutex                           // Serialises SendFSMEvent transitions (FSM read-modify-write + stateChangeTimestamp)
	fsmPersistenceUncertain       bool                                 // Guarded by fsmMu; last write may have committed despite returning an error
	stateChangeTimestamp          time.Time                            // Timestamp of last state change
	AppCtx                        context.Context                      // Application context
	localTestStartState           string                               // Initial state for testing
	subscriptionManagerReady      atomic.Bool                          // Flag indicating subscription manager is ready

	// Peer registry for tracking peers across all transport types
	peerRegistry *CentralizedPeerRegistry

	// Blob deletion batch token management
	batchTokens   map[string]*blobDeletionBatchToken // Active batch tokens
	batchTokensMu sync.RWMutex                       // Mutex for batch tokens map

	// In-process Median Time Past cache. Avoids re-fetching MTP values from the
	// store on every block validation and validator MTP refresh — the store-level
	// responseCache is wiped per StoreBlock, so committed-block MTPs there have
	// near-zero hit rate during sync.
	mtpCache *mtpCache
}

// Compile-time assertion that *Blockchain satisfies the generated gRPC server
// interface. Without this, a method whose name drifts from the interface (e.g. an
// accidental "Request" suffix) still compiles silently via the embedded
// UnimplementedBlockchainAPIServer, and the real RPC returns codes.Unimplemented
// to every caller instead of failing the build.
var _ blockchain_api.BlockchainAPIServer = (*Blockchain)(nil)

// blobDeletionBatchToken represents an acquired batch of deletions with a lock.
type blobDeletionBatchToken struct {
	token         string
	acquiredAt    time.Time
	expiresAt     time.Time
	deletionIDs   []int64
	deletionCount int
}

// New creates a new Blockchain instance with the provided dependencies.
//
// This constructor initializes the core blockchain service with all required components and
// sets up internal channels for communication between different parts of the service.
// It configures metrics tracking, initializes the difficulty calculator, and prepares the
// subscription management system.
//
// The optional localTestStartFromState parameter allows initializing the blockchain service
// in a specific FSM state for testing purposes, bypassing the normal state initialization
// process that would read from persistent storage.
//
// Parameters:
// - ctx: Application context for lifecycle management and cancellation
// - logger: Logger instance for service-level logging
// - tSettings: Configuration settings for the blockchain service
// - store: Storage interface for persisting blockchain data
// - blocksFinalKafkaAsyncProducer: Kafka producer for publishing finalized blocks
// - localTestStartFromState: Optional initial FSM state for testing purposes
//
// Returns:
// - A configured Blockchain instance and nil error on success
// - nil and an error if initialization fails
func New(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, store blockchain_store.Store, blocksFinalKafkaAsyncProducer kafka.KafkaAsyncProducerI, localTestStartFromState ...string) (*Blockchain, error) {
	initPrometheusMetrics()

	d, err := NewDifficulty(store, logger, tSettings)
	if err != nil {
		logger.Errorf("[BlockAssembler] Couldn't create difficulty: %v", err)
	}

	b := &Blockchain{
		store:            store,
		logger:           logger,
		settings:         tSettings,
		addBlockChan:     make(chan *blockchain_api.AddBlockRequest, 10),
		newSubscriptions: make(chan subscriber, 10),
		// deadSubscriptions buffered large enough to absorb a connection-pool
		// burst where many subscribers fail Send simultaneously. The original
		// cap (10) made the dead-push from drain goroutines a potential
		// bottleneck during the kind of 18-EOF burst observed in issue #872.
		deadSubscriptions:             make(chan subscriber, 1000),
		subscribers:                   make(map[subscriber]bool),
		notifications:                 make(chan *blockchain_api.Notification, 100),
		newBlock:                      make(chan struct{}, 10),
		difficulty:                    d,
		stats:                         gocore.NewStat("blockchain"),
		AppCtx:                        ctx,
		blocksFinalKafkaAsyncProducer: blocksFinalKafkaAsyncProducer,
		peerRegistry: NewCentralizedPeerRegistry(BanConfig{
			Threshold: int32(tSettings.P2P.BanThreshold),
			Duration:  tSettings.P2P.BanDuration,
			// DecayInterval and DecayAmount intentionally use the defaults (1min / 1pt)
			// rather than operator settings. The old BanManager used the same fixed
			// values and no deployment has needed to tune them; exposing them as
			// settings is deferred until there is an operator use-case.
			DecayInterval: DefaultBanConfig().DecayInterval,
			DecayAmount:   DefaultBanConfig().DecayAmount,
			ReasonPoints:  DefaultBanConfig().ReasonPoints,
		}),
		batchTokens: make(map[string]*blobDeletionBatchToken),
		mtpCache:    newMTPCache(),
	}

	// Wire the registry's diagnostic logger so corruption events surface via
	// structured logs instead of stderr.
	b.peerRegistry.SetLogger(logger)

	// Initialize subscription manager as not ready
	b.subscriptionManagerReady.Store(false)

	if len(localTestStartFromState) >= 1 && localTestStartFromState[0] != "" {
		// Convert the string state to FSMStateType using the map
		_, ok := blockchain_api.FSMStateType_value[localTestStartFromState[0]]
		if !ok {
			// Handle the case where the state is not found in the map
			logger.Errorf("Invalid initial state: %s", localTestStartFromState[0])
		} else {
			b.localTestStartState = localTestStartFromState[0]
		}
	}

	return b, nil
}

// GetStoreFSMState retrieves the current FSM state from the store.
//
// This method provides access to the persisted FSM state directly from the underlying storage,
// which may differ from the in-memory state of the service's FSM. This is useful for
// diagnostics and recovery scenarios where the persisted state needs to be inspected
// without modifying the running service state.
//
// Parameters:
// - ctx: Context for the operation with timeout and cancellation support
//
// Returns:
// - The persisted FSM state as a string
// - An error if the retrieval operation fails
func (b *Blockchain) GetStoreFSMState(ctx context.Context) (string, error) {
	return b.store.GetFSMState(ctx)
}

// ResetFSMS resets the finite state machine to nil (used for testing).
//
// This method is primarily intended for testing purposes to force a clean state.
// It allows tests to control when the FSM is initialized and what state it starts in,
// enabling more deterministic test scenarios around state transitions and recovery.
//
// Note: This method should only be called in test environments, as resetting the FSM
// in a production environment would lead to inconsistent state and potential data loss.
func (b *Blockchain) ResetFSMS() {
	b.finiteStateMachine = nil
}

// Health checks the health status of the blockchain service.
//
// This method performs health checks for both liveness (whether the service is running)
// and readiness (whether the service and its dependencies are ready to accept requests).
// The behavior changes based on the checkLiveness parameter:
//
//   - Liveness check (checkLiveness=true): Verifies only the internal service state,
//     used by orchestration systems to determine if the service needs to be restarted.
//     A service might be alive but not ready to accept requests.
//
//   - Readiness check (checkLiveness=false): Verifies both the service and its dependencies
//     (Kafka, blockchain store) are operational and ready to accept requests. Used for
//     determining if traffic should be routed to this service instance.
//
// Parameters:
// - ctx: Context for the operation with timeout and cancellation support
// - checkLiveness: Boolean flag to control whether to check liveness (true) or readiness (false)
//
// Returns:
// - HTTP status code (200 for healthy, 503 for unhealthy)
// - Human-readable status message with health details
// - Error if the health check encounters an unexpected failure
func (b *Blockchain) Health(ctx context.Context, checkLiveness bool) (int, string, error) {
	if checkLiveness {
		// Add liveness checks here. Don't include dependency checks.
		// If the service is stuck return http.StatusServiceUnavailable
		// to indicate a restart is needed
		return health.CheckAll(ctx, checkLiveness, nil)
	}

	var brokersURL []string
	if b.blocksFinalKafkaAsyncProducer != nil { // tests may not set this
		brokersURL = b.blocksFinalKafkaAsyncProducer.BrokersURL()
	}

	// Add readiness checks here. Include dependency checks.
	// If any dependency is not ready, return http.StatusServiceUnavailable
	// If all dependencies are ready, return http.StatusOK
	// A failed dependency check does not imply the service needs restarting
	var checks []health.Check

	// Check if the gRPC server is actually listening and accepting requests
	// Only check if the address is configured (not empty)
	if b.settings.BlockChain.GRPCListenAddress != "" {
		checks = append(checks, health.Check{
			Name: "gRPC Server",
			Check: health.CheckGRPCServerWithSettings(b.settings.BlockChain.GRPCListenAddress, b.settings, func(ctx context.Context, conn *grpc.ClientConn) error {
				client := blockchain_api.NewBlockchainAPIClient(conn)
				_, err := client.HealthGRPC(ctx, nil)
				return err
			}),
		})
	}

	// Check if the HTTP server is actually listening and accepting requests
	if b.settings.BlockChain.HTTPListenAddress != "" {
		addr := b.settings.BlockChain.HTTPListenAddress
		if strings.HasPrefix(addr, ":") {
			addr = "localhost" + addr
		}
		checks = append(checks, health.Check{
			Name:  "HTTP Server",
			Check: health.CheckHTTPServer(fmt.Sprintf("http://%s", addr), "/health"),
		})
	}

	// Only check Kafka if it's configured
	if len(brokersURL) > 0 {
		checks = append(checks, health.Check{Name: "Kafka", Check: kafka.HealthChecker(ctx, brokersURL)})
	}

	if b.store != nil {
		checks = append(checks, health.Check{Name: "BlockchainStore", Check: b.store.Health})
	}

	// If no checks configured (test environment), return OK
	if len(checks) == 0 {
		return http.StatusOK, `{"status":"200", "dependencies":[]}`, nil
	}

	return health.CheckAll(ctx, checkLiveness, checks)
}

// HealthGRPC provides health check information via gRPC.
//
// This method exposes the readiness health check functionality through the gRPC API,
// allowing remote services to check whether this blockchain service is ready to accept
// requests. It wraps the Health method to provide a standardized gRPC response format
// used across all Teranode services.
//
// The method includes performance tracking via tracing and metrics for monitoring and
// diagnostics. It always performs a readiness check (equivalent to Health() with
// checkLiveness=false), verifying both internal service state and dependencies.
//
// Parameters:
// - ctx: Context for the operation with timeout and cancellation support
// - _: Empty request parameter (unused but required by the gRPC interface)
//
// Returns:
// - HealthResponse with current service status, human-readable details, and timestamp
// - Error if the health check fails unexpectedly (wrapped for gRPC transmission)
func (b *Blockchain) HealthGRPC(ctx context.Context, _ *emptypb.Empty) (*blockchain_api.HealthResponse, error) {
	// Add context value to prevent circular dependency when checking gRPC server health
	ctx = context.WithValue(ctx, "skip-grpc-self-check", true)
	status, details, err := b.Health(ctx, false)

	return &blockchain_api.HealthResponse{
		Ok:        status == http.StatusOK,
		Details:   details,
		Timestamp: timestamppb.Now(),
	}, errors.WrapGRPC(err)
}

// Init initializes the blockchain service.
//
// This method sets up the finite state machine (FSM) that governs the service's
// operational states. It handles three initialization scenarios:
//
// 1. Test mode: Uses a predefined state, bypassing configured and persisted state selection
// 2. New deployment: Uses the configured boot state, defaulting to CATCHINGBLOCKS
// 3. Normal operation: Restores the previously persisted state from storage
//
// Starting in RUNNING is checkpoint-gated. An unsafe configured RUNNING state aborts
// initialization, while persisted RUNNING with a known below-checkpoint tip resumes
// in CATCHINGBLOCKS. An unreadable tip aborts without rewriting persisted state.
//
// The method ensures that the service state is persisted to survive service restarts
// and updates metrics to reflect the current operational state. The FSM provides a
// consistent framework for managing the service's complex state transitions and
// recovery processes.
//
// Parameters:
// - ctx: Context for the operation with timeout and cancellation support
//
// Returns:
// - Error if initialization fails, nil on success
func (b *Blockchain) Init(ctx context.Context) error {
	if err := b.settings.BlockChain.CheckLaneLease(); err != nil {
		return err
	}

	b.finiteStateMachine = b.NewFiniteStateMachine()

	// check if we are in local testing mode with a defined target state for the FSM
	if b.localTestStartState != "" {
		b.finiteStateMachine.SetState(b.localTestStartState)

		if err := b.store.SetFSMState(ctx, b.finiteStateMachine.Current()); err != nil {
			return errors.NewStorageError("[Blockchain][Init] failed to persist local test FSM state", err)
		}

		return nil
	}

	// Set the FSM to the latest persisted state
	stateStr, err := b.store.GetFSMState(ctx)
	if err != nil {
		return errors.NewStorageError("[Blockchain][Init] failed to get persisted FSM state", err)
	}

	if stateStr == "" { // no persisted state: this is a fresh node
		bootState, err := b.fsmBootState()
		if err != nil {
			return err
		}

		if bootState == blockchain_api.FSMStateType_RUNNING.String() {
			if err = b.guardRunBelowHighestCheckpoint(ctx); err != nil {
				return err
			}
		}

		b.finiteStateMachine.SetState(bootState)
		b.logger.Infof("[Blockchain][Init] fresh node, booting FSM into %v", bootState)

		if err = b.store.SetFSMState(ctx, bootState); err != nil {
			return errors.NewStorageError("[Blockchain][Init] failed to persist initial %s state", bootState, err)
		}
	} else { // if there is a state stored, set the FSM to that state
		// Migration: the LEGACYSYNCING state was removed. A node persisted in it
		// would otherwise restore into an orphan state with no outgoing transitions
		// and be unable to RUN. Map it to CATCHINGBLOCKS (same RUN->RUNNING exit) and
		// re-persist so the migration is durable.
		if stateStr == "LEGACYSYNCING" {
			b.logger.Infof("[Blockchain][Init] migrating persisted FSM state LEGACYSYNCING -> CATCHINGBLOCKS")
			stateStr = blockchain_api.FSMStateType_CATCHINGBLOCKS.String()

			if setErr := b.store.SetFSMState(ctx, stateStr); setErr != nil {
				return errors.NewStorageError("[Blockchain][Init] failed to persist migrated FSM state", setErr)
			}
		}

		if _, valid := blockchain_api.FSMStateType_value[stateStr]; !valid {
			return errors.NewStateError("unrecognized persisted FSM state %q; repair stored state before restarting", stateStr)
		}

		if stateStr == blockchain_api.FSMStateType_RUNNING.String() {
			if belowCheckpoint, gateErr := b.evaluateRunCheckpoint(ctx); gateErr != nil {
				if !belowCheckpoint {
					return gateErr
				}

				b.logger.Warnf("[Blockchain][Init] persisted RUNNING state is unsafe: %v; resuming in CATCHINGBLOCKS", gateErr)
				stateStr = blockchain_api.FSMStateType_CATCHINGBLOCKS.String()

				if setErr := b.store.SetFSMState(ctx, stateStr); setErr != nil {
					return errors.NewStorageError("[Blockchain][Init] failed to persist safe FSM state after RUNNING gate rejection", setErr)
				}
			}
		}

		b.logger.Infof("[Blockchain][Init] Blockchain db has previous FSM state: %v, setting FSM's current state to it.", stateStr)
		b.finiteStateMachine.SetState(stateStr)
	}

	prometheusBlockchainFSMCurrentState.Set(float64(blockchain_api.FSMStateType_value[b.finiteStateMachine.Current()]))

	return nil
}

func (b *Blockchain) fsmBootState() (string, error) {
	configured := ""
	if b.settings != nil {
		configured = strings.TrimSpace(b.settings.BlockChain.InitializeNodeInState)
	}

	if configured == "" {
		return blockchain_api.FSMStateType_CATCHINGBLOCKS.String(), nil
	}

	switch configured {
	case blockchain_api.FSMStateType_IDLE.String(),
		blockchain_api.FSMStateType_CATCHINGBLOCKS.String(),
		blockchain_api.FSMStateType_RUNNING.String():
		return configured, nil
	default:
		return "", errors.NewConfigurationError(
			"invalid blockchain_initializeNodeInState %q: expected IDLE, CATCHINGBLOCKS, or RUNNING",
			configured,
		)
	}
}

const (
	// defaultMaxBlocksByHeightRange and defaultMaxMedianTimePastHeights are the
	// fallback bounds used when settings is nil (as in some unit tests that
	// construct a bare Blockchain{}); production code always goes through the
	// settings-backed BlockChain.MaxBlocksByHeightRange /
	// BlockChain.MaxMedianTimePastHeights so operators can raise either bound
	// without a rebuild. See [Blockchain][maxBlocksByHeightRange] and
	// [Blockchain][maxMedianTimePastHeights].
	defaultMaxBlocksByHeightRange   = 2000
	defaultMaxMedianTimePastHeights = 10000

	// Notification payload bounds. The type/hash fields are validated exactly;
	// these bound the two free-form fields so a single accepted notification
	// cannot be amplified across every subscriber.
	maxNotificationBaseURLLen       = 256
	maxNotificationMetadataEntries  = 16
	maxNotificationMetadataFieldLen = 256

	// maxBlockHeadersPerRequest bounds the header-only RPCs' (GetBlockHeaders,
	// GetBlockHeadersToCommonAncestor,
	// GetBlockHeadersFromCommonAncestor, GetBlockHeadersFromHeight,
	// LocateBlockHeaders) caller-supplied header counts. The store's
	// preallocFor already bounds the initial slice capacity, but not the
	// result set: the value flows straight into a SQL LIMIT. Mainnet is
	// currently well under this bound (~920k blocks), so it does not stop a
	// request for the whole chain - it caps a single response at roughly
	// 80MB of headers. These RPCs are unauthenticated. The bound is generous
	// rather than tight because legitimate callers (e.g. BlockAssembler's
	// chain-movement catch-up) can legitimately ask for tens of thousands of
	// headers.
	//
	// Block-summary RPCs (GetLastNBlocks, GetLastNInvalidBlocks) return
	// []model.BlockInfo, not bare 80-byte headers, so they are bounded by
	// maxBlocksByHeightRange and maxInvalidBlocksPerRequest instead - see
	// those accessors.
	defaultMaxBlockHeadersPerRequest = 1_000_000

	// defaultMaxInvalidBlocksPerRequest is the fallback bound for
	// GetLastNInvalidBlocks when settings is nil. It matches the RPC
	// service's reconsiderInvalidChildren, the largest known in-tree caller;
	// the actual result is also bounded by how many blocks are persisted as
	// invalid, which is normally small.
	defaultMaxInvalidBlocksPerRequest = 10_000
)

// maxBlocksByHeightRange bounds the height window GetBlocksByHeight will
// serve. Full blocks are the most expensive thing this service hands out and
// the RPC is unauthenticated, so an unbounded window is a free out-of-memory
// primitive. Settings-backed so an operator can raise it without a rebuild;
// defaultMaxBlocksByHeightRange is used only when settings is nil.
func (b *Blockchain) maxBlocksByHeightRange() int {
	if b.settings == nil || b.settings.BlockChain.MaxBlocksByHeightRange <= 0 {
		return defaultMaxBlocksByHeightRange
	}

	return b.settings.BlockChain.MaxBlocksByHeightRange
}

// maxMedianTimePastHeights bounds the number of heights a single
// GetMedianTimePastByHeights call may ask about. The request is a
// caller-supplied slice on an RPC that any holder of the shared admin API key
// can call, and its min/max drive a header range read. Settings-backed so an operator can raise it without a
// rebuild; Client.GetMedianTimePastRange chunks into batches of at most this
// size so raising or lowering it never breaks that first-party caller.
func (b *Blockchain) maxMedianTimePastHeights() int {
	if b.settings == nil || b.settings.BlockChain.MaxMedianTimePastHeights <= 0 {
		return defaultMaxMedianTimePastHeights
	}

	return b.settings.BlockChain.MaxMedianTimePastHeights
}

// maxBlockHeadersPerRequest bounds full-header responses. Lightweight
// header-ID queries are bounded by the available ancestry instead, and
// block-summary responses are bounded by maxBlocksByHeightRange /
// maxInvalidBlocksPerRequest instead.
func (b *Blockchain) maxBlockHeadersPerRequest() uint64 {
	if b.settings == nil || b.settings.BlockChain.MaxBlockHeadersPerRequest <= 0 {
		return defaultMaxBlockHeadersPerRequest
	}
	return uint64(b.settings.BlockChain.MaxBlockHeadersPerRequest)
}

// maxInvalidBlocksPerRequest bounds GetLastNInvalidBlocks' caller-supplied
// count. The RPC returns []model.BlockInfo (header plus miner and size
// metadata), not bare headers, so it is bounded separately from
// maxBlockHeadersPerRequest. Settings-backed so an operator can raise it
// without a rebuild; defaultMaxInvalidBlocksPerRequest is used only when
// settings is nil.
func (b *Blockchain) maxInvalidBlocksPerRequest() uint64 {
	if b.settings == nil || b.settings.BlockChain.MaxInvalidBlocksPerRequest <= 0 {
		return defaultMaxInvalidBlocksPerRequest
	}
	return uint64(b.settings.BlockChain.MaxInvalidBlocksPerRequest)
}

// knownSubscriberSources is the closed set of in-tree Subscribe() sources. It
// exists so a caller-supplied source string can never become a new Prometheus
// label value: Subscribe is an unauthenticated stream, and CounterVec children
// are never garbage collected, so an unbounded label is a memory leak an
// attacker drives by reconnecting with random source names.
var knownSubscriberSources = map[string]bool{
	SubscriberLegacy:              true,
	SubscriberP2P:                 true,
	SubscriberUTXOStore:           true,
	SubscriberBlockAssembler:      true,
	SubscriberBlockValidation:     true,
	SubscriberSubtreeValidation:   true,
	SubscriberPruner:              true,
	SubscriberAssetService:        true,
	SubscriberUTXOPersister:       true,
	SubscriberFileBlockHeight:     true,
	SubscriberAssetMainChainCache: true,
}

// metricSourceLabel maps a subscriber source onto a bounded label value.
func metricSourceLabel(source string) string {
	if knownSubscriberSources[source] {
		return source
	}

	return "other"
}

// sanitizeSubscriberSource bounds and cleans a caller-supplied subscriber
// source before it is logged, stored or returned by GetSubscribers. Control
// characters are dropped so a source containing newlines cannot forge log
// lines, and the length is capped.
func sanitizeSubscriberSource(source string) string {
	const maxSubscriberSourceLen = 64

	if source == "" {
		return "unknown"
	}

	cleaned := strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return -1
		}

		return r
	}, source)

	if cleaned == "" {
		return "unknown"
	}

	if len(cleaned) > maxSubscriberSourceLen {
		// Truncate on a rune boundary, not a byte offset: source arrives via
		// protobuf unmarshal (which guarantees valid UTF-8), but slicing at an
		// arbitrary byte offset can split a multi-byte rune in half, and
		// protobuf refuses to marshal an invalid UTF-8 string field. That would
		// break the public GetSubscribers RPC for as long as the offending
		// stream stays open.
		truncated := cleaned[:maxSubscriberSourceLen]
		cleaned = strings.ToValidUTF8(truncated, "")
	}

	return cleaned
}

// Start begins the blockchain service operations.
//
// This method initializes and launches all the core components of the blockchain service:
// - Starts the Kafka producer for publishing block data to other services
// - Initializes the subscription management goroutine for notifications
// - Sets up the HTTP server for administrative endpoints
// - Starts the gRPC server for client API access
//
// The method uses a synchronized approach to ensure the service is fully operational
// before signaling readiness through the provided channel. It manages clean startup
// sequence and handles initialization failures appropriately.
//
// Parameters:
// - ctx: Context for the operation with cancellation support
// - readyCh: Channel to signal when the service is fully initialized and ready
//
// Returns:
// - Error if any part of the startup sequence fails, nil on successful startup
func (b *Blockchain) Start(ctx context.Context, readyCh chan<- struct{}) error {
	var closeOnce sync.Once
	defer closeOnce.Do(func() { close(readyCh) })

	if err := util.ValidateRequiredAdminAPIKey(b.settings.GRPCAdminAPIKey); err != nil {
		return err
	}
	util.ValidateAdminAPIKey(b.logger, "Blockchain", b.settings.GRPCAdminAPIKey, b.settings.BlockChain.GRPCListenAddress, b.settings.SecurityLevelGRPC)

	b.startKafka()

	// Settings here still live under tSettings.P2P.* — the centralized
	// registry inherits the existing operator-facing knobs unchanged. Moving
	// them under tSettings.BlockChain.* is a follow-up rename.
	registryTTL := resolvePeerRegistryTTL(b.logger, b.settings.P2P.PeerRegistryTTL)
	cleanupInterval := b.settings.P2P.PeerRegistryCleanupInterval
	maxSize := b.settings.P2P.PeerRegistryMaxSize

	if storeURL := b.settings.BlockChain.PeerRegistryStore; storeURL != nil {
		store, err := blob.NewStore(b.logger, storeURL,
			blobstoreoptions.WithStoreType(blobstoretypes.PEERREGISTRYSTORE),
			blobstoreoptions.WithHTTPAuthToken(b.settings.BlobHTTPAuthToken))
		if err != nil {
			b.logger.Warnf("[Blockchain] failed to construct peer registry blob store %s: %v", urlutil.Redact(storeURL), err)
		} else {
			b.peerRegistryStore = store
			// Use the configured TTL on Load so persisted reputation history
			// survives exactly as long as operators have asked for, instead of
			// a hardcoded value that ignored their config.
			if err := b.peerRegistry.Load(ctx, store, registryTTL); err != nil {
				b.logger.Warnf("[Blockchain] failed to load peer registry from %s: %v", urlutil.Redact(storeURL), err)
			} else {
				b.logger.Infof("[Blockchain] loaded %d peers from %s", b.peerRegistry.Count(), urlutil.Redact(storeURL))
			}
			if interval := b.settings.BlockChain.PeerRegistrySaveInterval; interval > 0 {
				// Tracked on the registry's WaitGroup so Close() drains it on Stop()
				// alongside ban-decay and TTL cleanup.
				b.peerRegistry.StartPeriodicSave(ctx, interval, store)
			} else {
				b.logger.Warnf("[Blockchain] PeerRegistrySaveInterval not configured, periodic saves disabled")
			}
		}
	}

	// Start ban score decay goroutine for the centralized peer registry.
	b.peerRegistry.StartBanDecay(ctx)

	// Start TTL+LRU cleanup so the registry can't grow unboundedly under
	// peer churn. The driver loop is owned by the registry; we just feed it
	// the operator-configured cadence and bounds. A zero interval disables the
	// loop only: Register still enforces maxSize at insert.
	b.peerRegistry.StartCleanup(ctx, cleanupInterval, registryTTL, maxSize)

	go b.startSubscriptions()

	// Start heartbeat sender for subscription health monitoring
	go b.startHeartbeatSender(ctx)

	// Start batch token cleanup
	go b.cleanupExpiredBatchTokens()

	// Close lane leases whose holders went silent.
	go b.startLaneLeaseSweep(ctx)

	if err := b.startHTTP(ctx); err != nil {
		return errors.WrapGRPC(err)
	}

	// this will block
	if err := util.StartGRPCServer(ctx, b.logger, b.settings, "blockchain", b.settings.BlockChain.GRPCListenAddress, func(server *grpc.Server) {
		blockchain_api.RegisterBlockchainAPIServer(server, b)
		blockchain_api.RegisterPeerRegistryServiceServer(server, b)
		closeOnce.Do(func() { close(readyCh) })
	}, b.grpcAuthOptions()); err != nil {
		return errors.WrapGRPC(errors.NewServiceNotStartedError("[Blockchain][Start] can't start GRPC server", err))
	}

	return nil
}

// startHTTP initializes and starts the HTTP server for the blockchain service.
//
// This method sets up an HTTP server with administrative endpoints for blockchain operations
// such as invalidating and revalidating blocks. It configures essential middleware for:
// - Error recovery to prevent crashes from HTTP request handling
// - CORS configuration for cross-origin requests
//
// The server is launched in a non-blocking manner with two goroutines: one to monitor
// for context cancellation to enable graceful shutdown, and another to run the actual
// HTTP server. This design ensures the service remains responsive and can be cleanly
// terminated when needed.
//
// Parameters:
// - ctx: Context for the operation with cancellation support for clean shutdown
//
// Returns:
// - Configuration error if HTTP listen address is not specified
// - Nil on successful server initialization (actual serving happens in background)
func (b *Blockchain) startHTTP(ctx context.Context) error {
	httpAddress := b.settings.BlockChain.HTTPListenAddress
	if httpAddress == "" {
		return errors.NewConfigurationError("[Miner] No blockchain_httpListenAddress specified")
	}

	e := echo.New()
	e.HideBanner = true
	e.HidePort = true

	// Before the listener, so a bad value leaves nothing bound.
	if err := clientip.Configure(e, b.settings.HTTPTrustedProxies, "http_trustedProxies"); err != nil {
		return errors.NewConfigurationError("[Blockchain] invalid trusted proxy configuration", err)
	}

	// Get listener using util.GetListener
	listener, address, _, err := util.GetListener(b.settings.Context, "blockchain", "http://", httpAddress)
	if err != nil {
		return errors.NewServiceError("[Blockchain] failed to get HTTP listener", err)
	}

	b.logger.Infof("[Blockchain] HTTP server listening on %s", address)

	e.Use(middleware.Recover())

	e.Use(middleware.CORSWithConfig(middleware.CORSConfig{
		AllowOrigins: []string{"*"},
		AllowMethods: []string{echo.GET},
	}))

	// Add health endpoint for HTTP health checks
	e.GET("/health", func(c echo.Context) error {
		return c.String(http.StatusOK, "OK")
	})

	e.POST("/invalidate/:hash", b.invalidateHandler, b.requireAdminAPIKey)
	e.POST("/revalidate/:hash", b.revalidateHandler, b.requireAdminAPIKey)

	go func() {
		<-ctx.Done()

		err := e.Shutdown(context.Background())
		if err != nil {
			b.logger.Errorf("[Blockchain] (http) service shutdown error: %s", err)
		}
	}()

	go func() {
		// Use the pre-created listener
		e.Listener = listener
		if err := e.Server.Serve(listener); err != nil {
			if err == http.ErrServerClosed {
				b.logger.Infof("http server shutdown")
			} else {
				b.logger.Errorf("failed to start http server: %v", err)
			}
		}
		// Clean up the listener when server stops
		util.RemoveListener(b.settings.Context, "blockchain", "http://")
	}()

	return nil
}

// invalidateHandler handles HTTP requests to invalidate a block.
//
// This method processes HTTP requests to mark a specific block as invalid in the blockchain.
// It extracts the block hash from the URL path parameter, validates it as a proper hash,
// and delegates to the InvalidateBlock gRPC method to perform the actual invalidation.
//
// The invalidation process helps maintain blockchain integrity by marking blocks that
// should be excluded from the active chain due to consensus rule violations or other issues.
//
// Parameters:
// - c: The echo HTTP context containing the request details and response writer
//
// Returns:
// - HTTP 400 (Bad Request) if the hash parameter is invalid
// - HTTP 500 (Internal Server Error) if the invalidation operation fails
// - HTTP 200 (OK) with success message if the block is successfully invalidated
func (b *Blockchain) invalidateHandler(c echo.Context) error {
	hashStr := c.Param("hash")

	hash, err := chainhash.NewHashFromStr(hashStr)
	if err != nil {
		return c.String(http.StatusBadRequest, fmt.Sprintf("invalid hash: %v", err))
	}

	_, err = b.InvalidateBlock(b.AppCtx, &blockchain_api.InvalidateBlockRequest{
		BlockHash: hash.CloneBytes(),
	})

	if err != nil {
		return c.String(http.StatusInternalServerError, fmt.Sprintf("error invalidating block: %v", err))
	}

	return c.String(http.StatusOK, fmt.Sprintf("block invalidated: %s", hashStr))
}

// revalidateHandler handles HTTP requests to revalidate a block.
//
// This method processes HTTP requests to revalidate a previously invalidated block
// in the blockchain. It extracts the block hash from the URL path parameter, validates
// it as a proper hash, and delegates to the RevalidateBlock gRPC method to perform the
// actual revalidation.
//
// Revalidation allows blocks that were previously marked as invalid to be reconsidered,
// which is useful for recovery from false invalidations or after rule changes.
//
// Parameters:
// - c: The echo HTTP context containing the request details and response writer
//
// Returns:
// - HTTP 400 (Bad Request) if the hash parameter is invalid
// - HTTP 500 (Internal Server Error) if the revalidation operation fails
// - HTTP 200 (OK) with success message if the block is successfully revalidated
func (b *Blockchain) revalidateHandler(c echo.Context) error {
	hashStr := c.Param("hash")

	hash, err := chainhash.NewHashFromStr(hashStr)
	if err != nil {
		return c.String(http.StatusBadRequest, fmt.Sprintf("invalid hash: %v", err))
	}

	_, err = b.RevalidateBlock(b.AppCtx, &blockchain_api.RevalidateBlockRequest{
		BlockHash: hash.CloneBytes(),
	})

	if err != nil {
		return c.String(http.StatusInternalServerError, fmt.Sprintf("error revalidating block: %v", err))
	}

	return c.String(http.StatusOK, fmt.Sprintf("block revalidated: %s", hashStr))
}

// startKafka initializes and starts the Kafka producer.
//
// This method sets up the asynchronous Kafka messaging infrastructure used for publishing
// finalized blocks to downstream services. It creates a buffered channel for message
// queuing and activates the Kafka producer which handles the actual publishing.
//
// The Kafka producer is a critical component that enables the blockchain service to
// communicate with other services in the Teranode system in a decoupled manner.
// It allows for reliable, asynchronous propagation of block data while maintaining
// performance and resilience.
//
// Note: This method should be called during service startup before any blocks are processed.
func (b *Blockchain) startKafka() {
	b.logger.Infof("[Blockchain][startKafka] Starting Kafka producer for blocks")
	b.kafkaChan = make(chan *kafka.Message, 100)

	b.blocksFinalKafkaAsyncProducer.Start(b.AppCtx, b.kafkaChan)
}

// startHeartbeatSender sends periodic heartbeat (PING) notifications to all subscribers.
// This allows clients to detect subscription staleness and reconnect if needed.
// The heartbeat interval is configurable via settings (default: 10s).
func (b *Blockchain) startHeartbeatSender(ctx context.Context) {
	heartbeatInterval := b.settings.BlockChain.HeartbeatInterval

	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()

	b.logger.Infof("[Blockchain][startHeartbeatSender] Starting heartbeat sender with %v interval", heartbeatInterval)

	for {
		select {
		case <-ctx.Done():
			b.logger.Infof("[Blockchain][startHeartbeatSender] Stopping heartbeat sender")
			return
		case <-ticker.C:
			b.broadcastHeartbeat()
		}
	}
}

// broadcastHeartbeat sends a PING notification to all subscribers.
func (b *Blockchain) broadcastHeartbeat() {
	notification := &blockchain_api.Notification{
		Type: model.NotificationType_PING,
	}

	// Use a select with default to avoid blocking if the notifications channel is full
	select {
	case b.notifications <- notification:
		b.logger.Debugf("[Blockchain][broadcastHeartbeat] Heartbeat sent to subscribers")
	default:
		b.logger.Warnf("[Blockchain][broadcastHeartbeat] Notifications channel full, skipping heartbeat")
	}
}

// startSubscriptions manages blockchain subscriptions in a goroutine.
//
// This method handles all subscription management including:
// - Adding new subscribers to the notification system
// - Removing dead or disconnected subscribers
// - Broadcasting notifications to all active subscribers
// - Processing and forwarding events to interested clients
//
// The method runs in an infinite loop until the application context is cancelled,
// at which point it cleans up all subscriptions and terminates. It is designed
// to handle high-throughput notification scenarios with concurrent delivery to
// multiple subscribers.
//
// Each notification is forwarded asynchronously to prevent slow subscribers from
// impacting overall system performance, with automatic cleanup of failed connections.
//
// Note: This method must be started as a goroutine unless running in a test environment.
func (b *Blockchain) startSubscriptions() {
	// Signal that subscription manager is now ready to handle subscriptions
	b.subscriptionManagerReady.Store(true)
	b.logger.Infof("[Blockchain][startSubscriptions] Subscription manager is now ready")
	for {
		select {
		case <-b.AppCtx.Done():
			b.logger.Infof("[Blockchain][startSubscriptions] Stopping channel listeners go routine")

			b.subscribersMu.RLock()
			for sub := range b.subscribers {
				safeClose(sub.done)
			}
			b.subscribersMu.RUnlock()

			return
		case notification := <-b.notifications:
			start := gocore.CurrentTime()

			func() {
				b.logger.Debugf("[Blockchain Server] Sending notification: %s", notification)

				b.subscribersMu.RLock()
				// Non-blocking fan-out: push to each subscriber's pending buffer.
				// One slow subscriber can no longer block delivery to the others
				// (issue #872). Subscribers whose buffers are full are evicted as
				// dead — that bounds how long a stuck consumer applies backpressure.
				var dead []subscriber
				for sub := range b.subscribers {
					select {
					case sub.pending <- notification:
					default:
						b.logger.Warnf("[Blockchain][startSubscriptions] Subscriber %s pending buffer full (cap=%d), marking dead", sub.source, subscriberBufferSize)
						prometheusBlockchainSubscriberPendingFull.WithLabelValues(metricSourceLabel(sub.source)).Inc()
						dead = append(dead, sub)
					}
				}
				b.subscribersMu.RUnlock()

				// Queue dead subscribers for removal
				for _, s := range dead {
					select {
					case b.deadSubscriptions <- s:
					case <-b.AppCtx.Done():
						return
					}
				}
			}()
			b.stats.NewStat("channel-subscription.Send", true).AddTime(start)

		case s := <-b.newSubscriptions:
			// Add to map and start drain goroutine first so the subscriber is
			// ready to receive before we enqueue the initial notification. This
			// keeps the newSubscriptions case non-blocking: sendInitialNotification
			// now enqueues into s.pending (non-blocking) rather than calling
			// sub.subscription.Send directly, so a slow stream cannot stall here.
			b.subscribersMu.Lock()
			b.subscribers[s] = true
			b.subscribersMu.Unlock()

			// One drain goroutine per subscriber owns Send on that stream.
			// Concurrent Send() on a single gRPC ServerStream is unsafe; the
			// per-subscriber goroutine preserves the no-concurrent-Send invariant
			// while letting a slow Send block only its own stream.
			go b.runSubscriberDrain(s)

			// Enqueue the initial chain-tip notification so it arrives ahead of
			// any subsequent broadcast. Goes through pending so the broadcast loop
			// is never blocked on initial delivery.
			b.sendInitialNotification(s)

		case s := <-b.deadSubscriptions:
			b.subscribersMu.Lock()
			_, existed := b.subscribers[s]
			if existed {
				delete(b.subscribers, s)
			}
			remaining := len(b.subscribers)
			b.subscribersMu.Unlock()
			if existed && s.pending != nil {
				// Close pending only on the first dead notice for this subscriber.
				// A second dead push (e.g. the drain goroutine reporting a Send
				// error after the broadcast loop has already marked the sub dead
				// via buffer-full) would panic on a double-close. The map check
				// above guards that.
				close(s.pending)
			}
			safeClose(s.done)
			b.logger.Infof("[Blockchain][startSubscriptions] Subscription removed (Total=%d).", remaining)
		}
	}
}

// sendDeadline is the maximum time a single Send call is allowed before the
// subscriber is evicted. gRPC ServerStream.Send has no context parameter, so
// the deadline is enforced by racing the Send against a timer in a helper
// goroutine. When the deadline fires, the drain goroutine exits immediately;
// the helper goroutine continues until Send eventually returns, then discards
// the result — this residual goroutine is bounded to one per stuck stream.
const sendDeadline = 5 * time.Second

// minPeerRegistryTTL is the floor applied to an operator-configured
// p2p_peer_registry_ttl. It is not restated arithmetic: the number is derived
// in one place - services/p2p/peerregistry - from the two P2P cadences it
// exists to cover (node-status publishes every NodeStatusPublishInterval
// refreshing LastSeen via Register, coalesced by the gossip batcher for up to
// RegistryReassertTTL). A TTL below the floor risks the cleanup loop expiring
// an actively-connected peer between its own batched refreshes - the peer
// then fails IsPeerUnhealthy (services/p2p/handle_catchup_metrics.go), which
// gates it out of catchup, and drops any not-yet-flushed validated-header
// progress (RecordValidatedPeerProgress, services/blockchain/peer_registry.go).
const minPeerRegistryTTL = peerregistry.MinTTL

// resolvePeerRegistryTTL applies the same coercion Server.go has always
// applied for ttl<=0 (select the 24h default) and adds a floor for a
// configured-but-too-short positive value. Unlike maxSize<=0 and
// cleanupInterval<=0 (both documented, permanent opt-outs — see StartCleanup
// and Cleanup's doc comments), there is no legitimate reason to run the
// registry with a TTL below minPeerRegistryTTL, so that range is coerced
// rather than honoured. The coercion is logged because a silently-corrected
// setting is exactly the failure mode this settings-wiring batch exists to
// fix.
func resolvePeerRegistryTTL(logger ulogger.Logger, configured time.Duration) time.Duration {
	if configured <= 0 {
		return 24 * time.Hour
	}
	if configured < minPeerRegistryTTL {
		logger.Warnf("[Blockchain] p2p_peer_registry_ttl %s is below the minimum %s; using %s instead", configured, minPeerRegistryTTL, minPeerRegistryTTL)
		return minPeerRegistryTTL
	}
	return configured
}

// runSubscriberDrain pulls notifications from the subscriber's pending buffer
// and calls Send on its gRPC stream. One goroutine per subscriber preserves
// the gRPC no-concurrent-Send invariant on each stream while isolating slow
// consumers — Send blocking here parks only this goroutine, not the broadcast
// loop in startSubscriptions.
//
// Exits when:
//   - pending is closed (cleanup path in startSubscriptions)
//   - Send returns an error (stream broken or context cancelled)
//   - Send exceeds sendDeadline (subscriber evicted to bound goroutine lifetime)
//   - AppCtx is cancelled (service shutdown)
//
// On Send error or deadline the goroutine pushes itself onto deadSubscriptions
// so cleanup is triggered. A second dead-push for the same subscriber (when
// the broadcast loop already evicted it via buffer-full) is benign — the
// cleanup path's map check makes the second handler a no-op.
func (b *Blockchain) runSubscriberDrain(s subscriber) {
	for {
		select {
		case <-b.AppCtx.Done():
			return
		case <-s.done:
			return
		case n, ok := <-s.pending:
			if !ok {
				return
			}
			// Race Send against a deadline. gRPC ServerStream.Send does not
			// accept a context, so we use a helper goroutine. If the deadline
			// fires first, we evict the subscriber and return. The helper
			// goroutine is a residual leak bounded to one per stuck stream; it
			// exits once Send eventually returns (error or success).
			sendErr := make(chan error, 1)
			go func() { sendErr <- s.subscription.Send(n) }()

			select {
			case err := <-sendErr:
				if err != nil {
					b.logger.Warnf("[Blockchain][runSubscriberDrain] Send to %s failed: %v", s.source, err)
					prometheusBlockchainSubscriberSendErrors.WithLabelValues(metricSourceLabel(s.source)).Inc()
					select {
					case b.deadSubscriptions <- s:
					case <-b.AppCtx.Done():
					}
					return
				}
			case <-time.After(sendDeadline):
				b.logger.Warnf("[Blockchain][runSubscriberDrain] Send to %s exceeded %s deadline, evicting", s.source, sendDeadline)
				prometheusBlockchainSubscriberSendErrors.WithLabelValues(metricSourceLabel(s.source)).Inc()
				select {
				case b.deadSubscriptions <- s:
				case <-b.AppCtx.Done():
				}
				return
			case <-b.AppCtx.Done():
				return
			case <-s.done:
				return
			}
		}
	}
}

// sendInitialNotification enqueues the current chain tip (or genesis) into the
// subscriber's pending buffer. The drain goroutine delivers it via Send.
// Non-blocking: if the buffer is full the subscriber is already overloaded and
// will be evicted shortly; dropping the initial notification is acceptable.
func (b *Blockchain) sendInitialNotification(sub subscriber) {
	chainTip, _, err := b.store.GetBestBlockHeader(context.Background())
	var initialNotification *blockchain_api.Notification
	if err != nil {
		b.logger.Warnf("[Blockchain][startSubscriptions] No best block header available for initial notification to %s: %v", sub.source, err)
		initialNotification = &blockchain_api.Notification{
			Type: model.NotificationType_Block,
			Hash: b.settings.ChainCfgParams.GenesisHash.CloneBytes(),
		}
	} else {
		initialNotification = &blockchain_api.Notification{
			Type: model.NotificationType_Block,
			Hash: chainTip.Hash().CloneBytes(),
		}
	}

	b.logger.Infof("[Blockchain][startSubscriptions] Sending initial notification to %s", sub.source)
	select {
	case sub.pending <- initialNotification:
	default:
		b.logger.Warnf("[Blockchain][startSubscriptions] Pending buffer full on initial notification for %s, dropping", sub.source)
	}
}

// Stop gracefully stops the blockchain service.
//
// This method handles the graceful shutdown of the blockchain service, allowing
// for proper resource cleanup and state persistence before termination.
//
// While the current implementation is minimal, this method provides an extension
// point for adding proper shutdown logic such as:
// - Persisting any in-memory state
// - Gracefully closing open connections and channels
// - Ensuring ongoing operations complete safely
// - Releasing acquired resources
//
// Parameters:
// - ctx: Context bounding the shutdown; the final-blocks producer stop is raced against it so a wedged broker can't stall shutdown
//
// Returns:
// - Error if shutdown encounters issues, nil on successful shutdown
func (b *Blockchain) Stop(ctx context.Context) error {
	// DC11: stop the async final-blocks producer first — before the peer-registry
	// save below, which can early-return on failure. The Stop() is raced against
	// ctx so a wedged broker flush can't block past the bounded Stop() window; the
	// outstanding Stop() finishes the flush later if it can. Guarded and non-fatal.
	kafka.StopProducerCtx(ctx, b.logger, "blockchain final-blocks", b.blocksFinalKafkaAsyncProducer)

	// Drain background goroutines (ban decay loop, cleanup loop) before saving
	// so we can't race a write against the final Save snapshot. Close is
	// idempotent and safe to call even if StartBanDecay never ran.
	b.peerRegistry.Close()

	if b.peerRegistryStore != nil {
		if err := b.peerRegistry.Save(ctx, b.peerRegistryStore); err != nil {
			// A failed save on shutdown means peer state since the last
			// periodic write is gone — banned peers may reconnect after
			// restart. Log at error level and surface to the caller so the
			// service-manager exit code reflects the partial shutdown.
			b.logger.Errorf("[Blockchain] failed to save peer registry on shutdown: %v", err)
			return errors.NewProcessingError("[Blockchain][Stop] save peer registry", err)
		}
		if err := b.peerRegistryStore.Close(ctx); err != nil {
			b.logger.Warnf("[Blockchain] failed to close peer registry blob store: %v", err)
		}
	}
	return nil
}

// AddBlock processes a request to add a new block to the blockchain.
//
// This method is one of the core operations of the blockchain service and handles the full
// lifecycle of adding a new block to the blockchain:
// - Validates and parses the incoming block data (header, coinbase transaction, subtree hashes)
// - Persists the validated block to the blockchain store
// - Updates block metadata such as height information
// - Publishes the finalized block to Kafka for downstream services
// - Notifies subscribers about the new block
//
// The method includes performance tracking via tracing and metrics, with detailed logging
// at key points in the process. Error conditions are carefully handled with appropriate
// GRPC error wrapping to ensure consistent error reporting across the system.
//
// Parameters:
// - ctx: Context for the operation with timeout and cancellation support
// - request: The AddBlockRequest containing block data and metadata
//
// Returns:
// - Empty response on success
// - Error if the block addition fails (wrapped for GRPC transmission)
func (b *Blockchain) AddBlock(ctx context.Context, request *blockchain_api.AddBlockRequest) (*emptypb.Empty, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "AddBlock",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainAddBlock),
		tracing.WithDebugLogMessage(b.logger, "[AddBlock] called from %s", request.PeerId),
	)
	defer deferFn()

	header, err := model.NewBlockHeaderFromBytes(request.Header)
	if err != nil {
		return nil, err
	}

	b.logger.Infof("[Blockchain][AddBlock] AddBlock called: %s", header.Hash().String())

	btCoinbaseTx, err := bt.NewTxFromBytes(request.CoinbaseTx)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][AddBlock] can't create the coinbase transaction", err))
	}

	subtreeHashes := make([]*chainhash.Hash, len(request.SubtreeHashes))
	for i, subtreeHash := range request.SubtreeHashes {
		subtreeHashes[i], err = chainhash.NewHash(subtreeHash)
		if err != nil {
			return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][AddBlock] unable to create subtree hash", err))
		}

		if subtreeHashes[i].Equal(chainhash.Hash{}) {
			return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][AddBlock] unexpected empty subtree hash %d of %d", i, len(request.SubtreeHashes)))
		}
	}

	block := &model.Block{
		Header:           header,
		CoinbaseTx:       btCoinbaseTx,
		Subtrees:         subtreeHashes,
		TransactionCount: request.TransactionCount,
		SizeInBytes:      request.SizeInBytes,
		CoinbaseBUMP:     request.CoinbaseBump,
	}

	// process options for storing
	storeBlockOptions := make([]blockchainoptions.StoreBlockOption, 0, 3)

	if request.OptionMinedSet {
		storeBlockOptions = append(storeBlockOptions, blockchainoptions.WithMinedSet(request.OptionMinedSet))
	}
	if request.OptionSubtreesSet {
		storeBlockOptions = append(storeBlockOptions, blockchainoptions.WithSubtreesSet(request.OptionSubtreesSet))
	}
	if request.OptionInvalid {
		storeBlockOptions = append(storeBlockOptions, blockchainoptions.WithInvalid(request.OptionInvalid))
	}
	if request.OptionID != 0 {
		storeBlockOptions = append(storeBlockOptions, blockchainoptions.WithID(request.OptionID))
	}

	// Lane map rows a request carries, which an older block assembly or block validation sends, are
	// not stored: block validation's mined step writes a block's rows from its lane bitmaps files,
	// and other rows stored first would make that insert-only write fail on every retry. That holds
	// only when block validation runs this build: a block an older block validation stores gets no
	// rows, since its mined step writes none.

	ID, height, err := b.store.StoreBlock(ctx, block, request.PeerId, storeBlockOptions...)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	// Clear difficulty cache when chain state changes to prevent stale cached values
	// from causing incorrect difficulty calculations during rapid block processing
	b.difficulty.ResetCache()

	// Drop any speculative MTP cache entries at or above the new block's height
	// so the next GetMedianTimePastRange/ForHeights call repopulates them from the
	// store. Heights below the new block remain valid.
	b.mtpCache.truncate(height)

	b.logger.Infof("[AddBlock] stored block %s (ID: %d, height: %d)", block.Hash(), ID, height)

	block.Height = height

	b.logger.Debugf("[AddBlock] checking for Kafka producer: %v", b.blocksFinalKafkaAsyncProducer != nil)

	// Only publish to Kafka if the block is valid. Invalid blocks (marked with OptionInvalid)
	// should not be propagated to downstream consumers via the blocks_final topic.
	if !request.OptionInvalid {
		if err = b.sendKafkaBlockFinalNotification(block); err != nil {
			b.logger.Errorf("[AddBlock] error sending Kafka notification for new block %s: %v", block.Hash(), err)
		}
	}

	if _, err = b.SendNotification(ctx, &blockchain_api.Notification{
		Type: model.NotificationType_Block,
		Hash: block.Hash().CloneBytes(),
	}); err != nil {
		b.logger.Errorf("[AddBlock] error sending notification for new block %s: %v", block.Hash(), err)
	}

	return &emptypb.Empty{}, nil
}

func (b *Blockchain) sendKafkaBlockFinalNotification(block *model.Block) error {
	if b.blocksFinalKafkaAsyncProducer != nil {
		key := block.Header.Hash().String()

		subtreeHashes := make([][]byte, len(block.Subtrees))
		for i, subtreeHash := range block.Subtrees {
			subtreeHashes[i] = subtreeHash.CloneBytes()
		}

		message := &kafkamessage.KafkaBlocksFinalTopicMessage{
			Header:           block.Header.Bytes(),
			TransactionCount: block.TransactionCount,
			SizeInBytes:      block.SizeInBytes,
			SubtreeHashes:    subtreeHashes,
			CoinbaseTx:       block.CoinbaseTx.Bytes(),
			Height:           block.Height,
		}

		value, err := proto.Marshal(message)
		if err != nil {
			b.logger.Errorf("[AddBlock] error creating block bytes: %v", err)
			return err
		}

		if len(value) >= 500_000 { // kafka default limit is actually 1MB and we don't ever expecta block to be even close to that
			b.logger.Warnf("[AddBlock] blocks-final message size %d bytes maybe too large for Kafka, block hash: %s (height: %d)", len(value), block.Header.Hash(), block.Height)
		}

		b.blocksFinalKafkaAsyncProducer.Publish(&kafka.Message{
			Key:   []byte(key),
			Value: value,
		})
	}

	return nil
}

// GetBlock retrieves a block by its hash.
//
// This method fetches a complete Bitcoin block from the blockchain store based on its hash.
// It performs the following operations:
// - Validates the requested block hash format
// - Retrieves the block data from the blockchain store
// - Converts internal block representation to the API response format
// - Includes all block components: header, coinbase transaction, and subtree hashes
//
// The method includes performance tracking via tracing and metrics for monitoring
// and diagnostics. Error handling includes specific error types for various failure
// scenarios, such as invalid hash format or block not found conditions.
//
// Parameters:
// - ctx: Context for the operation with timeout and cancellation support
// - request: Request containing the hash of the block to retrieve
//
// Returns:
// - Complete block data in API response format on success
// - Error if block retrieval fails (wrapped for GRPC transmission)
func (b *Blockchain) GetBlock(ctx context.Context, request *blockchain_api.GetBlockRequest) (*blockchain_api.GetBlockResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetBlock",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainGetBlock),
		tracing.WithDebugLogMessage(b.logger, "[GetBlock] called for %s", util.ReverseAndHexEncodeSlice(request.Hash)),
	)
	defer deferFn()

	blockHash, err := chainhash.NewHash(request.Hash)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewBlockNotFoundError("[Blockchain][GetBlock] request's hash is not valid", err))
	}

	block, height, err := b.store.GetBlock(ctx, blockHash)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	subtreeHashes := make([][]byte, len(block.Subtrees))
	for i, subtreeHash := range block.Subtrees {
		subtreeHashes[i] = subtreeHash[:]
	}

	var coinbaseBytes []byte
	if block.CoinbaseTx != nil {
		coinbaseBytes = block.CoinbaseTx.Bytes()
	}

	return &blockchain_api.GetBlockResponse{
		Header:           block.Header.Bytes(),
		Height:           height,
		CoinbaseTx:       coinbaseBytes,
		SubtreeHashes:    subtreeHashes,
		TransactionCount: block.TransactionCount,
		SizeInBytes:      block.SizeInBytes,
		Id:               block.ID,
		CoinbaseBump:     block.CoinbaseBUMP,
	}, nil
}

// GetBlocks retrieves multiple blocks starting from a specific hash.
func (b *Blockchain) GetBlocks(ctx context.Context, req *blockchain_api.GetBlocksRequest) (*blockchain_api.GetBlocksResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetBlocks",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainGetBlockHeaders),
		tracing.WithDebugLogMessage(b.logger, "[GetBlocks] called for %s", util.ReverseAndHexEncodeSlice(req.Hash)),
	)
	defer deferFn()

	if uint64(req.Count) > uint64(b.maxBlocksByHeightRange()) {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][GetBlocks] invalid count %d, maximum is %d", req.Count, uint64(b.maxBlocksByHeightRange())))
	}

	startHash, err := chainhash.NewHash(req.Hash)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewBlockNotFoundError("[Blockchain][GetBlocks] request's hash is not valid", err))
	}

	blocks, err := b.store.GetBlocks(ctx, startHash, req.Count)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	blockHeaderBytes := make([][]byte, len(blocks))

	for i, block := range blocks {
		blockBytes, err := block.Bytes()
		if err != nil {
			return nil, errors.WrapGRPC(err)
		}

		blockHeaderBytes[i] = blockBytes
	}

	return &blockchain_api.GetBlocksResponse{
		Blocks: blockHeaderBytes,
	}, nil
}

// GetBlockByHeight retrieves a block at a specific height in the blockchain.
func (b *Blockchain) GetBlockByHeight(ctx context.Context, request *blockchain_api.GetBlockByHeightRequest) (*blockchain_api.GetBlockResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetBlockByHeight",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainGetBlock),
		tracing.WithDebugLogMessage(b.logger, "[GetBlockByHeight] called for %d", request.Height),
	)
	defer deferFn()

	block, err := b.store.GetBlockByHeight(ctx, request.Height)
	if err != nil {
		// Only a genuine miss is reported as one. The store already tells a height
		// with no block (BLOCK_NOT_FOUND) from a failing query (STORAGE_ERROR), and
		// rewrapping both as not-found made a database outage read as a missing
		// block to every caller. The miss keeps this wrapper's text because the
		// asset service tells 404 from 500 by matching "not found" in it.
		if errors.Is(err, errors.ErrBlockNotFound) {
			return nil, errors.WrapGRPC(errors.NewBlockNotFoundError("[Blockchain] block not found at height", err))
		}

		return nil, errors.WrapGRPC(err)
	}

	subtreeHashes := make([][]byte, len(block.Subtrees))
	for i, subtreeHash := range block.Subtrees {
		subtreeHashes[i] = subtreeHash[:]
	}

	var coinbaseBytes []byte
	if block.CoinbaseTx != nil {
		coinbaseBytes = block.CoinbaseTx.Bytes()
	}

	return &blockchain_api.GetBlockResponse{
		Header:           block.Header.Bytes(),
		Height:           request.Height,
		CoinbaseTx:       coinbaseBytes,
		SubtreeHashes:    subtreeHashes,
		TransactionCount: block.TransactionCount,
		SizeInBytes:      block.SizeInBytes,
		Id:               block.ID,
		CoinbaseBump:     block.CoinbaseBUMP,
	}, nil
}

// GetBlockByID retrieves a block by its ID.
func (b *Blockchain) GetBlockByID(ctx context.Context, request *blockchain_api.GetBlockByIDRequest) (*blockchain_api.GetBlockResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetBlockByID",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainGetBlock),
		tracing.WithDebugLogMessage(b.logger, "[GetBlockByID] called for %d", request.Id),
	)
	defer deferFn()

	block, err := b.store.GetBlockByID(ctx, request.Id)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	subtreeHashes := make([][]byte, len(block.Subtrees))
	for i, subtreeHash := range block.Subtrees {
		subtreeHashes[i] = subtreeHash[:]
	}

	var coinbaseBytes []byte
	if block.CoinbaseTx != nil {
		coinbaseBytes = block.CoinbaseTx.Bytes()
	}

	return &blockchain_api.GetBlockResponse{
		Header:           block.Header.Bytes(),
		Height:           block.Height,
		CoinbaseTx:       coinbaseBytes,
		SubtreeHashes:    subtreeHashes,
		TransactionCount: block.TransactionCount,
		SizeInBytes:      block.SizeInBytes,
		Id:               block.ID,
		CoinbaseBump:     block.CoinbaseBUMP,
	}, nil
}

// GetNextBlockID retrieves the next available block ID.
func (b *Blockchain) GetNextBlockID(ctx context.Context, _ *emptypb.Empty) (*blockchain_api.GetNextBlockIDResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetNextBlockID",
		tracing.WithParentStat(b.stats),
		tracing.WithLogMessage(b.logger, "[GetNextBlockID] called"),
	)
	defer deferFn()

	nextID, err := b.store.GetNextBlockID(ctx)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &blockchain_api.GetNextBlockIDResponse{
		NextBlockId: nextID,
	}, nil
}

// AssignBlockID returns a stable block ID for the given block hash (idempotent per hash).
func (b *Blockchain) AssignBlockID(ctx context.Context, req *blockchain_api.AssignBlockIDRequest) (*blockchain_api.AssignBlockIDResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "AssignBlockID",
		tracing.WithParentStat(b.stats),
		tracing.WithLogMessage(b.logger, "[AssignBlockID] called"),
	)
	defer deferFn()

	hash, err := chainhash.NewHash(req.BlockHash)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[AssignBlockID] invalid block hash", err))
	}

	id, err := b.store.AssignBlockID(ctx, hash)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &blockchain_api.AssignBlockIDResponse{BlockId: id}, nil
}

// maxLaneHolderBytes is the longest holder name a hand-out accepts. A hand-out keeps its holder in
// lane_handout unless a handover replaces it untaken, so the length has to be bounded.
const maxLaneHolderBytes = 256

// OpenLaneLease opens a lease on a free lane for a record-creating process, with its first grant.
func (b *Blockchain) OpenLaneLease(ctx context.Context, req *blockchain_api.OpenLaneLeaseRequest) (*blockchain_api.LaneLeaseGrant, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "OpenLaneLease",
		tracing.WithParentStat(b.stats),
		tracing.WithDebugLogMessage(b.logger, "[OpenLaneLease] called by %s", req.GetHolder()),
	)
	defer deferFn()

	id, g, err := openLaneLease(ctx, b.logger, b.store, b.settings, req.GetHolder(), time.Duration(req.GetStopAfterNanos()))
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &blockchain_api.LaneLeaseGrant{
		LeaseId:         id[:],
		Lane:            uint32(g.Lane),
		First:           g.First,
		Last:            g.Last,
		CloseAfterNanos: int64(b.settings.BlockChain.LaneLeaseCloseAfter),
	}, nil
}

// RenewLaneLease renews a lane lease and, if asked, grants the next stretch of positions.
func (b *Blockchain) RenewLaneLease(ctx context.Context, req *blockchain_api.RenewLaneLeaseRequest) (*blockchain_api.RenewLaneLeaseResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "RenewLaneLease",
		tracing.WithParentStat(b.stats),
	)
	defer deferFn()

	id, l, err := leaseFromRequest(req.GetLeaseId(), req.GetLane())
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	res, err := renewLaneLease(ctx, b.store, b.settings, lane.Renewal{
		Lease:       id,
		Lane:        l,
		Rate:        req.GetRate(),
		WantGrant:   req.GetWantGrant(),
		CurrentLast: req.GetCurrentLast(),
	})
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &blockchain_api.RenewLaneLeaseResponse{Closed: res.Closed, Granted: res.Granted, First: res.Grant.First, Last: res.Grant.Last}, nil
}

// ReleaseLaneLease closes a lane lease cleanly.
func (b *Blockchain) ReleaseLaneLease(ctx context.Context, req *blockchain_api.ReleaseLaneLeaseRequest) (*blockchain_api.ReleaseLaneLeaseResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "ReleaseLaneLease",
		tracing.WithParentStat(b.stats),
	)
	defer deferFn()

	id, l, err := leaseFromRequest(req.GetLeaseId(), req.GetLane())
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	already, err := releaseLaneLease(ctx, b.store, lane.Release{
		Lease:     id,
		Lane:      l,
		LastTaken: req.GetLastTaken(),
		Handover:  req.GetHandover(),
	})
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &blockchain_api.ReleaseLaneLeaseResponse{AlreadyClosed: already}, nil
}

// GetLaneMapRows returns one block's lane map rows, for a reader's index.
func (b *Blockchain) GetLaneMapRows(ctx context.Context, req *blockchain_api.GetLaneMapRowsRequest) (*blockchain_api.GetLaneMapRowsResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetLaneMapRows",
		tracing.WithParentStat(b.stats),
	)
	defer deferFn()

	rows, err := b.store.LaneMapRows(ctx, req.GetBlockId())
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &blockchain_api.GetLaneMapRowsResponse{Rows: laneMapRowsToProto(rows)}, nil
}

// GetLaneMapRowsInParts returns one block's lane map rows as parts on a stream, each within
// laneMapRowsPartBytes, so a reader can load a block's rows whatever their size. A block with no
// rows sends no part.
func (b *Blockchain) GetLaneMapRowsInParts(req *blockchain_api.GetLaneMapRowsRequest, stream grpc.ServerStreamingServer[blockchain_api.GetLaneMapRowsResponse]) error {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(stream.Context(), "GetLaneMapRowsInParts",
		tracing.WithParentStat(b.stats),
	)
	defer deferFn()

	rows, err := b.store.LaneMapRows(ctx, req.GetBlockId())
	if err != nil {
		return errors.WrapGRPC(err)
	}

	for _, part := range splitLaneMapRows(laneMapRowsToProto(rows), laneMapRowsPartBytes) {
		if err = stream.Send(&blockchain_api.GetLaneMapRowsResponse{Rows: part}); err != nil {
			return err
		}
	}

	return nil
}

// InsertLaneMapRows stores the lane map rows of a block already stored, insert-only.
func (b *Blockchain) InsertLaneMapRows(ctx context.Context, req *blockchain_api.InsertLaneMapRowsRequest) (*emptypb.Empty, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "InsertLaneMapRows",
		tracing.WithParentStat(b.stats),
	)
	defer deferFn()

	hash, err := chainhash.NewHash(req.GetBlockHash())
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("lane map rows block hash", err))
	}

	rows, err := laneMapRowsFromProto(req.GetRows())
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	if err = insertStoredBlockLaneMapRows(ctx, b.store, hash, rows); err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &emptypb.Empty{}, nil
}

// InsertLaneMapRowsInParts is InsertLaneMapRows for rows sent as parts on one stream, for a block
// whose rows pass the message size limit. It inserts them in one call to the store, so in one
// transaction, and only once the client has ended the stream after its last part
// (receiveLaneMapRowsParts): a stream that breaks first inserts nothing.
func (b *Blockchain) InsertLaneMapRowsInParts(stream grpc.ClientStreamingServer[blockchain_api.InsertLaneMapRowsPart, emptypb.Empty]) error {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(stream.Context(), "InsertLaneMapRowsInParts",
		tracing.WithParentStat(b.stats),
	)
	defer deferFn()

	hash, rows, err := receiveLaneMapRowsParts(stream)
	if err != nil {
		return errors.WrapGRPC(err)
	}

	if err = insertStoredBlockLaneMapRows(ctx, b.store, hash, rows); err != nil {
		return errors.WrapGRPC(err)
	}

	return stream.SendAndClose(&emptypb.Empty{})
}

// GetLaneCapGrants returns where block assembly's restart window starts for a reload against a
// target with the cap at a height (lane.Cap), for its restart dry run. A request without a target,
// from an older client, gets the cap height as its scan height.
func (b *Blockchain) GetLaneCapGrants(ctx context.Context, req *blockchain_api.GetLaneCapGrantsRequest) (*blockchain_api.GetLaneCapGrantsResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetLaneCapGrants",
		tracing.WithParentStat(b.stats),
	)
	defer deferFn()

	var target *chainhash.Hash

	if t := req.GetTarget(); len(t) > 0 {
		h, err := chainhash.NewHash(t)
		if err != nil {
			return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("the restart target is not a block hash", err))
		}

		target = h
	}

	c, err := b.store.LaneCap(ctx, target, req.GetHeight())
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	resp := &blockchain_api.GetLaneCapGrantsResponse{
		Grants:       make([]*blockchain_api.LaneCapGrant, 0, len(c.Grants)),
		CapTimeNanos: c.Time.UnixNano(),
		ScanHeight:   c.ScanHeight,
		UnknownLanes: make([]uint32, 0, len(c.Unknown)),
	}

	for _, l := range c.Unknown {
		resp.UnknownLanes = append(resp.UnknownLanes, uint32(l))
	}

	for _, g := range c.Grants {
		resp.Grants = append(resp.Grants, &blockchain_api.LaneCapGrant{
			Lane:          uint32(g.Lane),
			First:         g.First,
			Height:        g.Height,
			HandedAtNanos: g.HandedAt.UnixNano(),
		})
	}

	return resp, nil
}

// GetLaneConversionFinished reports whether the newest recorded historical lane conversion segment
// is complete, which makes lane input strict at utxostore_laneMigration shadow.
func (b *Blockchain) GetLaneConversionFinished(ctx context.Context, _ *emptypb.Empty) (*blockchain_api.GetLaneConversionFinishedResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetLaneConversionFinished",
		tracing.WithParentStat(b.stats),
	)
	defer deferFn()

	finished, err := laneConversionFinished(ctx, b.store)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &blockchain_api.GetLaneConversionFinishedResponse{Finished: finished}, nil
}

// laneConversionFinished reports whether the newest recorded conversion segment is complete. A
// later segment converts what was written after an earlier one, so only the newest decides; with
// none recorded, no conversion has run.
func laneConversionFinished(ctx context.Context, store blockchain_store.Store) (bool, error) {
	segments, err := store.LaneConversionSegments(ctx)
	if err != nil {
		return false, err
	}

	if len(segments) == 0 {
		return false, nil
	}

	newest := segments[0].ID
	for _, seg := range segments[1:] {
		if seg.ID > newest {
			newest = seg.ID
		}
	}

	return store.LaneConversionComplete(ctx, newest)
}

// RecordFreshLaneConversion records the historical lane conversion complete, with an empty segment
// at the genesis block, for a node starting from nothing (recordFreshLaneConversion).
func (b *Blockchain) RecordFreshLaneConversion(ctx context.Context, _ *emptypb.Empty) (*emptypb.Empty, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "RecordFreshLaneConversion",
		tracing.WithParentStat(b.stats),
	)
	defer deferFn()

	if err := recordFreshLaneConversion(ctx, b.store); err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &emptypb.Empty{}, nil
}

// recordFreshLaneConversion records segment 1, empty, at the best block, complete, while that block
// is genesis. Its manifest digest is the one an empty manifest for that header gives, and its audit
// digest is fixed for it, so convert-lane-history and the audit read the record as a conversion of
// the genesis-only store, and every process that records it records the same. The store checks again,
// under its segment lock, that it holds no block above genesis and no other segment.
func recordFreshLaneConversion(ctx context.Context, store blockchain_store.Store) error {
	header, meta, err := store.GetBestBlockHeader(ctx)
	if err != nil {
		return errors.NewStorageError("could not read the best block", err)
	}

	if meta.Height != 0 {
		return errors.NewProcessingError("the best block is at height %d, not genesis, so the node is not starting from nothing", meta.Height)
	}

	seg, err := backfill.EmptySegment(backfill.Header{Segment: 1, First: lane.BackfillFirstPosition, SourceTipBlockID: meta.ID, SourceTipHash: *header.Hash()})
	if err != nil {
		return err
	}

	return store.RecordFreshLaneConversion(ctx, seg, audit.FreshStartDigest(seg))
}

// OffAfterLaneConversionError is the refusal of a process at utxostore_laneMigration=off that would
// create records on a store whose historical lane conversion is complete. who names the process.
func OffAfterLaneConversionError(who string) error {
	return errors.NewConfigurationError("[lane] %s at utxostore_laneMigration=off would create records without lane positions, and the historical lane conversion is complete, so a later start at shadow would trust it over them; stop every process and run teranode-cli convert-lane-history --reopen --manifest <path> first", who)
}

// LaneConversionUnsupportedError is LaneConversionFinished's error from a blockchain service too
// old to have the call. Such a service predates the historical lane conversion.
type LaneConversionUnsupportedError struct {
	err error
}

func (e *LaneConversionUnsupportedError) Error() string {
	const msg = "the blockchain service has no lane conversion call: it runs a build older than the historical lane conversion"
	if e.err == nil {
		return msg
	}

	return msg + ": " + e.err.Error()
}

func (e *LaneConversionUnsupportedError) Unwrap() error {
	return e.err
}

// RefuseOffAfterLaneConversion reads the conversion record from the blockchain store itself, for a
// tool that opens the store directly, and returns OffAfterLaneConversionError when the newest
// segment is complete.
func RefuseOffAfterLaneConversion(ctx context.Context, store blockchain_store.Store, who string) error {
	finished, err := laneConversionFinished(ctx, store)
	if err != nil {
		return errors.NewStorageError("could not read whether the historical lane conversion has finished", err)
	}

	if finished {
		return OffAfterLaneConversionError(who)
	}

	return nil
}

// leaseFromRequest checks the lease ID and lane a request names.
func leaseFromRequest(leaseID []byte, l uint32) (lane.LeaseID, uint8, error) {
	var id lane.LeaseID

	if len(leaseID) != len(id) {
		return id, 0, errors.NewInvalidArgumentError("lane lease id is %d bytes, not %d", len(leaseID), len(id))
	}

	if l > lane.MaxLane {
		return id, 0, errors.NewInvalidArgumentError("lane %d is above %d", l, lane.MaxLane)
	}

	copy(id[:], leaseID)

	return id, uint8(l), nil
}

// Why a lease open's timings failed the check, the reason label of
// teranode_blockchain_lane_lease_timing_mismatches_total.
const (
	laneLeaseTimingMissing      = "missing"
	laneLeaseTimingStopNotBelow = "stop_not_below_close"
)

// checkLaneLeaseTimings compares a holder's stop with the blockchain service's close at a lease
// open. The holder stops giving out positions stop after it sent its last good renewal, and the
// service may give the lane to another holder close after it received that renewal, so stop must
// be below close or two holders can give out positions in one lane at once. Each side runs the
// check with the other's value from the open: side is "service" or "holder", the process running
// it. A value of zero or below counts as missing; a build that does not send it sends zero. The
// comparison is CheckLaneLease's, so a local open passes whenever the start check did. At rows and
// lanes a missing value or a stop not below the close is refused; at off and shadow it is only
// counted and logged. It runs at the open only, so a close changed by a restart of the service
// alone is not checked against leases already open.
func checkLaneLeaseTimings(logger ulogger.Logger, step settings.LaneMigration, side, holder string, stop, closeAfter time.Duration) error {
	var reason string

	switch {
	case stop <= 0 || closeAfter <= 0:
		reason = laneLeaseTimingMissing
	case stop >= closeAfter:
		reason = laneLeaseTimingStopNotBelow
	default:
		return nil
	}

	prometheusBlockchainLaneLeaseTimingMismatches.WithLabelValues(side, reason).Inc()

	if step == settings.LaneMigrationRows || step == settings.LaneMigrationLanes {
		return errors.NewConfigurationError("[lane] %s refuses the lane lease of %s at utxostore_laneMigration=%s: holder stop %s, service close %s (%s); every process must run the same blockchain_laneLeaseStopAfter and blockchain_laneLeaseCloseAfter, stop shorter than close", side, holder, step, stop, closeAfter, reason)
	}

	logger.Warnf("[lane] %s found the lane lease of %s with holder stop %s and service close %s (%s); refused at rows and lanes", side, holder, stop, closeAfter, reason)

	return nil
}

// openLaneLease fills the grant size and close time from settings and the height from the best
// block, then asks the store. The Server and the LocalClient share it and the two below. stop is
// the holder's blockchain_laneLeaseStopAfter, zero when the holder runs a build that does not send
// it; at rows and lanes a stop the check refuses fails the open before any lease is taken.
func openLaneLease(ctx context.Context, logger ulogger.Logger, store blockchain_store.Store, tSettings *settings.Settings, holder string, stop time.Duration) (lane.LeaseID, lane.Grant, error) {
	// A LocalClient reaches this with no Server or gRPC Client built, and neither of those
	// registers the metrics for it.
	initPrometheusMetrics()

	if len(holder) > maxLaneHolderBytes {
		return lane.LeaseID{}, lane.Grant{}, errors.NewInvalidArgumentError("lane lease holder is %d bytes, above %d", len(holder), maxLaneHolderBytes)
	}

	// The restart's cap grants leave out a height-0 hand-out with this holder as the seeder's.
	if strings.HasPrefix(holder, lane.SeedHolderPrefix) {
		return lane.LeaseID{}, lane.Grant{}, errors.NewInvalidArgumentError("lane lease holder %q starts with %q, which marks the seeder's grant: set clientName to another name", holder, lane.SeedHolderPrefix)
	}

	if err := checkLaneLeaseTimings(logger, tSettings.UtxoStore.LaneMigration, "service", holder, stop, tSettings.BlockChain.LaneLeaseCloseAfter); err != nil {
		return lane.LeaseID{}, lane.Grant{}, err
	}

	_, meta, err := store.GetBestBlockHeader(ctx)
	if err != nil {
		return lane.LeaseID{}, lane.Grant{}, err
	}

	id, g, lapsed, err := store.OpenLaneLease(ctx, blockchainoptions.LaneLeaseOpen{
		Holder:     holder,
		Height:     meta.Height,
		GrantMin:   tSettings.BlockChain.LaneGrantMin,
		CloseAfter: tSettings.BlockChain.LaneLeaseCloseAfter,
	})
	if err != nil {
		return lane.LeaseID{}, lane.Grant{}, err
	}

	prometheusBlockchainLaneLeaseOpens.Inc()
	// An open closes stale leases before it chooses a lane; after an outage most lapses happen here
	// rather than in the sweep, so they feed the sweep's counter.
	prometheusBlockchainLaneLeaseCloses.WithLabelValues("lapsed").Add(float64(lapsed))
	prometheusBlockchainLaneLeaseGrants.WithLabelValues(strconv.Itoa(int(g.Lane))).Inc()

	return id, g, nil
}

func renewLaneLease(ctx context.Context, store blockchain_store.Store, tSettings *settings.Settings, r lane.Renewal) (lane.RenewResult, error) {
	initPrometheusMetrics()

	req := blockchainoptions.LaneLeaseRenew{
		Lease:         r.Lease,
		Lane:          r.Lane,
		Rate:          r.Rate,
		WantGrant:     r.WantGrant,
		CurrentLast:   r.CurrentLast,
		GrantMin:      tSettings.BlockChain.LaneGrantMin,
		GrantDuration: tSettings.BlockChain.LaneGrantDuration,
	}

	if r.WantGrant {
		_, meta, err := store.GetBestBlockHeader(ctx)
		if err != nil {
			return lane.RenewResult{}, err
		}

		req.Height = meta.Height
	}

	g, granted, recorded, closed, err := store.RenewLaneLease(ctx, req)
	if err != nil {
		return lane.RenewResult{}, err
	}

	// A grant repeated after a lost reply writes no row, so it is not counted again.
	if recorded {
		prometheusBlockchainLaneLeaseGrants.WithLabelValues(strconv.Itoa(int(g.Lane))).Inc()
	}

	return lane.RenewResult{Closed: closed, Granted: granted, Grant: g}, nil
}

func releaseLaneLease(ctx context.Context, store blockchain_store.Store, r lane.Release) (bool, error) {
	initPrometheusMetrics()

	already, err := store.ReleaseLaneLease(ctx, blockchainoptions.LaneLeaseRelease{Lease: r.Lease, Lane: r.Lane, LastTaken: r.LastTaken, Handover: r.Handover})
	if err != nil {
		return false, err
	}

	if !already {
		prometheusBlockchainLaneLeaseCloses.WithLabelValues("clean").Inc()
	}

	return already, nil
}

// startLaneLeaseSweep closes silent leases every renewal interval until ctx ends. Several
// blockchain pods may sweep at once; each lease still closes once.
func (b *Blockchain) startLaneLeaseSweep(ctx context.Context) {
	ticker := time.NewTicker(b.settings.BlockChain.LaneLeaseRenewInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			b.sweepLaneLeases(ctx)
		}
	}
}

// laneSweepMinTimeout is the least time one sweep gets, however short the renewal interval is.
const laneSweepMinTimeout = 10 * time.Second

// sweepLaneLeases runs one sweep. It holds row locks that every lease open needs, so it gets a
// deadline and a stalled sweep lets go of them.
func (b *Blockchain) sweepLaneLeases(ctx context.Context) {
	timeout := b.settings.BlockChain.LaneLeaseRenewInterval
	if timeout < laneSweepMinTimeout {
		timeout = laneSweepMinTimeout
	}

	sweepCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	n, err := b.store.CloseStaleLaneLeases(sweepCtx, b.settings.BlockChain.LaneLeaseCloseAfter)
	if err != nil {
		if ctx.Err() == nil {
			b.logger.Warnf("[Blockchain] could not close stale lane leases: %v", err)
		}

		return
	}

	if n > 0 {
		b.logger.Infof("[Blockchain] closed %d lane leases with no renewal in %s", n, b.settings.BlockChain.LaneLeaseCloseAfter)
		prometheusBlockchainLaneLeaseCloses.WithLabelValues("lapsed").Add(float64(n))
	}
}

// GetBlockStats retrieves statistical information about the blockchain.
func (b *Blockchain) GetBlockStats(ctx context.Context, _ *emptypb.Empty) (*model.BlockStats, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetBlockStats",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainGetBlockStats),
	)
	defer deferFn()

	resp, err := b.store.GetBlockStats(ctx)

	return resp, errors.WrapGRPC(err)
}

// GetBlockGraphData retrieves data points for blockchain visualization.
func (b *Blockchain) GetBlockGraphData(ctx context.Context, req *blockchain_api.GetBlockGraphDataRequest) (*model.BlockDataPoints, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetBlockGraphData",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainGetBlockGraphData),
	)
	defer deferFn()

	resp, err := b.store.GetBlockGraphData(ctx, req.PeriodMillis)

	return resp, errors.WrapGRPC(err)
}

// GetLastNBlocks retrieves the most recent N blocks from the blockchain.
func (b *Blockchain) GetLastNBlocks(ctx context.Context, request *blockchain_api.GetLastNBlocksRequest) (*blockchain_api.GetLastNBlocksResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetLastNBlocks",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainGetLastNBlocks),
	)
	defer deferFn()

	if uint64(request.NumberOfBlocks) > uint64(b.maxBlocksByHeightRange()) {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][GetLastNBlocks] invalid count %d, maximum is %d", request.NumberOfBlocks, b.maxBlocksByHeightRange()))
	}

	blockInfo, err := b.store.GetLastNBlocks(ctx, request.NumberOfBlocks, request.IncludeOrphans, request.FromHeight)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &blockchain_api.GetLastNBlocksResponse{
		Blocks: blockInfo,
	}, nil
}

// GetLastNInvalidBlocks retrieves the most recent N blocks that have been marked as invalid.
func (b *Blockchain) GetLastNInvalidBlocks(ctx context.Context, request *blockchain_api.GetLastNInvalidBlocksRequest) (*blockchain_api.GetLastNInvalidBlocksResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetLastNInvalidBlocks",
		tracing.WithParentStat(b.stats),
	)
	defer deferFn()

	if uint64(request.N) > b.maxInvalidBlocksPerRequest() {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][GetLastNInvalidBlocks] invalid count %d, maximum is %d", request.N, b.maxInvalidBlocksPerRequest()))
	}

	blockInfo, err := b.store.GetLastNInvalidBlocks(ctx, request.N)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &blockchain_api.GetLastNInvalidBlocksResponse{
		Blocks: blockInfo,
	}, nil
}

// GetSuitableBlock finds a suitable block for mining purposes.
func (b *Blockchain) GetSuitableBlock(ctx context.Context, request *blockchain_api.GetSuitableBlockRequest) (*blockchain_api.GetSuitableBlockResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetSuitableBlock",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainGetSuitableBlock),
	)
	defer deferFn()

	hash, err := chainhash.NewHash(request.Hash)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][GetSuitableBlock] hash must be %d bytes, got %d", chainhash.HashSize, len(request.Hash)))
	}

	blockInfo, err := b.store.GetSuitableBlock(ctx, hash)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &blockchain_api.GetSuitableBlockResponse{
		Block: blockInfo,
	}, nil
}

// GetNextWorkRequired calculates the required proof of work for the next block.
func (b *Blockchain) GetNextWorkRequired(ctx context.Context, request *blockchain_api.GetNextWorkRequiredRequest) (*blockchain_api.GetNextWorkRequiredResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetNextWorkRequired",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainGetNextWorkRequired),
	)
	defer deferFn()

	if request.CurrentBlockTime == 0 {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][GetNextWorkRequired] request's current block time is not valid", nil))
	}

	bytesLittleEndian := make([]byte, 4)
	binary.LittleEndian.PutUint32(bytesLittleEndian, b.settings.ChainCfgParams.PowLimitBits)

	hash, err := chainhash.NewHash(request.PreviousBlockHash)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewBlockNotFoundError("[Blockchain][GetNextWorkRequired] request's block hash is not valid", err))
	}

	blockHeader, meta, err := b.store.GetBlockHeader(ctx, hash)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	nBits, err := b.difficulty.CalcNextWorkRequired(ctx, blockHeader, meta.Height, request.CurrentBlockTime)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	b.logger.Debugf("difficulty adjustment. Difficulty set to %s", nBits.String())

	return &blockchain_api.GetNextWorkRequiredResponse{
		Bits: nBits.CloneBytes(),
	}, nil
}

// GetHashOfAncestorBlock retrieves the hash of an ancestor block at a specific depth.
func (b *Blockchain) GetHashOfAncestorBlock(ctx context.Context, request *blockchain_api.GetHashOfAncestorBlockRequest) (*blockchain_api.GetHashOfAncestorBlockResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetHashOfAncestorBlock",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainGetHashOfAncestorBlock),
	)
	defer deferFn()

	blockHash, err := chainhash.NewHash(request.Hash)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][GetHashOfAncestorBlock] hash must be %d bytes, got %d", chainhash.HashSize, len(request.Hash)))
	}

	hash, err := b.store.GetHashOfAncestorBlock(ctx, blockHash, int(request.Depth))
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &blockchain_api.GetHashOfAncestorBlockResponse{
		Hash: hash[:],
	}, nil
}

// GetBlockExists checks if a block with the given hash exists in the blockchain.
func (b *Blockchain) GetBlockExists(ctx context.Context, request *blockchain_api.GetBlockRequest) (*blockchain_api.GetBlockExistsResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetBlockExists",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainGetBlockExists),
	)
	defer deferFn()

	blockHash, err := chainhash.NewHash(request.Hash)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewBlockNotFoundError("[Blockchain][GetBlockExists] request's hash is not valid", err))
	}

	exists, err := b.store.GetBlockExists(ctx, blockHash)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &blockchain_api.GetBlockExistsResponse{
		Exists: exists,
	}, nil
}

// GetBestBlockHeader retrieves the header of the current best block.
func (b *Blockchain) GetBestBlockHeader(ctx context.Context, empty *emptypb.Empty) (*blockchain_api.GetBlockHeaderResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetBestBlockHeader",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainGetBestBlockHeader),
	)
	defer deferFn()

	chainTip, meta, err := b.store.GetBestBlockHeader(ctx)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &blockchain_api.GetBlockHeaderResponse{
		BlockHeader:    chainTip.Bytes(),
		Height:         meta.Height,
		TxCount:        meta.TxCount,
		SizeInBytes:    meta.SizeInBytes,
		Miner:          meta.Miner,
		BlockTime:      meta.BlockTime,
		Timestamp:      meta.Timestamp,
		ChainWork:      meta.ChainWork,
		MedianTimePast: meta.MedianTimePast,
	}, nil
}

// GetBestBlockHeaderUncached is GetBestBlockHeader with the store's response cache left out,
// and with the block id and mined flag carried on the response.
func (b *Blockchain) GetBestBlockHeaderUncached(ctx context.Context, _ *emptypb.Empty) (*blockchain_api.GetBlockHeaderResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetBestBlockHeaderUncached",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainGetBestBlockHeader),
	)
	defer deferFn()

	chainTip, meta, err := b.store.GetBestBlockHeaderUncached(ctx)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &blockchain_api.GetBlockHeaderResponse{
		BlockHeader:    chainTip.Bytes(),
		Id:             meta.ID,
		Height:         meta.Height,
		TxCount:        meta.TxCount,
		SizeInBytes:    meta.SizeInBytes,
		Miner:          meta.Miner,
		PeerId:         meta.PeerID,
		BlockTime:      meta.BlockTime,
		Timestamp:      meta.Timestamp,
		ChainWork:      meta.ChainWork,
		MinedSet:       meta.MinedSet,
		SubtreesSet:    meta.SubtreesSet,
		Invalid:        meta.Invalid,
		MedianTimePast: meta.MedianTimePast,
	}, nil
}

// CheckBlockIsInCurrentChain verifies if a block is part of the current main chain.
func (b *Blockchain) CheckBlockIsInCurrentChain(ctx context.Context, req *blockchain_api.CheckBlockIsCurrentChainRequest) (*blockchain_api.CheckBlockIsCurrentChainResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "CheckBlockIsInCurrentChain",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainCheckBlockIsInCurrentChain),
	)
	defer deferFn()

	result, err := b.store.CheckBlockIsInCurrentChain(ctx, req.BlockIDs)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &blockchain_api.CheckBlockIsCurrentChainResponse{
		IsPartOfCurrentChain: result,
	}, nil
}

// CheckBlockIsAncestorOfBlock verifies if any of the given block IDs are ancestors of a specific block.
// This is used for double-spend detection on fork blocks where we check against the fork's ancestor chain.
func (b *Blockchain) CheckBlockIsAncestorOfBlock(ctx context.Context, req *blockchain_api.CheckBlockIsAncestorOfBlockRequest) (*blockchain_api.CheckBlockIsAncestorOfBlockResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "CheckBlockIsAncestorOfBlock",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainCheckBlockIsAncestorOfBlock),
	)
	defer deferFn()

	blockHash, err := chainhash.NewHash(req.BlockHash)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewBlockNotFoundError("[Blockchain][CheckBlockIsAncestorOfBlock] request's hash is not valid", err))
	}

	result, err := b.store.CheckBlockIsAncestorOfBlock(ctx, req.BlockIDs, blockHash)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &blockchain_api.CheckBlockIsAncestorOfBlockResponse{
		IsAncestor: result,
	}, nil
}

// GetChainTips retrieves information about all known tips in the block tree.
func (b *Blockchain) GetChainTips(ctx context.Context, _ *emptypb.Empty) (*blockchain_api.GetChainTipsResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetChainTips",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainGetChainTips),
	)
	defer deferFn()

	chainTips, err := b.store.GetChainTips(ctx)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &blockchain_api.GetChainTipsResponse{
		Tips: chainTips,
	}, nil
}

// GetBlockHeader retrieves the header of a specific block.
func (b *Blockchain) GetBlockHeader(ctx context.Context, req *blockchain_api.GetBlockHeaderRequest) (*blockchain_api.GetBlockHeaderResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetBestBlockHeader",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainGetBlockHeader),
	)
	defer deferFn()

	hash, err := chainhash.NewHash(req.BlockHash)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewBlockNotFoundError("[Blockchain][GetBlockHeader] request's hash is not valid", err))
	}

	blockHeader, meta, err := b.store.GetBlockHeader(ctx, hash)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	var processedAt *timestamppb.Timestamp
	if meta.ProcessedAt != nil {
		processedAt = timestamppb.New(*meta.ProcessedAt)
	}

	return &blockchain_api.GetBlockHeaderResponse{
		BlockHeader:    blockHeader.Bytes(),
		Id:             meta.ID,
		Height:         meta.Height,
		TxCount:        meta.TxCount,
		SizeInBytes:    meta.SizeInBytes,
		Miner:          meta.Miner,
		PeerId:         meta.PeerID,
		BlockTime:      meta.BlockTime,
		Timestamp:      meta.Timestamp,
		MinedSet:       meta.MinedSet,
		ChainWork:      meta.ChainWork,
		SubtreesSet:    meta.SubtreesSet,
		Invalid:        meta.Invalid,
		ProcessedAt:    processedAt,
		MedianTimePast: meta.MedianTimePast,

		MinedSetGeneration: meta.MinedSetGeneration,
	}, nil
}

// GetBlockHeaders retrieves multiple block headers starting from a specific hash.
func (b *Blockchain) GetBlockHeaders(ctx context.Context, req *blockchain_api.GetBlockHeadersRequest) (*blockchain_api.GetBlockHeadersResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetBlockHeaders",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainGetBlockHeaders),
	)
	defer deferFn()

	startHash, err := chainhash.NewHash(req.StartHash)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewBlockNotFoundError("[Blockchain][GetBlockHeaders] request's hash is not valid", err))
	}

	if uint64(req.NumberOfHeaders) > b.maxBlockHeadersPerRequest() {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][GetBlockHeaders] %d headers requested, maximum is %d", req.NumberOfHeaders, b.maxBlockHeadersPerRequest()))
	}

	blockHeaders, blockHeaderMetas, err := b.store.GetBlockHeaders(ctx, startHash, req.NumberOfHeaders)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	blockHeaderBytes := make([][]byte, len(blockHeaders))
	for i, blockHeader := range blockHeaders {
		blockHeaderBytes[i] = blockHeader.Bytes()
	}

	blockHeaderMetaBytes := make([][]byte, len(blockHeaders))
	for i, meta := range blockHeaderMetas {
		blockHeaderMetaBytes[i] = meta.Bytes()
	}

	return &blockchain_api.GetBlockHeadersResponse{
		BlockHeaders: blockHeaderBytes,
		Metas:        blockHeaderMetaBytes,
	}, nil
}

// GetBlockHeadersByParentLinks retrieves headers by walking parent links back from a hash,
// never by the main-chain flag and never from a cache.
func (b *Blockchain) GetBlockHeadersByParentLinks(ctx context.Context, req *blockchain_api.GetBlockHeadersRequest) (*blockchain_api.GetBlockHeadersResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetBlockHeadersByParentLinks",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainGetBlockHeaders),
	)
	defer deferFn()

	startHash, err := chainhash.NewHash(req.StartHash)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewBlockNotFoundError("[Blockchain][GetBlockHeadersByParentLinks] request's hash is not valid", err))
	}

	blockHeaders, blockHeaderMetas, err := b.store.GetBlockHeadersByParentLinks(ctx, startHash, req.NumberOfHeaders)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	blockHeaderBytes := make([][]byte, len(blockHeaders))
	for i, blockHeader := range blockHeaders {
		blockHeaderBytes[i] = blockHeader.Bytes()
	}

	blockHeaderMetaBytes := make([][]byte, len(blockHeaders))
	for i, meta := range blockHeaderMetas {
		blockHeaderMetaBytes[i] = meta.Bytes()
	}

	return &blockchain_api.GetBlockHeadersResponse{
		BlockHeaders: blockHeaderBytes,
		Metas:        blockHeaderMetaBytes,
	}, nil
}

func (b *Blockchain) GetBlockHeadersToCommonAncestor(ctx context.Context, req *blockchain_api.GetBlockHeadersToCommonAncestorRequest) (*blockchain_api.GetBlockHeadersResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetBlockHeaders",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainGetBlockHeaders),
	)
	defer deferFn()

	if req.MaxHeaders == 0 || uint64(req.MaxHeaders) > b.maxBlockHeadersPerRequest() {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][GetBlockHeadersToCommonAncestor] invalid count %d, maximum is %d", req.MaxHeaders, b.maxBlockHeadersPerRequest()))
	}

	var err error

	targetHash, err := chainhash.NewHash(req.TargetHash)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewBlockNotFoundError("[Blockchain][GetBlockHeadersToCommonAncestor] request's hash is not valid", err))
	}

	blockLocatorHashes := make([]*chainhash.Hash, len(req.BlockLocatorHashes))

	for i, hash := range req.BlockLocatorHashes {
		blockLocatorHashes[i], err = chainhash.NewHash(hash)
		if err != nil {
			return nil, errors.WrapGRPC(errors.NewBlockNotFoundError("[Blockchain][GetBlockHeadersToCommonAncestor] request's hash is not valid", err))
		}
	}

	blockHeaders, blockHeaderMetas, err := getBlockHeadersToCommonAncestor(ctx, b.store, targetHash, blockLocatorHashes, req.MaxHeaders)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	blockHeaderBytes := make([][]byte, len(blockHeaders))
	for i, blockHeader := range blockHeaders {
		blockHeaderBytes[i] = blockHeader.Bytes()
	}

	blockHeaderMetaBytes := make([][]byte, len(blockHeaders))
	for i, meta := range blockHeaderMetas {
		blockHeaderMetaBytes[i] = meta.Bytes()
	}

	return &blockchain_api.GetBlockHeadersResponse{
		BlockHeaders: blockHeaderBytes,
		Metas:        blockHeaderMetaBytes,
	}, nil
}

// GetBlockHeadersFromHeight retrieves block headers starting from a specific height.
func (b *Blockchain) GetBlockHeadersFromHeight(ctx context.Context, req *blockchain_api.GetBlockHeadersFromHeightRequest) (*blockchain_api.GetBlockHeadersFromHeightResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetBlockHeadersFromHeight",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainGetBlockHeadersFromHeight),
	)
	defer deferFn()

	if uint64(req.Limit) > b.maxBlockHeadersPerRequest() {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][GetBlockHeadersFromHeight] invalid count %d, maximum is %d", req.Limit, b.maxBlockHeadersPerRequest()))
	}

	blockHeaders, metas, err := b.store.GetBlockHeadersFromHeight(ctx, req.StartHeight, req.Limit)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	blockHeaderBytes := make([][]byte, len(blockHeaders))
	for i, blockHeader := range blockHeaders {
		blockHeaderBytes[i] = blockHeader.Bytes()
	}

	metasBytes := make([][]byte, len(metas))
	for i, meta := range metas {
		metasBytes[i] = meta.Bytes()
	}

	return &blockchain_api.GetBlockHeadersFromHeightResponse{
		BlockHeaders: blockHeaderBytes,
		Metas:        metasBytes,
	}, nil
}

// BlocksBetterThan returns the valid blocks that sort better than a key in the best-tip order, worst first.
func (b *Blockchain) BlocksBetterThan(ctx context.Context, req *blockchain_api.BlocksBetterThanRequest) (*blockchain_api.BlocksBetterThanResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "BlocksBetterThan",
		tracing.WithParentStat(b.stats),
	)
	defer deferFn()

	if req.Limit == 0 {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][BlocksBetterThan] invalid limit %d, must be 1 to %d", req.Limit, b.maxBlockHeadersPerRequest()))
	}

	after, err := model.NewCurrentBestTipKeyFromBytes(req.After)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][BlocksBetterThan] invalid after key", err))
	}

	var from *model.BestTipKey

	if len(req.From) > 0 {
		key, keyErr := model.NewCurrentBestTipKeyFromBytes(req.From)
		if keyErr != nil {
			return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][BlocksBetterThan] invalid from key", keyErr))
		}

		from = &key
	}

	// Return a bounded page instead of rejecting a first-party caller's larger
	// preferred page size. The caller continues from the last block it handled.
	limit := req.Limit
	if maximum := b.maxBlockHeadersPerRequest(); uint64(limit) > maximum {
		limit = uint32(maximum) //nolint:gosec // maximum is smaller than the uint32 request
	}

	blockHeaders, metas, more, err := blocksBetterThanPage(ctx, b.store, after, from, req.MinHeight, limit)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	blockHeaderBytes := make([][]byte, len(blockHeaders))
	for i, blockHeader := range blockHeaders {
		blockHeaderBytes[i] = blockHeader.Bytes()
	}

	metasBytes := make([][]byte, len(metas))
	for i, meta := range metas {
		metasBytes[i] = meta.Bytes()
	}

	return &blockchain_api.BlocksBetterThanResponse{
		BlockHeaders: blockHeaderBytes,
		Metas:        metasBytes,
		More:         more,
	}, nil
}

// blocksBetterThanPage reads one page of BlocksBetterThan and whether more blocks follow it, by
// asking the store for one block past the page.
func blocksBetterThanPage(ctx context.Context, store blockchain_store.Store, after model.BestTipKey, from *model.BestTipKey, minHeight, limit uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, bool, error) {
	probe := limit
	if probe < math.MaxUint32 {
		probe++
	}

	headers, metas, err := store.BlocksBetterThan(ctx, after, from, minHeight, probe)
	if err != nil {
		return nil, nil, false, err
	}

	if uint64(len(headers)) <= uint64(limit) {
		return headers, metas, false, nil
	}

	return headers[:limit], metas[:limit], true, nil
}

// ClearBestTipLowWater deletes the best tip's low-water mark if it still holds the expected bytes.
func (b *Blockchain) ClearBestTipLowWater(ctx context.Context, req *blockchain_api.ClearBestTipLowWaterRequest) (*emptypb.Empty, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "ClearBestTipLowWater",
		tracing.WithParentStat(b.stats),
	)
	defer deferFn()

	if err := b.store.ClearBestTipLowWater(ctx, req.Expected); err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &emptypb.Empty{}, nil
}

// GetBlockHeadersByHeight retrieves block headers between two specified heights.
func (b *Blockchain) GetBlockHeadersByHeight(ctx context.Context, req *blockchain_api.GetBlockHeadersByHeightRequest) (*blockchain_api.GetBlockHeadersByHeightResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetBlockHeadersByHeight",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainGetBlockHeadersByHeight),
	)
	defer deferFn()

	// A reversed range is answered with an empty result rather than an error:
	// callers compute these bounds (utxopersister, the consolidator, catchup's
	// fork walk) and have always relied on the empty answer. What must not
	// happen is the range reaching a capacity calculation that underflows
	// uint32 subtraction into ~4 billion, which the store now guards.
	//
	// The window itself is deliberately uncapped - utxopersister legitimately
	// asks for 1..tip. The store only bounds its initial preallocation
	// (maxResultPrealloc); the result slice still grows to whatever the
	// query actually returns, so this is not a result-set bound.
	if req.EndHeight < req.StartHeight {
		return &blockchain_api.GetBlockHeadersByHeightResponse{}, nil
	}

	blockHeaders, metas, err := b.store.GetBlockHeadersByHeight(ctx, req.StartHeight, req.EndHeight)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	blockHeaderBytes := make([][]byte, len(blockHeaders))
	for i, blockHeader := range blockHeaders {
		blockHeaderBytes[i] = blockHeader.Bytes()
	}

	metasBytes := make([][]byte, len(metas))
	for i, meta := range metas {
		metasBytes[i] = meta.Bytes()
	}

	return &blockchain_api.GetBlockHeadersByHeightResponse{
		BlockHeaders: blockHeaderBytes,
		Metas:        metasBytes,
	}, nil
}

// GetMedianTimePastByHeights retrieves MTP values for multiple block heights in batch.
// This method implements the gRPC service endpoint for efficiently fetching Median Time Past
// values for a list of block heights. This is useful for BIP68 relative locktime validation
// where the validator needs MTP values for multiple blocks.
//
// Parameters:
//   - ctx: Request context for timeout and cancellation
//   - req: GetMedianTimePastByHeightsRequest containing array of heights
//
// Returns:
//   - GetMedianTimePastByHeightsResponse containing MTP values (0 for height < 11)
//   - error: Any error encountered during MTP calculation
func (b *Blockchain) GetMedianTimePastByHeights(ctx context.Context, req *blockchain_api.GetMedianTimePastByHeightsRequest) (*blockchain_api.GetMedianTimePastByHeightsResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetMedianTimePastByHeights",
		tracing.WithParentStat(b.stats),
	)
	defer deferFn()

	maxHeights := b.maxMedianTimePastHeights()
	if len(req.Heights) > maxHeights {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][GetMedianTimePastByHeights] %d heights requested, maximum is %d", len(req.Heights), maxHeights))
	}

	// The count cap above bounds len(req.Heights), not the span the sparse
	// heights cover, and it is the span - min/max drive the store's header
	// range read and the dense mtpCache write - that costs. Heights =
	// {0, 920000} passes the count cap with two entries while still forcing
	// a whole-chain read, so bound the span with the same limit: it is the
	// batch size Client.GetMedianTimePastRange chunks into, so a legitimate
	// contiguous request from that caller never spans more than maxHeights-1.
	if len(req.Heights) > 0 {
		minHeight, maxHeight := req.Heights[0], req.Heights[0]
		for _, h := range req.Heights[1:] {
			if h < minHeight {
				minHeight = h
			}
			if h > maxHeight {
				maxHeight = h
			}
		}

		if maxHeight-minHeight >= uint32(maxHeights) {
			return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][GetMedianTimePastByHeights] heights span %d..%d exceeds the maximum of %d", minHeight, maxHeight, maxHeights))
		}
	}

	mtps, err := b.GetMedianTimePastForHeights(ctx, req.Heights)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &blockchain_api.GetMedianTimePastByHeightsResponse{
		MedianTimePast: mtps,
	}, nil
}

// GetBlocksByHeight retrieves full blocks within a specified height range.
// This method implements the gRPC service endpoint for fetching complete blocks
// between two heights in a single efficient operation. It delegates to the
// blockchain store's GetBlocksByHeight method and serializes the results
// for gRPC transmission.
//
// Parameters:
//   - ctx: Request context for timeout and cancellation
//   - req: GetBlocksByHeightRequest containing startHeight and endHeight
//
// Returns:
//   - GetBlocksByHeightResponse containing serialized full blocks
//   - error: Any error encountered during block retrieval
func (b *Blockchain) GetBlocksByHeight(ctx context.Context, req *blockchain_api.GetBlocksByHeightRequest) (*blockchain_api.GetBlocksByHeightResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetBlocksByHeight",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainGetBlocksByHeight),
	)
	defer deferFn()

	// Reject the reversed range explicitly rather than letting the store's
	// max(1, end-start+1) mask a uint32 underflow into a ~4 billion element
	// preallocation, and bound the window: this RPC is unauthenticated and
	// returns whole blocks.
	if req.EndHeight < req.StartHeight {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][GetBlocksByHeight] endHeight %d is below startHeight %d", req.EndHeight, req.StartHeight))
	}

	if maxRange := b.maxBlocksByHeightRange(); uint64(req.EndHeight)-uint64(req.StartHeight) >= uint64(maxRange) {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][GetBlocksByHeight] height range %d..%d exceeds the maximum of %d blocks", req.StartHeight, req.EndHeight, maxRange))
	}

	blocks, err := b.store.GetBlocksByHeight(ctx, req.StartHeight, req.EndHeight)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	blockBytes := make([][]byte, len(blocks))
	for i, block := range blocks {
		blockBytes[i], err = block.Bytes()
		if err != nil {
			return nil, errors.WrapGRPC(err)
		}
	}

	return &blockchain_api.GetBlocksByHeightResponse{
		Blocks: blockBytes,
	}, nil
}

func (b *Blockchain) FindBlocksContainingSubtree(ctx context.Context, req *blockchain_api.FindBlocksContainingSubtreeRequest) (*blockchain_api.FindBlocksContainingSubtreeResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "FindBlocksContainingSubtree",
		tracing.WithParentStat(b.stats),
	)
	defer deferFn()

	subtreeHash, err := chainhash.NewHash(req.SubtreeHash)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("invalid subtree hash"))
	}

	blocks, err := b.store.FindBlocksContainingSubtree(ctx, subtreeHash, req.MaxBlocks)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	blockBytes := make([][]byte, len(blocks))
	for i, block := range blocks {
		blockBytes[i], err = block.Bytes()
		if err != nil {
			return nil, errors.WrapGRPC(err)
		}
	}

	return &blockchain_api.FindBlocksContainingSubtreeResponse{
		Blocks: blockBytes,
	}, nil
}

// Subscribe handles subscription requests to blockchain notifications.
// This method establishes a persistent gRPC streaming connection that allows
// clients to receive real-time notifications about blockchain events. It serves
// as the primary mechanism for event-driven communication between the blockchain
// service and its consumers.
//
// The subscription system is essential for:
// - Real-time notification of new blocks added to the blockchain
// - Broadcasting blockchain reorganizations and invalidations
// - Distributing FSM state changes to monitoring and management systems
// - Coordinating mining operations and block processing workflows
// - Supporting event-driven architectures across Teranode components
//
// The method creates a long-lived streaming connection that remains active
// until one of the following occurs:
// - The client context is cancelled or times out
// - The client disconnects from the gRPC stream
// - The blockchain service is shutting down
// - An unrecoverable error occurs in the notification system
//
// Each subscriber is registered with the internal notification system and
// will receive all applicable notifications through the streaming connection.
// The subscription is managed asynchronously to ensure high throughput and
// prevent slow subscribers from impacting overall system performance.
//
// The source parameter from the request is used for:
// - Logging and debugging subscription lifecycle events
// - Identifying subscribers in monitoring and metrics systems
// - Troubleshooting notification delivery issues
//
// This method implements the gRPC server streaming pattern and blocks until
// the subscription ends, making it suitable for long-running connections.
//
// Parameters:
//   - req: SubscribeRequest containing the source identifier and subscription parameters
//   - sub: gRPC server stream for sending notifications to the client
//
// Returns:
//   - error: Any error encountered during subscription management or stream handling
func (b *Blockchain) Subscribe(req *blockchain_api.SubscribeRequest, sub blockchain_api.BlockchainAPI_SubscribeServer) error {
	// Subscribe is a stream, so the unary auth interceptor never runs on it and
	// req.Source is an arbitrary string from an unauthenticated caller. It is
	// logged, returned by GetSubscribers and used to identify the subscriber,
	// so sanitize it once here and use the result everywhere downstream.
	source := sanitizeSubscriberSource(req.Source)

	b.logger.Infof("[Blockchain] Subscribe called from source: %s", source)
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(sub.Context(), "Subscribe",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainSubscribe),
		tracing.WithDebugLogMessage(b.logger, "[Subscribe] called"),
	)
	defer deferFn()

	// Keep this subscription alive without endless loop - use a channel that blocks forever.
	s := subscriber{
		subscription: sub,
		done:         make(chan struct{}),
		source:       source,
		pending:      make(chan *blockchain_api.Notification, subscriberBufferSize),
	}

	b.logger.Infof("[Blockchain] Sending new subscription to handler for source: %s", source)
	b.newSubscriptions <- s

	b.subscribersMu.RLock()
	noOfSubscribers := len(b.subscribers)
	b.subscribersMu.RUnlock()
	b.logger.Infof("[Blockchain] New Subscription received from %s (Total=%d).", source, noOfSubscribers)

	for {
		select {
		case <-ctx.Done():
			// Client disconnected - clean up subscriber from map.
			// Must pass the same subscriber value (including pending) so the map
			// key matches the entry added in the newSubscriptions case.
			b.logger.Infof("[Blockchain] GRPC client disconnected: %s", source)
			select {
			case b.deadSubscriptions <- s:
			case <-b.AppCtx.Done():
				// Server is shutting down, startSubscriptions already cleaned up
			}
			return nil
		case <-s.done:
			// Subscription ended (drained and cleaned up by startSubscriptions).
			return nil
		}
	}
}

// GetSubscribers returns the list of currently active subscriber source strings.
func (b *Blockchain) GetSubscribers(_ context.Context, _ *emptypb.Empty) (*blockchain_api.GetSubscribersResponse, error) {
	b.subscribersMu.RLock()
	defer b.subscribersMu.RUnlock()

	sources := make([]string, 0, len(b.subscribers))
	for sub := range b.subscribers {
		sources = append(sources, sub.source)
	}
	return &blockchain_api.GetSubscribersResponse{Sources: sources}, nil
}

// GetState retrieves a value from the blockchain state storage by its key.
// This method provides access to arbitrary state data stored in the blockchain
// service's persistent state storage system. The state storage is used for
// maintaining operational data, configuration values, and other persistent
// information that needs to survive service restarts.
//
// The blockchain state storage is essential for:
// - Storing service configuration and operational parameters
// - Maintaining persistent counters and metrics
// - Caching frequently accessed blockchain data
// - Storing temporary operational state during processing
// - Supporting stateful operations across service restarts
// - Coordinating state between distributed blockchain components
//
// The method performs a direct lookup in the underlying state storage using
// the provided key. Keys are treated as opaque strings, allowing flexible
// data organization and naming schemes by calling services.
//
// Common use cases include:
// - Retrieving service configuration values
// - Accessing cached blockchain metadata
// - Reading operational counters and statistics
// - Fetching temporary processing state
// - Coordinating distributed processing state
//
// The method communicates with the blockchain store via the state storage
// interface to retrieve the requested data.
//
// Parameters:
//   - ctx: Context for the operation with timeout and cancellation support
//   - req: GetStateRequest containing the key for the data to retrieve
//
// Returns:
//   - *blockchain_api.StateResponse: Response containing the retrieved data
//   - error: Any error encountered during state retrieval
func (b *Blockchain) GetState(ctx context.Context, req *blockchain_api.GetStateRequest) (*blockchain_api.StateResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetState",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainGetState),
		tracing.WithDebugLogMessage(b.logger, "[GetState] called"),
	)
	defer deferFn()

	data, err := b.store.GetState(ctx, req.Key)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &blockchain_api.StateResponse{
		Data: data,
	}, nil
}

// SetState stores a value in the blockchain state storage with the specified key.
// This method provides the ability to store arbitrary state data in the blockchain
// service's persistent state storage system. The state storage persists across
// service restarts and is used for maintaining operational data, configuration
// values, and other persistent information.
//
// The blockchain state storage is essential for:
// - Storing service configuration and operational parameters
// - Maintaining persistent counters and metrics
// - Caching frequently accessed blockchain data for performance
// - Storing temporary operational state during processing
// - Supporting stateful operations across service restarts
// - Coordinating distributed processing state
//
// The method performs a direct write to the underlying state storage using
// the provided key-value pair. Keys are treated as opaque strings, allowing
// flexible data organization and naming schemes by calling services. The data
// is stored as binary data and can represent any serialized format.
//
// Common use cases include:
// - Storing service configuration values
// - Caching blockchain metadata for performance
// - Maintaining operational counters and statistics
// - Persisting temporary processing state
// - Coordinating distributed processing state
//
// The method communicates with the blockchain store via the state storage
// interface to persist the provided data.
//
// Parameters:
//   - ctx: Context for the operation with timeout and cancellation support
//   - req: SetStateRequest containing the key and data to store
//
// Returns:
//   - *emptypb.Empty: Empty response on successful storage
//   - error: Any error encountered during state storage
func (b *Blockchain) SetState(ctx context.Context, req *blockchain_api.SetStateRequest) (*emptypb.Empty, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "SetState",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainSetState),
		tracing.WithDebugLogMessage(b.logger, "[SetState] called with state %s", req.Key),
	)
	defer deferFn()

	err := b.store.SetState(ctx, req.Key, req.Data)
	if err != nil {
		return nil, err
	}

	return &emptypb.Empty{}, nil
}

// GetBlockHeaderIDs retrieves block header IDs starting from a specific hash.
// This method fetches a sequence of lightweight block header identifiers (uint32 IDs)
// from the blockchain service, beginning with the block identified by the provided
// hash and continuing for the requested number of headers. These IDs provide an
// efficient way to reference blocks without transmitting full header data.
//
// Block header IDs are essential for:
// - Efficient block referencing in distributed systems
// - Lightweight blockchain synchronization operations
// - Indexing and caching systems that need compact block references
// - Performance optimization in block processing pipelines
// - Reducing network traffic in blockchain communication protocols
//
// The method returns internal blockchain store identifiers that are:
// - Unique within the blockchain service instance
// - Compact (32-bit integers) for efficient storage and transmission
// - Suitable for use in indexing and caching operations
// - Compatible with other blockchain service operations that accept IDs
//
// The returned IDs maintain the sequential order of blocks in the blockchain,
// starting from the specified hash and continuing in chain order. This makes
// them suitable for range operations and sequential processing.
//
// Common use cases include:
// - Building efficient block indexes for fast lookups
// - Implementing lightweight synchronization protocols
// - Caching block references in memory-constrained environments
// - Optimizing network communication between blockchain components
//
// The method communicates with the blockchain store to retrieve the header
// IDs from the underlying storage system.
//
// Parameters:
//   - ctx: Context for the operation with timeout and cancellation support
//   - request: GetBlockHeadersRequest containing the starting hash and number of headers
//
// Returns:
//   - *blockchain_api.GetBlockHeaderIDsResponse: Response containing the array of header IDs
//   - error: Any error encountered during header ID retrieval
func (b *Blockchain) GetBlockHeaderIDs(ctx context.Context, request *blockchain_api.GetBlockHeadersRequest) (*blockchain_api.GetBlockHeaderIDsResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetBlockHeaderIDs",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainGetBlockHeaderIDs),
		tracing.WithDebugLogMessage(b.logger, "[GetBlockHeaderIDs] called with start hash %x", request.StartHash),
	)
	defer deferFn()

	startHash, err := chainhash.NewHash(request.StartHash)
	if err != nil {
		return nil, err
	}

	// Block assembly needs all IDs during startup and Reset, regardless of the
	// full-header response cap. IDs cost four bytes each; the available ancestry
	// bounds the result, and the store caps preallocation and retained cache bytes.

	ids, err := b.store.GetBlockHeaderIDs(ctx, startHash, request.NumberOfHeaders)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &blockchain_api.GetBlockHeaderIDsResponse{
		Ids: ids,
	}, nil
}

// InvalidateBlock marks a block as invalid in the blockchain.
// This method permanently marks a specific block as invalid in the blockchain
// store, effectively removing it from the valid chain and triggering any
// necessary blockchain reorganization processes. This is a critical operation
// used for handling consensus failures and blockchain integrity issues.
//
// Block invalidation is essential for:
// - Handling consensus rule violations discovered after block acceptance
// - Responding to network-wide block rejections and reorganizations
// - Managing blockchain forks and chain selection decisions
// - Correcting blocks that fail post-acceptance validation checks
// - Supporting manual intervention in blockchain integrity issues
//
// When a block is invalidated, the following occurs:
// - The block is marked as invalid in the blockchain store
// - Any dependent blocks may also be invalidated (chain reorganization)
// - The blockchain may switch to an alternative valid chain
// - Notifications are sent to subscribers about the invalidation
// - Mining and processing operations are updated to reflect the change
//
// This operation is irreversible through normal blockchain operations and
// should only be used when there is clear evidence of block invalidity.
// The invalidation process ensures blockchain consistency and consensus
// compliance across the network.
//
// Common scenarios for block invalidation include:
// - Discovery of consensus rule violations after acceptance
// - Network-wide rejection of previously accepted blocks
// - Resolution of blockchain forks in favor of alternative chains
// - Manual intervention for blockchain integrity issues
//
// The method communicates with the blockchain store to perform the
// invalidation and triggers any necessary reorganization processes.
//
// Parameters:
//   - ctx: Context for the operation with timeout and cancellation support
//   - request: InvalidateBlockRequest containing the hash of the block to invalidate
//
// Returns:
//   - *emptypb.Empty: Empty response on successful invalidation
//   - error: Any error encountered during the invalidation process
func (b *Blockchain) InvalidateBlock(ctx context.Context, request *blockchain_api.InvalidateBlockRequest) (*blockchain_api.InvalidateBlockResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "InvalidateBlock",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainInvalidateBlock),
		tracing.WithDebugLogMessage(b.logger, "[InvalidateBlock] called with hash %s", util.ReverseAndHexEncodeSlice(request.BlockHash)),
	)
	defer deferFn()

	blockHash, err := chainhash.NewHash(request.BlockHash)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewBlockInvalidError("[Blockchain][InvalidateBlock] request's hash is not valid", err))
	}

	// Refuse to invalidate the genesis block. The store's recursive CTE would flip the
	// whole chain invalid in one statement and it could not be undone via reconsiderblock.
	// Guarded in the store too (defense in depth); reject early here with a clear error.
	if b.settings != nil && b.settings.ChainCfgParams != nil && blockHash.IsEqual(b.settings.ChainCfgParams.GenesisHash) {
		return nil, errors.WrapGRPC(errors.NewBlockInvalidError("[Blockchain][InvalidateBlock] cannot invalidate the genesis block"))
	}

	// invalidate block will also invalidate all child blocks
	invalidatedHashes, err := b.store.InvalidateBlock(ctx, blockHash)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	// Log successful invalidation with count
	if len(invalidatedHashes) > 1 {
		b.logger.Infof("[InvalidateBlock] Invalidated block %s and %d child blocks", blockHash.String(), len(invalidatedHashes)-1)
	} else {
		b.logger.Infof("[InvalidateBlock] Invalidated block %s", blockHash.String())
	}

	invalidatedHashBytes := make([][]byte, len(invalidatedHashes))

	for i, hash := range invalidatedHashes {
		invalidatedHashBytes[i] = hash.CloneBytes()
	}

	// Clear any cached difficulty that may depend on the previous best tip
	b.difficulty.ResetCache()

	// Reorg-style invalidation: MTP for heights at and above the invalidated block
	// is no longer authoritative. Truncate from that height so ancestors below it
	// remain cached. Fall back to a full reset if the header lookup fails — that
	// is the safe behaviour and should not happen under normal operation.
	if _, invalidateMeta, lookupErr := b.store.GetBlockHeader(ctx, blockHash); lookupErr == nil {
		b.mtpCache.truncate(invalidateMeta.Height)
	} else {
		b.logger.Debugf("[InvalidateBlock] could not look up height for %s to truncate MTP cache, resetting: %v", blockHash, lookupErr)
		b.mtpCache.reset()
	}

	// send notification about the block being invalidated, this will trigger all listeners to reconsider best block
	if _, err = b.SendNotification(ctx, &blockchain_api.Notification{
		Type: model.NotificationType_Block,
		Hash: blockHash.CloneBytes(),
	}); err != nil {
		b.logger.Errorf("[Blockchain] Error sending notification for best block %s: %v", blockHash, err)
	}

	// send BlockMinedUnset notification to trigger immediate processing by BlockValidation
	// This ensures transaction status is updated immediately for invalidated blocks
	// instead of waiting for the periodic job (which runs every 1 minute in production)
	if _, err = b.SendNotification(ctx, &blockchain_api.Notification{
		Type: model.NotificationType_BlockMinedUnset,
		Hash: blockHash.CloneBytes(),
	}); err != nil {
		b.logger.Errorf("[Blockchain] Error sending BlockMinedUnset notification for %s: %v", blockHash, err)
	}

	return &blockchain_api.InvalidateBlockResponse{
		InvalidatedBlocks: invalidatedHashBytes,
	}, nil
}

// RevalidateBlock restores a previously invalidated block.
// This method reverses a previous block invalidation, marking a previously
// invalid block as valid again in the blockchain store. This operation is
// used to correct erroneous invalidations or restore blocks that were
// temporarily invalidated during blockchain reorganization processes.
//
// Block revalidation is essential for:
// - Correcting mistaken block invalidations
// - Restoring blocks after resolving temporary consensus issues
// - Managing blockchain reorganizations and fork resolutions
// - Supporting manual intervention in blockchain integrity recovery
// - Handling network-wide consensus corrections
//
// When a block is revalidated, the following occurs:
// - The block's invalid status is removed from the blockchain store
// - The block becomes eligible for inclusion in the valid chain again
// - Dependent blocks may also be revalidated if appropriate
// - The blockchain may reorganize to include the restored block
// - Notifications are sent to subscribers about the revalidation
//
// This operation should be used carefully and only when there is clear
// evidence that the previous invalidation was incorrect or no longer
// applicable. The revalidation process ensures that blockchain integrity
// is maintained while allowing for correction of previous decisions.
//
// Common scenarios for block revalidation include:
// - Correction of erroneous invalidations
// - Resolution of temporary network consensus issues
// - Recovery from blockchain fork resolution errors
// - Manual intervention for blockchain integrity restoration
//
// The method communicates with the blockchain store to perform the
// revalidation and may trigger blockchain reorganization processes.
//
// Parameters:
//   - ctx: Context for the operation with timeout and cancellation support
//   - request: RevalidateBlockRequest containing the hash of the block to revalidate
//
// Returns:
//   - *emptypb.Empty: Empty response on successful revalidation
//   - error: Any error encountered during the revalidation process
func (b *Blockchain) RevalidateBlock(ctx context.Context, request *blockchain_api.RevalidateBlockRequest) (*emptypb.Empty, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "RevalidateBlock",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainRevalidateBlock),
		tracing.WithDebugLogMessage(b.logger, "[RevalidateBlock] called with hash %x", request.BlockHash),
	)
	defer deferFn()

	blockHash, err := chainhash.NewHash(request.BlockHash)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewBlockInvalidError("[Blockchain][RevalidateBlock] request's hash is not valid", err))
	}

	// revalidate block will NOT revalidate child blocks - they need to be revalidated manually if needed
	err = b.store.RevalidateBlock(ctx, blockHash)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	block, _, err := b.store.GetBlock(ctx, blockHash)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	if err = b.sendKafkaBlockFinalNotification(block); err != nil {
		b.logger.Errorf("[AddBlock] error sending Kafka notification for new block %s: %v", block.Hash(), err)
	}

	// send notification about the revalidated block
	if _, err = b.SendNotification(ctx, &blockchain_api.Notification{
		Type: model.NotificationType_Block,
		Hash: blockHash.CloneBytes(),
	}); err != nil {
		b.logger.Errorf("[Blockchain] Error sending notification for revalidated block %s: %v", blockHash, err)
	}

	// Clear any cached difficulty that may depend on the previous best tip
	b.difficulty.ResetCache()

	// Revalidation can change which block is considered canonical at heights from
	// the revalidated block forward. Truncate from that height so ancestors below
	// it remain cached. Fall back to a full reset if the header lookup fails.
	if _, revalidateMeta, lookupErr := b.store.GetBlockHeader(ctx, blockHash); lookupErr == nil {
		b.mtpCache.truncate(revalidateMeta.Height)
	} else {
		b.logger.Debugf("[RevalidateBlock] could not look up height for %s to truncate MTP cache, resetting: %v", blockHash, lookupErr)
		b.mtpCache.reset()
	}

	return &emptypb.Empty{}, nil
}

// SendNotification broadcasts a notification to all subscribers.
// This method provides a mechanism for broadcasting blockchain events and
// notifications to all active subscribers in the notification system. It
// serves as the central hub for distributing real-time blockchain events
// across the Teranode system.
//
// The notification system is essential for:
// - Broadcasting new block arrivals to interested services
// - Notifying about blockchain reorganizations and invalidations
// - Distributing FSM state changes to monitoring and management systems
// - Coordinating mining operations and block processing workflows
// - Supporting event-driven architectures across Teranode components
//
// The method accepts various notification types including:
// - Block notifications for new blocks added to the chain
// - FSM state transition notifications
// - Mining status updates and confirmations
// - Block invalidation and revalidation events
// - Custom application-specific notifications
//
// The notification is queued in the internal notification channel and
// processed asynchronously by the subscription management system. This
// applies backpressure when the queue fills, until space is available or the
// caller cancels. Only replaceable PING notifications may be dropped.
//
// All active subscribers will receive the notification through their
// respective subscription channels, enabling real-time event processing
// across the blockchain service ecosystem.
//
// Parameters:
//   - ctx: Context for the operation with timeout and cancellation support
//   - req: Notification containing the event type, data, and metadata
//
// Returns:
//   - *emptypb.Empty: Empty response indicating successful notification queuing
//   - error: Any error encountered during notification processing
func (b *Blockchain) SendNotification(ctx context.Context, req *blockchain_api.Notification) (*emptypb.Empty, error) {
	if req == nil {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][SendNotification] request is nil"))
	}

	if _, ok := model.NotificationType_name[int32(req.GetType())]; !ok {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][SendNotification] unrecognized notification type %d", req.GetType()))
	}

	// PING (heartbeat) notifications carry no hash; every other type must
	// reference a real block/subtree hash.
	if req.GetType() == model.NotificationType_PING {
		if len(req.GetHash()) != 0 {
			return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][SendNotification] PING notification must not carry a hash"))
		}
	} else if len(req.GetHash()) != chainhash.HashSize {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][SendNotification] hash must be %d bytes, got %d", chainhash.HashSize, len(req.GetHash())))
	}

	// base_URL and metadata are fanned out to every subscriber and re-marshaled
	// per subscriber, so one oversized payload costs N times its own size. The
	// gRPC receive limit is a gigabyte, which is no bound at all here.
	if len(req.GetBase_URL()) > maxNotificationBaseURLLen {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][SendNotification] base_URL must be at most %d bytes, got %d", maxNotificationBaseURLLen, len(req.GetBase_URL()))) // urlsafe: an int byte limit and a length, no URL value
	}

	if md := req.GetMetadata().GetMetadata(); len(md) > 0 {
		if len(md) > maxNotificationMetadataEntries {
			return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][SendNotification] metadata must have at most %d entries, got %d", maxNotificationMetadataEntries, len(md)))
		}

		for k, v := range md {
			if len(k) > maxNotificationMetadataFieldLen || len(v) > maxNotificationMetadataFieldLen {
				return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][SendNotification] metadata keys and values must be at most %d bytes", maxNotificationMetadataFieldLen))
			}
		}
	}

	_, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "SendNotification",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainSendNotification),
		tracing.WithDebugLogMessage(b.logger, "[SendNotification] called for %s notification type %s", util.ReverseAndHexEncodeSlice(req.Hash), req.Type.String()),
	)
	defer deferFn()

	// Heartbeats are replaceable. Delivery-critical events retain backpressure:
	// success means the event entered the queue, never that it was discarded.
	if req.Type == model.NotificationType_PING {
		select {
		case b.notifications <- req:
		default:
			prometheusBlockchainNotificationsDropped.WithLabelValues(req.Type.String()).Inc()
			b.logger.Warnf("[Blockchain][SendNotification] Notifications channel full, dropping PING notification")
		}
	} else {
		var shutdown <-chan struct{}
		if b.AppCtx != nil {
			shutdown = b.AppCtx.Done()
		}
		select {
		case b.notifications <- req:
		case <-shutdown:
			return nil, status.FromContextError(b.AppCtx.Err()).Err()
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}

	return &emptypb.Empty{}, nil
}

// GetBlockIsMined checks if a block has been mined in the blockchain.
func (b *Blockchain) GetBlockIsMined(ctx context.Context, req *blockchain_api.GetBlockIsMinedRequest) (*blockchain_api.GetBlockIsMinedResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetBlockIsMined",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainGetBlockIsMined),
		tracing.WithDebugLogMessage(b.logger, "[GetBlockIsMined] called with hash %x", req.BlockHash),
	)
	defer deferFn()

	blockHash, err := chainhash.NewHash(req.BlockHash)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][GetBlockIsMined] hash must be %d bytes, got %d", chainhash.HashSize, len(req.BlockHash)))
	}

	isMined, err := b.store.GetBlockIsMined(ctx, blockHash)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &blockchain_api.GetBlockIsMinedResponse{
		IsMined: isMined,
	}, nil
}

// SetBlockMinedSet marks a block as mined in the blockchain.
func (b *Blockchain) SetBlockMinedSet(ctx context.Context, req *blockchain_api.SetBlockMinedSetRequest) (*emptypb.Empty, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "SetBlockMinedSet",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainSetBlockMinedSet),
		tracing.WithDebugLogMessage(b.logger, "[SetBlockMinedSet] called with hash %x", req.BlockHash),
	)
	defer deferFn()

	blockHash, err := chainhash.NewHash(req.BlockHash)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][SetBlockMinedSet] hash must be %d bytes, got %d", chainhash.HashSize, len(req.BlockHash)))
	}

	// An absent generation comes from a blockvalidation that predates it; keep the
	// unconditional write it relied on rather than refuse every call during a rolling upgrade.
	err = b.store.SetBlockMinedSet(ctx, blockHash, req.MinedSetGeneration)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &emptypb.Empty{}, nil
}

// ClearBlockMinedSet resets the mined_set flag to false for a block.
func (b *Blockchain) ClearBlockMinedSet(ctx context.Context, req *blockchain_api.ClearBlockMinedSetRequest) (*emptypb.Empty, error) {
	blockHash, err := chainhash.NewHash(req.BlockHash)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][ClearBlockMinedSet] hash must be %d bytes, got %d", chainhash.HashSize, len(req.BlockHash)))
	}

	err = b.store.ClearBlockMinedSet(ctx, blockHash)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &emptypb.Empty{}, nil
}

// GetBlocksMinedNotSet retrieves blocks that haven't been marked as mined.
func (b *Blockchain) GetBlocksMinedNotSet(ctx context.Context, _ *emptypb.Empty) (*blockchain_api.GetBlocksMinedNotSetResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetBlocksMinedNotSet",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainGetBlocksMinedNotSet),
		tracing.WithDebugLogMessage(b.logger, "[GetBlocksMinedNotSet] called"),
	)
	defer deferFn()

	blocks, err := b.store.GetBlocksMinedNotSet(ctx)
	if err != nil {
		return nil, err
	}

	blockBytes := make([][]byte, len(blocks))
	for i, block := range blocks {
		blockBytes[i], err = block.Bytes()
		if err != nil {
			return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][GetBlocksMinedNotSet] request's hash is not valid", err))
		}
	}

	return &blockchain_api.GetBlocksMinedNotSetResponse{
		BlockBytes: blockBytes,
	}, nil
}

// SetBlockPersistedAt marks a block as persisted in blob storage.
func (b *Blockchain) SetBlockPersistedAt(ctx context.Context, req *blockchain_api.SetBlockPersistedAtRequest) (*emptypb.Empty, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "SetBlockPersistedAt",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainSetBlockPersistedAt),
		tracing.WithDebugLogMessage(b.logger, "[SetBlockPersistedAt] called with hash %x", req.BlockHash),
	)
	defer deferFn()

	blockHash, err := chainhash.NewHash(req.BlockHash)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][SetBlockPersistedAt] hash must be %d bytes, got %d", chainhash.HashSize, len(req.BlockHash)))
	}

	err = b.store.SetBlockPersistedAt(ctx, blockHash)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &emptypb.Empty{}, nil
}

// GetBlocksNotPersisted retrieves blocks that haven't been persisted to blob storage yet.
func (b *Blockchain) GetBlocksNotPersisted(ctx context.Context, req *blockchain_api.GetBlocksNotPersistedRequest) (*blockchain_api.GetBlocksNotPersistedResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetBlocksNotPersisted",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainGetBlocksNotPersisted),
		tracing.WithDebugLogMessage(b.logger, "[GetBlocksNotPersisted] called with limit %d", req.Limit),
	)
	defer deferFn()

	blocks, err := b.store.GetBlocksNotPersisted(ctx, int(req.Limit))
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	blockBytes := make([][]byte, len(blocks))
	for i, block := range blocks {
		blockBytes[i], err = block.Bytes()
		if err != nil {
			return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][GetBlocksNotPersisted] failed to serialize block", err))
		}
	}

	return &blockchain_api.GetBlocksNotPersistedResponse{
		BlockBytes: blockBytes,
	}, nil
}

// SetBlockSubtreesSet marks a block's subtrees as set in the blockchain.
func (b *Blockchain) SetBlockSubtreesSet(ctx context.Context, req *blockchain_api.SetBlockSubtreesSetRequest) (*emptypb.Empty, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "SetBlockSubtreesSet",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainSetBlockSubtreesSet),
		tracing.WithDebugLogMessage(b.logger, "[SetBlockSubtreesSet] called with hash %x", req.BlockHash),
	)
	defer deferFn()

	blockHash, err := chainhash.NewHash(req.BlockHash)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][SetBlockSubtreesSet] hash must be %d bytes, got %d", chainhash.HashSize, len(req.BlockHash)))
	}

	err = b.store.SetBlockSubtreesSet(ctx, blockHash)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	_, _ = b.SendNotification(ctx, &blockchain_api.Notification{
		Type: model.NotificationType_BlockSubtreesSet,
		Hash: blockHash.CloneBytes(),
	})

	return &emptypb.Empty{}, nil
}

// GetBlocksSubtreesNotSet retrieves blocks whose subtrees haven't been set.
func (b *Blockchain) GetBlocksSubtreesNotSet(ctx context.Context, _ *emptypb.Empty) (*blockchain_api.GetBlocksSubtreesNotSetResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetBlocksSubtreesNotSet",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainGetBlocksSubtreesNotSet),
		tracing.WithDebugLogMessage(b.logger, "[GetBlocksSubtreesNotSet] called"),
	)
	defer deferFn()

	blocks, err := b.store.GetBlocksSubtreesNotSet(ctx)
	if err != nil {
		return nil, err
	}

	blockBytes := make([][]byte, len(blocks))
	for i, block := range blocks {
		blockBytes[i], err = block.Bytes()
		if err != nil {
			return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][GetBlocksSubtreesNotSet] request's hash is not valid", err))
		}
	}

	return &blockchain_api.GetBlocksSubtreesNotSetResponse{
		BlockBytes: blockBytes,
	}, nil
}

// FSM related endpoints

// GetFSMCurrentState retrieves the current state of the finite state machine.
// This method provides access to the blockchain service's operational state,
// which is managed by a finite state machine (FSM) that coordinates the
// service's lifecycle and processing modes. The FSM is central to the
// blockchain service's operational coordination and state management.
//
// The FSM manages critical blockchain service states such as:
// - IDLE: Service is idle and ready for operations
// - RUNNING: Service is actively processing blocks and transactions
// - SYNCING: Service is synchronizing with the network
// - CATCHING_BLOCKS: Service is catching up on missing blocks
// - STOPPING: Service is gracefully shutting down
// - ERROR: Service has encountered an error condition
//
// The current state information is essential for:
// - Coordinating operations between blockchain components
// - Monitoring service health and operational status
// - Implementing proper shutdown and startup sequences
// - Debugging service state transitions and issues
// - Ensuring proper service coordination in distributed systems
// - Supporting automated operational workflows and monitoring
//
// The method returns the authoritative current state directly from the
// finite state machine instance, providing real-time operational status
// information that can be used by monitoring systems, other services,
// and operational tools.
//
// This is the server-side implementation that provides the authoritative
// FSM state, complementing the client-side caching mechanisms for
// performance optimization.
//
// Parameters:
//   - ctx: Context for the operation (unused but required for gRPC interface)
//   - _: Empty request parameter (unused but required for gRPC interface)
//
// Returns:
//   - *blockchain_api.GetFSMStateResponse: Response containing the current FSM state
//   - error: Any error encountered during state retrieval (typically nil)
func (b *Blockchain) GetFSMCurrentState(_ context.Context, _ *emptypb.Empty) (*blockchain_api.GetFSMStateResponse, error) {
	startTime := time.Now()
	defer func() {
		prometheusBlockchainGetFSMCurrentState.Observe(float64(time.Since(startTime).Microseconds()) / 1_000_000)
	}()

	var state string

	if b.finiteStateMachine == nil {
		return nil, errors.WrapGRPC(errors.NewStateInitializationError("FSM is not initialized"))
	}

	// Get the current state of the FSM
	actualState := b.finiteStateMachine.Current()

	// If subscription manager is not ready, always return IDLE regardless of actual FSM state
	// This prevents services from proceeding until the blockchain service is fully operational
	if !b.subscriptionManagerReady.Load() {
		b.logger.Debugf("[Blockchain] GetFSMCurrentState: Subscription manager not ready, returning IDLE (actual state: %s)", actualState)
		state = blockchain_api.FSMStateType_IDLE.String()
	} else {
		state = actualState
	}

	// Convert the string state to FSMStateType using the map
	enumState, ok := blockchain_api.FSMStateType_value[state]
	if !ok {
		// Handle the case where the state is not found in the map
		return nil, errors.WrapGRPC(errors.NewProcessingError("invalid state: %s", state))
	}

	return &blockchain_api.GetFSMStateResponse{
		State: blockchain_api.FSMStateType(enumState),
	}, nil
}

// WaitUntilFSMTransitionFromIdleState waits for the FSM to transition from the IDLE state.
func (b *Blockchain) WaitUntilFSMTransitionFromIdleState(ctx context.Context, _ *emptypb.Empty) (*emptypb.Empty, error) {
	// Wait until:
	// 1. FSM is initialized and not in IDLE state
	// 2. Subscription manager is ready to handle subscriptions
	// This ensures services don't proceed until the blockchain service is fully operational
	for b.finiteStateMachine.Current() == "" ||
		b.finiteStateMachine.Current() == blockchain_api.FSMStateType_IDLE.String() ||
		!b.subscriptionManagerReady.Load() {

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
		}

		actualState := b.finiteStateMachine.Current()
		subscriptionReady := b.subscriptionManagerReady.Load()
		b.logger.Debugf("Waiting for full readiness - FSM state: %v, Subscription ready: %v", actualState, subscriptionReady)
		time.Sleep(1 * time.Second) // Wait and check again in 1 second
	}

	b.logger.Infof("[Blockchain] Service is now fully ready - FSM: %v, Subscriptions: ready", b.finiteStateMachine.Current())
	return &emptypb.Empty{}, nil
}

// IsFullyReady checks if the blockchain service is fully operational.
// This includes both FSM being in a non-IDLE state and subscription infrastructure being ready.
// Services should use this method to determine if they can safely proceed with blockchain operations.
func (b *Blockchain) IsFullyReady(ctx context.Context) (bool, error) {
	if b.finiteStateMachine == nil {
		return false, nil
	}

	actualState := b.finiteStateMachine.Current()
	subscriptionReady := b.subscriptionManagerReady.Load()

	// Service is fully ready if:
	// 1. FSM is initialized and not in IDLE state
	// 2. Subscription manager is ready
	isReady := actualState != "" &&
		actualState != blockchain_api.FSMStateType_IDLE.String() &&
		subscriptionReady

	b.logger.Debugf("[Blockchain] IsFullyReady check - FSM: %v, Subscription ready: %v, Result: %v", actualState, subscriptionReady, isReady)
	return isReady, nil
}

// SendFSMEvent sends an event to the finite state machine and returns the state
// reached by an accepted, persisted transition. On a persistence error, memory
// remains in its prior state and no success notification is sent. The database
// may nevertheless have committed before returning an error. Retry the failed
// event or use a convenience RPC to reconcile its target before relying on
// state across a restart.
func (b *Blockchain) SendFSMEvent(ctx context.Context, eventReq *blockchain_api.SendFSMEventRequest) (*blockchain_api.GetFSMStateResponse, error) {
	// Serialise FSM transitions. SendFSMEvent performs a read-modify-write across
	// the FSM (prior-state checks -> Event -> stateChangeTimestamp update) that
	// must be atomic; concurrent callers (e.g. Run and CatchUpBlocks arriving as
	// separate gRPC requests) would otherwise race on stateChangeTimestamp and
	// interleave transitions. The callbacks persist and notify without re-entering
	// SendFSMEvent, so holding this lock does not cause recursive locking.
	b.fsmMu.Lock()
	defer b.fsmMu.Unlock()
	return b.sendFSMEventLocked(ctx, eventReq)
}

// sendFSMEventLocked requires fsmMu to be held.
func (b *Blockchain) sendFSMEventLocked(ctx context.Context, eventReq *blockchain_api.SendFSMEventRequest) (*blockchain_api.GetFSMStateResponse, error) {
	b.logger.Infof("[Blockchain Server] Received FSM event req: %v, will send event to the FSM", eventReq)

	priorState := b.finiteStateMachine.Current()

	// Refuse a valid transition to RUNNING while the local chain tip is still below
	// the network's highest hard-coded checkpoint. Pre-checkpoint heights are
	// guaranteed to be deep history, so a
	// node sitting below them is mid-IBD even if a catchup worker thinks it
	// has finished its current chunk. Going to RUNNING in that state lets the
	// mempool/validator operate under pre-Genesis output rules and the legacy
	// service relay tx invs that post-Genesis peers ban on sight
	// (`bad-txns-vout-p2sh BAN THRESHOLD EXCEEDED`).
	//
	// The rule applies to every RUN, whatever the source state. It used to exempt
	// IDLE -> RUNNING as an operator override, on the reasoning that a fresh node
	// boots into CATCHINGBLOCKS (see Init) and so could never take the exempt
	// path. That reasoning makes a safety property depend on a boot default, and
	// the default has already changed once. It is also not exhaustive: a store
	// persisted in IDLE before the default changed, or a node stopped from
	// RUNNING to IDLE and then overtaken by a checkpoint bump in go-chaincfg,
	// both reach the exempt path with a tip below the checkpoint. The property
	// belongs in this gate rather than in the choice of boot state.
	//
	// Rejecting from IDLE preserves the operator's choice to remain parked or to
	// enter CATCHINGBLOCKS explicitly. It also keeps the RUN API truthful: a nil
	// error means the FSM reached RUNNING.
	//
	// Check Can before consulting the store. Direct SendFSMEvent callers can send
	// RUN from RUNNING even though the convenience Run RPC short-circuits it; an
	// invalid transition should return the FSM error without an unrelated store
	// read or checkpoint error.
	if eventReq.Event == blockchain_api.FSMEventType_RUN &&
		b.finiteStateMachine.Can(eventReq.Event.String()) {
		if err := b.guardRunBelowHighestCheckpoint(ctx); err != nil {
			b.logger.Warnf("[Blockchain Server] RUN refused: %s", err.Error())
			return nil, errors.WrapGRPC(err)
		}
	}

	// Once admitted, complete the local transition even if the RPC is cancelled.
	// looplab/fsm v1.0.2 leaves a pending transition behind when its context is
	// cancelled during Event, rejecting every subsequent event until restart.
	transitionCtx := context.WithoutCancel(ctx)
	err := b.finiteStateMachine.Event(transitionCtx, eventReq.Event.String())
	if err != nil {
		b.logger.Debugf("[Blockchain Server] Error sending event to FSM; in-memory state has not changed; a failed store write may have committed.")
		switch eventErr := err.(type) {
		case fsm.InTransitionError:
			return nil, errors.WrapGRPC(errors.NewStateError("[Blockchain Server] FSM event %s rejected: pending transition has not retired; restart required", eventReq.Event.String(), err))
		case fsm.InvalidEventError, fsm.NoTransitionError:
			return nil, errors.WrapGRPC(errors.NewStateError("[Blockchain Server] FSM event %s rejected in state %s", eventReq.Event.String(), priorState, err))
		case fsm.CanceledError:
			// looplab's cancellation wrapper does not unwrap its cause. Preserve
			// the storage error and its gRPC details for the caller.
			if eventErr.Err != nil {
				err = eventErr.Err
			}
			return nil, errors.WrapGRPC(err)
		default:
			return nil, errors.WrapGRPC(err)
		}
	}

	state := b.finiteStateMachine.Current()

	resp := &blockchain_api.GetFSMStateResponse{
		State: blockchain_api.FSMStateType(blockchain_api.FSMStateType_value[state]),
	}

	b.logger.Infof("[Blockchain Server] FSM current state: %v, response: %v", b.finiteStateMachine.Current(), resp)

	// For test purposes, we want to ensure that the state changes cannot happen too fast
	// This is to ensure that the state change is captured in the test
	duration := time.Since(b.stateChangeTimestamp)
	if duration < b.settings.BlockChain.FSMStateChangeDelay {
		b.logger.Warnf("[Blockchain Server] State transition too fast for tests. From %v to %v. Sleeping for %v before returning the response (should only happen in tests)", priorState, state, b.settings.BlockChain.FSMStateChangeDelay-duration)
		time.Sleep(b.settings.BlockChain.FSMStateChangeDelay - duration)
	}

	b.stateChangeTimestamp = time.Now()

	return resp, nil
}

// fsmStoreContext bounds store operations performed while fsmMu is held.
// Non-positive configuration falls back to the default database timeout.
func (b *Blockchain) fsmStoreContext(ctx context.Context) (context.Context, context.CancelFunc) {
	timeout := time.Duration(b.settings.BlockChain.StoreDBTimeoutMillis) * time.Millisecond
	if timeout <= 0 {
		timeout = time.Duration(settings.DefaultBlockchainStoreDBTimeoutMillis) * time.Millisecond
	}
	return context.WithTimeout(ctx, timeout)
}

// guardRunBelowHighestCheckpoint blocks the RUN transition when the local
// chain tip has not yet reached the highest hard-coded checkpoint for the
// active network.
//
// Returns nil when the chain has reached the checkpoint or the network defines
// no checkpoints. Store failures, missing tip metadata, and a tip below the
// checkpoint all fail closed.
func (b *Blockchain) guardRunBelowHighestCheckpoint(ctx context.Context) error {
	_, err := b.evaluateRunCheckpoint(ctx)
	return err
}

// evaluateRunCheckpoint returns the RUN gate error and whether it reflects a
// successfully observed below-checkpoint tip. Read failures and missing metadata
// return false with an error: callers must not treat uncertainty as a low tip.
func (b *Blockchain) evaluateRunCheckpoint(ctx context.Context) (belowCheckpoint bool, gateErr error) {
	if b.settings == nil || b.settings.ChainCfgParams == nil {
		return false, nil
	}

	highest := HighestCheckpointHeight(b.settings.ChainCfgParams.Checkpoints)
	if highest == 0 {
		return false, nil
	}

	storeCtx, cancel := b.fsmStoreContext(ctx)
	defer cancel()
	_, meta, err := b.store.GetBestBlockHeader(storeCtx)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return false, errors.NewStateError("RUN gate best-header read timed out at the store or caller deadline; check blockchain_store_dbTimeoutMillis and caller timeout", err)
		}
		return false, errors.NewStateError("cannot read best block header to evaluate RUN gate", err)
	}
	if meta == nil {
		return false, errors.NewStateError("best block header meta unavailable, cannot evaluate RUN gate")
	}

	if meta.Height < highest {
		return true, errors.NewStateError(
			"refusing RUN: chain tip height %d is below highest checkpoint %d for %s; use setfsmstate --fsmstate catchingblocks to start synchronization",
			meta.Height, highest, b.settings.ChainCfgParams.Name,
		)
	}

	return false, nil
}

// HighestCheckpointHeight returns the largest Height in the supplied
// checkpoint list, or 0 if the list is empty. Retained for the many callers
// in this and other packages; delegates to model.HighestCheckpointHeight so
// there is a single definition (invariant I3) rather than a parallel copy.
func HighestCheckpointHeight(checkpoints []chaincfg.Checkpoint) uint32 {
	return model.HighestCheckpointHeight(checkpoints)
}

// sendFSMConvenienceEvent checks authoritative state and reconciles ambiguous
// persistence while holding the same lock as event admission. Clean no-ops do
// not write or notify; uncertain no-ops succeed only after an acknowledged write.
func (b *Blockchain) sendFSMConvenienceEvent(ctx context.Context, event blockchain_api.FSMEventType, target blockchain_api.FSMStateType) (*emptypb.Empty, error) {
	b.fsmMu.Lock()
	defer b.fsmMu.Unlock()

	current := b.finiteStateMachine.Current()
	if current == target.String() {
		if b.fsmPersistenceUncertain {
			if target == blockchain_api.FSMStateType_RUNNING {
				if err := b.guardRunBelowHighestCheckpoint(ctx); err != nil {
					return nil, errors.WrapGRPC(err)
				}
			}
			storeCtx, cancel := b.fsmStoreContext(context.WithoutCancel(ctx))
			defer cancel()
			if err := b.store.SetFSMState(storeCtx, current); err != nil {
				b.logger.Errorf("[Blockchain Server] Failed to reconcile FSM state %s; in-memory state unchanged; database write may have committed: %v", current, err)
				return nil, errors.WrapGRPC(errors.NewStorageError("failed to reconcile FSM state %s", current, err))
			}
			b.fsmPersistenceUncertain = false
		}
		return &emptypb.Empty{}, nil
	}
	// Neither automatic entry into catchup nor promotion may undo an operator
	// STOP. Explicit operator requests use SendFSMEvent to resume from IDLE.
	if current == blockchain_api.FSMStateType_IDLE.String() &&
		(event == blockchain_api.FSMEventType_RUN || event == blockchain_api.FSMEventType_CATCHUPBLOCKS) {
		return nil, errors.WrapGRPC(errors.NewStateError("automatic %s refused from IDLE; use SendFSMEvent for an explicit operator %s", event.String(), event.String()))
	}
	if _, err := b.sendFSMEventLocked(ctx, &blockchain_api.SendFSMEventRequest{Event: event}); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

// Run automatically promotes a caught-up node to RUNNING. It preserves operator
// IDLE; explicit operator RUN uses SendFSMEvent and the same checkpoint gate.
func (b *Blockchain) Run(ctx context.Context, _ *emptypb.Empty) (*emptypb.Empty, error) {
	return b.sendFSMConvenienceEvent(ctx, blockchain_api.FSMEventType_RUN, blockchain_api.FSMStateType_RUNNING)
}

// CatchUpBlocks automatically starts catchup from RUNNING and preserves operator
// IDLE. Explicit operator catchup from IDLE uses SendFSMEvent(CATCHUPBLOCKS).
func (b *Blockchain) CatchUpBlocks(ctx context.Context, _ *emptypb.Empty) (*emptypb.Empty, error) {
	return b.sendFSMConvenienceEvent(ctx, blockchain_api.FSMEventType_CATCHUPBLOCKS, blockchain_api.FSMStateType_CATCHINGBLOCKS)
}

// ReportPeerFailure handles reports of peer download failures and broadcasts to subscribers.
func (b *Blockchain) ReportPeerFailure(ctx context.Context, req *blockchain_api.ReportPeerFailureRequest) (*emptypb.Empty, error) {
	// Caller-supplied fields on this unauthenticated RPC are sanitized before
	// they reach the log line or the notification metadata map, matching
	// sanitizeSubscriberSource's treatment of Subscribe's source field.
	peerID := truncateUTF8(req.PeerId, maxNotificationMetadataFieldLen)
	failureType := truncateUTF8(req.FailureType, maxNotificationMetadataFieldLen)
	reason := truncateUTF8(req.Reason, maxNotificationMetadataFieldLen)

	b.logger.Warnf("[ReportPeerFailure] Peer %s failed: type=%s, reason=%s", peerID, failureType, reason)

	// Send notification to all subscribers (including P2P)
	notification := &blockchain_api.Notification{
		Type: model.NotificationType_PeerFailure,
		Hash: req.Hash,
		Metadata: &blockchain_api.NotificationMetadata{
			Metadata: map[string]string{
				"peer_id":      peerID,
				"failure_type": failureType,
				"reason":       reason,
			},
		},
	}

	if _, err := b.SendNotification(ctx, notification); err != nil {
		b.logger.Errorf("[ReportPeerFailure] Failed to send notification: %v", err)
		return nil, err
	}

	return &emptypb.Empty{}, nil
}

func (b *Blockchain) Idle(ctx context.Context, _ *emptypb.Empty) (*emptypb.Empty, error) {
	return b.sendFSMConvenienceEvent(ctx, blockchain_api.FSMEventType_STOP, blockchain_api.FSMStateType_IDLE)
}

// Legacy endpoints

// GetBlockLocator retrieves a block locator for synchronization purposes.
func (b *Blockchain) GetBlockLocator(ctx context.Context, req *blockchain_api.GetBlockLocatorRequest) (*blockchain_api.GetBlockLocatorResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "GetBlockLocator",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainGetBlockLocator),
		tracing.WithDebugLogMessage(b.logger, "[GetBlockLocator] called with hash %x", req.Hash),
	)
	defer deferFn()

	blockHeader, err := chainhash.NewHash(req.Hash)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewBlockNotFoundError("[Blockchain][GetBlockLocator] request's hash is not valid", err))
	}

	blockHeaderHeight := req.Height

	locatorHashes, err := getBlockLocator(ctx, b.store, blockHeader, blockHeaderHeight)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewStorageError("[Blockchain][GetBlockLocator] error using blockchain store", err))
	}

	locator := make([][]byte, len(locatorHashes))
	for i, hash := range locatorHashes {
		locator[i] = hash.CloneBytes()
	}

	return &blockchain_api.GetBlockLocatorResponse{Locator: locator}, nil
}

// LocateBlockHeaders finds block headers using a locator.
func (b *Blockchain) LocateBlockHeaders(ctx context.Context, request *blockchain_api.LocateBlockHeadersRequest) (*blockchain_api.LocateBlockHeadersResponse, error) {
	ctx, _, deferFn := tracing.Tracer("blockchain").Start(ctx, "LocateBlockHeaders",
		tracing.WithParentStat(b.stats),
		tracing.WithHistogram(prometheusBlockchainLocateBlockHeaders),
		tracing.WithDebugLogMessage(b.logger, "[LocateBlockHeaders] called with %d hashes", len(request.Locator)),
	)
	defer deferFn()

	locator := make([]*chainhash.Hash, len(request.Locator))

	for i, hash := range request.Locator {
		var err error

		locator[i], err = chainhash.NewHash(hash)
		if err != nil {
			return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][LocateBlockHeaders] request's locator hash at index %d is not valid", i, err))
		}
	}

	hashStop, err := chainhash.NewHash(request.HashStop)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][LocateBlockHeaders] request's hash stop is not valid", err))
	}

	if uint64(request.MaxHashes) > b.maxBlockHeadersPerRequest() {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][LocateBlockHeaders] %d hashes requested, maximum is %d", request.MaxHashes, b.maxBlockHeadersPerRequest()))
	}

	// Get the blocks
	blockHeaders, err := b.store.LocateBlockHeaders(ctx, locator, hashStop, request.MaxHashes)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	blockHeaderBytes := make([][]byte, len(blockHeaders))
	for i, blockHeader := range blockHeaders {
		blockHeaderBytes[i] = blockHeader.Bytes()
	}

	return &blockchain_api.LocateBlockHeadersResponse{
		BlockHeaders: blockHeaderBytes,
	}, nil
}

// GetBestHeightAndTime retrieves the current best block height and median time.
func (b *Blockchain) GetBestHeightAndTime(ctx context.Context, _ *emptypb.Empty) (*blockchain_api.GetBestHeightAndTimeResponse, error) {
	blockHeader, meta, err := b.store.GetBestBlockHeader(ctx)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	// get the median block time for the last 11 blocks
	headers, _, err := b.store.GetBlockHeaders(ctx, blockHeader.Hash(), 11)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	prevTimeStamps := make([]time.Time, 0, 11)
	for _, header := range headers {
		prevTimeStamps = append(prevTimeStamps, time.Unix(int64(header.Timestamp), 0))
	}

	medianTimestamp, err := model.CalculateMedianTimestamp(prevTimeStamps)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewProcessingError("[Blockchain][GetBestHeightAndTime] could not calculate median block time", err))
	}

	medianTimestampUint32, err := safeconversion.TimeToUint32(*medianTimestamp)
	if err != nil {
		return nil, err
	}

	return &blockchain_api.GetBestHeightAndTimeResponse{
		Height: meta.Height,
		Time:   medianTimestampUint32,
	}, nil
}

// safeClose safely closes a channel without panicking if it's already closed.
func safeClose[T any](ch chan T) {
	defer func() {
		_ = recover()
	}()

	close(ch)
}

// getBlockLocator creates a block locator for chain synchronization.
func getBlockLocator(ctx context.Context, store blockchain_store.Store, blockHeaderHash *chainhash.Hash, blockHeaderHeight uint32) ([]*chainhash.Hash, error) {
	// From https://github.com/bitcoinsv/bsvd/blob/20910511e9006a12e90cddc9f292af8b82950f81/blockchain/chainview.go#L351
	if blockHeaderHash == nil {
		// return genesis block
		genesisBlock, err := store.GetBlockByHeight(ctx, 0)
		if err != nil {
			return nil, err
		}

		return []*chainhash.Hash{genesisBlock.Header.Hash()}, nil
	}

	heights := computeLocatorHeights(blockHeaderHeight)

	// Fast path: when blockHeaderHash is on the main chain, fetch every locator
	// height in a single indexed query instead of one recursive-CTE walk per
	// entry. ok=false means the store could not safely satisfy the fast path
	// (fork tip, mid-rebuild, or a missing height) — fall back to the walk.
	hashesByHeight, ok, err := store.MainChainBlockHashesByHeights(ctx, blockHeaderHash, heights)
	if err != nil {
		return nil, err
	}

	if ok {
		locator := make([]*chainhash.Hash, 0, len(heights))
		for _, h := range heights {
			// The store guarantees a complete result set when ok is true.
			locator = append(locator, hashesByHeight[h])
		}

		return locator, nil
	}

	return getBlockLocatorByWalk(ctx, store, blockHeaderHash, heights)
}

// computeLocatorHeights returns the descending list of heights that make up a
// block locator anchored at blockHeaderHeight: the height itself, the previous
// 10, then heights at exponentially doubling gaps, ending at genesis (0). The
// progression is pure arithmetic and does not depend on any stored block, so
// the full set is known before any database access.
func computeLocatorHeights(blockHeaderHeight uint32) []uint32 {
	// Pre-allocate: at most 1 (the height itself) + 10 + floor(log2(height-10))
	// for the doubling-skip portion + 1 (genesis) entries.
	var maxEntries uint8
	if blockHeaderHeight <= 12 {
		maxEntries = uint8(blockHeaderHeight) + 1
	} else {
		// Requested height + previous 10 + genesis, then floor(log2(height-10))
		// entries for the doubling-skip portion.
		maxEntries = 12 + fastLog2Floor(blockHeaderHeight-10)
	}

	heights := make([]uint32, 0, maxEntries)
	step := uint32(1)
	height := blockHeaderHeight

	for {
		heights = append(heights, height)

		if height == 0 {
			break
		}

		if step > height {
			step = height
		}

		height -= step

		if len(heights) > 10 {
			step *= 2
		}
	}

	return heights
}

// getBlockLocatorByWalk builds a locator by walking the chain identified by
// startHash, fetching the block at each height with a recursive-CTE lookup.
// Each call uses the hash returned by the previous call as its new start, so
// the walk hops forward through the height schedule. This is the original
// behavior, retained as the fallback for fork tips.
func getBlockLocatorByWalk(ctx context.Context, store blockchain_store.Store, startHash *chainhash.Hash, heights []uint32) ([]*chainhash.Hash, error) {
	locator := make([]*chainhash.Hash, 0, len(heights))
	hash := startHash

	for _, h := range heights {
		block, _, err := store.GetBlockInChainByHeightHash(ctx, h, hash)
		if err != nil {
			return nil, err
		}

		hash = block.Header.Hash()
		locator = append(locator, hash)
	}

	return locator, nil
}

// maxHeadersToCommonAncestor caps the response, and so the single header read that
// serves it, for every entry point: the gRPC handler, LocalClient and the asset
// service's route all reach getBlockHeadersToCommonAncestor, and only the HTTP handler
// caps its own n. It matches that handler's cap, so no in-tree request changes shape; a
// direct gRPC caller asking for more is capped by design. A var so tests can lower it.
var maxHeadersToCommonAncestor uint32 = 10_000

// getBlockHeadersToCommonAncestor returns up to maxHeaders headers on hashTarget's
// chain ending at the newest block the locator and that chain share, ordered from the
// highest height down to that common ancestor.
//
// It resolves the ancestor through GetLatestBlockHeaderFromBlockLocator rather than
// walking. The previous implementation read the chain backwards in 1,000-header pages
// until a locator hash turned up, so a locator matching nothing, which any
// unauthenticated caller of the asset service's /headers_to_common_ancestor route can
// send, cost work proportional to chain height: around 900 store reads and 900k headers
// materialised at present mainnet height, for a response of at most maxHeaders.
//
// GetLatestBlockHeaderFromBlockLocator picks the highest-height locator entry on
// hashTarget's chain, which is the same block the backward walk stopped at, since the
// walk stopped at the first locator hash it met coming down from the target. The
// sibling getBlockHeadersFromCommonAncestor already resolves its ancestor this way.
//
// Cost: for a target on the main chain this is at most four store reads whatever the
// distance to the locator. For a fork or stale target, or while the main chain is being
// rebuilt, the store answers the ancestor lookup with a recursive walk over the target's
// whole ancestry instead, which is still proportional to its height. That walk is inside
// the store and shared with the sibling function, so bounding it belongs there.
func getBlockHeadersToCommonAncestor(ctx context.Context, store blockchain_store.Store, hashTarget *chainhash.Hash, blockLocatorHashes []*chainhash.Hash, maxHeaders uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	if maxHeaders == 0 || len(blockLocatorHashes) == 0 {
		return nil, nil, errors.NewNotFoundError("common ancestor hash not found")
	}

	// Without this, a caller asking for more headers than the chain is long turns the
	// single read below into a read of the whole span: the asset handler casts a
	// negative n straight to uint32, so maxHeaders of 4,294,967,295 is reachable from
	// one query parameter.
	if maxHeaders > maxHeadersToCommonAncestor {
		maxHeaders = maxHeadersToCommonAncestor
	}

	locator := make([]chainhash.Hash, len(blockLocatorHashes))
	for i, hash := range blockLocatorHashes {
		locator[i] = *hash
	}

	// A locator entry that is not on this chain, or no entry at all, is a not-found
	// answer rather than a storage fault: it is what an unrelated or absent locator
	// looks like, and the walk this replaces reported it the same way.
	_, ancestorMeta, err := store.GetLatestBlockHeaderFromBlockLocator(ctx, hashTarget, locator)
	if err != nil {
		if errors.Is(err, errors.ErrNotFound) || errors.Is(err, errors.ErrBlockNotFound) {
			return nil, nil, errors.NewNotFoundError("common ancestor hash not found")
		}

		return nil, nil, errors.NewStorageError("failed to get common ancestor from block locator", err)
	}

	_, targetMeta, err := store.GetBlockHeader(ctx, hashTarget)
	if err != nil {
		if errors.Is(err, errors.ErrNotFound) || errors.Is(err, errors.ErrBlockNotFound) {
			return nil, nil, errors.NewNotFoundError("common ancestor hash not found")
		}

		return nil, nil, errors.NewStorageError("failed to get target block header", err)
	}

	if targetMeta.Height < ancestorMeta.Height {
		// The ancestor must sit at or below the target on the same chain, so this means
		// the two disagree about the chain. Report it as not found rather than serving
		// headers from somewhere else.
		return nil, nil, errors.NewNotFoundError("common ancestor hash not found")
	}

	// Inclusive of both ends: the walk pushed the target and the ancestor into its ring.
	distance := uint64(targetMeta.Height-ancestorMeta.Height) + 1

	// Not the min builtin: a test file in this package declares its own int-typed min,
	// which shadows it for the test build.
	numHeaders := distance
	if uint64(maxHeaders) < numHeaders {
		numHeaders = uint64(maxHeaders)
	}

	// When the span is longer than the response, the walk's ring kept the headers
	// closest to the ancestor and dropped the rest, so start from the block numHeaders-1
	// above the ancestor instead of from the target.
	hashStart := hashTarget

	if numHeaders < distance {
		// nolint:gosec // numHeaders <= maxHeaders, a uint32, so the conversion is exact.
		startHeight := ancestorMeta.Height + uint32(numHeaders) - 1

		block, _, err := store.GetBlockInChainByHeightHash(ctx, startHeight, hashTarget)
		if err != nil {
			return nil, nil, errors.NewStorageError("failed to get block at height %d on the target chain", startHeight, err)
		}

		hashStart = block.Header.Hash()
	}

	headers, headerMetas, err := store.GetBlockHeaders(ctx, hashStart, numHeaders)
	if err != nil {
		return nil, nil, errors.NewStorageError("failed to get block headers", err)
	}

	return headers, headerMetas, nil
}

// GetBlockHeadersFromCommonAncestor retrieves block headers from a common ancestor.
func (b *Blockchain) GetBlockHeadersFromCommonAncestor(ctx context.Context, request *blockchain_api.GetBlockHeadersFromCommonAncestorRequest) (*blockchain_api.GetBlockHeadersResponse, error) {
	if uint64(request.MaxHeaders) > b.maxBlockHeadersPerRequest() {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][GetBlockHeadersFromCommonAncestor] %d headers requested, maximum is %d", request.MaxHeaders, b.maxBlockHeadersPerRequest()))
	}

	targetHash, err := chainhash.NewHash(request.TargetHash)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][GetBlockHeadersFromCommonAncestor] request's target hash is not valid", err))
	}

	blockLocatorHashes := make([]chainhash.Hash, len(request.BlockLocatorHashes))
	for i, hash := range request.BlockLocatorHashes {
		blockHash, err := chainhash.NewHash(hash)
		if err != nil {
			return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[Blockchain][GetBlockHeadersFromCommonAncestor] request's block locator hash is not valid", err))
		}

		blockLocatorHashes[i] = *blockHash
	}

	blockHeaders, blockHeaderMetas, err := getBlockHeadersFromCommonAncestor(ctx, b.store, targetHash, blockLocatorHashes, request.MaxHeaders)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	blockHeadersBytes := make([][]byte, len(blockHeaders))
	for i, blockHeader := range blockHeaders {
		blockHeadersBytes[i] = blockHeader.Bytes()
	}

	blockHeaderMetasBytes := make([][]byte, len(blockHeaderMetas))
	for i, blockHeaderMeta := range blockHeaderMetas {
		blockHeaderMetasBytes[i] = blockHeaderMeta.Bytes()
	}

	return &blockchain_api.GetBlockHeadersResponse{
		BlockHeaders: blockHeadersBytes,
		Metas:        blockHeaderMetasBytes,
	}, nil
}

func getBlockHeadersFromCommonAncestor(ctx context.Context, store blockchain_store.Store, chainTipHash *chainhash.Hash, blockLocatorHashes []chainhash.Hash, maxHeaders uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	// first we need to get the common ancestor of the target hash and the block locator hashes
	commonBlockHeader, _, err := store.GetLatestBlockHeaderFromBlockLocator(ctx, chainTipHash, blockLocatorHashes)
	if err != nil {
		return nil, nil, errors.NewProcessingError("failed to get latest block header from block locator", err)
	}

	// now get the headers from the common ancestor to the target hash
	return store.GetBlockHeadersFromOldest(ctx, chainTipHash, commonBlockHeader.Hash(), uint64(maxHeaders)) // golint:nolint
}

// SetBlockProcessedAt sets or clears the processed_at timestamp for a block.
func (b *Blockchain) SetBlockProcessedAt(ctx context.Context, req *blockchain_api.SetBlockProcessedAtRequest) (*emptypb.Empty, error) {
	blockHash, err := chainhash.NewHash(req.BlockHash)
	if err != nil {
		return nil, errors.NewInvalidArgumentError("invalid block hash", err)
	}

	b.logger.Debugf("[Blockchain] Setting block processed at timestamp for %x, clear=%v", blockHash, req.Clear)

	// Check if the block exists
	exists, err := b.store.GetBlockExists(ctx, blockHash)
	if err != nil {
		return nil, errors.NewStorageError("failed to check if block exists", err)
	}

	if !exists {
		return nil, errors.NewNotFoundError("block not found: %x", blockHash)
	}

	// Update the processed_at timestamp in the database
	if err := b.store.SetBlockProcessedAt(ctx, blockHash, req.Clear); err != nil {
		return nil, errors.NewStorageError("failed to set block processed_at", err)
	}

	return &emptypb.Empty{}, nil
}

// SetSubscriptionManagerReadyForTesting sets the subscription manager ready flag for testing purposes.
// This method should only be used in tests to simulate subscription manager readiness.
func (b *Blockchain) SetSubscriptionManagerReadyForTesting(ready bool) {
	b.subscriptionManagerReady.Store(ready)
}

// ScheduleBlobDeletion schedules a blob for deletion at a specific block height.
func (b *Blockchain) ScheduleBlobDeletion(ctx context.Context, req *blockchain_api.ScheduleBlobDeletionRequest) (*blockchain_api.ScheduleBlobDeletionResponse, error) {
	if len(req.BlobKey) == 0 {
		return &blockchain_api.ScheduleBlobDeletionResponse{
			Scheduled: false,
			Message:   "blob_key is required",
		}, nil
	}

	if req.FileType == "" {
		return &blockchain_api.ScheduleBlobDeletionResponse{
			Scheduled: false,
			Message:   "file_type is required",
		}, nil
	}

	storeWithBlobDeletion, ok := b.store.(interface {
		ScheduleBlobDeletion(ctx context.Context, req *blockchain_sql.ScheduleRequest) (int64, error)
	})
	if !ok {
		return nil, errors.NewStorageError(errStoreNoBlobDeletion)
	}

	schedReq := &blockchain_sql.ScheduleRequest{
		BlobKey:        req.BlobKey,
		FileType:       req.FileType,
		StoreType:      int32(req.StoreType),
		DeleteAtHeight: req.DeleteAtHeight,
		KeepLater:      req.KeepLater,
	}

	// The keep-later mode is bounded as ExtendBlobDeletion is, so a caller with no deadline cannot
	// wait on a row lock for ever.
	if req.KeepLater {
		var cancel context.CancelFunc

		ctx, cancel = context.WithTimeout(ctx, extendBlobDeletionTimeout)
		defer cancel()
	}

	id, err := storeWithBlobDeletion.ScheduleBlobDeletion(ctx, schedReq)
	if err != nil {
		b.logger.Errorf("Failed to schedule blob deletion: %v", err)
		return nil, errors.NewStorageError("failed to schedule deletion", err)
	}

	return &blockchain_api.ScheduleBlobDeletionResponse{
		DeletionId: id,
		Scheduled:  true,
		Message:    "Deletion scheduled successfully",
	}, nil
}

// CancelBlobDeletion cancels a previously scheduled blob deletion.
func (b *Blockchain) CancelBlobDeletion(ctx context.Context, req *blockchain_api.CancelBlobDeletionRequest) (*blockchain_api.CancelBlobDeletionResponse, error) {
	if len(req.BlobKey) == 0 {
		return &blockchain_api.CancelBlobDeletionResponse{
			Cancelled: false,
			Message:   "blob_key is required",
		}, nil
	}

	storeWithBlobDeletion, ok := b.store.(interface {
		CancelBlobDeletion(ctx context.Context, blobKey []byte, fileType string, storeType int32) error
	})
	if !ok {
		return nil, errors.NewStorageError(errStoreNoBlobDeletion)
	}

	err := storeWithBlobDeletion.CancelBlobDeletion(ctx, req.BlobKey, req.FileType, int32(req.StoreType))
	if err != nil {
		if errors.Is(err, errors.ErrNotFound) {
			return &blockchain_api.CancelBlobDeletionResponse{
				Cancelled: false,
				Message:   "No pending deletion found",
			}, nil
		}
		return nil, err
	}

	return &blockchain_api.CancelBlobDeletionResponse{
		Cancelled: true,
		Message:   "Deletion cancelled",
	}, nil
}

// extendBlobDeletionTimeout bounds one ExtendBlobDeletion in the store.
const extendBlobDeletionTimeout = 30 * time.Second

// ExtendBlobDeletion moves a blob's scheduled deletion later. It never schedules one.
func (b *Blockchain) ExtendBlobDeletion(ctx context.Context, req *blockchain_api.ExtendBlobDeletionRequest) (*blockchain_api.ExtendBlobDeletionResponse, error) {
	storeWithBlobDeletion, ok := b.store.(interface {
		ExtendBlobDeletion(ctx context.Context, blobKey []byte, fileType string, storeType int32, deleteAtHeight uint32) (bool, error)
	})
	if !ok {
		return nil, errors.NewStorageError(errStoreNoBlobDeletion)
	}

	// Bounded here too, so a caller with no deadline cannot wait on a row lock for ever.
	ctx, cancel := context.WithTimeout(ctx, extendBlobDeletionTimeout)
	defer cancel()

	extended, err := storeWithBlobDeletion.ExtendBlobDeletion(ctx, req.BlobKey, req.FileType, req.StoreType, req.DeleteAtHeight)
	if err != nil {
		return nil, err
	}

	return &blockchain_api.ExtendBlobDeletionResponse{Extended: extended}, nil
}

// ListScheduledDeletions lists all scheduled blob deletions with optional filtering.
func (b *Blockchain) ListScheduledDeletions(ctx context.Context, req *blockchain_api.ListScheduledDeletionsRequest) (*blockchain_api.ListScheduledDeletionsResponse, error) {
	limit := int(req.Limit)
	if limit == 0 {
		limit = 100
	}

	storeWithBlobDeletion, ok := b.store.(interface {
		ListScheduledBlobDeletions(ctx context.Context, filters *blockchain_sql.ListFilters) ([]*blockchain_sql.ScheduledDeletion, int, error)
	})
	if !ok {
		return nil, errors.NewStorageError(errStoreNoBlobDeletion)
	}

	filters := &blockchain_sql.ListFilters{
		MinHeight:     req.MinHeight,
		MaxHeight:     req.MaxHeight,
		StoreType:     int32(req.StoreType),
		FilterByStore: req.FilterByStore,
		Limit:         limit,
		Offset:        int(req.Offset),
	}

	deletions, total, err := storeWithBlobDeletion.ListScheduledBlobDeletions(ctx, filters)
	if err != nil {
		return nil, errors.NewStorageError("failed to list deletions", err)
	}

	protoDeletions := make([]*blockchain_api.ScheduledDeletion, len(deletions))
	for i, d := range deletions {
		protoDeletions[i] = &blockchain_api.ScheduledDeletion{
			Id:             d.ID,
			BlobKey:        d.BlobKey,
			FileType:       d.FileType,
			StoreType:      d.StoreType,
			DeleteAtHeight: d.DeleteAtHeight,
			RetryCount:     uint32(d.RetryCount),
		}
	}

	return &blockchain_api.ListScheduledDeletionsResponse{
		Deletions:  protoDeletions,
		TotalCount: int32(total),
	}, nil
}

// GetPendingBlobDeletions retrieves blob deletions ready for processing at a specific height.
func (b *Blockchain) GetPendingBlobDeletions(ctx context.Context, req *blockchain_api.GetPendingBlobDeletionsRequest) (*blockchain_api.GetPendingBlobDeletionsResponse, error) {
	limit := int(req.Limit)
	if limit == 0 {
		limit = 100
	}

	storeWithBlobDeletion, ok := b.store.(interface {
		GetPendingBlobDeletions(ctx context.Context, height uint32, limit int) ([]*blockchain_sql.ScheduledDeletion, error)
	})
	if !ok {
		return nil, errors.NewStorageError(errStoreNoBlobDeletion)
	}

	deletions, err := storeWithBlobDeletion.GetPendingBlobDeletions(ctx, req.Height, limit)
	if err != nil {
		return nil, errors.NewStorageError("failed to get pending deletions", err)
	}

	protoDeletions := make([]*blockchain_api.ScheduledDeletion, len(deletions))
	for i, d := range deletions {
		protoDeletions[i] = &blockchain_api.ScheduledDeletion{
			Id:             d.ID,
			BlobKey:        d.BlobKey,
			FileType:       d.FileType,
			StoreType:      d.StoreType,
			DeleteAtHeight: d.DeleteAtHeight,
			RetryCount:     uint32(d.RetryCount),
		}
	}

	return &blockchain_api.GetPendingBlobDeletionsResponse{
		Deletions: protoDeletions,
	}, nil
}

// RemoveBlobDeletion removes a blob deletion from the schedule (after successful deletion).
func (b *Blockchain) RemoveBlobDeletion(ctx context.Context, req *blockchain_api.RemoveBlobDeletionRequest) (*emptypb.Empty, error) {
	storeWithBlobDeletion, ok := b.store.(interface {
		RemoveBlobDeletion(ctx context.Context, id int64) error
	})
	if !ok {
		return nil, errors.NewStorageError(errStoreNoBlobDeletion)
	}

	err := storeWithBlobDeletion.RemoveBlobDeletion(ctx, req.DeletionId)
	if err != nil {
		return nil, err
	}

	return &emptypb.Empty{}, nil
}

// IncrementBlobDeletionRetry increments the retry counter for a failed blob deletion.
func (b *Blockchain) IncrementBlobDeletionRetry(ctx context.Context, req *blockchain_api.IncrementBlobDeletionRetryRequest) (*blockchain_api.IncrementBlobDeletionRetryResponse, error) {
	storeWithBlobDeletion, ok := b.store.(interface {
		IncrementBlobDeletionRetry(ctx context.Context, id int64, maxRetries int) (shouldRemove bool, newRetryCount int, err error)
	})
	if !ok {
		return nil, errors.NewStorageError(errStoreNoBlobDeletion)
	}

	shouldRemove, newRetryCount, err := storeWithBlobDeletion.IncrementBlobDeletionRetry(ctx, req.DeletionId, int(req.MaxRetries))
	if err != nil {
		return nil, err
	}

	return &blockchain_api.IncrementBlobDeletionRetryResponse{
		ShouldRemove:  shouldRemove,
		NewRetryCount: int32(newRetryCount),
	}, nil
}

// CompleteBlobDeletions handles batch completion of multiple deletions.
func (b *Blockchain) CompleteBlobDeletions(ctx context.Context, req *blockchain_api.CompleteBlobDeletionsRequest) (*blockchain_api.CompleteBlobDeletionsResponse, error) {
	storeWithBatchCompletion, ok := b.store.(interface {
		CompleteBlobDeletions(ctx context.Context, completedIDs []int64, failedIDs []int64, maxRetries int) (int, int, error)
	})
	if !ok {
		return nil, errors.NewStorageError("blockchain store does not support batch blob deletion")
	}

	removedCount, retryIncrementedCount, err := storeWithBatchCompletion.CompleteBlobDeletions(ctx, req.CompletedIds, req.FailedIds, int(req.MaxRetries))
	if err != nil {
		return nil, err
	}

	b.logger.Infof("Batch completed: %d removed, %d retry incremented", removedCount, retryIncrementedCount)

	return &blockchain_api.CompleteBlobDeletionsResponse{
		RemovedCount:          int32(removedCount),
		RetryIncrementedCount: int32(retryIncrementedCount),
	}, nil
}

// AcquireBlobDeletionBatch acquires a batch of deletions with locking.
func (b *Blockchain) AcquireBlobDeletionBatch(ctx context.Context, req *blockchain_api.AcquireBlobDeletionBatchRequest) (*blockchain_api.AcquireBlobDeletionBatchResponse, error) {
	storeWithBatchAcquisition, ok := b.store.(interface {
		AcquireBlobDeletionBatch(ctx context.Context, height uint32, limit int, lockTimeoutSeconds int, excludeStoreTypes []int32) ([]*blockchain_sql.ScheduledDeletion, error)
	})
	if !ok {
		return nil, errors.NewStorageError("blockchain store does not support batch acquisition")
	}

	lockTimeout := int(req.LockTimeoutSeconds)
	if lockTimeout == 0 {
		lockTimeout = 300 // Default: 5 minutes
	}

	deletions, err := storeWithBatchAcquisition.AcquireBlobDeletionBatch(ctx, req.Height, int(req.Limit), lockTimeout, req.ExcludeStoreTypes)
	if err != nil {
		return nil, err
	}

	if len(deletions) == 0 {
		return &blockchain_api.AcquireBlobDeletionBatchResponse{
			BatchToken: "",
			Deletions:  nil,
		}, nil
	}

	// Generate batch token
	token := b.generateBatchToken()

	// Store batch token info
	deletionIDs := make([]int64, len(deletions))
	for i, d := range deletions {
		deletionIDs[i] = d.ID
	}

	b.batchTokensMu.Lock()
	b.batchTokens[token] = &blobDeletionBatchToken{
		token:         token,
		acquiredAt:    time.Now(),
		expiresAt:     time.Now().Add(time.Duration(lockTimeout) * time.Second),
		deletionIDs:   deletionIDs,
		deletionCount: len(deletions),
	}
	b.batchTokensMu.Unlock()

	// Convert to protobuf format
	protoDeletions := make([]*blockchain_api.ScheduledDeletion, len(deletions))
	for i, d := range deletions {
		protoDeletions[i] = &blockchain_api.ScheduledDeletion{
			Id:             d.ID,
			BlobKey:        d.BlobKey,
			FileType:       d.FileType,
			StoreType:      d.StoreType,
			DeleteAtHeight: d.DeleteAtHeight,
			RetryCount:     uint32(d.RetryCount),
		}
	}

	b.logger.Infof("Acquired blob deletion batch: token=%s, count=%d, height=%d, excluded=%v", token, len(deletions), req.Height, req.ExcludeStoreTypes)

	return &blockchain_api.AcquireBlobDeletionBatchResponse{
		BatchToken: token,
		Deletions:  protoDeletions,
	}, nil
}

// CompleteBlobDeletionBatch completes a previously acquired batch.
func (b *Blockchain) CompleteBlobDeletionBatch(ctx context.Context, req *blockchain_api.CompleteBlobDeletionBatchRequest) (*emptypb.Empty, error) {
	// Validate batch token
	b.batchTokensMu.Lock()
	tokenInfo, exists := b.batchTokens[req.BatchToken]
	if !exists {
		b.batchTokensMu.Unlock()
		return nil, errors.NewInvalidArgumentError("invalid or expired batch token")
	}

	// Check if expired
	if time.Now().After(tokenInfo.expiresAt) {
		delete(b.batchTokens, req.BatchToken)
		b.batchTokensMu.Unlock()
		return nil, errors.NewInvalidArgumentError("batch token expired")
	}

	// Remove token (it's single-use)
	delete(b.batchTokens, req.BatchToken)
	b.batchTokensMu.Unlock()

	// Complete the batch
	storeWithBatchCompletion, ok := b.store.(interface {
		CompleteBlobDeletions(ctx context.Context, completedIDs []int64, failedIDs []int64, maxRetries int) (int, int, error)
	})
	if !ok {
		return nil, errors.NewStorageError("blockchain store does not support batch completion")
	}

	removedCount, retryIncrementedCount, err := storeWithBatchCompletion.CompleteBlobDeletions(ctx, req.CompletedIds, req.FailedIds, int(req.MaxRetries))
	if err != nil {
		return nil, err
	}

	b.logger.Infof("Batch %s completed: %d removed, %d retry incremented", req.BatchToken, removedCount, retryIncrementedCount)

	return &emptypb.Empty{}, nil
}

// generateBatchToken generates a unique batch token.
func (b *Blockchain) generateBatchToken() string {
	// Use timestamp + counter for uniqueness (no crypto needed for batch tokens)
	return fmt.Sprintf("batch_%d_%p", time.Now().UnixNano(), b)
}

// cleanupExpiredBatchTokens removes expired batch tokens periodically.
// This should be called as a goroutine during service startup.
func (b *Blockchain) cleanupExpiredBatchTokens() {
	ticker := time.NewTicker(1 * time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-b.AppCtx.Done():
			return
		case <-ticker.C:
			b.batchTokensMu.Lock()
			now := time.Now()
			for token, info := range b.batchTokens {
				if now.After(info.expiresAt) {
					b.logger.Warnf("Cleaning up expired batch token: %s (acquired: %s, expired: %s)",
						token, info.acquiredAt, info.expiresAt)
					delete(b.batchTokens, token)
				}
			}
			b.batchTokensMu.Unlock()
		}
	}
}

// truncateUTF8 bounds diagnostic text without splitting a Unicode code
// point, and strips control characters so a caller-supplied value cannot
// forge log lines it is embedded in.
func truncateUTF8(value string, limit int) string {
	value = strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return -1
		}

		return r
	}, value)

	if len(value) > limit {
		value = value[:limit]
	}

	return strings.ToValidUTF8(value, "")
}
