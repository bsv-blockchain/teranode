// Package blockassembly provides functionality for assembling Bitcoin blocks in Teranode.
//
// The blockassembly service is responsible for managing the block creation process,
// including transaction selection, block template generation, and mining integration.
// It serves as a critical component in the blockchain's consensus mechanism by:
//   - Continuously processing and organizing transactions into subtrees
//   - Constructing valid block templates for miners
//   - Processing mining solutions and submitting validated blocks to the blockchain
//   - Handling block reorganizations and maintaining block assembly state
//
// The service integrates with other Teranode components through well-defined interfaces
// and uses a subtree-based approach for efficient transaction management. It implements
// both synchronous and asynchronous processing paths to optimize for throughput and
// latency requirements of high-volume Bitcoin transaction processing.
package blockassembly

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	safeconversion "github.com/bsv-blockchain/go-safe-conversion"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockassembly/blockassembly_api"
	"github.com/bsv-blockchain/teranode/services/blockassembly/mining"
	"github.com/bsv-blockchain/teranode/services/blockassembly/subtreeprocessor"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/blockchain/blockchain_api"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	blockchainoptions "github.com/bsv-blockchain/teranode/stores/blockchain/options"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/bump"
	"github.com/bsv-blockchain/teranode/util/failpoint"
	"github.com/bsv-blockchain/teranode/util/health"
	"github.com/bsv-blockchain/teranode/util/kafka"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/retry"
	"github.com/bsv-blockchain/teranode/util/tracing"
	"github.com/jellydator/ttlcache/v3"
	"github.com/ordishs/gocore"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// errServiceNotReadyUnminedLoading is the refusal every method below answers while
// unmined transactions are loading. It is SERVICE_NOT_READY in a gRPC status, so a
// client gets the class back, not just the text: the state clears on its own, and
// RPC answers it as warm-up.
const errServiceNotReadyUnminedLoading = "service not ready - unmined transactions are still being loaded"

var (
	// addTxBatchGrpc = blockAssemblyStat.NewStat("AddTxBatch_grpc", true)

	// jobTTL defines the time-to-live for mining jobs
	// channelStats = blockAssemblyStat.NewStat("channels", false)
	jobTTL = 10 * time.Minute
)

// BlockSubmissionRequest encapsulates a request to submit a mined block solution
// along with a channel for receiving the processing result.
type BlockSubmissionRequest struct {
	// SubmitMiningSolutionRequest contains the actual mining solution data
	// including nonce, timestamp, and other block header fields
	*blockassembly_api.SubmitMiningSolutionRequest

	// responseChan receives the result of the submission processing
	// A nil error indicates successful submission
	// This channel is optional and only used when waiting for response is enabled
	responseChan chan error
}

// BlockAssembly represents the main service for block assembly operations.
type BlockAssembly struct {
	// UnimplementedBlockAssemblyAPIServer provides default implementations for gRPC methods
	blockassembly_api.UnimplementedBlockAssemblyAPIServer

	// blockAssembler handles the core block assembly logic
	blockAssembler *BlockAssembler

	// logger provides logging functionality
	logger ulogger.Logger

	// stats tracks operational statistics
	stats *gocore.Stat

	// settings contains configuration parameters
	settings *settings.Settings

	// blockchainClient interfaces with the blockchain
	blockchainClient blockchain.ClientI

	// txStore manages transaction storage
	txStore blob.Store

	// utxoStore manages UTXO storage
	utxoStore utxostore.Store

	// subtreeStore manages subtree storage
	subtreeStore blob.Store

	// jobStore caches mining jobs with TTL
	jobStore *ttlcache.Cache[chainhash.Hash, *subtreeprocessor.Job]

	// readerPins keeps the subtrees a candidate being built, or a request using a job, reads
	// from being unmapped: the job store only covers a job while it is in the store.
	readerPins subtreeprocessor.SubtreePins

	// retainMu makes retainedSubtrees' two reads one snapshot with respect to holdJob's lookup
	// and pin: see holdJob.
	retainMu sync.Mutex

	// afterPinnedRead runs in retainedSubtrees between its read of readerPins and its read of the
	// job store, and beforeJobSubtreesRead runs in GetCandidateBlock and submitMiningSolution
	// just before they first read the job's subtrees. Tests set them to interleave a request
	// with a close; both are nil in production.
	afterPinnedRead       func()
	beforeJobSubtreesRead func()

	// afterRetryContextCheck runs in sendRetry between its context check and its send. Tests set it
	// to interleave a hand-off with the retry processor's exit; nil in production.
	afterRetryContextCheck func()

	// retryGates holds a *retryGate per retry channel: see sendRetry.
	retryGates sync.Map

	// ownLaneBitmaps keeps the lane bitmaps of the subtrees this service's subtree processor sealed or rebuilt, by subtree hash,
	// for the lane map rows of the blocks it mines, at utxostore_laneMigration shadow (lane_rows.go).
	ownLaneBitmaps ownLaneBitmaps

	// jobCoinbaseMu makes GetMiningCandidate's read of a job's coinbase and its store of the new
	// job one step, so two polls that share a candidate id cannot each build a coinbase and leave
	// one miner holding a coinbase the job no longer has.
	jobCoinbaseMu sync.Mutex

	// lastMinerKeyWarn is when, in Unix nanoseconds, logCoinbaseBuildFailure last warned that the
	// configured miner keys cannot build a coinbase.
	lastMinerKeyWarn atomic.Int64

	// lateAnnounce carries to the notification sender the subtrees a retry stored after their first
	// write failed. Nil when a BlockAssembly is built without New.
	lateAnnounce chan chainhash.Hash

	// storedSet is the set of subtree roots whose files are stored, shared with the subtree
	// processor, which cuts its templates at it. Nil unless blockassembly_storedPrefixTemplate is on.
	storedSet *subtreeprocessor.StoredSet

	// storeQueue takes the subtree processor's store requests in place of newSubtreeChan, so that
	// none of them blocks it. Nil unless blockassembly_storedPrefixTemplate is on.
	storeQueue *subtreeprocessor.StoreQueue

	// metaSem and writeSem are the slots of the two stages of a store with the store queue: the
	// meta builds, sized to the cores, and the blob writes, sized to the storage. Nil, meaning no
	// limit, without the queue. Set before the workers start.
	metaSem  chan struct{}
	writeSem chan struct{}

	// blockSubmissionChan handles block submission requests
	blockSubmissionChan chan *BlockSubmissionRequest

	// blockSubmissionListenerDone is closed when runBlockSubmissionListener
	// exits (i.e. the service context was cancelled). SubmitMiningSolution
	// selects on it so queued or in-flight submissions fail fast on shutdown
	// instead of blocking forever on blockSubmissionChan / responseChan.
	blockSubmissionListenerDone chan struct{}

	// skipWaitForPendingBlocks stores the flag value for tests
	skipWaitForPendingBlocks bool

	// stopOnce ensures Stop() is only executed once
	stopOnce sync.Once

	// txMetaProducer publishes txmeta DELETEs for txs demoted to conflicting, so
	// subtree validation evicts them from its txmeta cache. Nil when the txmeta
	// topic is not configured. Started in Start, stopped in Stop.
	txMetaProducer kafka.KafkaAsyncProducerI

	// peerRegistry is the centralized peer registry, read for the heights connected peers report.
	// Nil when none is wired in, and then subtrees are announced however far behind the node is.
	peerRegistry blockchain.PeerRegistryClientI

	// announceLag holds the last decision of the subtree announcement lag gate (lagsPeers).
	announceLag announceLagGate
}

// Option configures optional dependencies of the BlockAssembly service.
type Option func(*BlockAssembly)

// WithTxMetaProducer sets the Kafka producer for the txmeta topic. The service
// starts and stops it. A nil producer, including a typed-nil pointer, disables
// txmeta eviction publishing.
func WithTxMetaProducer(p kafka.KafkaAsyncProducerI) Option {
	return func(ba *BlockAssembly) {
		if typed, ok := p.(*kafka.KafkaAsyncProducer); ok && typed == nil {
			p = nil
		}

		ba.txMetaProducer = p
	}
}

// WithPeerRegistry sets the peer registry that the subtree announcement gate reads peer heights
// from. Without one, subtrees are announced however far block assembly is behind its peers.
func WithPeerRegistry(registry blockchain.PeerRegistryClientI) Option {
	return func(ba *BlockAssembly) {
		ba.peerRegistry = registry
	}
}

// subtreeRetrySend encapsulates the data needed for retrying subtree storage operations
// This is used when initial storage attempts fail and need to be retried with backoff
type subtreeRetrySend struct {
	// subtreeHash uniquely identifies the subtree being stored
	subtreeHash chainhash.Hash

	// subtreeBytes contains the serialized subtree data to be stored
	subtreeBytes []byte

	// subtreeMetaBytes contains the serialized subtree meta data to be stored
	subtreeMetaBytes []byte

	// subtreePositionsBytes is the subtree lane positions file to be stored, at
	// utxostore_laneMigration lanes. It and subtreeMetaBytes are the request's meta part, settled
	// once, when both are written.
	subtreePositionsBytes []byte

	// laneBitmaps are the subtree's kept lane bitmaps when it was queued, written as its lane
	// bitmaps file before the subtree file, so the retry does not depend on them still being kept
	laneBitmaps    lane.LaneBitmaps
	hasLaneBitmaps bool

	// retries tracks the number of storage attempts made for this subtree
	// Used to implement exponential backoff and maximum retry limits
	retries int

	// outcome collects the final outcome of the request this entry belongs to; nil for an entry
	// made without a request, which announces on success and reports nothing
	outcome *subtreeStoreOutcome

	// silent is set on an entry that must not announce when it succeeds: one of only the meta, or
	// only the positions and meta files, whose subtree is announced when its own write succeeds or
	// when it is found stored, and a retry that found the subtree already stored, which main does
	// not announce either
	silent bool

	// existed records that the subtree write found the file already there
	existed bool

	// lastErr is the error of the last failed attempt, reported when the retries run out
	lastErr error
}

// New creates a new BlockAssembly instance.
//
// Parameters:
//   - logger: Logger for recording operations
//   - tSettings: Teranode settings configuration
//   - txStore: Transaction storage
//   - utxoStore: UTXO storage
//   - subtreeStore: Subtree storage
//   - blockchainClient: Interface to blockchain operations
//   - opts: Optional dependencies, e.g. WithTxMetaProducer
//
// Returns:
//   - *BlockAssembly: New block assembly instance
func New(logger ulogger.Logger, tSettings *settings.Settings, txStore blob.Store, utxoStore utxostore.Store, subtreeStore blob.Store,
	blockchainClient blockchain.ClientI, opts ...Option) *BlockAssembly {
	// initialize Prometheus metrics, singleton, will only happen once
	initPrometheusMetrics()

	// A negative queue-full wait is a misconfiguration, not a tiny wait; warn
	// once and treat it as 0 (shed immediately). The item cap itself is
	// normalized where the queue is constructed.
	if tSettings.BlockAssembly.QueueFullWaitTimeout < 0 {
		logger.Warnf("BlockAssembly.QueueFullWaitTimeout=%s is negative; treating as 0 (shed immediately)", tSettings.BlockAssembly.QueueFullWaitTimeout)
	}

	ba := &BlockAssembly{
		logger:              logger,
		stats:               gocore.NewStat("blockassembly"),
		settings:            tSettings,
		blockchainClient:    blockchainClient,
		txStore:             txStore,
		utxoStore:           utxoStore,
		subtreeStore:        subtreeStore,
		jobStore:            ttlcache.New[chainhash.Hash, *subtreeprocessor.Job](),
		blockSubmissionChan: make(chan *BlockSubmissionRequest),
		lateAnnounce:        make(chan chainhash.Hash, 100),
	}

	for _, opt := range opts {
		opt(ba)
	}

	go ba.jobStore.Start()

	return ba
}

// Health checks the health status of the BlockAssembly service.
//
// Parameters:
//   - ctx: Context for cancellation
//   - checkLiveness: Whether to perform liveness check
//
// Returns:
//   - int: HTTP status code indicating health state
//   - string: Health status message
//   - error: Any error encountered during health check
func (ba *BlockAssembly) Health(ctx context.Context, checkLiveness bool) (int, string, error) {
	if checkLiveness {
		// Liveness answers one question: is this service WEDGED, such that a
		// restart is the only way out? An idle node still beats, so a
		// dependency that is down while the loop is idle stays a readiness
		// matter. A wait inside a block move, reorg or reset beats only on
		// answered calls to the blockchain service, so an outage that lasts
		// through such a wait ages the heartbeat and trips liveness by design.
		// Opt-in, off by default: see the blockassembly_livenessStallTimeout
		// long description (issue 1447).
		if ba.blockAssembler != nil {
			stallTimeout := ba.settings.BlockAssembly.LivenessStallTimeout
			if age, stalled := ba.blockAssembler.heartbeat.Stalled(stallTimeout); stalled {
				// The state names the select case the loop is stuck in
				// (resetting, reorging, reconciling, ...). The 503 body lands
				// nested in the daemon's aggregate JSON, which the kubelet event
				// truncates, so the same line goes to the log as well: it is the
				// trace an operator reads after the restart.
				state := StateStrings[ba.blockAssembler.GetCurrentRunningState()]
				msg := fmt.Sprintf("block assembly main loop has not made progress for %s (limit %s, state %s)", age, stallTimeout, state)

				ba.logger.Warnf("[BlockAssembly][Health] liveness failing: %s", msg)

				return http.StatusServiceUnavailable, msg, nil
			}
		}

		return http.StatusOK, "OK", nil
	}

	// Add readiness checks here. Include dependency checks.
	// If any dependency is not ready, return http.StatusServiceUnavailable
	// If all dependencies are ready, return http.StatusOK
	// A failed dependency check does not imply the service needs restarting
	checks := make([]health.Check, 0, 6)

	// Check if the gRPC server is actually listening and accepting requests
	// Only check if the address is configured (not empty)
	if ba.settings.BlockAssembly.GRPCListenAddress != "" {
		checks = append(checks, health.Check{
			Name: "gRPC Server",
			Check: health.CheckGRPCServerWithSettings(ba.settings.BlockAssembly.GRPCListenAddress, ba.settings, func(ctx context.Context, conn *grpc.ClientConn) error {
				client := blockassembly_api.NewBlockAssemblyAPIClient(conn)
				_, err := client.HealthGRPC(ctx, &blockassembly_api.EmptyMessage{})
				return err
			}),
		})
	}

	if ba.blockchainClient != nil {
		checks = append(checks, health.Check{Name: "BlockchainClient", Check: ba.blockchainClient.Health})
		checks = append(checks, health.Check{Name: "FSM", Check: blockchain.CheckFSM(ba.blockchainClient)})
	}

	if ba.subtreeStore != nil {
		checks = append(checks, health.Check{Name: "SubtreeStore", Check: ba.subtreeStore.Health})
	}

	if ba.txStore != nil {
		checks = append(checks, health.Check{Name: "TxStore", Check: ba.txStore.Health})
	}

	if ba.utxoStore != nil {
		checks = append(checks, health.Check{Name: "UTXOStore", Check: ba.utxoStore.Health})
	}

	return health.CheckAll(ctx, checkLiveness, checks)
}

// HealthGRPC implements the gRPC health check endpoint.
//
// Parameters:
//   - ctx: Context for cancellation
//   - _: Empty message request (unused)
//
// Returns:
//   - *blockassembly_api.HealthResponse: Health check response
//   - error: Any error encountered during health check
func (ba *BlockAssembly) HealthGRPC(ctx context.Context, _ *blockassembly_api.EmptyMessage) (*blockassembly_api.HealthResponse, error) {
	// Add context value to prevent circular dependency when checking gRPC server health
	ctx = context.WithValue(ctx, "skip-grpc-self-check", true)
	status, details, err := ba.Health(ctx, false)

	return &blockassembly_api.HealthResponse{
		Ok:        status == http.StatusOK,
		Details:   details,
		Timestamp: timestamppb.Now(),
	}, errors.WrapGRPC(err)
}

// Init initializes the BlockAssembly service.
//
// Parameters:
//   - ctx: Context for cancellation
//
// Returns:
//   - error: Any error encountered during initialization
func (ba *BlockAssembly) Init(ctx context.Context) (err error) {
	// this is passed into the block assembler and subtree processor where new subtrees are created
	newSubtreeChan := make(chan subtreeprocessor.NewSubtreeRequest, ba.settings.BlockAssembly.NewSubtreeChanBuffer)

	// retry channel for subtrees that failed to be stored
	subtreeRetryChan := make(chan *subtreeRetrySend, ba.settings.BlockAssembly.SubtreeRetryChanBuffer)

	// init the block assembler for this server
	// nil when no txmeta producer is configured, which disables eviction publishing
	txMetaEvictor := subtreeprocessor.NewTxMetaEvictor(ba.logger, ba.txMetaProducer)

	assemblerOpts := []BlockAssemblerOption{WithTxMetaEvictor(txMetaEvictor), WithRetainedSubtrees(ba.retainedSubtrees)}

	// one set, written by the store workers and read by the subtree processor
	if ba.settings.BlockAssembly.StoredPrefixTemplate {
		ba.storedSet = subtreeprocessor.NewStoredSet()
		assemblerOpts = append(assemblerOpts, WithStoredSet(ba.storedSet))

		ba.storeQueue = subtreeprocessor.NewStoreQueue(uint64(max(ba.settings.BlockAssembly.StoreQueueMaxMB, 0)) << 20)
		assemblerOpts = append(assemblerOpts, WithStoreQueue(ba.storeQueue))

		ba.metaSem, ba.writeSem = ba.storeStageSlots()
	}

	// at utxostore_laneMigration shadow the subtree processor keeps each chained subtree's lane
	// bitmaps here, for the rows of the blocks this node mines (lane_rows.go)
	if ba.keepsLanePositions() {
		ba.ownLaneBitmaps.height = func() uint32 {
			if ba.blockAssembler == nil || ba.blockAssembler.utxoStore == nil {
				return 0
			}

			return ba.blockAssembler.utxoStore.GetBlockHeight()
		}

		assemblerOpts = append(assemblerOpts, WithLaneBitmapsKeeper(&ba.ownLaneBitmaps))
	}

	if ba.settings.UtxoStore.LaneMigration.StoresReorgFiles() && !ba.settings.BlockAssembly.StoreTxInpointsForSubtreeMeta {
		ba.logger.Infof("[BlockAssembly:Init] blockassembly_storeTxInpointsForSubtreeMeta is off, subtree meta is stored anyway at utxostore_laneMigration lanes because a reorg reads it")
	}

	ba.blockAssembler, err = NewBlockAssembler(ctx, ba.logger, ba.settings, ba.stats, ba.utxoStore, ba.subtreeStore, ba.blockchainClient, newSubtreeChan,
		assemblerOpts...)
	if err != nil {
		return errors.NewServiceError("failed to init block assembler", err)
	}

	// Apply the skip flag if it was set before Init
	if ba.skipWaitForPendingBlocks {
		ba.blockAssembler.SetSkipWaitForPendingBlocks(true)
	}

	// start background processors
	// Create a fresh done channel per Init so each listener closes the one it
	// owns; this keeps repeated Init calls (e.g. in tests) from double-closing.
	listenerDone := make(chan struct{})
	ba.blockSubmissionListenerDone = listenerDone

	go ba.runSubtreeRetryProcessor(ctx, subtreeRetryChan)
	go ba.runNewSubtreeListener(ctx, newSubtreeChan, subtreeRetryChan)
	go ba.runBlockSubmissionListener(ctx, listenerDone)

	go func() {
		// Stall bookkeeping lives in observeDequeueStall (dequeue_stall.go) so
		// the decision is testable without driving this goroutine's 5s tick.
		var stallState dequeueStallState

		for {
			select {
			case <-ctx.Done():
				ba.logger.Infof("Stopping block assembler metrics updater")
				return
			case <-time.After(5 * time.Second):
				stallState = ba.sampleBlockAssemblerMetrics(stallState, time.Now())

				// Queue-head age is a standalone gauge, not an input to the stall
				// signal, so it is sampled here rather than inside
				// sampleBlockAssemblerMetrics - that function's contract is the
				// stall-state computation, and its unit tests mock only the reads
				// that computation makes.
				prometheusBlockAssemblyQueueHeadAge.Set(ba.blockAssembler.QueueHeadAge().Seconds())

				// Published whether or not the liveness timeout is set, so an
				// operator can measure the worst case the documented rollout asks
				// for before choosing a timeout.
				prometheusBlockAssemblerLivenessHeartbeatAge.Set(ba.blockAssembler.heartbeat.Age().Seconds())
			}
		}
	}()

	return nil
}

// sampleBlockAssemblerMetrics performs one tick of the metrics updater:
// publishes the block assembler gauges, folds the intake-queue observation into
// the stall state, and logs whatever that observation calls for. It returns the
// next stall state.
//
// It is a method rather than inline in the updater goroutine so the tick can be
// driven directly in tests. The goroutine waits on a hard-coded
// time.After(5 * time.Second), so anything left inline is only reachable by a
// test willing to wait out real tick intervals - which is why the reduced
// repeat cadence and the recovery arithmetic went unexercised for so long.
// Taking now as a parameter keeps the whole tick deterministic.
func (ba *BlockAssembly) sampleBlockAssemblerMetrics(stallState dequeueStallState, now time.Time) dequeueStallState {
	prometheusBlockAssemblerTransactions.Set(float64(ba.blockAssembler.TxCount()))

	queueLength := ba.blockAssembler.QueueLength()
	prometheusBlockAssemblerQueuedTransactions.Set(float64(queueLength))

	prometheusBlockAssemblerSubtrees.Set(float64(ba.blockAssembler.SubtreeCount()))

	// Sampled with the rest of the tick so the report can name the cause rather
	// than list candidates: a stale timestamp means a wedged consumer only once
	// the consumer exists. Like the other three, a plain atomic load, so it
	// stays answerable while the consumer's select loop is blocked.
	//
	// Read BEFORE the dequeue timestamp, and the order is load-bearing.
	// SubtreeProcessor.Start stores the re-seeded timestamp and then sets this
	// flag, in that order. Go's atomics are sequentially consistent, so reading
	// the flag first means a true reading guarantees the following load observes
	// the re-seed - small staleness, no incident. Reading the timestamp first
	// admits the one interleaving that lies: a pre-Start timestamp paired with a
	// post-Start flag, which classifies a routine restart as a wedged consumer
	// and warns "intake is growing unbounded" - the exact false alarm this
	// classification exists to prevent. A false reading is honest either way,
	// since the tick is then reported as startup regardless of staleness.
	consumerStarted := ba.blockAssembler.ConsumerStarted()

	// now is sampled before the timestamp is read, so a consumer that stamps in
	// that window leaves staleness fractionally negative. Floor it: a gauge
	// claiming the consumer last ran in the future is nonsense on a dashboard,
	// and zero is the honest reading for "it just ran".
	staleness := now.Sub(ba.blockAssembler.LastDequeueTime())
	if staleness < 0 {
		staleness = 0
	}

	prometheusBlockAssemblerDequeueStalenessSeconds.Set(staleness.Seconds())

	// Captured before the fold, which resets the state on the closing edge.
	stallBeganBeforeConsumerStarted := stallState.beforeConsumerStarted

	stallState, stallEvent, stalledFor := observeDequeueStall(stallState, now, queueLength, staleness, consumerStarted)

	switch stallEvent {
	case dequeueStallBegan, dequeueStallContinues:
		ba.reportDequeueStall(stallEvent, queueLength, staleness, consumerStarted, stallState.sawQueuedWork)
	case dequeueStallEnded:
		// Only the closing edge needs the latch: by here the consumer has
		// necessarily started, so the live reading cannot distinguish a startup
		// gap from a wedge that recovered.
		if stallBeganBeforeConsumerStarted {
			ba.logger.Infof("block assembler intake queue consumer started after %s and is now dequeuing", stalledFor.Round(time.Second))
		} else {
			ba.logger.Infof("block assembler intake queue consumer recovered, was stalled for %s", stalledFor.Round(time.Second))
		}
	case dequeueStallNone:
	}

	return stallState
}

// reportDequeueStall logs the opening or a repeat of a dequeue stall.
//
// Which of the three consumer lifecycle states explains the incident decides
// the message. The two lifecycle faults also fix their own level, because
// there the answer does not depend on depth: a consumer that has not started
// yet is routine startup and reports at info however much is queued behind it,
// and one that has exited is a dead service and reports at error even on an
// empty queue. Only for a consumer that exists and is merely not dequeuing
// does the level follow whether the queue has held work at any point during
// the incident - and there it must, because a consumer that has not reached
// its dequeue branch for the threshold is always worth a record, but only work
// stacking up behind it means anything is at risk. A large moveForwardBlock on
// a quiet node trips the threshold legitimately and reports at info; the same
// staleness with transactions queued is issue #1429 and warns.
//
// The level comes from the incident-wide latch, not from this tick's depth.
// Depth is a single sample of a number the blocking handler is itself draining,
// so keying the level on it directly would let a live incident report at info
// on the ticks that land just after a drain.
//
// consumerStarted is read live by the caller rather than taken from the
// incident's latch, because a startup gap always closes the moment the
// consumer starts - SubtreeProcessor.Start re-seeds the dequeue timestamp - so
// a repeat while it is still false is still startup, and a repeat once it is
// true is a genuine wedge. Only the closing edge needs the latch.
func (ba *BlockAssembly) reportDequeueStall(event dequeueStallEvent, queueLength int64, staleness time.Duration, consumerStarted, sawQueuedWork bool) {
	stale := staleness.Round(time.Second)

	switch {
	case !consumerStarted:
		// Expected on any node whose unmined reload outlasts the threshold, so
		// this is not a warning: gRPC ingest comes up in BlockAssembly.Start,
		// while BlockAssembler.Start only reaches subtreeProcessor.Start after
		// loadUnminedTransactions, which takes minutes on a busy node. Still
		// reported, because a reload that never returns looks exactly like this
		// and would otherwise be silent.
		//
		// The duration is time since the subtree processor was constructed, not
		// how long anything has been queued - on this path nothing has stamped
		// the timestamp since the constructor seeded it. Saying "queued for"
		// would overstate by minutes on a node that starts ingesting late in
		// the reload window.
		if event == dequeueStallBegan {
			ba.logger.Infof("block assembler intake queue has %d transactions queued and the consumer has not started yet - normal during startup while BlockAssembler.Start loads unmined transactions with ingest already accepting; the subtree processor was created %s ago and the queue drains as soon as the consumer starts", queueLength, stale)
		} else {
			ba.logger.Infof("block assembler intake queue consumer still has not started %s after the subtree processor was created, %d transactions queued - if this persists, the unmined transaction reload in BlockAssembler.Start is stuck", stale, queueLength)
		}

	case ba.blockAssembler.ConsumerExited():
		// A different fault with a different remedy, and the reason it has to
		// be told apart: the wedge message sends the operator to find which
		// select branch owns the loop, and here there is no loop. Nothing will
		// drain the queue again for the lifetime of the process, while the
		// service carries on reporting itself healthy.
		ba.logger.Errorf("block assembler intake queue consumer has exited and will not restart - it last reached its dequeue branch %s ago and %d transactions are queued behind it, so block assembly is dead while the service stays up; look for a recovered panic from the subtree processor above, which the dequeue branch is not otherwise protected against", stale, queueLength)

	case sawQueuedWork:
		// Issue #1429 proper: the consumer exists, is not dequeuing, and work
		// is accumulating behind it. Keyed on the latch rather than on this
		// tick's depth, so a blocking handler that drains the queue from inside
		// its own branch cannot quietly downgrade a live incident.
		if event == dequeueStallBegan {
			ba.logger.Warnf("block assembler intake queue has %d transactions queued but the consumer has not dequeued for %s - intake is growing unbounded; the subtree processor's select loop is currently in state %q (reorg/moveForwardBlock/resetBlocks/get* all suppress dequeue, and a state of \"dequeue\" means the branch itself is blocked storing or announcing a subtree)", queueLength, stale, ba.subtreeProcessorStateName())
		} else {
			ba.logger.Warnf("block assembler intake queue still stalled: consumer has not dequeued for %s, %d transactions queued, subtree processor select loop currently in state %q", stale, queueLength, ba.subtreeProcessorStateName())
		}

	default:
		// Stale consumer, and no work has been seen queued at any point in this
		// incident. Nothing is at risk, so this does not page anyone - but the
		// consumer has still been away from its branch for longer than any
		// handler should hold it, which is worth a record on its own. If work
		// does arrive while it is still away, the latch escalates the next
		// report to a warning.
		ba.logger.Infof("block assembler intake queue consumer has not dequeued for %s but no work has queued up behind it, so nothing is at risk - the subtree processor's select loop is currently in state %q", stale, ba.subtreeProcessorStateName())
	}
}

// subtreeProcessorStateName is the human-readable name of the select-loop
// branch the subtree processor is currently in, for the stall messages above.
// A plain atomic load, so it stays answerable while the loop is blocked, which
// is precisely when it is asked for. Unknown values are rendered rather than
// dropped, so a State added without a StateStrings entry degrades to a number
// instead of an empty string in the middle of a diagnostic line.
func (ba *BlockAssembly) subtreeProcessorStateName() string {
	state := ba.blockAssembler.subtreeProcessor.GetCurrentRunningState()
	if name, ok := subtreeprocessor.StateStrings[state]; ok {
		return name
	}

	return fmt.Sprintf("unknown(%d)", state)
}

// GetBlockAssembler returns the BlockAssembler instance.
func (ba *BlockAssembly) GetBlockAssembler() *BlockAssembler {
	return ba.blockAssembler
}

// runSubtreeRetryProcessor handles retry logic for failed subtree storage operations.
// It processes subtrees that failed to be stored and retries them with exponential backoff.
func (ba *BlockAssembly) runSubtreeRetryProcessor(ctx context.Context, subtreeRetryChan chan *subtreeRetrySend) {
	for {
		select {
		case <-ctx.Done():
			ba.logger.Infof("Stopping subtree retry processor")

			// close the gate first: a hand-off that passed its context check sends before the drain below
			gate := ba.retryGate(subtreeRetryChan)
			gate.mu.Lock()
			gate.closed = true
			gate.mu.Unlock()

			// nothing reads the channel after this: cancel what is queued, so each request settles
			for {
				select {
				case subtreeRetry := <-subtreeRetryChan:
					subtreeRetry.cancelled(ctx.Err())
				default:
					return
				}
			}
		case subtreeRetry := <-subtreeRetryChan:
			ba.processSubtreeRetry(ctx, subtreeRetry, subtreeRetryChan)
		}
	}
}

// subtreeStorageWork represents a unit of work for subtree storage workers.
type subtreeStorageWork struct {
	seq      uint64                             // sequence number for ordering notifications
	request  subtreeprocessor.NewSubtreeRequest // the subtree request to process
	doneChan chan *subtreeStorageResult         // channel to signal completion
}

// subtreeStorageResult represents the result of a subtree storage operation.
type subtreeStorageResult struct {
	seq              uint64                             // sequence number for ordering
	request          subtreeprocessor.NewSubtreeRequest // original request
	err              error                              // error from storage operation
	skipNotification bool                               // whether notification should be skipped
	storedOK         bool                               // true if subtree was stored successfully
}

// runNewSubtreeListener handles incoming requests for new subtrees.
// It uses a worker pool for parallel storage and ensures notifications are sent in order.
func (ba *BlockAssembly) runNewSubtreeListener(ctx context.Context, newSubtreeChan <-chan subtreeprocessor.NewSubtreeRequest, subtreeRetryChan chan *subtreeRetrySend) {
	if ba.storeQueue != nil {
		ba.runStoreQueueListener(ctx, subtreeRetryChan)

		return
	}

	numWorkers := ba.settings.BlockAssembly.SubtreeStorageWorkers
	if numWorkers <= 0 {
		numWorkers = 4
	}

	workChan := make(chan *subtreeStorageWork, numWorkers*2)
	resultChan := make(chan *subtreeStorageResult, numWorkers*2)

	// Start storage workers
	var wg sync.WaitGroup
	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ba.subtreeStorageWorker(ctx, func() (*subtreeStorageWork, bool) { work, ok := <-workChan; return work, ok }, subtreeRetryChan, resultChan)
		}()
	}

	// Start notification sender (processes results in order)
	notifyDone := make(chan struct{})
	go func() {
		defer close(notifyDone)
		ba.subtreeNotificationSender(ctx, resultChan)
	}()

	var seq uint64
	for {
		select {
		case <-ctx.Done():
			ba.logger.Infof("Stopping subtree listener")
			close(workChan)
			wg.Wait()
			close(resultChan)
			<-notifyDone
			return

		case newSubtreeRequest := <-newSubtreeChan:
			ba.logger.Infof("[runNewSubtreeListener][%s] New subtree request: %d", newSubtreeRequest.Subtree.RootHash().String(), seq)
			work := &subtreeStorageWork{
				seq:     seq,
				request: newSubtreeRequest,
			}
			seq++

			select {
			case workChan <- work:
			case <-ctx.Done():
				newSubtreeRequest.Done()

				return
			}
		}
	}
}

// runStoreQueueListener is the listener with blockassembly_storedPrefixTemplate on: the workers take
// requests from the store queue themselves, which gives each its sequence number at pickup, so a
// request the queue drops before pickup leaves no gap for the in-order sender to wait on.
func (ba *BlockAssembly) runStoreQueueListener(ctx context.Context, subtreeRetryChan chan *subtreeRetrySend) {
	// A worker holds a request through its meta build and its writes, so there are enough of them
	// to fill both stages. What is in flight stays bounded by the queue's byte limit.
	numWorkers := cap(ba.metaSem) + cap(ba.writeSem)

	resultChan := make(chan *subtreeStorageResult, numWorkers*2)

	var wg sync.WaitGroup
	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ba.subtreeStorageWorker(ctx, func() (*subtreeStorageWork, bool) {
				request, seq, ok := ba.storeQueue.Take(ctx)

				return &subtreeStorageWork{seq: seq, request: request}, ok
			}, subtreeRetryChan, resultChan)
		}()
	}

	notifyDone := make(chan struct{})
	go func() {
		defer close(notifyDone)
		ba.subtreeNotificationSender(ctx, resultChan)
	}()

	<-ctx.Done()
	ba.logger.Infof("Stopping subtree listener")
	wg.Wait()
	close(resultChan)
	<-notifyDone
}

// subtreeStorageWorker processes subtree storage work items in parallel, each taken from next until
// it reports false.
func (ba *BlockAssembly) subtreeStorageWorker(ctx context.Context, next func() (*subtreeStorageWork, bool), subtreeRetryChan chan *subtreeRetrySend, resultChan chan<- *subtreeStorageResult) {
	for work, ok := next(); ok; work, ok = next() {
		select {
		case <-ctx.Done():
			ba.cancelUnstored(work.request, ctx.Err())
			work.request.Done()

			return
		default:
		}

		// Nothing to store: announce a subtree that is stored, in order with the others.
		if work.request.AnnounceOnly {
			select {
			case resultChan <- &subtreeStorageResult{seq: work.seq, request: work.request, storedOK: true}:
			case <-ctx.Done():
				return
			}

			continue
		}

		result := &subtreeStorageResult{
			seq:              work.seq,
			request:          work.request,
			skipNotification: work.request.SkipNotification,
		}

		ba.logger.Infof("[subtreeStorageWorker][%s] Storing subtree (seq=%d)", work.request.Subtree.RootHash().String(), work.seq)

		// Store subtree and meta
		subtreeDone, allDone, err := ba.storeSubtreeData(ctx, work.request, subtreeRetryChan)
		result.err = err

		if err != nil {
			if errors.Is(err, errors.ErrBlobAlreadyExists) {
				// Already exists is success for notification purposes
				result.storedOK = true
				result.err = nil
			} else {
				ba.logger.Errorf("%s", err.Error())
				result.storedOK = false
			}
		} else {
			// Wait for subtree storage to complete (notification can be sent)
			result.storedOK = <-subtreeDone
		}

		// Send result for ordered notification processing
		select {
		case resultChan <- result:
		case <-ctx.Done():
			// the goroutines storeSubtreeData started still read the subtree
			if allDone != nil {
				<-allDone
			}

			work.request.Done()

			return
		}

		// Wait for all work to complete before sending response to caller
		if allDone != nil {
			<-allDone
		}

		// The callback has run, or storeSubtreeData returned early: nothing reads the subtree now
		work.request.Done()

		// Send error back to caller if channel exists.
		sendCallerErr(ctx, work.request.ErrChan, result.err)
		work.request.Answered(result.err)
	}
}

// cancelUnstored settles a request whose store never started as cancelled: its result is posted and
// the store queue stops charging its bytes.
func (ba *BlockAssembly) cancelUnstored(request subtreeprocessor.NewSubtreeRequest, err error) {
	metaApplicable := request.ParentTxMap != nil && ba.settings.SubtreeMetaStored()
	newSubtreeStoreOutcome(request, metaApplicable, nil).abortCancelled(err)
}

// sendCallerErr delivers err on the caller's ErrChan, if any, abandoning the
// send when ctx is cancelled. ErrChan is unbuffered and its receiver (the
// SubtreeProcessor) abandons the matching receive on its own context
// cancellation, so a bare send here would block this worker forever during
// shutdown — which would hang runNewSubtreeListener's wg.Wait() and deadlock
// block-assembly shutdown. Dropping the result once ctx is cancelled is safe:
// the caller is no longer waiting for it. Mirrors the ctx-guarded resultChan
// send above.
func sendCallerErr(ctx context.Context, errChan chan error, err error) {
	if errChan == nil {
		return
	}

	select {
	case errChan <- err:
	case <-ctx.Done():
	}
}

// subtreeNotificationSender sends subtree notifications in order after storage completes.
func (ba *BlockAssembly) subtreeNotificationSender(ctx context.Context, resultChan <-chan *subtreeStorageResult) {
	pending := make(map[uint64]*subtreeStorageResult)
	var nextSeq uint64

	for {
		var result *subtreeStorageResult

		select {
		case hash := <-ba.lateAnnounce:
			// a retry stored a subtree whose first write failed: out of order by nature
			ba.sendSubtreeNotification(ctx, hash)

			continue
		case r, ok := <-resultChan:
			if !ok {
				return
			}

			result = r
		}

		select {
		case <-ctx.Done():
			return
		default:
		}

		pending[result.seq] = result

		// Process all consecutive results we have
		for {
			r, ok := pending[nextSeq]
			if !ok {
				break
			}
			delete(pending, nextSeq)
			nextSeq++

			// Send notification if needed
			if !r.skipNotification && r.storedOK {
				ba.logger.Infof("[BlockAssembly:Init][%s] subtree stored, checking whether to announce it", r.request.Subtree.RootHash().String())
				ba.sendSubtreeNotification(ctx, *r.request.Subtree.RootHash())
			} else {
				ba.logger.Infof("[BlockAssembly:Init][%s] skipping subtree notification (skip=%v, stored=%v)", r.request.Subtree.RootHash().String(), r.skipNotification, r.storedOK)
			}
		}
	}
}

// runBlockSubmissionListener handles incoming block submission requests.
// It processes mining solutions and submits validated blocks to the blockchain.
func (ba *BlockAssembly) runBlockSubmissionListener(ctx context.Context, done chan struct{}) {
	// Signal SubmitMiningSolution that no further submissions will be processed
	// once this listener exits, so it can fail fast instead of blocking. Each
	// listener closes the channel it was given (created per Init) to avoid
	// double-closing a shared channel across repeated Init calls.
	defer close(done)

	for {
		select {
		case <-ctx.Done():
			ba.logger.Infof("Stopping block submission listener")
			return

		case blockSubmission := <-ba.blockSubmissionChan:
			_, err := ba.submitMiningSolution(ctx, blockSubmission)
			if err != nil {
				// Id is whatever the caller sent, so it may not be 32 bytes: converting it to
				// chainhash.Hash would panic before the error reached the caller.
				ba.logger.Warnf("Failed to submit block for job id %s %+v", util.ReverseAndHexEncodeSlice(blockSubmission.Id), err)
			}

			if blockSubmission.responseChan != nil {
				blockSubmission.responseChan <- err
			}

			prometheusBlockAssemblySubmitMiningSolutionCh.Set(float64(len(ba.blockSubmissionChan)))
		}
	}
}

// processSubtreeRetry processes a single subtree retry request, handling both meta and subtree data storage.
func (ba *BlockAssembly) processSubtreeRetry(ctx context.Context, subtreeRetry *subtreeRetrySend, subtreeRetryChan chan *subtreeRetrySend) {
	dah := ba.blockAssembler.utxoStore.GetBlockHeight() + ba.settings.GlobalBlockHeightRetention

	// Store the meta part if present: the lane positions file, then the subtree meta
	if subtreeRetry.holdsMeta() {
		if len(subtreeRetry.subtreePositionsBytes) > 0 {
			if err := ba.storeSubtreePositionsWithRetry(ctx, subtreeRetry, subtreeRetryChan, dah); err != nil {
				ba.countReorgFileWriteFailed(ctx, lane.ReorgFilePositions)
				return
			}

			subtreeRetry.subtreePositionsBytes = nil
		}

		if len(subtreeRetry.subtreeMetaBytes) > 0 {
			if err := ba.storeSubtreeMetaWithRetry(ctx, subtreeRetry, subtreeRetryChan, dah); err != nil {
				ba.countReorgFileWriteFailed(ctx, lane.ReorgFileMeta)
				return
			}

			subtreeRetry.subtreeMetaBytes = nil
		}

		subtreeRetry.outcome.metaStored()
	}

	// Store subtree data
	if len(subtreeRetry.subtreeBytes) > 0 {
		if err := ba.storeSubtreeDataWithRetry(ctx, subtreeRetry, subtreeRetryChan, dah); err != nil {
			return
		}

		subtreeRetry.subtreeBytes = nil
		subtreeRetry.outcome.subtreeStored(subtreeRetry.existed)
	}

	if subtreeRetry.silent {
		return
	}

	ba.announceLate(ctx, subtreeRetry)
}

// storeSubtreePositionsWithRetry attempts to store a subtree's lane positions file, or to update
// the delete-at height of one already there, with retry logic.
func (ba *BlockAssembly) storeSubtreePositionsWithRetry(ctx context.Context, subtreeRetry *subtreeRetrySend, subtreeRetryChan chan *subtreeRetrySend, dah uint32) error {
	err := ba.subtreeStore.Set(ctx,
		subtreeRetry.subtreeHash[:],
		fileformat.FileTypeSubtreeLanePositions,
		subtreeRetry.subtreePositionsBytes,
		options.WithDeleteAt(dah),
	)

	if errors.Is(err, errors.ErrBlobAlreadyExists) {
		err = ba.subtreeStore.SetDAH(ctx, subtreeRetry.subtreeHash[:], fileformat.FileTypeSubtreeLanePositions, dah, ba.reorgFileDAHOptions(fileformat.FileTypeSubtreeLanePositions)...)
	}

	if err != nil {
		ba.logger.Errorf("[BlockAssembly:Init][%s] subtreeRetryChan: failed to retry store subtree lane positions: %s", subtreeRetry.subtreeHash.String(), err)
		subtreeRetry.lastErr = err
		ba.handleRetryLogic(ctx, subtreeRetry, subtreeRetryChan, "subtree lane positions")
	}

	return err
}

// storeSubtreeMetaWithRetry attempts to store subtree metadata with retry logic.
func (ba *BlockAssembly) storeSubtreeMetaWithRetry(ctx context.Context, subtreeRetry *subtreeRetrySend, subtreeRetryChan chan *subtreeRetrySend, dah uint32) error {
	err := ba.subtreeStore.Set(ctx,
		subtreeRetry.subtreeHash[:],
		fileformat.FileTypeSubtreeMeta,
		subtreeRetry.subtreeMetaBytes,
		options.WithDeleteAt(dah),
	)

	if err != nil {
		if errors.Is(err, errors.ErrBlobAlreadyExists) {
			ba.logger.Debugf("[BlockAssembly:Init][%s] subtreeRetryChan: subtree meta already exists, updating DeleteAtHeight", subtreeRetry.subtreeHash.String())
			if dahErr := ba.subtreeStore.SetDAH(ctx, subtreeRetry.subtreeHash[:], fileformat.FileTypeSubtreeMeta, dah, ba.reorgFileDAHOptions(fileformat.FileTypeSubtreeMeta)...); dahErr != nil {
				// a guard for stores whose Set does not refresh the DAH of an existing file (the file store already scheduled it): a failed update is not stored, retried like a failed write
				ba.logger.Errorf("[BlockAssembly:Init][%s] subtreeRetryChan: failed to update subtree meta DAH: %s", subtreeRetry.subtreeHash.String(), dahErr)
				subtreeRetry.lastErr = dahErr
				ba.handleRetryLogic(ctx, subtreeRetry, subtreeRetryChan, "subtree meta DAH update")

				return dahErr
			}

			// an existing meta is a stored meta
			return nil
		}

		ba.logger.Errorf("[BlockAssembly:Init][%s] subtreeRetryChan: failed to retry store subtree meta: %s", subtreeRetry.subtreeHash.String(), err)
		subtreeRetry.lastErr = err
		ba.handleRetryLogic(ctx, subtreeRetry, subtreeRetryChan, "subtree meta")
	}

	return err
}

// storeSubtreeDataWithRetry attempts to store subtree data with retry logic. At shadow it writes
// the subtree's lane bitmaps file first, as storeSubtreeData does, and retries both when that
// write fails.
func (ba *BlockAssembly) storeSubtreeDataWithRetry(ctx context.Context, subtreeRetry *subtreeRetrySend, subtreeRetryChan chan *subtreeRetrySend, dah uint32) error {
	if ba.keepsLanePositions() {
		var err error

		if subtreeRetry.hasLaneBitmaps {
			err = ba.writeLaneBitmapsFile(ctx, lane.SubtreeBitmaps{SubtreeHash: subtreeRetry.subtreeHash, Lanes: subtreeRetry.laneBitmaps}, dah)
		} else {
			err = ba.writeKeptLaneBitmapsFile(ctx, subtreeRetry.subtreeHash, ba.blockAssembler.utxoStore.GetBlockHeight(), dah)
		}

		if err != nil {
			ba.logger.Errorf("[BlockAssembly:Init][%s] subtreeRetryChan: failed to retry store subtree lane bitmaps: %s", subtreeRetry.subtreeHash.String(), err)
			subtreeRetry.lastErr = err
			ba.handleRetryLogic(ctx, subtreeRetry, subtreeRetryChan, "subtree lane bitmaps")

			return err
		}
	}

	err := ba.subtreeStore.Set(ctx,
		subtreeRetry.subtreeHash[:],
		fileformat.FileTypeSubtree,
		subtreeRetry.subtreeBytes,
		options.WithDeleteAt(dah),
	)

	if err != nil {
		if errors.Is(err, errors.ErrBlobAlreadyExists) {
			ba.logger.Debugf("[BlockAssembly:Init][%s] subtreeRetryChan: subtree already exists, updating DeleteAtHeight", subtreeRetry.subtreeHash.String())
			if dahErr := ba.subtreeStore.SetDAH(ctx, subtreeRetry.subtreeHash[:], fileformat.FileTypeSubtree, dah); dahErr != nil {
				ba.logger.Errorf("[BlockAssembly:Init][%s] subtreeRetryChan: failed to update subtree DAH: %s", subtreeRetry.subtreeHash.String(), dahErr)
				subtreeRetry.lastErr = dahErr
				ba.handleRetryLogic(ctx, subtreeRetry, subtreeRetryChan, "subtree DAH update")
				return dahErr
			}

			// An existing subtree is a stored subtree. Like main, the retry does not announce it, even
			// when the earlier write landed but reported failure and so was never announced.
			subtreeRetry.existed = true
			subtreeRetry.silent = true

			return nil
		}

		ba.logger.Errorf("[BlockAssembly:Init][%s] subtreeRetryChan: failed to retry store subtree: %s", subtreeRetry.subtreeHash.String(), err)
		subtreeRetry.lastErr = err
		ba.handleRetryLogic(ctx, subtreeRetry, subtreeRetryChan, "subtree")
	}

	return err
}

// handleRetryLogic manages the retry logic for failed storage operations.
func (ba *BlockAssembly) handleRetryLogic(ctx context.Context, subtreeRetry *subtreeRetrySend, subtreeRetryChan chan *subtreeRetrySend, itemType string) {
	if subtreeRetry.retries > subtreeRetryLimit {
		ba.logger.Errorf("[BlockAssembly:Init][%s] subtreeRetryChan: failed to retry store %s, retries exhausted", subtreeRetry.subtreeHash.String(), itemType)
		subtreeRetry.exhausted()

		return
	}

	subtreeRetry.retries++
	unit := subtreeRetryBackoffUnit // read here, on the retry processor, not in the goroutine
	held := *subtreeRetry           // the parts held now, to settle if the backoff is cut short

	go func() {
		// backoff and wait before re-adding to retry queue
		if err := retry.BackoffAndSleep(ctx, subtreeRetry.retries, 2, unit); err != nil {
			ba.logger.Errorf("[BlockAssembly:Init][%s] subtreeRetryChan: context cancelled", subtreeRetry.subtreeHash.String())
			held.cancelled(err)

			return
		}

		// re-add the subtree to the retry queue, unless the processor has stopped reading it
		ba.sendRetry(ctx, subtreeRetryChan, subtreeRetry)
	}()
}

// sendSubtreeNotification sends a notification about a successfully stored subtree.
// It sends only while the FSM is RUNNING and block assembly does not lag its peers (lagsPeers,
// BA-SUBTREE-027).
func (ba *BlockAssembly) sendSubtreeNotification(ctx context.Context, subtreeHash chainhash.Hash) {
	isRunning, err := ba.blockchainClient.IsFSMCurrentState(ctx, blockchain.FSMStateRUNNING)
	if err != nil {
		ba.logger.Errorf("[BlockAssembly:sendSubtreeNotification][%s] failed to get current state: %s", subtreeHash.String(), err)
		return
	}

	if !isRunning {
		return
	}

	if ba.lagsPeers(ctx) {
		ba.logger.Debugf("[BlockAssembly:sendSubtreeNotification][%s] not announcing the subtree: block assembly lags its peers", subtreeHash.String())
		return
	}

	if err = ba.blockchainClient.SendNotification(ctx, &blockchain.Notification{
		Type:     model.NotificationType_Subtree,
		Hash:     (&subtreeHash)[:],
		Base_URL: "",
		Metadata: &blockchain.NotificationMetadata{
			Metadata: nil,
		},
	}); err != nil {
		ba.logger.Errorf("[BlockAssembly:sendSubtreeNotification][%s] failed to send subtree notification: %s", subtreeHash.String(), err)
	}
}

// subtreeAnnounceMaxLag is how many blocks block assembly's tip may sit below its peers and
// still announce subtrees. Further behind, its subtrees can hold transactions the network has already
// mined, and a peer that has pruned their records takes them back in as unmined. Such a node
// cannot mine a block on the network's tip anyway.
const subtreeAnnounceMaxLag = 3

// subtreeAnnounceLagCheckInterval is how long one read of the peer registry decides the gate,
// so a burst of announcements costs one registry read a second. A var so tests can change it.
var subtreeAnnounceLagCheckInterval = time.Second

// subtreeAnnounceLagCheckTimeout bounds the registry read, so a slow blockchain service holds
// up an announcement by at most this long. A var so tests can shorten it.
var subtreeAnnounceLagCheckTimeout = 2 * time.Second

// announceLagGate holds the last decision of lagsPeers and when it was taken.
type announceLagGate struct {
	mu        sync.Mutex
	checkedAt time.Time
	quiet     bool

	// unchecked is why the last decision announced without comparing heights, empty when it compared them.
	unchecked string
}

// announceUnchecked records that the gate announces without comparing heights, for the given reason,
// and logs it, with err when there is one, when the reason changes. The caller holds gate.mu.
func (ba *BlockAssembly) announceUnchecked(gate *announceLagGate, reason string, err error) bool {
	if gate.unchecked != reason {
		ba.logger.Warnf("[BlockAssembly:sendSubtreeNotification] announcing subtrees without the lag check: %s: %v", reason, err)
	}

	gate.unchecked = reason
	gate.checkedAt = time.Now()
	gate.quiet = false

	return false
}

// lagsPeers returns the latest lag decision, reused for subtreeAnnounceLagCheckInterval after the
// check that took it. A check decides whether block assembly's tip is more than subtreeAnnounceMaxLag
// blocks below the height that more than half of the connected, unbanned teranode peers with a known
// height report. A peer registered before it sent a height reports zero and is left out of the vote. The
// vote covers direct peers only: subtree gossip can also reach nodes beyond them through relays. A
// majority, not the highest peer, limits what one peer on a longer invalid chain, or one that lies
// about its height, can do: it decides the vote only when exactly half of the other peers with a
// known height, rounded up, are ahead (2 of 3, 1 of 2, or always when it is the only one). It fails
// open: with no peer registry, no tip yet, no connected peer with a known height or a failed registry
// read it reports false.
func (ba *BlockAssembly) lagsPeers(ctx context.Context) bool {
	if ba.peerRegistry == nil || ba.blockAssembler == nil {
		return false
	}

	gate := &ba.announceLag

	gate.mu.Lock()
	defer gate.mu.Unlock()

	if !gate.checkedAt.IsZero() && time.Since(gate.checkedAt) < subtreeAnnounceLagCheckInterval {
		return gate.quiet
	}

	header, tip := ba.blockAssembler.CurrentBlock()
	if header == nil || tip > math.MaxUint32-subtreeAnnounceMaxLag {
		return ba.announceUnchecked(gate, "block assembly has no usable tip", errors.NewProcessingError("tip height %d", tip))
	}

	readCtx, cancel := context.WithTimeout(ctx, subtreeAnnounceLagCheckTimeout)
	defer cancel()

	teranodePeers := blockchain_api.TransportType_TRANSPORT_HTTP

	peers, err := ba.peerRegistry.ListPeers(readCtx, &teranodePeers, 0, 0, true, false)
	if err != nil {
		return ba.announceUnchecked(gate, "reading peer heights failed", err)
	}

	connected, ahead := 0, 0

	var highest *blockchain.PeerInfo

	for _, peer := range peers {
		if !peer.IsConnected || peer.Height == 0 {
			continue
		}

		connected++

		if peer.Height > tip+subtreeAnnounceMaxLag {
			ahead++
		}

		if highest == nil || peer.Height > highest.Height {
			highest = peer
		}
	}

	if connected == 0 {
		return ba.announceUnchecked(gate, "no connected teranode peer has reported a height", errors.NewProcessingError("%d peers listed", len(peers)))
	}

	if gate.unchecked != "" {
		ba.logger.Infof("[BlockAssembly:sendSubtreeNotification] the subtree announcement lag check is back on at block assembly tip %d", tip)
	}

	gate.unchecked = ""

	quiet := ahead*2 > connected

	switch {
	case quiet && !gate.quiet:
		ba.logger.Warnf("[BlockAssembly:sendSubtreeNotification] stopping subtree announcements: %d of %d connected peers are more than %d blocks above block assembly tip %d, the highest is %s at %d", ahead, connected, subtreeAnnounceMaxLag, tip, highest.ID, highest.Height)
	case !quiet && gate.quiet:
		ba.logger.Infof("[BlockAssembly:sendSubtreeNotification] resuming subtree announcements: %d of %d connected peers are more than %d blocks above block assembly tip %d", ahead, connected, subtreeAnnounceMaxLag, tip)
	}

	gate.checkedAt = time.Now()
	gate.quiet = quiet

	return quiet
}

// buildSubtreeMeta returns the serialized subtree meta of the subtree in the
// request, or false, after logging why, when it cannot be built.
func (ba *BlockAssembly) buildSubtreeMeta(subtreeRequest subtreeprocessor.NewSubtreeRequest) ([]byte, bool) {
	return ba.buildSubtreeMetaReportingReadError(subtreeRequest, nil, nil)
}

// buildSubtreeMetaReportingReadError is buildSubtreeMeta; it sets *readErr, when readErr is not nil,
// if a read error of the parent tx map was met, the one failure that can clear on its own. When
// lanes is not nil it receives each node's lane positions, as buildSubtreeMetaBytes fills it, and a
// node without them fails the build.
func (ba *BlockAssembly) buildSubtreeMetaReportingReadError(subtreeRequest subtreeprocessor.NewSubtreeRequest, lanes *subtreeLanes, readErr *bool) ([]byte, bool) {
	subtree := subtreeRequest.Subtree

	readFailed := func(node chainhash.Hash, err error) {
		if readErr != nil {
			*readErr = true
		}

		ba.logger.Errorf("[BlockAssembly:storeSubtreeData][%s] error reading parent tx hashes for node %s: %s", subtree.RootHash().String(), node.String(), err)
	}

	// Both pool maps keep the inpoints serialized, so the meta is put together from those bytes
	// without decoding and encoding every tx's inpoints.
	if serialized, ok := subtreeRequest.ParentTxMap.(serializedInpointsMap); ok {
		subtreeMetaBytes, err := buildSubtreeMetaBytes(subtree, serialized, subtreeRequest.DeletedTxs, lanes, readFailed)
		if err != nil {
			ba.logger.Errorf("[BlockAssembly:storeSubtreeData][%s] failed to build subtree meta: %s", subtree.RootHash().String(), err)
			return nil, false
		}

		return subtreeMetaBytes, true
	}

	subtreeMeta := subtreepkg.NewSubtreeMeta(subtreeRequest.Subtree)

	if lanes != nil {
		lanes.reset(len(subtree.Nodes))
	}

	// A map that returns its read errors is read that way, so the error reaches us
	// instead of being recorded on the map, where it would be
	// misattributed to whichever subtree processor operation happens to
	// check the map's pending error next (this runs in a background
	// goroutine, concurrently with the processor).
	parentTxMapWithErr, parentTxMapSupportsErr := subtreeRequest.ParentTxMap.(interface {
		GetWithErr(hash chainhash.Hash) (*subtreepkg.TxInpoints, bool, error)
	})

	for idx, node := range subtreeRequest.Subtree.Nodes {
		if !node.Hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) {
			var (
				txInpoints *subtreepkg.TxInpoints
				found      bool
			)

			if parentTxMapSupportsErr {
				var getErr error

				txInpoints, found, getErr = parentTxMapWithErr.GetWithErr(node.Hash)
				if getErr != nil {
					readFailed(node.Hash, getErr)
				}
			} else {
				txInpoints, found = subtreeRequest.ParentTxMap.Get(node.Hash)
			}

			var positions lane.TxPositions

			if found && lanes != nil {
				positions = subtreeRequest.ParentTxMap.Positions(node.Hash)
			}

			if !found && subtreeRequest.DeletedTxs != nil {
				// Fallback: check if transaction was deleted during async storage
				var deletedTx subtreeprocessor.DeletedTx
				deletedTx, found = subtreeRequest.DeletedTxs.Get(node.Hash)
				if found {
					txInpoints = &deletedTx.Inpoints
					positions = deletedTx.Positions
				}
			}
			if !found {
				ba.logger.Errorf("[BlockAssembly:storeSubtreeData][%s] failed to find parent tx hashes for node %s: parent transaction not found in ParentTxMap or DeletedTxs", subtreeRequest.Subtree.RootHash().String(), node.Hash.String())
				return nil, false
			}

			if err := subtreeMeta.SetTxInpoints(idx, *txInpoints); err != nil {
				ba.logger.Errorf("[BlockAssembly:storeSubtreeData][%s] failed to set parent tx hashes: %s", node.Hash.String(), err)
				return nil, false
			}

			if lanes != nil {
				from := len(lanes.parents)
				lanes.parents = append(lanes.parents, positions.Parents...)

				if err := lanes.set(idx, node.Hash, positions.Own, from, uint32(len(txInpoints.ParentTxHashes))); err != nil { //nolint:gosec // a parent count
					ba.logger.Errorf("[BlockAssembly:storeSubtreeData][%s] failed to build subtree meta: %s", subtreeRequest.Subtree.RootHash().String(), err)
					return nil, false
				}
			}
		} else if lanes != nil {
			lanes.own[idx] = lane.None
		}
	}

	subtreeMetaBytes, err := subtreeMeta.Serialize()
	if err != nil {
		ba.logger.Errorf("[BlockAssembly:storeSubtreeData][%s] failed to serialize subtree meta: %s", subtree.RootHash().String(), err)
		return nil, false
	}

	return subtreeMetaBytes, true
}

// storeStageSlots makes the slots of the meta stage and the writer stage from the settings.
func (ba *BlockAssembly) storeStageSlots() (meta, writes chan struct{}) {
	storageWorkers := ba.settings.BlockAssembly.SubtreeStorageWorkers
	if storageWorkers <= 0 {
		storageWorkers = 4
	}

	metaWidth := ba.settings.BlockAssembly.SubtreeStorageMetaWorkers
	if metaWidth <= 0 {
		metaWidth = runtime.GOMAXPROCS(0)
	}

	// Default: the write concurrency of the old path, where each worker has a subtree write and a
	// meta write in flight.
	writers := ba.settings.BlockAssembly.SubtreeStorageWriters
	if writers <= 0 {
		writers = 2 * storageWorkers
	}

	return make(chan struct{}, metaWidth), make(chan struct{}, writers)
}

// acquireStage takes a slot of a stage, waiting for one, and returns the function that gives it
// back. A nil stage has no limit.
func acquireStage(ctx context.Context, stage chan struct{}) (release func(), err error) {
	if stage == nil {
		return func() {}, nil
	}

	select {
	case stage <- struct{}{}:
		return func() { <-stage }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// setStaged is a write to the subtree store that holds a slot of the writer stage while it runs. It
// observes the step metric of the write (subtree_write, meta_write) from the moment it has the slot,
// so the metric leaves out the slot wait, as meta_build does.
func (ba *BlockAssembly) setStaged(ctx context.Context, stage chan struct{}, step string, key []byte, fileType fileformat.FileType, value []byte, dah uint32) error {
	release, err := acquireStage(ctx, stage)
	if err != nil {
		return err
	}
	defer release()

	writeStart := time.Now()
	defer func() {
		prometheusBlockAssemblySubtreeStoreStep.WithLabelValues(step).Observe(time.Since(writeStart).Seconds())
	}()

	return ba.subtreeStore.Set(ctx, key, fileType, value, options.WithDeleteAt(dah))
}

// stagesFor is the meta and writer slots a request goes through. A snapshot has none: the subtree
// processor waits for it, so it must not queue behind the chain writes of a reorg.
func (ba *BlockAssembly) stagesFor(req subtreeprocessor.NewSubtreeRequest) (meta, writes chan struct{}) {
	if req.Class == subtreeprocessor.StoreClassSnapshot {
		return nil, nil
	}

	return ba.metaSem, ba.writeSem
}

// setDAHStaged is SetDAH holding a slot of the writer stage, so a DAH update of a stored subtree or
// meta counts against the writers like a first write. Lane bitmap writes, retries and snapshots
// take no slot.
func (ba *BlockAssembly) setDAHStaged(ctx context.Context, stage chan struct{}, key []byte, fileType fileformat.FileType, dah uint32) error {
	release, err := acquireStage(ctx, stage)
	if err != nil {
		return err
	}
	defer release()

	return ba.subtreeStore.SetDAH(ctx, key, fileType, dah, ba.reorgFileDAHOptions(fileType)...)
}

// reorgFileDAHOptions are the options of a delete-at update of fileType. At utxostore_laneMigration
// lanes a lane positions or meta file only moves later: block validation's mined step moves both to
// the block's height plus the retention, which a lagging block assembly height must not pull back.
func (ba *BlockAssembly) reorgFileDAHOptions(fileType fileformat.FileType) []options.FileOption {
	if ba.storesReorgFiles() && (fileType == fileformat.FileTypeSubtreeLanePositions || fileType == fileformat.FileTypeSubtreeMeta) {
		return []options.FileOption{options.WithExtendOnly()}
	}

	return nil
}

// retryGate orders hand-offs to one retry channel before its processor's exit drain: a hand-off
// sends holding the read lock, and the processor closes the gate under the write lock before it drains.
type retryGate struct {
	mu     sync.RWMutex
	closed bool
}

func (ba *BlockAssembly) retryGate(ch chan *subtreeRetrySend) *retryGate {
	gate, _ := ba.retryGates.LoadOrStore(ch, &retryGate{})

	return gate.(*retryGate)
}

// sendRetry hands an entry to the retry processor, giving up when ctx ends so shutdown cannot hang on
// a full channel. An entry it gave up on settles its parts as cancelled, so the request still settles.
func (ba *BlockAssembly) sendRetry(ctx context.Context, ch chan *subtreeRetrySend, entry *subtreeRetrySend) {
	// held across the check and the send, so the retry processor's exit drain runs after the send
	gate := ba.retryGate(ch)
	gate.mu.RLock()
	defer gate.mu.RUnlock()

	if gate.closed {
		entry.cancelled(context.Canceled)

		return
	}

	// with room in the channel, select would pick the send or the end at random, and a send after the
	// retry processor's exit drain is never read
	if err := ctx.Err(); err != nil {
		entry.cancelled(err)

		return
	}

	if ba.afterRetryContextCheck != nil {
		ba.afterRetryContextCheck()
	}

	select {
	case ch <- entry:
	case <-ctx.Done():
		entry.cancelled(ctx.Err())
	}
}

// storeSubtreeMeta builds, writes and settles the meta part of a request: stored, handed to the
// retry channel with its bytes when the write failed, or failed when the build did.
func (ba *BlockAssembly) storeSubtreeMeta(ctx context.Context, subtreeRequest subtreeprocessor.NewSubtreeRequest, dah uint32, outcome *subtreeStoreOutcome, subtreeRetryChan chan *subtreeRetrySend) {
	subtree := subtreeRequest.Subtree

	metaStage, writeStage := ba.stagesFor(subtreeRequest)

	// the slot is taken before the timer starts: meta_build is the build and its retries, without the slot wait
	releaseBuild, acquireErr := acquireStage(ctx, metaStage)
	if acquireErr != nil {
		// ctx ended while waiting for a slot: nothing was built, which is no store failure
		outcome.cancel(errors.NewProcessingError("[BlockAssembly:storeSubtreeData][%s] subtree meta not built: %s", subtree.RootHash().String(), acquireErr.Error()))

		return
	}

	buildStart := time.Now()

	subtreeMetaBytes, ok := ba.buildSubtreeMetaWithRetry(ctx, subtreeRequest, nil)
	releaseBuild()

	if !ok {
		// A build that ended because the context did (a shutdown during its backoff) is cancelled,
		// not failed, as a cancelled write retry is.
		if ctxErr := ctx.Err(); ctxErr != nil {
			outcome.cancel(ctxErr)

			return
		}

		err := errors.NewProcessingError("[BlockAssembly:storeSubtreeData][%s] failed to build subtree meta", subtree.RootHash().String())

		// a reset cleared the map the meta is built from: its own side effect, not a store failure
		if subtreeRequest.Superseded() {
			outcome.cancel(err)
		} else {
			outcome.fail(err)
		}

		return
	}

	// only a build that produced the meta is timed
	prometheusBlockAssemblySubtreeStoreStep.WithLabelValues("meta_build").Observe(time.Since(buildStart).Seconds())

	err := ba.setStaged(ctx, writeStage, "meta_write", subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, subtreeMetaBytes, dah)

	if err != nil {
		if errors.Is(err, errors.ErrBlobAlreadyExists) {
			ba.logger.Debugf("[BlockAssembly:storeSubtreeData][%s] subtree meta already exists, updating DeleteAtHeight", subtree.RootHash().String())

			dahErr := ba.setDAHStaged(ctx, writeStage, subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, dah)

			switch {
			case dahErr == nil:
				outcome.metaStored()
			case ctx.Err() != nil:
				// a shutdown cut the update short: no store failure
				outcome.cancel(ctx.Err())
			default:
				// a guard for stores whose Set does not refresh the DAH of an existing file (the file store already scheduled it): a failed update is not stored, and the retry meets the existing meta and updates it again
				ba.logger.Errorf("[BlockAssembly:storeSubtreeData][%s] failed to update subtree meta DAH: %s", subtree.RootHash().String(), dahErr)
				outcome.toRetry()
				ba.sendRetry(ctx, subtreeRetryChan, &subtreeRetrySend{
					subtreeHash:      *subtree.RootHash(),
					subtreeMetaBytes: subtreeMetaBytes,
					retries:          0,
					outcome:          outcome,
					silent:           true, // the subtree was announced when its own write succeeded
					lastErr:          dahErr,
				})
			}
		} else {
			ba.logger.Errorf("[BlockAssembly:storeSubtreeData][%s] failed to store subtree meta: %s", subtree.RootHash().String(), err)
			outcome.toRetry()
			ba.sendRetry(ctx, subtreeRetryChan, &subtreeRetrySend{
				subtreeHash:      *subtree.RootHash(),
				subtreeMetaBytes: subtreeMetaBytes,
				retries:          0,
				outcome:          outcome,
				silent:           true, // the subtree was announced when its own write succeeded
				lastErr:          err,
			})
		}

		return
	}

	outcome.metaStored()
}

// storeReorgFiles builds a subtree's lane positions file and meta from one pass over its nodes and
// writes them, positions first, at utxostore_laneMigration lanes, where a reorg reads both. It
// settles the request's meta part: stored when both are written, failed when they cannot be built,
// which leaves both unwritten, or cancelled when the build was superseded or the context ended.
// When the store does not take a write or a delete-at update, it leaves the part open and returns a
// retry entry holding both files, for the caller to queue.
func (ba *BlockAssembly) storeReorgFiles(ctx context.Context, subtreeRequest subtreeprocessor.NewSubtreeRequest, dah uint32, outcome *subtreeStoreOutcome) *subtreeRetrySend {
	subtree := subtreeRequest.Subtree
	root := subtree.RootHash()

	metaStage, writeStage := ba.stagesFor(subtreeRequest)

	// the slot is taken before the timer starts, as in storeSubtreeMeta
	releaseBuild, acquireErr := acquireStage(ctx, metaStage)
	if acquireErr != nil {
		outcome.cancel(errors.NewProcessingError("[BlockAssembly:storeSubtreeData][%s] subtree lane positions and meta not built: %s", root.String(), acquireErr.Error()))

		return nil
	}

	buildStart := time.Now()
	lanes := &subtreeLanes{}

	var positionsBytes []byte

	metaBytes, ok := ba.buildSubtreeMetaWithRetry(ctx, subtreeRequest, lanes)
	if ok {
		var err error

		if positionsBytes, err = lane.EncodeSubtreeLanes(subtree, lanes.own, lanes.parents, lanes.parentCount); err != nil {
			ba.logger.Errorf("[BlockAssembly:storeSubtreeData][%s] failed to encode subtree lane positions: %s", root.String(), err)

			ok = false
		}
	}

	releaseBuild()

	if !ok {
		if ctxErr := ctx.Err(); ctxErr != nil {
			outcome.cancel(ctxErr)

			return nil
		}

		err := errors.NewProcessingError("[BlockAssembly:storeSubtreeData][%s] failed to build subtree lane positions and meta", root.String())

		// a reset cleared the map they are built from: its own side effect, not a store failure
		if subtreeRequest.Superseded() {
			outcome.cancel(err)
		} else {
			lane.CountReorgFileFailure(lane.ReorgFilePositions, lane.ReorgFileBuildFailed)
			lane.CountReorgFileFailure(lane.ReorgFileMeta, lane.ReorgFileBuildFailed)
			outcome.fail(err)
		}

		return nil
	}

	prometheusBlockAssemblySubtreeStoreStep.WithLabelValues("meta_build").Observe(time.Since(buildStart).Seconds())

	for _, file := range []struct {
		name     string
		step     string
		fileType fileformat.FileType
		data     []byte
	}{
		{lane.ReorgFilePositions, "positions_write", fileformat.FileTypeSubtreeLanePositions, positionsBytes},
		{lane.ReorgFileMeta, "meta_write", fileformat.FileTypeSubtreeMeta, metaBytes},
	} {
		err := ba.setStaged(ctx, writeStage, file.step, root[:], file.fileType, file.data, dah)
		if errors.Is(err, errors.ErrBlobAlreadyExists) {
			err = ba.setDAHStaged(ctx, writeStage, root[:], file.fileType, dah)
		}

		if err != nil {
			ba.logger.Errorf("[BlockAssembly:storeSubtreeData][%s] failed to store subtree %s file: %s", root.String(), file.name, err)
			ba.countReorgFileWriteFailed(ctx, file.name)

			return &subtreeRetrySend{
				subtreeHash:           *root,
				subtreePositionsBytes: positionsBytes,
				subtreeMetaBytes:      metaBytes,
				outcome:               outcome,
				lastErr:               err,
			}
		}
	}

	outcome.metaStored()

	return nil
}

// keepExistingReorgFiles is the positions and meta half of storing, at utxostore_laneMigration
// lanes, a subtree the store already has. Both files are checked for, and when either is missing
// both are built and written from the request's maps; a write the store does not take is queued as
// an entry of the two files alone. positionsDAHErr and metaDAHErr are what the first delete-at
// updates returned: with both files there, a failed one is tried once more.
func (ba *BlockAssembly) keepExistingReorgFiles(ctx context.Context, subtreeRequest subtreeprocessor.NewSubtreeRequest, dah uint32, outcome *subtreeStoreOutcome, subtreeRetryChan chan *subtreeRetrySend, positionsDAHErr, metaDAHErr error) {
	root := subtreeRequest.Subtree.RootHash()
	_, writeStage := ba.stagesFor(subtreeRequest)

	files := []struct {
		name     string
		fileType fileformat.FileType
		dahErr   error
	}{
		{lane.ReorgFilePositions, fileformat.FileTypeSubtreeLanePositions, positionsDAHErr},
		{lane.ReorgFileMeta, fileformat.FileTypeSubtreeMeta, metaDAHErr},
	}

	for _, file := range files {
		found, err := ba.subtreeStore.Exists(ctx, root[:], file.fileType)
		if err != nil {
			ba.logger.Warnf("[BlockAssembly:storeSubtreeData][%s] could not check the subtree %s file: %s", root.String(), file.name, err)
			outcome.fail(errors.NewStorageError("[BlockAssembly:storeSubtreeData][%s] could not check the subtree %s file", root.String(), file.name, err))

			return
		}

		if !found {
			if entry := ba.storeReorgFiles(ctx, subtreeRequest, dah, outcome); entry != nil {
				entry.silent = true

				outcome.toRetry()
				ba.sendRetry(ctx, subtreeRetryChan, entry)
			}

			return
		}
	}

	for _, file := range files {
		if file.dahErr == nil {
			continue
		}

		if err := ba.setDAHStaged(ctx, writeStage, root[:], file.fileType, dah); err != nil {
			if ctx.Err() != nil {
				outcome.cancel(ctx.Err())

				return
			}

			ba.logger.Errorf("[BlockAssembly:storeSubtreeData][%s] failed to update the DAH of an existing subtree %s file: %s", root.String(), file.name, err)
			ba.countReorgFileWriteFailed(ctx, file.name)
			outcome.fail(errors.NewStorageError("[BlockAssembly:storeSubtreeData][%s] could not update the subtree %s file DAH", root.String(), file.name, err))

			return
		}
	}

	outcome.metaStored()
}

// countReorgFileWriteFailed counts, at utxostore_laneMigration lanes, a lane positions or meta
// write, or its delete-at update, that the subtree store did not take. One a shutdown cut short is
// not counted.
func (ba *BlockAssembly) countReorgFileWriteFailed(ctx context.Context, file string) {
	if ba.storesReorgFiles() && ctx.Err() == nil {
		lane.CountReorgFileFailure(file, lane.ReorgFileWriteFailed)
	}
}

// retainedSubtrees lists the subtrees the subtree processor must not unmap yet: those of
// every cached mining job, which SubmitMiningSolution and GetCandidateBlock read for as long
// as the job lives, and those a request still reads after its job left the store or before
// it was stored (readerPins). It reads the live jobs, so there is no count to leak when a job
// expires, is replaced or is deleted. Items() neither extends a job's TTL nor returns an
// expired job. Jobs built from the same snapshot share one backing array, which is listed once.
//
// The two reads happen under retainMu, as holdJob's lookup and pin do, so a request is either
// pinned before the snapshot or finds its job after it.
func (ba *BlockAssembly) retainedSubtrees() []*subtreepkg.Subtree {
	ba.retainMu.Lock()
	defer ba.retainMu.Unlock()

	retained := ba.readerPins.Pinned()

	if ba.afterPinnedRead != nil {
		ba.afterPinnedRead()
	}

	listed := make(map[**subtreepkg.Subtree]int)

	for _, item := range ba.jobStore.Items() {
		subtrees := item.Value().Subtrees
		if len(subtrees) == 0 || listed[&subtrees[0]] >= len(subtrees) {
			continue
		}

		listed[&subtrees[0]] = len(subtrees)
		retained = append(retained, subtrees...)
	}

	return retained
}

// holdJob returns the job stored under id with its subtrees pinned in hold, or nil when there is
// none. The lookup and the pin are one step under retainMu, which retainedSubtrees also holds
// across both of its reads, so no retirement can miss both owners of the job's subtrees:
//   - A snapshot taken before this step either listed the job, or ran before the job was stored.
//     In the second case the request that stored it still held its pin when the snapshot read
//     readerPins, or took it after, and then the subtrees were not retired yet, because
//     the pin is taken on data the processor still holds.
//   - A snapshot taken after this step lists the pin, whatever happens to the job then.
//
// A job found here was therefore never closed, and no re-check is needed after the pin.
func (ba *BlockAssembly) holdJob(hold *subtreeprocessor.SubtreeHold, id chainhash.Hash) *subtreeprocessor.Job {
	ba.retainMu.Lock()
	defer ba.retainMu.Unlock()

	item := ba.jobStore.Get(id)
	if item == nil {
		return nil
	}

	job := item.Value()
	hold.Pin(job.Subtrees...)

	return job
}

// storeSubtreeData stores the subtree data and metadata to the blob store.
// It returns two channels:
//   - subtreeDone: signals when subtree storage is complete (bool = success)
//   - allDone: signals when all work including meta storage is complete
//
// Parameters:
//   - ctx: Context for the storage operation
//   - subtreeRequest: Request containing the subtree to store and associated metadata
//   - subtreeRetryChan: Channel for queuing failed storage attempts for retry
//
// Returns:
//   - subtreeDone: Channel that sends true when subtree stored OK, false on failure
//   - allDone: Channel that closes when all work is complete
//   - err: Any error encountered during setup
func (ba *BlockAssembly) storeSubtreeData(ctx context.Context, subtreeRequest subtreeprocessor.NewSubtreeRequest, subtreeRetryChan chan *subtreeRetrySend) (subtreeDone <-chan bool, allDone <-chan struct{}, err error) {
	subtree := subtreeRequest.Subtree

	ctx, _, deferFn := tracing.Tracer("blockassembly").Start(ctx, "storeSubtreeData",
		tracing.WithParentStat(ba.stats),
		tracing.WithHistogram(prometheusBlockAssemblerSubtreeStoredHist),
		tracing.WithDebugLogMessage(ba.logger, "[BlockAssembly:storeSubtreeData][%s] storing subtree: len %d", subtree.RootHash().String(), subtree.Length()),
	)
	defer deferFn()

	// The typed result of this request, posted to subtreeRequest.Result once its store is settled
	metaApplicable := subtreeRequest.ParentTxMap != nil && ba.settings.SubtreeMetaStored()
	outcome := newSubtreeStoreOutcome(subtreeRequest, metaApplicable, ba.lateAnnounce)
	outcome.logger = ba.logger
	if ba.storedSet != nil {
		outcome.track(ba.storedSet, *subtree.RootHash())
	}

	_, writeStage := ba.stagesFor(subtreeRequest)

	// At utxostore_laneMigration lanes a reorg undoes a block from each subtree's meta and lane
	// positions file, so both are stored before the subtree file.
	reorgFiles := metaApplicable && ba.storesReorgFiles()

	// At utxostore_laneMigration shadow the subtree's lane bitmaps, kept when the subtree processor
	// chained it, are written before the subtree file (lane_rows.go).
	lanes := ba.keepsLanePositions()

	// Check whether this subtree already exists in the store
	if ok, _ := ba.subtreeStore.Exists(ctx, subtree.RootHash()[:], fileformat.FileTypeSubtree); ok {
		ba.logger.Debugf("[BlockAssembly:storeSubtreeData][%s] subtree already exists, updating DeleteAtHeight", subtree.RootHash().String())
		height := ba.blockAssembler.utxoStore.GetBlockHeight()
		dah := height + ba.settings.GlobalBlockHeightRetention
		if err := ba.setDAHStaged(ctx, writeStage, subtree.RootHash()[:], fileformat.FileTypeSubtree, dah); err != nil {
			err = errors.NewProcessingError("[BlockAssembly:storeSubtreeData][%s] failed to update subtree DAH", subtree.RootHash().String(), err)
			if ctx.Err() != nil {
				// the wait for a writer slot ended with the context: a shutdown, no store failure
				outcome.abortCancelled(err)
			} else {
				outcome.abort(err)
			}

			return nil, nil, err
		}
		var metaDAHErr error // an existing meta whose DAH could not be updated is not reported as stored

		if err := ba.setDAHStaged(ctx, writeStage, subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, dah); err != nil {
			if ctx.Err() != nil {
				// a shutdown cut the meta's update short: it is not known to be kept
				err = errors.NewProcessingError("[BlockAssembly:storeSubtreeData][%s] failed to update subtree meta DAH", subtree.RootHash().String(), err)
				outcome.abortCancelled(err)

				return nil, nil, err
			}

			ba.logger.Debugf("[BlockAssembly:storeSubtreeData][%s] could not update subtree meta DAH (meta may not exist): %s", subtree.RootHash().String(), err)
			metaDAHErr = err
		}

		var positionsDAHErr error

		if ba.storesReorgFiles() {
			if err := ba.setDAHStaged(ctx, writeStage, subtree.RootHash()[:], fileformat.FileTypeSubtreeLanePositions, dah); err != nil {
				if ctx.Err() != nil {
					err = errors.NewProcessingError("[BlockAssembly:storeSubtreeData][%s] failed to update subtree lane positions DAH", subtree.RootHash().String(), err)
					outcome.abortCancelled(err)

					return nil, nil, err
				}

				ba.logger.Debugf("[BlockAssembly:storeSubtreeData][%s] could not update subtree lane positions DAH (the file may not exist): %s", subtree.RootHash().String(), err)
				positionsDAHErr = err
			}
		}

		if lanes {
			ba.keepExistingSubtreeLaneBitmaps(ctx, *subtree.RootHash(), height, dah)
		}

		outcome.subtreeStored(true)

		if reorgFiles {
			ba.keepExistingReorgFiles(ctx, subtreeRequest, dah, outcome, subtreeRetryChan, positionsDAHErr, metaDAHErr)
		} else if metaApplicable {
			// Stored means both files: report whether the meta is there, checked only for a caller
			// that reads the result or the stored set. A missing one is not rebuilt, unless the stored
			// set needs it: a subtree whose file landed and whose meta failed is sent again by the
			// processor and would never reach the set otherwise. The build runs here, before the
			// caller is answered, so every waiter on ErrChan or Result waits for it: a fork reorg's
			// store pass waits for the subtrees it awaits (every chained subtree, or the first K0 when the cut
			// and blockassembly_reorgAwaitedSubtrees are on), and right after the forward steps a meta is
			// often still in flight, so the reorg can build it a second time here, and a failed write
			// can block on a full subtreeRetryChan. The processor's re-send does not wait, and reads
			// the live maps like every first-write meta build. A reset that clears them supersedes the
			// request, and the build then ends as cancelled, not failed. It also delays the ordered
			// announcements behind this request by one meta build; only a re-send, which announces only when
			// an earlier announcement was lost, or a rare late send finds a subtree without its meta.
			if subtreeRequest.Result == nil && ba.storedSet == nil {
				outcome.metaAbsent()
			} else if metaExists, existsErr := ba.subtreeStore.Exists(ctx, subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta); existsErr != nil {
				ba.logger.Warnf("[BlockAssembly:storeSubtreeData][%s] could not check the subtree meta: %s", subtree.RootHash().String(), existsErr)
				outcome.fail(errors.NewStorageError("[BlockAssembly:storeSubtreeData][%s] could not check the subtree meta", subtree.RootHash().String(), existsErr))
			} else if metaExists {
				// the first update may have found no meta that a concurrent request wrote since, or failed
				// once: the meta is stored once an update of its DAH has landed
				if metaDAHErr != nil {
					metaDAHErr = ba.setDAHStaged(ctx, writeStage, subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, dah)
				}

				switch {
				case metaDAHErr == nil:
					outcome.metaStored()
				case ctx.Err() != nil:
					outcome.cancel(ctx.Err())
				default:
					ba.logger.Errorf("[BlockAssembly:storeSubtreeData][%s] failed to update subtree meta DAH of an existing meta: %s", subtree.RootHash().String(), metaDAHErr)
					outcome.fail(errors.NewStorageError("[BlockAssembly:storeSubtreeData][%s] could not update the subtree meta DAH", subtree.RootHash().String(), metaDAHErr))
				}
			} else if ba.storedSet != nil {
				ba.storeSubtreeMeta(ctx, subtreeRequest, dah, outcome, subtreeRetryChan)
			} else {
				outcome.metaAbsent()
			}
		}

		return nil, nil, errors.ErrBlobAlreadyExists
	}

	// Serialize subtree
	subtreeBytes, err := subtree.Serialize()
	if err != nil {
		err = errors.NewProcessingError("[BlockAssembly:storeSubtreeData][%s] failed to serialize subtree", subtree.RootHash().String(), err)
		outcome.abort(err)

		return nil, nil, err
	}

	height := ba.blockAssembler.utxoStore.GetBlockHeight()
	dah := height + ba.settings.GlobalBlockHeightRetention

	subtreeDoneCh := make(chan bool, 1)
	subtreeStorageDone := make(chan struct{}) // Separate signal for coordinator
	metaDoneCh := make(chan struct{})
	allDoneCh := make(chan struct{})

	// laneBitmapsDone is closed once the write of the subtree's lane bitmaps has finished or failed.
	// The subtree file waits for it, as subtree validation's does, so a subtree file is never
	// written before its lane bitmaps are. A write the store refused (laneBitmapsErr) leaves the
	// subtree file to the retry processor, which writes the bitmaps file first, as a failed subtree
	// file write does. Without lanes it is closed now and nothing waits.
	laneBitmapsDone := make(chan struct{})

	var laneBitmapsErr error

	// The kept bitmaps are read once, here: the write and every retry queued for this request use
	// them, so they cannot age out of memory in between.
	laneBitmaps, hasLaneBitmaps := ba.laneRetryBitmaps(*subtree.RootHash())

	if lanes {
		go func() {
			defer close(laneBitmapsDone)

			laneBitmapsErr = ba.writeCapturedLaneBitmapsFile(ctx, *subtree.RootHash(), laneBitmaps, hasLaneBitmaps, height, dah)
		}()
	} else {
		close(laneBitmapsDone)
	}

	// reorgEntry is what the store did not take of the lane positions file and meta, set before
	// metaDoneCh is closed.
	var reorgEntry *subtreeRetrySend

	// Build, serialize, and store the subtree meta, at lanes with the lane positions file, in
	// background
	switch {
	case reorgFiles:
		go func() {
			defer close(metaDoneCh)

			reorgEntry = ba.storeReorgFiles(ctx, subtreeRequest, dah, outcome)
		}()
	case metaApplicable:
		go func() {
			defer close(metaDoneCh)

			ba.storeSubtreeMeta(ctx, subtreeRequest, dah, outcome, subtreeRetryChan)
		}()
	default:
		close(metaDoneCh)
	}

	// Store subtree in background
	go func() {
		defer close(subtreeStorageDone) // Signal coordinator when done

		// at shadow, after the subtree's lane bitmaps
		<-laneBitmapsDone

		// at lanes, after the lane positions file and the meta, holding no writer slot meanwhile
		if reorgFiles {
			<-metaDoneCh
		}

		if laneBitmapsErr != nil || reorgEntry != nil {
			// one entry carries the subtree file with whatever goes before it
			entry := reorgEntry
			if entry == nil {
				entry = &subtreeRetrySend{subtreeHash: *subtree.RootHash(), outcome: outcome}
			}

			entry.subtreeBytes, entry.laneBitmaps, entry.hasLaneBitmaps = subtreeBytes, laneBitmaps, hasLaneBitmaps

			if laneBitmapsErr != nil {
				entry.lastErr = laneBitmapsErr
			}

			ba.logger.Errorf("[BlockAssembly:storeSubtreeData][%s] failed to store subtree: %s", subtree.RootHash().String(), entry.lastErr)
			// settled by the retry, as a failed subtree file write is, or cancelled if the shutdown
			// keeps it from being queued
			outcome.toRetry()
			ba.sendRetry(ctx, subtreeRetryChan, entry)
			subtreeDoneCh <- false
			close(subtreeDoneCh)

			return
		}

		storedOK := true
		err := ba.setStaged(ctx, writeStage, "subtree_write", subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes, dah)

		if err != nil {
			if errors.Is(err, errors.ErrBlobAlreadyExists) {
				ba.logger.Debugf("[BlockAssembly:storeSubtreeData][%s] subtree already exists", subtree.RootHash().String())
				outcome.subtreeStored(true)
			} else {
				ba.logger.Errorf("[BlockAssembly:storeSubtreeData][%s] failed to store subtree: %s", subtree.RootHash().String(), err)
				outcome.toRetry()
				ba.sendRetry(ctx, subtreeRetryChan, &subtreeRetrySend{
					subtreeHash:    *subtree.RootHash(),
					subtreeBytes:   subtreeBytes,
					laneBitmaps:    laneBitmaps,
					hasLaneBitmaps: hasLaneBitmaps,
					retries:        0,
					outcome:        outcome,
					lastErr:        err,
				})
				storedOK = false
			}
		} else {
			outcome.subtreeStored(false)
		}
		subtreeDoneCh <- storedOK
		close(subtreeDoneCh)
	}()

	// Coordinator: wait for both and signal all done
	// Note: We wait on subtreeStorageDone (not subtreeDoneCh) to avoid racing
	// with the worker that reads the storedOK value from subtreeDoneCh.
	go func() {
		defer close(allDoneCh)
		<-subtreeStorageDone
		<-metaDoneCh
		// Trigger cleanup of soft-deleted transactions
		if subtreeRequest.OnStorageComplete != nil {
			subtreeRequest.OnStorageComplete()
		}
	}()

	return subtreeDoneCh, allDoneCh, nil
}

// Start begins the BlockAssembly service operation.
//
// This method initializes and starts the BlockAssembly service by:
// 1. Setting up gRPC server in a separate goroutine
// 2. Starting the block assembler component
// 3. Waiting for either successful startup or gRPC server termination
//
// The function implements a robust startup pattern with proper synchronization
// to handle both successful initialization and error conditions gracefully.
//
// Parameters:
//   - ctx: Context for cancellation and timeout control
//   - readyCh: Channel to signal when the service is ready to accept requests
//
// Returns:
//   - error: Any error encountered during startup or gRPC server operation
func (ba *BlockAssembly) Start(ctx context.Context, readyCh chan<- struct{}) (err error) {
	var (
		// closeOnce ensures the readyCh is closed exactly once, preventing panics
		// from multiple close attempts during concurrent startup scenarios
		closeOnce sync.Once

		// grpcReady channel signals when the gRPC server is ready to accept requests
		grpcReady = make(chan struct{})

		// grpcStartErr receives startup errors that happen before readiness
		grpcStartErr = make(chan error, 1)

		// grpcReadyOnce ensures readiness is signaled exactly once
		grpcReadyOnce sync.Once
	)

	// Defer closing readyCh to ensure it's always closed, even if startup fails
	// This prevents callers from waiting indefinitely for service readiness
	defer closeOnce.Do(func() { close(readyCh) })

	// Create errgroup for coordinating goroutines
	g, gCtx := errgroup.WithContext(ctx)

	// Start gRPC server in errgroup to properly handle shutdown
	g.Go(func() error {
		// StartGRPCServer blocks until the server shuts down or encounters an error
		// The server setup includes registering the BlockAssemblyAPI service
		startErr := util.StartGRPCServer(gCtx, ba.logger, ba.settings, "blockassembly", ba.settings.BlockAssembly.GRPCListenAddress, func(server *grpc.Server) {
			// Register the BlockAssembly service with the gRPC server
			// This makes all BlockAssembly API methods available to clients
			blockassembly_api.RegisterBlockAssemblyAPIServer(server, ba)

			// Signal that the service is ready to accept requests
			// This is called once the gRPC server is successfully listening
			grpcReadyOnce.Do(func() { close(grpcReady) })
		}, nil)
		if startErr != nil {
			// Surface early startup errors to the readiness gate to avoid
			// hanging forever on <-grpcReady when StartGRPCServer exits
			// before invoking the registration callback.
			select {
			case grpcStartErr <- startErr:
			default:
			}
		}

		return startErr
	})

	select {
	case <-grpcReady:
	case startErr := <-grpcStartErr:
		return startErr
	case <-ctx.Done():
		return ctx.Err()
	}

	// The producer must be running before the block assembler starts: its startup
	// replay of pending conflict intents can already demote txs and publish DELETEs.
	if ba.txMetaProducer != nil {
		ba.txMetaProducer.Start(ctx, make(chan *kafka.Message, 10_000))
	}

	// This must succeed for the service to be functional
	if err = ba.blockAssembler.Start(ctx); err != nil {
		return errors.NewServiceError("failed to start block assembler", err)
	}

	// Signal that the service is ready to accept requests
	closeOnce.Do(func() { close(readyCh) }) // Start the block assembler component which handles the core block creation logic

	// Wait for gRPC server completion or error
	// This blocks until either:
	// 1. The gRPC server encounters an error and terminates
	// 2. The context is cancelled, causing graceful shutdown
	// 3. The server is explicitly stopped from elsewhere
	//
	// The function returns the error from gRPC server operation, which could be:
	// - nil if server shut down gracefully
	// - context cancellation error if shutdown was requested
	// - network or configuration errors if startup failed
	return g.Wait()
}

// Stop gracefully shuts down the BlockAssembly service.
// This method is idempotent and safe to call multiple times.
//
// Parameters:
//   - ctx: Context for cancellation (currently unused)
//
// Returns:
//   - error: Any error encountered during shutdown
func (ba *BlockAssembly) Stop(ctx context.Context) error {
	ba.stopOnce.Do(func() {
		ba.jobStore.Stop()

		// the lanes restart dry run reads the UTXO store in the background
		if ba.blockAssembler != nil {
			ba.blockAssembler.stopLaneRestartDryRun()
		}

		// Stop the subtree processor to stop the announcement ticker and cleanup resources
		if ba.blockAssembler != nil && ba.blockAssembler.subtreeProcessor != nil {
			ba.blockAssembler.subtreeProcessor.Stop(ctx)
		}

		// after the subtree processor, which is the last publisher
		stopCtx, cancel := context.WithTimeout(context.Background(), util.DefaultBatcherDrainTimeout)
		defer cancel()

		kafka.StopProducerCtx(stopCtx, ba.logger, "blockassembly txmeta", ba.txMetaProducer)
	})

	return nil
}

// AddTx adds a transaction to the block assembly.
//
// Parameters:
//   - ctx: Context for cancellation
//   - req: Transaction addition request
//
// Returns:
//   - *blockassembly_api.AddTxResponse: Response indicating success
//   - error: Any error encountered during addition
func (ba *BlockAssembly) AddTx(ctx context.Context, req *blockassembly_api.AddTxRequest) (resp *blockassembly_api.AddTxResponse, err error) {
	_, _, deferFn := tracing.Tracer("blockassembly").Start(ctx, "AddTx",
		tracing.WithParentStat(ba.stats),
		tracing.WithHistogram(prometheusBlockAssemblyAddTx),
		tracing.WithTag("txid", util.ReverseAndHexEncodeSlice(req.Txid)),
		tracing.WithDebugLogMessage(ba.logger, "[AddTx][%s] add tx called", util.ReverseAndHexEncodeSlice(req.Txid)),
	)

	defer func() {
		deferFn()
	}()

	if len(req.Txid) != 32 {
		return nil, errors.WrapGRPC(
			errors.NewProcessingError("invalid txid length: %d for %s", len(req.Txid), util.ReverseAndHexEncodeSlice(req.Txid)))
	}

	ba.logger.Debugf("[AddTx] added tx %s to block assembler", chainhash.Hash(req.Txid).String())

	// the parent links are kept whatever blockassembly_storeTxInpointsForSubtreeMeta says: the
	// descendant cascades read them to take a removed tx's children out of block assembly. The
	// setting only decides whether subtree meta files are written.
	txInpoints, err := subtreepkg.NewTxInpointsFromBytes(req.TxInpoints)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewProcessingError("unable to deserialize tx inpoints", err))
	}

	if !ba.settings.BlockAssembly.Disabled {
		var positions []lane.TxPositions
		if ba.keepsLanePositions() && req.GetLanePosition() != 0 {
			positions = []lane.TxPositions{ba.txLanePositions(req)}
		}

		nodes := []subtreepkg.Node{{Hash: chainhash.Hash(req.Txid), Fee: req.Fee, SizeInBytes: req.Size}}
		inpointsList, heights := []*subtreepkg.TxInpoints{&txInpoints}, []uint32{req.ValidatedHeight}

		if err = ba.refuseUnpositioned("AddTx", nodes, inpointsList, positions); err != nil {
			return nil, err
		}

		var unminedParents [][]uint64
		if list := req.GetUnminedParentLanePositions(); len(list) != 0 {
			unminedParents = [][]uint64{list}
		}

		added, err := ba.addTxBatchHoldingCappedChildren(ctx, nodes, inpointsList, req.GetInBlock(), heights, positions, unminedParents)
		if err != nil {
			return nil, err
		}

		// Counted after the enqueue, never before: a queue-full shed returns above,
		// and a counter that moved anyway would make the add rate irreconcilable
		// against queue_shed_total. The handler histogram still measures the shed,
		// which is the right thing to measure there.
		prometheusBlockAssemblyAddTxCounter.Add(float64(added))
	}

	return &blockassembly_api.AddTxResponse{
		Ok: true,
	}, nil
}

// RemoveTx removes a transaction from the block assembly process.
// This method handles the removal of transactions that should no longer be
// considered for inclusion in future blocks. This can occur when transactions
// become invalid, are double-spent, or need to be excluded for other reasons.
//
// The function performs the following operations:
// - Validates the transaction ID format and length
// - Deserializes transaction input points for proper identification
// - Removes the transaction from the block assembler's active set
// - Updates internal metrics and logging for monitoring
//
// Transaction removal is important for maintaining the integrity of the block
// assembly process and ensuring that only valid, current transactions are
// included in mining candidates.
//
// Parameters:
//   - ctx: Context for the removal operation, allowing for cancellation and tracing
//   - req: Request containing the transaction ID and input points to remove
//
// Returns:
//   - *blockassembly_api.EmptyMessage: Empty response indicating successful removal
//   - error: Any error encountered during transaction removal or validation
func (ba *BlockAssembly) RemoveTx(ctx context.Context, req *blockassembly_api.RemoveTxRequest) (*blockassembly_api.EmptyMessage, error) {
	_, _, deferFn := tracing.Tracer("blockassembly").Start(ctx, "RemoveTx",
		tracing.WithParentStat(ba.stats),
		tracing.WithHistogram(prometheusBlockAssemblyRemoveTx),
		tracing.WithDebugLogMessage(ba.logger, "[RemoveTx][%s] called", util.ReverseAndHexEncodeSlice(req.Txid)),
	)
	defer deferFn()

	if len(req.Txid) != 32 {
		return nil, errors.WrapGRPC(
			errors.NewProcessingError("invalid txid length: %d for %s", len(req.Txid), util.ReverseAndHexEncodeSlice(req.Txid)))
	}

	hash := chainhash.Hash(req.Txid)

	if !ba.settings.BlockAssembly.Disabled {
		if err := ba.blockAssembler.RemoveTx(ctx, hash); err != nil {
			return nil, errors.WrapGRPC(err)
		}
	}

	return &blockassembly_api.EmptyMessage{}, nil
}

// queueFullPollInterval is how often the bounded wait rechecks for ingest-queue
// room. It is short relative to the default 100ms wait so a freed slot is
// picked up promptly, and coarse enough not to busy-spin.
const queueFullPollInterval = 5 * time.Millisecond

// addTxBatchWithBackpressure enqueues a batch into block assembly under the
// configured capacity bounds. It is the shared body of all three ingest
// handlers, called only inside the enabled branch.
//
// On the fast path there is room and it returns immediately — this is also the
// always-taken path when no bound is configured, so an unbounded node pays only
// one atomic and no added latency. When the queue is full it waits up to
// QueueFullWaitTimeout for the dispatcher to make room, polling on a short
// ticker. If room never appears the batch is shed with a ResourceExhausted-
// mapped error; the validator then unwinds its UTXO-store work for the shed
// transactions (see unwindShed) so a resubmit is an ordinary first submission.
//
// When the batch breaks the in-memory transaction limit on top of what is already placed in
// subtrees, there is no wait. That bound clears when a block connects, not when the dispatcher
// drains a pass, so polling for it for QueueFullWaitTimeout only adds latency to every refusal.
// The shed carries a marker the validator uses to skip its own retry for the same reason; see
// shedHeld. A refusal whose excess comes from queued transactions waits for the queue like a
// queue refusal, and is classified again on each poll.
//
// A batch larger than a whole bound can be admitted only onto an empty queue, so it takes the
// polling wait for the queue to empty, not the immediate held shed, unless the node is already
// at the in-memory limit.
//
// inBlock marks a batch whose transactions arrived inside a block. The in-memory limit does
// not refuse it, so a block transaction is never left outside the template by that limit.
//
// Caller cancellation (ctx.Done) is NOT a shed: it returns a context-cancelled
// error without incrementing the shed counter and without the resource-exhausted
// class, whose shed recovery semantics do not apply to a cancelled call.
//
// The wait is strictly bounded so it can never wedge the validator, whose
// block-assembly client honours the caller's context (group.Wait(ctx, 0)).
func (ba *BlockAssembly) addTxBatchWithBackpressure(ctx context.Context, nodes []subtreepkg.Node, txInpoints []*subtreepkg.TxInpoints, inBlock bool, validatedHeights []uint32, positions []lane.TxPositions) error {
	return ba.admitWithBackpressure(ctx, func(time.Duration) (subtreeprocessor.Admission, error) {
		return ba.blockAssembler.AddPositionedTxBatchBounded(nodes, txInpoints, inBlock, validatedHeights, positions), nil
	})
}

// admitWithBackpressure is addTxBatchWithBackpressure for any one attempt to queue a batch. An
// attempt gets what is left of the wait for any wait of its own, and its error, which only the
// running cap's wait for a dequeue round returns, ends the call as a shed, or as cancelled when the
// caller gave up.
func (ba *BlockAssembly) admitWithBackpressure(ctx context.Context, attempt func(wait time.Duration) (subtreeprocessor.Admission, error)) error {
	start := time.Now()
	deadline := start.Add(ba.settings.BlockAssembly.QueueFullWaitTimeout)

	verdict, err := attempt(ba.settings.BlockAssembly.QueueFullWaitTimeout)
	if err != nil {
		return ba.attemptFailed(ctx, start)
	}

	if verdict == subtreeprocessor.Admitted {
		return nil
	}

	if verdict == subtreeprocessor.RefusedHeld {
		return ba.shedHeld()
	}

	if ba.settings.BlockAssembly.QueueFullWaitTimeout > 0 {
		ticker := time.NewTicker(queueFullPollInterval)
		defer ticker.Stop()

		timeout := time.After(time.Until(deadline))

		for {
			select {
			case <-ctx.Done():
				prometheusBlockAssemblyQueueWait.Observe(time.Since(start).Seconds())
				return ba.contextCancelledDuringIngest(ctx)
			case <-timeout:
				return ba.shed(start)
			case <-ticker.C:
				verdict, err = attempt(time.Until(deadline))
				if err != nil {
					return ba.attemptFailed(ctx, start)
				}

				switch verdict {
				case subtreeprocessor.Admitted:
					prometheusBlockAssemblyQueueWait.Observe(time.Since(start).Seconds())
					return nil
				case subtreeprocessor.RefusedHeld:
					// The node reached the in-memory limit while this batch waited for the
					// queue. That clears only on a block, so stop waiting.
					prometheusBlockAssemblyQueueWait.Observe(time.Since(start).Seconds())

					return ba.shedHeld()
				}
			}
		}
	}

	// No wait configured: shed immediately, but still honour an already-cancelled
	// caller rather than mislabelling it as a shed.
	if ctx.Err() != nil {
		return ba.contextCancelledDuringIngest(ctx)
	}

	return ba.shed(start)
}

// attemptFailed answers an attempt that gave up waiting for a dequeue round: cancelled when the
// caller gave up, otherwise a shed, which the validator retries.
func (ba *BlockAssembly) attemptFailed(ctx context.Context, start time.Time) error {
	if ctx.Err() != nil {
		prometheusBlockAssemblyQueueWait.Observe(time.Since(start).Seconds())
		return ba.contextCancelledDuringIngest(ctx)
	}

	return ba.shed(start)
}

// heldShedMarker is the data key that marks a shed as the in-memory transaction limit. The
// marker travels in the error data, so it survives the gRPC hop, and it is not an error class,
// so a retry layer that retries by class does not take the shed for a transient fault.
const heldShedMarker = "heldLimit"

// IsHeldLimitShed reports whether err is the shed for the in-memory transaction limit. That
// shed clears when a block connects, not within milliseconds, so a caller must not retry it in
// place. It is false for the queue-full shed, which clears as the dispatcher drains.
func IsHeldLimitShed(err error) bool {
	for current := err; current != nil; {
		var tErr *errors.Error
		if !errors.As(current, &tErr) {
			return false
		}

		if marked, ok := tErr.GetData(heldShedMarker).(bool); ok && marked {
			return true
		}

		current = tErr.Unwrap()
	}

	return false
}

// shedHeld records and returns the shed for a batch the in-memory transaction limit refused. It
// is the same resource-exhausted class as shed, so every existing consumer handles it, with one
// extra marker in its data, read by IsHeldLimitShed. The validator reads that marker to skip the
// in-place retry that only suits a queue that clears in milliseconds, since this bound holds
// until a block connects. The error deliberately does not wrap ErrServiceUnavailable, which
// IsRetryableError and the HTTP client retry as a transient fault.
//
// It observes no queue wait. The entry check never waits, and the poll loop records its own wait
// before it calls this.
func (ba *BlockAssembly) shedHeld() error {
	prometheusBlockAssemblyQueueShed.Inc()
	prometheusBlockAssemblyHeldShed.Inc()

	var shedErr *errors.Error

	if ba.blockAssembler.HeldByUnminedLoad() {
		shedErr = errors.NewThresholdExceededError(
			"block assembly is loading its unmined transactions and refuses ingest until that completes, in-memory limit %d",
			ba.blockAssembler.MaxTransactionsInMemory())
	} else {
		shedErr = NewHeldLimitShedError(ba.blockAssembler.HeldCount(), ba.blockAssembler.MaxTransactionsInMemory())
	}

	shedErr.SetData(heldShedMarker, true)

	return errors.WrapGRPC(shedErr)
}

// NewHeldLimitShedError builds the shed for the in-memory transaction limit with the marker that
// IsHeldLimitShed reads. The validator returns it when its view of block assembly's held count is
// at the limit, so a transaction shed before the UTXO store is classified exactly like one that
// block assembly refused.
func NewHeldLimitShedError(held, limit int64) *errors.Error {
	shedErr := errors.NewThresholdExceededError("block assembly holds %d transactions in memory, limit %d", held, limit)
	shedErr.SetData(heldShedMarker, true)

	return shedErr
}

// shed records and returns the queue-full shed outcome: a ResourceExhausted-
// mapped error the retry interceptor does not retry. The reported limit is the
// enforced (normalized) cap, which can be clamped up from the raw configured
// value, so operators see the limit actually in force.
func (ba *BlockAssembly) shed(start time.Time) error {
	prometheusBlockAssemblyQueueWait.Observe(time.Since(start).Seconds())
	prometheusBlockAssemblyQueueShed.Inc()

	return errors.WrapGRPC(errors.NewThresholdExceededError(
		"block assembly queue full: %d items queued, limit %d; in-memory transaction limit %d",
		ba.blockAssembler.QueueLength(), ba.blockAssembler.QueueMaxItems(), ba.blockAssembler.MaxTransactionsInMemory()))
}

// contextCancelledDuringIngest maps a cancelled/deadline-exceeded ingest wait to
// the repo's context-cancelled error class. It is deliberately distinct from a
// shed: no shed counter, no resource-exhausted class.
func (ba *BlockAssembly) contextCancelledDuringIngest(ctx context.Context) error {
	// Pass ctx.Err() as a string, not a trailing error: the errors constructor
	// would otherwise extract it as a wrapped cause, and a wrapped cause changes
	// how WrapGRPC serialises the status. The context-cancelled class is carried
	// by the ERR_CONTEXT_CANCELED code alone.
	return errors.WrapGRPC(errors.NewContextCanceledError(
		"block assembly ingest cancelled while waiting for queue room: %s", ctx.Err().Error()))
}

// AddTxBatch processes a batch of transactions for block assembly.
//
// Parameters:
//   - ctx: Context for cancellation
//   - batch: Batch of transactions to process
//
// Returns:
//   - *blockassembly_api.AddTxBatchResponse: Response indicating success
//   - error: Any error encountered during batch processing
func (ba *BlockAssembly) AddTxBatch(ctx context.Context, batch *blockassembly_api.AddTxBatchRequest) (*blockassembly_api.AddTxBatchResponse, error) {
	_, _, deferFn := tracing.Tracer("blockassembly").Start(ctx, "AddTxBatch",
		tracing.WithParentStat(ba.stats),
		tracing.WithDebugLogMessage(ba.logger, "[AddTxBatch] called with %d transactions", len(batch.GetTxRequests())),
	)
	defer func() {
		deferFn()
	}()

	requests := batch.GetTxRequests()
	if len(requests) == 0 {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("no tx requests in batch"))
	}

	// Build batch arrays — three allocations for the whole batch. Per-tx
	// TxInpoints values live inline in txInpointsArr so the loop only takes
	// a pointer (no per-tx heap escape for the TxInpoints struct itself).
	nodes := make([]subtreepkg.Node, len(requests))
	txInpointsArr := make([]subtreepkg.TxInpoints, len(requests))
	txInpointsList := make([]*subtreepkg.TxInpoints, len(requests))
	validatedHeights := make([]uint32, len(requests))

	// Allocated only when a transaction carries a lane position, at utxostore_laneMigration shadow
	// and lanes.
	var positions []lane.TxPositions

	// Allocated only when a transaction carries unmined parent positions, under strict lane input.
	var unminedParents [][]uint64

	keepPositions := ba.keepsLanePositions()

	for i, req := range requests {
		if len(req.Txid) != 32 {
			return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("invalid txid length at index %d: %d", i, len(req.Txid)))
		}

		if list := req.GetUnminedParentLanePositions(); len(list) != 0 {
			if unminedParents == nil {
				unminedParents = make([][]uint64, len(requests))
			}

			unminedParents[i] = list
		}

		if keepPositions && req.GetLanePosition() != 0 {
			if positions == nil {
				positions = make([]lane.TxPositions, len(requests))
			}

			positions[i] = ba.txLanePositions(req)
		}

		nodes[i] = subtreepkg.Node{
			Hash:        chainhash.Hash(req.Txid),
			Fee:         req.Fee,
			SizeInBytes: req.Size,
		}
		validatedHeights[i] = req.ValidatedHeight

		// kept in every mode, as in AddTx
		ti, err := subtreepkg.NewTxInpointsFromBytes(req.TxInpoints)
		if err != nil {
			return nil, errors.WrapGRPC(errors.NewProcessingError("unable to deserialize tx inpoints", err))
		}

		txInpointsArr[i] = ti

		txInpointsList[i] = &txInpointsArr[i]
	}

	// Add entire batch in one call
	if !ba.settings.BlockAssembly.Disabled {
		if err := ba.refuseUnpositioned("AddTxBatch", nodes, txInpointsList, positions); err != nil {
			return nil, err
		}

		added, err := ba.addTxBatchHoldingCappedChildren(ctx, nodes, txInpointsList, batch.GetInBlock(), validatedHeights, positions, unminedParents)
		if err != nil {
			return nil, err
		}

		// Counted after the enqueue, never before: a shed returns above, so the add
		// rate stays reconcilable against queue_shed_total.
		prometheusBlockAssemblyAddTxCounter.Add(float64(added))
	}

	return &blockassembly_api.AddTxBatchResponse{Ok: true}, nil
}

// AddTxBatchColumnar processes a batch of transactions using columnar data format.
// This method provides improved performance over AddTxBatch by reducing deserialization
// overhead and GC pressure through better memory locality and fewer allocations.
//
// OPTIMIZATION: TxInpoints are now pre-deserialized by the Client (which runs on multiple machines)
// and sent in columnar format. The Server reconstructs TxInpoints directly from columnar data
// WITHOUT calling NewTxInpointsFromBytes, eliminating deserialization work on the single-machine Server.
//
// The columnar format stores all transaction data in packed arrays:
// - All TXIDs in a single byte slice (32 bytes each)
// - All fees in a single array
// - All sizes in a single array
// - All parent tx hashes concatenated
// - Offset tables for parent hashes and vout indices
//
// Expected performance improvements:
// - Eliminates per-transaction TxInpoints deserialization on Server
// - Shifts deserialization work to distributed Clients
// - Reduces Server CPU usage significantly
// - Lower GC pressure from fewer intermediate allocations
//
// Parameters:
//   - ctx: Context for cancellation
//   - req: Columnar batch request with packed transaction data
//
// Returns:
//   - *blockassembly_api.AddTxBatchResponse: Response indicating success
//   - error: Any error encountered during batch processing
func (ba *BlockAssembly) AddTxBatchColumnar(ctx context.Context, req *blockassembly_api.AddTxBatchColumnarRequest) (*blockassembly_api.AddTxBatchResponse, error) {
	_, _, deferFn := tracing.Tracer("blockassembly").Start(ctx, "AddTxBatchColumnar",
		tracing.WithParentStat(ba.stats),
		tracing.WithDebugLogMessage(ba.logger, "[AddTxBatchColumnar] called with columnar batch"),
	)
	defer func() {
		deferFn()
	}()

	// Validate request structure
	if len(req.TxidsPacked)%32 != 0 {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("txids_packed length must be divisible by 32"))
	}

	txCount := len(req.TxidsPacked) / 32
	if txCount == 0 {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("no transactions in batch"))
	}

	if len(req.Fees) != txCount || len(req.Sizes) != txCount {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("mismatched array lengths: txids=%d, fees=%d, sizes=%d", txCount, len(req.Fees), len(req.Sizes)))
	}

	// Empty from a sender that tags nothing; otherwise one height per transaction.
	if len(req.ValidatedHeights) != 0 && len(req.ValidatedHeights) != txCount {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("mismatched array lengths: txids=%d, validated_heights=%d", txCount, len(req.ValidatedHeights)))
	}

	// Validate columnar TxInpoints structure
	if len(req.ParentTxOffsets) != txCount+1 {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError(
			"parent_tx_offsets must have exactly txCount+1 elements (got %d, expected %d)",
			len(req.ParentTxOffsets), txCount+1))
	}

	if len(req.ParentTxHashesPacked)%32 != 0 {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("parent_tx_hashes_packed length must be divisible by 32"))
	}

	if len(req.VoutIdxsTxOffsets) != txCount+1 {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError(
			"vout_idxs_tx_offsets must have exactly txCount+1 elements (got %d, expected %d)",
			len(req.VoutIdxsTxOffsets), txCount+1))
	}

	totalParents := len(req.ParentTxHashesPacked) / 32
	voutIdxsLen := len(req.VoutIdxsPacked)

	// Validate the two offset-array endpoints + monotonicity. Without this a
	// malformed request triggers a slice-bounds-out-of-range panic inside
	// the per-tx loop, and grpc-go does not recover handler panics — a
	// single bad packet would crash the entire block-assembly process. The
	// validator is trusted at the semantic layer, so we do NOT walk the
	// packed voutIdxs to verify the count-prefix invariant (that walk would
	// be O(B·P) at 1M+ TPS); we only do what is needed to make every slice
	// expression in the per-tx loop bounds-safe.
	//
	// Cost: O(txCount) comparisons, ~0.1 % of a core at 1M TPS / batch 1000.
	if req.ParentTxOffsets[0] != 0 {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError(
			"parent_tx_offsets[0] must be 0, got %d", req.ParentTxOffsets[0]))
	}

	if req.VoutIdxsTxOffsets[0] != 0 {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError(
			"vout_idxs_tx_offsets[0] must be 0, got %d", req.VoutIdxsTxOffsets[0]))
	}

	if int(req.ParentTxOffsets[txCount]) != totalParents {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError(
			"parent_tx_offsets[txCount]=%d must equal total parent count %d",
			req.ParentTxOffsets[txCount], totalParents))
	}

	if int(req.VoutIdxsTxOffsets[txCount]) != voutIdxsLen {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError(
			"vout_idxs_tx_offsets[txCount]=%d must equal len(vout_idxs_packed)=%d",
			req.VoutIdxsTxOffsets[txCount], voutIdxsLen))
	}

	for i := 1; i <= txCount; i++ {
		if req.ParentTxOffsets[i] < req.ParentTxOffsets[i-1] {
			return nil, errors.WrapGRPC(errors.NewInvalidArgumentError(
				"parent_tx_offsets must be monotonic non-decreasing at index %d (%d < %d)",
				i, req.ParentTxOffsets[i], req.ParentTxOffsets[i-1]))
		}

		if req.VoutIdxsTxOffsets[i] < req.VoutIdxsTxOffsets[i-1] {
			return nil, errors.WrapGRPC(errors.NewInvalidArgumentError(
				"vout_idxs_tx_offsets must be monotonic non-decreasing at index %d (%d < %d)",
				i, req.VoutIdxsTxOffsets[i], req.VoutIdxsTxOffsets[i-1]))
		}
	}

	if ba.settings.BlockAssembly.Disabled {
		return &blockassembly_api.AddTxBatchResponse{Ok: true}, nil
	}

	// Build batch arrays — three allocations for the whole batch.
	nodes := make([]subtreepkg.Node, txCount)
	txInpointsArr := make([]subtreepkg.TxInpoints, txCount)
	txInpointsList := make([]*subtreepkg.TxInpoints, txCount)

	// Reinterpret the packed parent-hash byte buffer as []chainhash.Hash once
	// for the whole batch. chainhash.Hash is [32]byte with byte alignment, so
	// a []byte backing is byte-aligned and safe to reinterpret. Each per-tx
	// slice of `parents` below is just a slice header — zero allocation.
	//
	// Aliasing assumption: proto.Unmarshal decodes `bytes` fields into a fresh
	// Go-heap allocation (verified for google.golang.org/protobuf v1.36.x's
	// consumeBytes path). If a future zero-copy codec ever lands that aliases
	// the gRPC receive buffer into `ParentTxHashesPacked`, this aliasing must
	// be reconsidered — the receive buffer is freed after handler return,
	// which would invalidate any TxInpoints we hand off downstream.
	var parents []chainhash.Hash
	if totalParents > 0 {
		parents = unsafe.Slice(
			(*chainhash.Hash)(unsafe.Pointer(&req.ParentTxHashesPacked[0])),
			totalParents,
		)
	}

	for i := 0; i < txCount; i++ {
		// Extract TXID (32 bytes) — no allocation, copy into the Node.
		txidStart := i * 32
		nodes[i] = subtreepkg.Node{
			Hash:        chainhash.Hash(req.TxidsPacked[txidStart : txidStart+32]),
			Fee:         req.Fees[i],
			SizeInBytes: req.Sizes[i],
		}

		// Kept in every mode, as in AddTx. Two slice operations per tx: parent
		// hashes and packed voutIdxs. Bounds are guaranteed by the offset-array
		// validation above, so these slice expressions cannot panic.
		parentSlice := parents[req.ParentTxOffsets[i]:req.ParentTxOffsets[i+1]]
		voutSlice := req.VoutIdxsPacked[req.VoutIdxsTxOffsets[i]:req.VoutIdxsTxOffsets[i+1]]
		txInpointsArr[i] = subtreepkg.NewTxInpointsFromPacked(parentSlice, voutSlice)

		txInpointsList[i] = &txInpointsArr[i]
	}

	if err := ba.refuseMalformedPositions("AddTxBatchColumnar", txCount, totalParents, req.GetLanePositions(), req.GetParentLanePositions()); err != nil {
		return nil, err
	}

	validatedHeights, positions := req.ValidatedHeights, ba.columnarLanePositions(req.GetLanePositions(), req.GetParentLanePositions(), req.ParentTxOffsets, txCount)

	if err := ba.refuseUnpositioned("AddTxBatchColumnar", nodes, txInpointsList, positions); err != nil {
		return nil, err
	}

	added, err := ba.addTxBatchHoldingCappedChildren(ctx, nodes, txInpointsList, req.GetInBlock(), validatedHeights, positions,
		columnarUnminedParents(req.GetUnminedParentLanePositions(), req.ParentTxOffsets, txCount))
	if err != nil {
		return nil, err
	}

	// Counted after the enqueue, never before, as on the other two ingest handlers.
	// Unreachable on a disabled node, which returns early above.
	prometheusBlockAssemblyAddTxCounter.Add(float64(added))

	return &blockassembly_api.AddTxBatchResponse{Ok: true}, nil
}

// columnarUnminedParents splits a columnar batch's unmined parent lane positions into one list per
// transaction by its parent offsets, or returns nil when the batch carries none or a column whose
// length is not the batch's parent count, which is then admitted as without the column.
func columnarUnminedParents(column []uint64, parentTxOffsets []uint32, txCount int) [][]uint64 {
	if len(column) == 0 || len(parentTxOffsets) != txCount+1 || uint32(len(column)) != parentTxOffsets[txCount] { //nolint:gosec // a parent count
		return nil
	}

	lists := make([][]uint64, txCount)
	for i := range lists {
		lists[i] = column[parentTxOffsets[i]:parentTxOffsets[i+1]]
	}

	return lists
}

// addTxBatchHoldingCappedChildren queues a batch, less the transactions the running cap holds
// because a parent still unmined on the longest chain is over the cap (HoldChildrenOfCappedParents),
// and returns how many it queued. A list whose length is not its transaction's parent count is
// ignored. With no lists the batch is queued as it is, which it is at every
// utxostore_laneMigration setting below strict lane input.
//
// Each attempt decides the holds and queues the rest in one step, and the holds are recorded only
// when the rest was queued, so a batch that is shed or cancelled leaves nothing recorded: its error
// reaches every validator in the batch, as on a batch with no holds. The attempts, and any wait for
// a dequeue round in them, share the one blockassembly_queueFullWaitTimeout wait.
func (ba *BlockAssembly) addTxBatchHoldingCappedChildren(ctx context.Context, nodes []subtreepkg.Node, txInpoints []*subtreepkg.TxInpoints, inBlock bool,
	validatedHeights []uint32, positions []lane.TxPositions, unminedParents [][]uint64) (int, error) {
	if unminedParents == nil || len(unminedParents) != len(nodes) {
		if err := ba.addTxBatchWithBackpressure(ctx, nodes, txInpoints, inBlock, validatedHeights, positions); err != nil {
			return 0, err
		}

		return len(nodes), nil
	}

	for i, list := range unminedParents {
		if len(list) != 0 && len(list) != len(txInpoints[i].ParentTxHashes) {
			unminedParents[i] = nil
		}
	}

	var added int

	err := ba.admitWithBackpressure(ctx, func(wait time.Duration) (subtreeprocessor.Admission, error) {
		verdict := subtreeprocessor.Admitted

		_, err := ba.blockAssembler.subtreeProcessor.HoldChildrenOfCappedParents(ctx, wait, nodes, txInpoints, positions, unminedParents, func(held []bool) bool {
			keptNodes, keptInpoints, keptHeights, keptPositions := keepUnheld(held, nodes, txInpoints, validatedHeights, positions)

			added = len(keptNodes)
			if added != 0 {
				verdict = ba.blockAssembler.AddPositionedTxBatchBounded(keptNodes, keptInpoints, inBlock, keptHeights, keptPositions)
			}

			return verdict == subtreeprocessor.Admitted
		})

		return verdict, err
	})
	if err != nil {
		return 0, err
	}

	return added, nil
}

// keepUnheld returns a batch without the transactions held marks, or as it is when held is nil.
func keepUnheld(held []bool, nodes []subtreepkg.Node, txInpoints []*subtreepkg.TxInpoints, validatedHeights []uint32,
	positions []lane.TxPositions) ([]subtreepkg.Node, []*subtreepkg.TxInpoints, []uint32, []lane.TxPositions) {
	if held == nil {
		return nodes, txInpoints, validatedHeights, positions
	}

	keptNodes := make([]subtreepkg.Node, 0, len(nodes))
	keptInpoints := make([]*subtreepkg.TxInpoints, 0, len(nodes))

	var keptHeights []uint32
	if len(validatedHeights) == len(nodes) {
		keptHeights = make([]uint32, 0, len(nodes))
	}

	var keptPositions []lane.TxPositions
	if len(positions) == len(nodes) {
		keptPositions = make([]lane.TxPositions, 0, len(nodes))
	}

	for i := range nodes {
		if held[i] {
			continue
		}

		keptNodes = append(keptNodes, nodes[i])
		keptInpoints = append(keptInpoints, txInpoints[i])

		if keptHeights != nil {
			keptHeights = append(keptHeights, validatedHeights[i])
		}

		if keptPositions != nil {
			keptPositions = append(keptPositions, positions[i])
		}
	}

	return keptNodes, keptInpoints, keptHeights, keptPositions
}

// storesReorgFiles reports whether each subtree is stored with the lane positions file and meta a
// reorg reads, at utxostore_laneMigration lanes.
func (ba *BlockAssembly) storesReorgFiles() bool {
	return ba.settings != nil && ba.settings.UtxoStore.LaneMigration.StoresReorgFiles()
}

// keepsLanePositions reports whether block assembly keeps the lane positions (util/lane) the
// validator hands it, at utxostore_laneMigration shadow, to build the lane bitmaps of the subtrees
// it seals and the lane map rows of the blocks it mines. At off it keeps none, even if a validator
// sends them.
func (ba *BlockAssembly) keepsLanePositions() bool {
	return ba.settings != nil && ba.settings.UtxoStore.LaneMigration.Stamps()
}

// laneService is the service label block assembly counts its strict lane refusals under
// (lane.CountStrictRefusal).
const laneService = "blockassembly"

// laneStrict reports whether block assembly refuses a transaction without a valid lane position:
// strict lane input (settings.UtxoStoreSettings.LaneStrict), at rows and lanes, and at shadow once
// the historical conversion has finished.
func (ba *BlockAssembly) laneStrict() bool {
	return ba.settings != nil && ba.settings.UtxoStore.LaneStrict()
}

// txLanePositions returns the lane positions of req that block assembly keeps: its own, and at
// utxostore_laneMigration lanes its parents'.
func (ba *BlockAssembly) txLanePositions(req *blockassembly_api.AddTxRequest) lane.TxPositions {
	positions := lane.TxPositions{Own: req.GetLanePosition()}
	if ba.storesReorgFiles() {
		positions.Parents = req.GetParentLanePositions()
	}

	return positions
}

// refuseMalformedPositions refuses a columnar batch under strict lane input when its own-position
// column does not have one entry per transaction, or, at utxostore_laneMigration lanes, when a
// parent-position column that was sent does not have one per parent.
func (ba *BlockAssembly) refuseMalformedPositions(handler string, txCount, totalParents int, own, parents []uint64) error {
	if !ba.laneStrict() {
		return nil
	}

	if len(own) != 0 && len(own) != txCount {
		lane.CountStrictRefusal(laneService, lane.StrictHandoffReceived, lane.StrictReasonMalformed, txCount)
		ba.logger.Errorf("[%s] strict lane input refused a batch of %d transactions carrying %d lane positions", handler, txCount, len(own))

		return errors.WrapGRPC(errors.NewProcessingError("[%s] strict lane input: a batch of %d transactions carries %d lane positions", handler, txCount, len(own)))
	}

	if ba.storesReorgFiles() && len(parents) != 0 && len(parents) != totalParents {
		lane.CountStrictRefusal(laneService, lane.StrictHandoffReceived, lane.StrictReasonMalformed, txCount)
		ba.logger.Errorf("[%s] strict lane input refused a batch with %d parents carrying %d parent lane positions", handler, totalParents, len(parents))

		return errors.WrapGRPC(errors.NewProcessingError("[%s] strict lane input: a batch with %d parents carries %d parent lane positions", handler, totalParents, len(parents)))
	}

	return nil
}

// refuseUnpositioned refuses a handed-over batch under strict lane input when any of its
// transactions lacks a valid own lane position, or, at utxostore_laneMigration lanes, a valid one
// for each of its parents. positions holds one entry per node, or is nil for none. A transaction
// without its own would leave the lane bitmaps of the
// subtree it lands in short, and the mined step refuses a block whose rows miss a member, so our
// own block would never be marked mined. The whole batch is refused, since a batch has one answer:
// the validator leaves each of its records locked, as for any failed handoff. Nothing requests a
// reload here: the next unmined reload, at a restart or a reset, reads them again, and under strict
// it fails while the record without a position is still unrepaired. Below strict it refuses nothing.
func (ba *BlockAssembly) refuseUnpositioned(handler string, nodes []subtreepkg.Node, txInpoints []*subtreepkg.TxInpoints, positions []lane.TxPositions) error {
	if !ba.laneStrict() || len(nodes) == 0 {
		return nil
	}

	// A batch without a position per transaction is refused whole. Ranging over the positions keeps
	// the bounds check out of a loop that runs once per transaction.
	missing := len(nodes)
	first := 0

	if len(positions) >= len(nodes) {
		missing, first = 0, -1

		for i := range positions[:len(nodes)] {
			if lane.Valid(positions[i].Own) {
				continue
			}

			missing++

			if first < 0 {
				first = i
			}
		}
	}

	if missing == 0 {
		return ba.refuseMissingParentPositions(handler, nodes, txInpoints, positions)
	}

	lane.CountStrictRefusal(laneService, lane.StrictHandoffReceived, lane.StrictReasonOwnMissing, missing)
	ba.logger.Errorf("[%s] strict lane input refused a batch of %d transactions: %d have no valid lane position, the first %s", handler, len(nodes), missing, nodes[first].Hash.String())

	return errors.WrapGRPC(errors.NewProcessingError("[%s] strict lane input: %d of %d transactions have no valid lane position, the first %s", handler, missing, len(nodes), nodes[first].Hash.String()))
}

// refuseMissingParentPositions is refuseUnpositioned's check of the parents' positions, which
// every transaction with a valid own position must also carry at utxostore_laneMigration lanes.
func (ba *BlockAssembly) refuseMissingParentPositions(handler string, nodes []subtreepkg.Node, txInpoints []*subtreepkg.TxInpoints, positions []lane.TxPositions) error {
	if !ba.storesReorgFiles() {
		return nil
	}

	missing := 0
	first := -1

	for i := range nodes {
		if positions[i].HasParents(len(txInpoints[i].ParentTxHashes)) {
			continue
		}

		missing++

		if first < 0 {
			first = i
		}
	}

	if missing == 0 {
		return nil
	}

	lane.CountStrictRefusal(laneService, lane.StrictHandoffReceived, lane.StrictReasonParentMissing, missing)
	ba.logger.Errorf("[%s] strict lane input refused a batch of %d transactions: %d have no valid lane position for each parent, the first %s", handler, len(nodes), missing, nodes[first].Hash.String())

	return errors.WrapGRPC(errors.NewProcessingError("[%s] strict lane input: %d of %d transactions have no valid lane position for each parent, the first %s", handler, missing, len(nodes), nodes[first].Hash.String()))
}

// columnarLanePositions returns a columnar batch's lane positions, or nil when block assembly
// keeps none or the batch carries none. A column that does not have one position per transaction
// is dropped with a warning: below strict lane input nothing about lanes refuses a transaction, so
// the batch is admitted without positions, and its transactions are counted as without position
// when their subtree is sealed. Under strict lane input refuseUnpositioned has refused it already.
func (ba *BlockAssembly) columnarLanePositions(own, parents []uint64, parentTxOffsets []uint32, txCount int) []lane.TxPositions {
	if len(own) == 0 || !ba.keepsLanePositions() {
		return nil
	}

	if len(own) != txCount {
		ba.logger.Warnf("[AddTxBatchColumnar] dropping the lane positions of a batch of %d transactions, which carries %d", txCount, len(own))
		return nil
	}

	positions := make([]lane.TxPositions, txCount)
	for i := range positions {
		positions[i].Own = own[i]
	}

	// one per parent hash, or none; each tx's are a slice of the request's column, which the queue
	// holds until the batch is placed and the pool copies
	if ba.storesReorgFiles() && len(parents) == int(parentTxOffsets[txCount]) {
		for i := range positions {
			from, to := parentTxOffsets[i], parentTxOffsets[i+1]
			positions[i].Parents = parents[from:to:to]
		}
	}

	return positions
}

// TxCount returns the total number of transactions processed.
//
// Returns:
//   - uint64: Total transaction count
func (ba *BlockAssembly) TxCount() uint64 {
	return ba.blockAssembler.TxCount()
}

// GetMiningCandidate retrieves a candidate block for mining.
//
// Parameters:
//   - ctx: Context for cancellation
//   - req: Empty message request
//
// Returns:
//   - *model.MiningCandidate: Mining candidate block
//   - error: Any error encountered during retrieval
func (ba *BlockAssembly) GetMiningCandidate(ctx context.Context, req *blockassembly_api.GetMiningCandidateRequest) (*model.MiningCandidate, error) {
	ctx, _, endSpan := tracing.Tracer("blockassembly").Start(ctx, "GetMiningCandidate",
		tracing.WithParentStat(ba.stats),
		tracing.WithHistogram(prometheusBlockAssemblyGetMiningCandidateDuration),
		tracing.WithDebugLogMessage(ba.logger, "[GetMiningCandidate] called"),
	)
	defer endSpan()

	isRunning, err := ba.blockchainClient.IsFSMCurrentState(ctx, blockchain.FSMStateRUNNING)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	if !isRunning {
		return nil, errors.WrapGRPC(errors.NewStateError("cannot get mining candidate when FSM is not in RUNNING state"))
	}

	includeSubtreeHashes := req.IncludeSubtrees

	// held until the job is stored, which keeps the job's subtrees from then on
	hold := ba.readerPins.NewHold()
	defer hold.Release()

	miningCandidate, subtrees, err := ba.blockAssembler.GetMiningCandidate(ctx, hold)
	if err != nil {
		return nil, errors.WrapGRPC(err)
	}

	ba.logger.Debugf("in GetMiningCandidate: miningCandidate: %+v", miningCandidate.Stringify(true))

	id, _ := chainhash.NewHash(miningCandidate.Id)

	ba.storeJobWithCoinbase(id, miningCandidate, subtrees)

	// at shadow the lane bitmaps of a candidate's subtrees stay kept while candidates list them,
	// even across blocks that do not rebuild the pool's subtrees, such as a coinbase-only block
	if ba.keepsLanePositions() {
		ba.keepCandidateLaneBitmaps(subtrees)
	}

	if includeSubtreeHashes {
		miningCandidate.SubtreeHashes = make([][]byte, len(subtrees))
		for i, subtree := range subtrees {
			miningCandidate.SubtreeHashes[i] = subtree.RootHash()[:]
		}
	}

	ba.logger.Infof("[GetMiningCandidate][%s] returning mining candidate with %d transactions, %d subtrees, total size %d bytes",
		util.ReverseAndHexEncodeSlice(miningCandidate.Id),
		miningCandidate.NumTxs+1, // +1 for coinbase
		len(miningCandidate.SubtreeHashes),
		miningCandidate.SizeWithoutCoinbase,
	)

	return miningCandidate, nil
}

// storeJobWithCoinbase gives the candidate its coinbase and stores it as a job with a TTL, after
// which it is cleaned up automatically. The coinbase is the one a solution without its own is mined
// with, as bitcoin-sv keeps the candidate block's coinbase, so it must not change under a miner who
// has been handed it. Candidate ids repeat: the main path hashes the subtree root, parent and time,
// and the empty-block path the parent and time, so polls at one tip with the same candidate time
// (and, on the main path, the same subtrees) share one. A poll for an id whose job is still held
// therefore reuses that job's coinbase rather than building a new one, provided it pays the same
// value at the same height.
//
// Building the coinbase needs miner_wallet_private_keys, which a pool that submits its own coinbase
// and generatetoaddress, which pays an explicit address, have never needed. So a coinbase that
// cannot be built leaves the job without one rather than failing the candidate: only a solution
// that omits its coinbase, GetCandidateBlock and getminingcandidate with coinbase=true need it,
// and each of those refuses a job without one.
func (ba *BlockAssembly) storeJobWithCoinbase(id *chainhash.Hash, miningCandidate *model.MiningCandidate, subtrees []*subtreepkg.Subtree) {
	ba.jobCoinbaseMu.Lock()
	defer ba.jobCoinbaseMu.Unlock()

	if held := ba.jobStore.Get(*id); held != nil {
		prev := held.Value().MiningCandidate
		if len(prev.CoinbaseTx) > 0 && prev.CoinbaseValue == miningCandidate.CoinbaseValue && prev.Height == miningCandidate.Height {
			miningCandidate.CoinbaseTx = prev.CoinbaseTx
		}
	}

	if len(miningCandidate.CoinbaseTx) == 0 {
		coinbaseTx, err := miningCandidate.CreateCoinbaseTxCandidate(ba.blockAssembler.settings)
		if err != nil {
			ba.logCoinbaseBuildFailure(id, err)
		} else {
			miningCandidate.CoinbaseTx = coinbaseTx.Bytes()
		}
	}

	ba.jobStore.Set(*id, &subtreeprocessor.Job{
		ID:              id,
		Subtrees:        subtrees,
		MiningCandidate: miningCandidate,
	}, jobTTL)
}

// minerKeyWarnInterval is the least time between two warnings that the configured
// miner_wallet_private_keys cannot build a coinbase, so a misconfigured node polled every second
// warns once a minute rather than once a poll.
const minerKeyWarnInterval = time.Minute

// logCoinbaseBuildFailure reports a coinbase that storeJobWithCoinbase could not build. With no
// miner_wallet_private_keys configured that is expected, since a pool that submits its own coinbase
// needs none, so it stays at Debug. With keys configured it means a key is unusable, which an
// operator otherwise only sees as a generic error from getminingcandidate with coinbase=true or a
// coinbase-less submitminingsolution, so it is a warning carrying the cause.
func (ba *BlockAssembly) logCoinbaseBuildFailure(id *chainhash.Hash, err error) {
	if !minerKeysConfigured(ba.blockAssembler.settings.BlockAssembly.MinerWalletPrivateKeys) {
		ba.logger.Debugf("[GetMiningCandidate][%s] storing the job without a coinbase, so only a solution with its own coinbase can be mined: %v", id.String(), err)

		return
	}

	now := time.Now().UnixNano()
	last := ba.lastMinerKeyWarn.Load()

	if now-last < int64(minerKeyWarnInterval) || !ba.lastMinerKeyWarn.CompareAndSwap(last, now) {
		ba.logger.Debugf("[GetMiningCandidate][%s] storing the job without a coinbase, miner_wallet_private_keys cannot build one: %v", id.String(), err)

		return
	}

	ba.logger.Warnf("[GetMiningCandidate][%s] miner_wallet_private_keys is set but cannot build a coinbase, so candidates carry none and only solutions with their own coinbase can be mined: %v", id.String(), err)
}

// minerKeysConfigured reports whether any miner wallet key is set. Blank entries do not count, so
// an unset variable substituted into miner_wallet_private_keys reads as no keys rather than a bad one.
func minerKeysConfigured(keys []string) bool {
	for _, key := range keys {
		if strings.TrimSpace(key) != "" {
			return true
		}
	}

	return false
}

// SubmitMiningSolution processes a mining solution submission.
// It validates the solution, creates a block, and adds it to the blockchain.
//
// Parameters:
//   - ctx: Context for cancellation
//   - req: Mining solution submission request
//
// Returns:
//   - *blockassembly_api.SubmitMiningSolutionResponse: Submission response
//   - error: Any error encountered during submission processing
func (ba *BlockAssembly) SubmitMiningSolution(ctx context.Context, req *blockassembly_api.SubmitMiningSolutionRequest) (*blockassembly_api.OKResponse, error) {
	_, _, endSpan := tracing.Tracer("blockassembly").Start(ctx, "SubmitMiningSolution",
		tracing.WithParentStat(ba.stats),
		tracing.WithLogMessage(ba.logger, "[SubmitMiningSolution] called"),
	)
	defer endSpan()

	// Fail fast if the service has not been initialised yet (Init starts the
	// block submission listener). Without this, the send below would block on a
	// channel that has no receiver.
	if ba.blockAssembler == nil {
		return nil, errors.WrapGRPC(errors.NewServiceUnavailableError("[SubmitMiningSolution] service not initialised"))
	}

	if ba.blockAssembler.DeepReorgHalted() {
		return nil, errors.WrapGRPC(ba.blockAssembler.deepReorgHaltedError())
	}

	// Check if unmined transactions are still being loaded
	if ba.blockAssembler.unminedTransactionsLoading.Load() {
		ba.logger.Warnf("[SubmitMiningSolution] service not ready - unmined transactions are still being loaded")
		return nil, errors.WrapGRPC(errors.NewServiceNotReadyError(errServiceNotReadyUnminedLoading))
	}

	var responseChan chan error

	if ba.settings.BlockAssembly.SubmitMiningSolutionWaitForResponse {
		// Buffered by 1 so the listener's send never blocks, even if this
		// handler has already returned (e.g. its context was cancelled). This
		// keeps a stuck/abandoned caller from backing up the serialized
		// submission listener. The channel is garbage collected; no close
		// needed (and closing would risk a send-on-closed panic in the listener).
		responseChan = make(chan error, 1)
	}

	// we don't have the processing to handle multiple huge blocks at the same time, so we limit it to 1
	// at a time, this is a temporary solution for now
	request := &BlockSubmissionRequest{
		SubmitMiningSolutionRequest: req,
		responseChan:                responseChan,
	}

	// Context-aware send: block submission is intentionally serialized, so this
	// can wait while a previous submission is processed. Abandon the send if the
	// caller's context is cancelled or the listener has stopped, instead of
	// blocking the gRPC handler indefinitely.
	select {
	case ba.blockSubmissionChan <- request:
	case <-ctx.Done():
		return nil, errors.WrapGRPC(errors.NewServiceError("[SubmitMiningSolution] context cancelled before queuing submission", ctx.Err()))
	case <-ba.blockSubmissionListenerDone:
		return nil, errors.WrapGRPC(errors.NewServiceUnavailableError("[SubmitMiningSolution] block submission listener not running"))
	}

	var err error

	if ba.settings.BlockAssembly.SubmitMiningSolutionWaitForResponse {
		// Context-aware receive: don't block forever if the caller's context is
		// cancelled or the listener stops (service shutdown) before responding.
		select {
		case err = <-request.responseChan:
		case <-ctx.Done():
			return nil, errors.WrapGRPC(errors.NewServiceError("[SubmitMiningSolution] context cancelled while waiting for response", ctx.Err()))
		case <-ba.blockSubmissionListenerDone:
			// The listener may have delivered the response just before exiting;
			// the response (buffered) takes precedence over the shutdown signal.
			select {
			case err = <-request.responseChan:
			default:
				return nil, errors.WrapGRPC(errors.NewServiceUnavailableError("[SubmitMiningSolution] block submission listener stopped before responding"))
			}
		}
	}

	if err != nil {
		err = errors.WrapGRPC(err)
	}

	return &blockassembly_api.OKResponse{
		Ok: err == nil, // The response only has Ok boolean in it.  If waitForResponse is false, err will always be nil.
	}, err
}

// validateCoinbaseForSubmission runs the final coinbase checks shared by both
// submitMiningSolution branches (pool-supplied req.CoinbaseTx and the recreated
// candidate coinbase). Both branches MUST converge on this single call so a
// future refactor cannot leave one branch unguarded.
func validateCoinbaseForSubmission(jobID string, coinbaseTx *bt.Tx) error {
	if coinbaseTx == nil {
		return errors.NewProcessingError("[BlockAssembly][%s] coinbase transaction is nil", jobID)
	}

	if len(coinbaseTx.Inputs) != 1 {
		return errors.NewProcessingError("[BlockAssembly][%s] coinbase transaction must have exactly one input after processing, got %d", jobID, len(coinbaseTx.Inputs))
	}

	// Parity with bitcoin-sv's mining RPCs (HasP2SHOutput in rpc/mining.cpp): refuse to
	// originate a block whose coinbase pays to a P2SH output. This is a local mining
	// guard, NOT a consensus rule — peer blocks with a P2SH coinbase are valid on the
	// network and must never be rejected in Block.Valid or block validation.
	//
	// This is placed at the shared submission convergence deliberately, not only on the
	// pool branch: bitcoin-sv's generateBlocks carries the identical guard on the
	// generate/generatetoaddress path (rpc/mining.cpp:199), so guarding here keeps
	// GenerateBlocks in parity with upstream rather than making Teranode stricter.
	//
	// Classed as a local policy refusal, which is what it is, rather than PROCESSING,
	// which reads as this node's own fault: the RPC boundary shows a policy refusal's
	// reason to the submitter at any depth, and on generatetoaddress this arrives
	// under two of GenerateBlocks' wrappers. Nothing branches on the class of a
	// submission error, and both classes map to the same gRPC status.
	if coinbaseHasP2SHOutput(coinbaseTx) {
		return errors.NewBlockPolicyDeclinedError("[BlockAssembly][%s] bad-txns-vout-p2sh: coinbase pays to a P2SH output", jobID)
	}

	return nil
}

// coinbaseHasP2SHOutput reports whether any output locking script matches the exact
// pay-to-script-hash shape bitcoin-sv's IsP2SH tests (script.cpp): 23 bytes,
// OP_HASH160 (0xa9), a 20-byte push (0x14), OP_EQUAL (0x87).
func coinbaseHasP2SHOutput(tx *bt.Tx) bool {
	if tx == nil {
		return false
	}

	for _, out := range tx.Outputs {
		if out == nil || out.LockingScript == nil {
			continue
		}

		s := out.LockingScript.Bytes()
		if len(s) == 23 && s[0] == 0xa9 && s[1] == 0x14 && s[22] == 0x87 {
			return true
		}
	}

	return false
}

// checkCoinbaseTimeLockFinality applies the coinbase finality rule to block where its verdict
// depends on the parent's median time past: from CSV onwards, a time-based nLockTime with a
// non-final sequence. In every other case it does nothing, because submitMiningSolution has already
// applied the rule without the lookup. A failed lookup is this node's problem and stays a processing
// error. A non-final coinbase is a consensus verdict on the miner's data, the same class block.Valid
// gives it.
func (ba *BlockAssembly) checkCoinbaseTimeLockFinality(ctx context.Context, jobID string, block *model.Block) error {
	params := ba.blockAssembler.settings.ChainCfgParams
	if !model.CoinbaseFinalityNeedsMedianTimePast(block.CoinbaseTx, block.Height, params) {
		return nil
	}

	parentMedianTimePast, err := ba.blockAssembler.ParentMedianTimePast(ctx, block.Header.HashPrevBlock)
	if err != nil {
		return errors.NewProcessingError("[BlockAssembly][%s][%s] cannot check that the coinbase is final: its time-based nLockTime needs the parent's median time past", jobID, block.Hash().String(), err)
	}

	if reason := model.CoinbaseFinalityViolation(block.CoinbaseTx, block.Header.Timestamp, block.Height, params, parentMedianTimePast); reason != "" {
		ba.logger.Warnf("[BlockAssembly][%s][%s] rejected mining solution, coinbase is not final: %s (parent median time past %d, coinbase nLockTime %d)", jobID, block.Hash().String(), reason, parentMedianTimePast, block.CoinbaseTx.LockTime)

		return errors.NewBlockInvalidError("[BlockAssembly][%s][%s] coinbase is not final: %s", jobID, block.Hash().String(), reason)
	}

	return nil
}

// checkSubmittedTimeMedianTimePast applies the median-time-past rule to the block's timestamp:
// it must be strictly after the median time of the 11 headers ending at the parent, or every
// peer rejects the block. block.Valid is called here without the parent chain, so it skips
// this rule, and the memo-only nTime guard in submitMiningSolution has nothing to enforce when
// no floor is memoized for the parent (the candidate was served on the wall-clock path because
// the floor lookup failed, or the memo entry has since been evicted). This check closes that
// gap by fetching the median on a memo miss.
//
// It fails closed: a failed lookup refuses the submission. AddBlock goes to the same blockchain
// service, so a lookup that fails would most likely see AddBlock fail too, and the job is kept
// so the miner can resubmit. A lookup failure is this node's problem and stays a processing
// error; a timestamp at or below the median is a consensus verdict on the miner's data, the
// class block.Valid gives it. Neither resets block assembly.
//
// On a chain with GenerateSupported the rule is advisory, as in Block.checkHeaderContextual,
// so nothing is enforced.
func (ba *BlockAssembly) checkSubmittedTimeMedianTimePast(ctx context.Context, jobID string, block *model.Block) error {
	if ba.blockAssembler.generateSupported() {
		return nil
	}

	parentMedianTimePast, err := ba.blockAssembler.ParentMedianTimePast(ctx, block.Header.HashPrevBlock)
	if err != nil {
		return errors.NewProcessingError("[BlockAssembly][%s][%s] cannot check the block timestamp against the parent's median time past", jobID, block.Hash().String(), err)
	}

	if block.Header.Timestamp <= parentMedianTimePast {
		ba.logger.Warnf("[BlockAssembly][%s][%s] rejected mining solution, block timestamp %d is not after the parent's median time past %d", jobID, block.Hash().String(), block.Header.Timestamp, parentMedianTimePast)

		return errors.NewBlockInvalidError("[BlockAssembly][%s][%s] block timestamp %d is not after the parent's median time past %d, so every peer would reject the block", jobID, block.Hash().String(), block.Header.Timestamp, parentMedianTimePast)
	}

	return nil
}

func (ba *BlockAssembly) submitMiningSolution(ctx context.Context, req *BlockSubmissionRequest) (*blockassembly_api.OKResponse, error) {
	jobID := util.ReverseAndHexEncodeSlice(req.SubmitMiningSolutionRequest.Id)

	ctx, _, endSpan := tracing.Tracer("blockassembly").Start(ctx, "submitMiningSolution",
		tracing.WithParentStat(ba.stats),
		tracing.WithHistogram(prometheusBlockAssemblySubmitMiningSolution),
		tracing.WithLogMessage(ba.logger, "[submitMiningSolution] called for job id %s", jobID),
	)

	defer endSpan()

	storeID, err := chainhash.NewHash(req.SubmitMiningSolutionRequest.Id)
	if err != nil {
		return nil, errors.NewInvalidArgumentError("[BlockAssembly][%s] invalid candidate ID", jobID, err)
	}

	// the job's subtrees stay mapped until this returns, even if the job leaves the store
	hold := ba.readerPins.NewHold()
	defer hold.Release()

	job := ba.holdJob(hold, *storeID)
	if job == nil {
		return nil, errors.NewNotFoundError("[BlockAssembly][%s] job not found", jobID)
	}

	hashPrevBlock, err := chainhash.NewHash(job.MiningCandidate.PreviousHash)
	if err != nil {
		return nil, errors.NewProcessingError("[BlockAssembly][%s] failed to convert hashPrevBlock", jobID, err)
	}

	bestBlockHeader, _ := ba.blockAssembler.CurrentBlock()
	if bestBlockHeader == nil {
		// CurrentBlock() returns (nil, 0) before the best block is loaded (early
		// startup / post-reset). Fail cleanly instead of dereferencing nil below.
		return nil, errors.NewProcessingError("[BlockAssembly][%s] no current best block yet", jobID)
	}

	if bestBlockHeader.HashPrevBlock.IsEqual(hashPrevBlock) {
		return nil, errors.NewProcessingError("[BlockAssembly][%s] candidate is stale: chain has already advanced past its parent", jobID)
	}

	nTime := job.MiningCandidate.Time
	if req.Time != nil {
		nTime = *req.Time
	}

	// A miner may replace the candidate's timestamp, and the block.Valid call
	// below passes no currentChain, so it skips the median-time rule entirely.
	// Without this guard an ntime-rolling miner — or a pool restamping from its
	// own lagging clock — puts us straight back to a locally accepted,
	// peer-rejected block, the exact defect the candidate-time floor exists to
	// prevent. The comparison is against the consensus floor rather than the
	// candidate's own Time, which is usually just the wall clock: rolling ntime
	// back a few seconds within a job is normal pool behaviour and must stay
	// legal. The
	// floor is the memoized value the candidate was built from, so this costs no
	// round-trip. When it is unknown, checkSubmittedTimeMedianTimePast fetches
	// the median once the proof of work has been checked.
	if minTime, ok := ba.blockAssembler.MinCandidateTime(hashPrevBlock); ok && int64(nTime) < minTime {
		// Distinguish the two ways to arrive here, because they are different
		// operator problems. Usually the miner replaced the timestamp and the
		// candidate itself was fine. But when the offending nTime is the
		// candidate's own, this node served work below the floor: the lookup was
		// failing when the job was built, so it memoized nothing and degraded to
		// the wall clock, and a later poll on the same parent then succeeded and
		// memoized the floor this now enforces. Rejecting is still right — that
		// block is peer-invalid — but "we served bad work" needs to be visible
		// as ours rather than read as a misbehaving miner.
		if nTime == job.MiningCandidate.Time {
			ba.logger.Warnf("[BlockAssembly][%s] rejecting a solution against a candidate this node served below the parent chain's median-time-past floor: candidate nTime %d, floor %d; the floor lookup was failing when the candidate was built and has since recovered", jobID, nTime, minTime)
		}

		return nil, errors.NewProcessingError("[BlockAssembly][%s] submitted nTime %d is below the parent chain's median-time-past floor %d, so every peer would reject the block", jobID, nTime, minTime)
	}

	if err = ba.checkSubmittedTimeDifficulty(ctx, jobID, job.MiningCandidate, hashPrevBlock, nTime); err != nil {
		return nil, err
	}

	var coinbaseTx *bt.Tx

	if req.CoinbaseTx != nil {
		coinbaseTx, err = bt.NewTxFromBytes(req.CoinbaseTx)
		if err != nil {
			return nil, errors.NewProcessingError("[BlockAssembly][%s] failed to convert coinbaseTx", jobID, err)
		}

		// Validate coinbase has exactly one input before accessing Inputs[0]
		if len(coinbaseTx.Inputs) != 1 {
			return nil, errors.NewProcessingError("[BlockAssembly][%s] coinbase transaction must have exactly one input, got %d", jobID, len(coinbaseTx.Inputs))
		}

		if len(coinbaseTx.Inputs[0].UnlockingScript.Bytes()) < 2 || len(coinbaseTx.Inputs[0].UnlockingScript.Bytes()) > int(ba.blockAssembler.settings.ChainCfgParams.MaxCoinbaseScriptSigSize) {
			return nil, errors.NewProcessingError("[BlockAssembly][%s] bad coinbase length", jobID)
		}

		// The submitted coinbase must have the shape consensus requires — a null prevout,
		// not merely a null prevout hash. block.Valid below applies the same predicate and
		// would also reject it, without resetting block assembly, but rejecting here fails
		// fast with a message that names the submitter's input as the fault.
		if !model.IsConsensusCoinbase(coinbaseTx) {
			return nil, errors.NewProcessingError("[BlockAssembly][%s] submitted coinbase transaction is not a valid coinbase", jobID)
		}
	} else {
		// No coinbase was passed in, so mine the one the job was issued with, which is the one
		// GetMiningCandidate handed out, as bitcoin-sv falls back to the candidate block's coinbase.
		// It used to be rebuilt here, with a fresh random extranonce, so its merkle root was never
		// the one the miner hashed and every such solution failed the proof-of-work check. The
		// solution's version, time and nonce belong in the header, built from req below, and are not
		// copied into the coinbase, so it is used exactly as issued.
		if len(job.MiningCandidate.CoinbaseTx) == 0 {
			return nil, errors.NewProcessingError("[BlockAssembly][%s] solution has no coinbase and the job has none to mine with, because block assembly could not build one from miner_wallet_private_keys", jobID)
		}

		coinbaseTx, err = bt.NewTxFromBytes(job.MiningCandidate.CoinbaseTx)
		if err != nil {
			return nil, errors.NewProcessingError("[BlockAssembly][%s] job holds no usable coinbase tx", jobID, err)
		}
	}

	// Final validation: ensure coinbase is valid (defense-in-depth)
	if err = validateCoinbaseForSubmission(jobID, coinbaseTx); err != nil {
		return nil, err
	}

	// Reject finality violations that need no ancestor lookup now. A post-CSV time lock is checked
	// below, after block.Valid has verified proof of work, so junk nonces cannot trigger RPC reads.
	if reason := model.CoinbaseFinalityViolation(coinbaseTx, nTime, job.MiningCandidate.Height, ba.blockAssembler.settings.ChainCfgParams, 0); reason != "" {
		return nil, errors.NewBlockInvalidError("[BlockAssembly][%s] coinbase is not final: %s", jobID, reason)
	}

	coinbaseTxIDHash := coinbaseTx.TxIDChainHash()

	var sizeInBytes uint64

	if ba.beforeJobSubtreesRead != nil {
		ba.beforeJobSubtreesRead()
	}

	subtreesInJob := make([]*subtreepkg.Subtree, len(job.Subtrees))
	subtreeHashes := make([]chainhash.Hash, len(job.Subtrees))
	jobSubtreeHashes := make([]*chainhash.Hash, len(job.Subtrees))
	transactionCount := uint64(0)

	if len(job.Subtrees) > 0 {
		ba.logger.Infof("[BlockAssembly][%s] submit job has subtrees: %d", jobID, len(job.Subtrees))

		for i, subtree := range job.Subtrees {
			// the job subtree hash needs to be stored for the block, before the coinbase is replaced in the first
			// subtree, which changes the id of the subtree
			jobSubtreeHashes[i] = subtree.RootHash()

			if i == 0 {
				subtreesInJob[i] = subtree.Duplicate()
				subtreesInJob[i].ReplaceRootNode(coinbaseTxIDHash, 0, uint64(coinbaseTx.Size()))
			} else {
				subtreesInJob[i] = subtree
			}

			rootHash := subtreesInJob[i].RootHash()
			subtreeHashes[i] = chainhash.Hash(rootHash[:])

			transactionCount += uint64(subtree.Length())
			sizeInBytes += subtree.SizeInBytes
		}
	} else {
		transactionCount = 1 // Coinbase
		sizeInBytes = 0      // Don't double-count coinbase size, it's added later
	}

	hashMerkleRoot, err := ba.createMerkleTreeFromSubtrees(jobID, subtreesInJob, subtreeHashes, coinbaseTxIDHash)
	if err != nil {
		return nil, errors.NewProcessingError("[BlockAssembly][%s] failed to create merkle tree", jobID, err)
	}

	// Compute coinbase BUMP (merkle proof in BRC-74 format) while subtree data is in memory.
	// This is a best-effort operation — failure does not block block submission.
	// The proof's height is the candidate's height, the same value the block below carries. The
	// live tip is the wrong source: a candidate can be more than one block behind it, and the tip
	// can move between reads, so tip+1 would stamp the proof with a height that is not this block's.
	var coinbaseBUMP []byte
	if len(subtreesInJob) > 0 {
		coinbaseBUMP = ba.computeCoinbaseBUMP(jobID, subtreesInJob, subtreeHashes, job.MiningCandidate.Height)
	}

	// sizeInBytes from the subtrees, 80 byte header and varint bytes for txcount
	blockSize := sizeInBytes + 80 + util.VarintSize(transactionCount)
	// add the size of the coinbase tx to the blocksize
	blockSize += uint64(coinbaseTx.Size())

	bits, err := model.NewNBitFromSlice(job.MiningCandidate.NBits)
	if err != nil {
		return nil, errors.NewProcessingError("[BlockAssembly][%s] failed to convert bits", jobID, err)
	}

	version := job.MiningCandidate.Version
	if req.Version != nil {
		version = *req.Version
	}

	block := &model.Block{
		Header: &model.BlockHeader{
			Version:        version,
			HashPrevBlock:  hashPrevBlock,
			HashMerkleRoot: hashMerkleRoot,
			Timestamp:      nTime,
			Bits:           *bits,
			Nonce:          req.Nonce,
		},
		CoinbaseTx:       coinbaseTx,
		TransactionCount: transactionCount,
		SizeInBytes:      blockSize,
		// The height this candidate was issued for (GetMiningCandidate sets it to best+1).
		// block.Valid below is height-dependent and reads it: TxCommonRuleViolation picks the
		// pre- or post-Genesis coinbase limits from it, and the BIP34 and reward checks are guarded
		// on it being non-zero. Leaving it unset judged every submitted block at height 0, which is
		// below every network's Genesis activation, so a coinbase over 1MB or over the pre-Genesis
		// 20,000-sigop limit was rejected here while every peer would accept it, and the BIP34 and
		// reward checks never ran at all. GetBlockAssemblyBlockCandidate builds its block from the
		// same candidate field.
		Height:   job.MiningCandidate.Height,
		Subtrees: jobSubtreeHashes, // we need to store the hashes of the subtrees in the block, without the coinbase
		// Aliases the subtree processor's live slice rather than copying it, so
		// this block shares both the backing array and the *Subtree values with
		// whatever else holds the job. Block.Valid must therefore not mutate
		// either: model.Block.closeMmapSubtreesLocked is the release on that
		// path, and it never writes to the array — a cross-package dependency
		// worth naming, because a release that reached further would corrupt the
		// processor's state from inside block validation.
		//
		// It does Close mmap-backed entries, and these CAN be mmap-backed: with
		// blockassembly_subtreeMmapDir set, the processor builds its chained
		// subtrees with SubtreeProcessor.newSubtree, which returns
		// NewTreeByLeafCountMmap. What keeps that harmless is only that the
		// release never runs on this path — GetAndValidateSubtrees takes its
		// "already loaded" early exit, because len(jobSubtreeHashes) always
		// equals len(job.Subtrees) and every job subtree carries nodes. Tighten
		// that loaded-check, or hand this block a subtree it cannot account for,
		// and block validation would unmap and delete the live processor's
		// backing files.
		//
		// Copying the slice would not buy anything either, because Close acts on
		// the *Subtree and not on the array: a clone holds the same pointers.
		// Anything that stops relying on the early exit has to give the block
		// subtrees of its own, or tell the release the entries are not its to
		// close.
		SubtreeSlices: job.Subtrees,
		CoinbaseBUMP:  coinbaseBUMP,
	}

	// A hash that misses the target is the submitter's: the nonce, time and version are the
	// solution's, and the merkle root is built from the job's subtrees and either the solution's
	// coinbase or the one the job was issued with. It is checked here because block.Valid reports a
	// miss as a processing error (HasMetTargetDifficulty returns one with the miss), which below
	// would reset block assembly and drop the job that every other miner on this candidate is
	// still hashing. As in bitcoin-sv, which answers a high hash with a rejection and leaves the
	// candidate alone, the solution is refused and the job kept.
	if met, _, _ := block.Header.HasMetTargetDifficulty(); !met {
		ba.logger.Warnf("[BlockAssembly][%s][%s] rejected mining solution, block hash does not meet the target", jobID, block.Hash().String())

		return nil, errors.NewProcessingError("[BlockAssembly][%s][%s] rejected mining solution, block hash does not meet the target", jobID, block.Hash().String())
	}

	// Only after the proof of work, so a solution without valid work cannot make this node read
	// the blockchain service, and before block.Valid, so a doomed timestamp does not load subtrees.
	if err = ba.checkSubmittedTimeMedianTimePast(ctx, jobID, block); err != nil {
		return nil, err
	}

	// check fully valid
	// TODO add more checks to the Valid function, like whether the parent/child relationships are OK
	if ok, err := block.Valid(ctx, ba.logger, ba.subtreeStore, nil, nil, nil, nil, ba.settings, nil); !ok {
		// ErrBlockInvalid here means the submission breaks a consensus rule on data the miner
		// chose: the timestamp, the block version, or the coinbase (its shape, BIP34 height,
		// transaction rules or reward). The proof of work is checked above. Local assembly state did
		// not cause it and a reset would not stop it recurring, so reject the submission and keep
		// assembly running.
		// Every other failure (corrupt body, duplicate transaction, merkle mismatch, processing or
		// storage error) points at what this node built, so those still reset.
		if errors.Is(err, errors.ErrBlockInvalid) {
			ba.logger.Warnf("[BlockAssembly][%s][%s] rejected mining solution, block breaks a consensus rule: %v", jobID, block.Hash().String(), err)

			// Keep the job. Its coinbase is the one every miner on this candidate id was handed, and
			// the id outlives a single coinbase-less poll (every poll at that tip with the same
			// candidate time and, on the main path, the same subtrees shares it), so deleting it
			// would make the next poll build a coinbase with a new extranonce and fail every other
			// miner still hashing the old one, which would delete it again. As in bitcoin-sv, where
			// an invalid submitminingsolution leaves the candidate alone, the job goes when its TTL
			// lapses or a block is mined.
			return nil, errors.NewProcessingError("[BlockAssembly][%s][%s] invalid block", jobID, block.Hash().String(), err)
		}

		ba.logger.Errorf("[BlockAssembly][%s][%s] invalid block: %v - %v", jobID, block.Hash().String(), block.Header, err)

		// block assembly built a block that fails validation for a reason not attributable to the
		// submitter, so its state is suspect and we must reset
		ba.blockAssembler.Reset(false)

		// remove the job, we cannot use it anymore
		ba.jobStore.Delete(*storeID)

		return nil, errors.NewProcessingError("[BlockAssembly][%s][%s] invalid block", jobID, block.Hash().String(), err)
	}

	// block.Valid has no ancestor headers here, so it cannot decide post-CSV time-based finality.
	// This block goes straight to AddBlock without passing through block validation, so the time
	// lock is checked now, after block.Valid has verified the submitted proof of work. A rejected
	// coinbase leaves the job available for a corrected one.
	if err = ba.checkCoinbaseTimeLockFinality(ctx, jobID, block); err != nil {
		return nil, err
	}

	// decouple the tracing context to not cancel the context when the block is being saved, even if we cancel the request
	callerCtx, _, endSpan := tracing.DecoupleTracingSpan(ctx, "blockassembly", "decoupleBlockSaving")
	defer endSpan()

	if ba.txStore != nil {
		err = ba.txStore.Set(callerCtx, block.CoinbaseTx.TxIDChainHash().CloneBytes(), fileformat.FileTypeTx, block.CoinbaseTx.ExtendedBytes())
		if err != nil {
			ba.logger.Errorf("[BlockAssembly][%s][%s] error storing coinbase tx in tx store: %v", jobID, block.Hash().String(), err)
		}
	}

	// crash-consistency seam: after the coinbase write attempt, before AddBlock (block not yet
	// added or announced); subtree storage may still be in flight on the async workers
	failpoint.Inject(failpoint.BlockAssemblyPersistBeforeAddBlock)

	ba.logger.Debugf("[BlockAssembly][%s][%s] add block to blockchain", jobID, block.Header.Hash())
	ba.logger.Debugf("[BlockAssembly][%s][%s] block difficulty: %s", jobID, block.Header.Hash(), block.Header.Bits.CalculateDifficulty().String())
	// Safe without a nil check: the guard at the top of this function already established a
	// non-nil best block, and no production path clears bestBlock back to nil once loaded
	// (every writer stores a fresh non-nil BestBlockInfo), so CurrentBlock() cannot return
	// nil here — the .Timestamp deref below (evaluated eagerly as a Debugf arg regardless
	// of log level) therefore cannot panic.
	bestBlockHeader, _ = ba.blockAssembler.CurrentBlock()
	ba.logger.Debugf("[BlockAssembly][%s][%s] time since previous block: %s", jobID, block.Header.Hash(), time.Since(time.Unix(int64(bestBlockHeader.Timestamp), 0)).String())

	// Add the new block to the blockchain with subtrees_set already true:
	// block.Valid() above already ran synchronously and passed, so — unlike a
	// peer block accepted via optimistic mining, whose equivalent background
	// integrity check (blockvalidation's block.Valid goroutine) has not run
	// yet at AddBlock time — there is no outstanding validation this node
	// still owes the network for this block. Without this, p2p would defer
	// announcing a locally mined block until the SetBlockSubtreesSet call
	// below fires its own notification, delaying the announcement by one
	// extra RPC round trip for no reason.
	// At utxostore_laneMigration shadow the block's lane map rows are not sent with it: block
	// validation's mined step, which SetBlockSubtreesSet below starts, builds them from the lane
	// bitmaps files the storage worker wrote, as for any other block.
	addBlockOpts := []blockchainoptions.StoreBlockOption{blockchainoptions.WithSubtreesSet(true)}

	// A submission prepared while the halt began is refused here. One already past this check is
	// still added: the halt does not wait on AddBlock, which has no deadline. The block extends its
	// candidate's parent, which may be on an earlier branch, and the blockchain service decides
	// where it goes.
	if ba.blockAssembler.DeepReorgHalted() {
		return nil, ba.blockAssembler.deepReorgHaltedError()
	}

	if err = ba.blockchainClient.AddBlock(callerCtx, block, "", addBlockOpts...); err != nil {
		return nil, errors.NewProcessingError("[BlockAssembly][%s][%s] failed to add block", jobID, block.Hash().String(), err)
	}

	// Still call SetBlockSubtreesSet even though subtrees_set is already true:
	// it is the trigger blockvalidation's setMined listener waits on
	// (BlockValidation.go's setMined subscription loop only acts on
	// NotificationType_BlockSubtreesSet, never on NotificationType_Block), so
	// without this call a locally mined block would never complete the mining
	// lifecycle. The store update is idempotent on an already-true flag
	// (SetBlockSubtreesSet.go: an UPDATE ... SET subtrees_set = true that
	// matches the row still reports rows affected), so this costs one extra
	// UPDATE and notification, not a second real state change. p2p's
	// announceBlock dedupes the resulting second notification against the one
	// already sent by AddBlock above, so this does not double-announce the
	// block either.
	if err = ba.blockchainClient.SetBlockSubtreesSet(callerCtx, block.Hash()); err != nil {
		ba.logger.Errorf("[BlockAssembly][%s][%s] failed to set block subtrees_set: %v", jobID, block.Header.Hash(), err)
	}

	// remove jobs, we have already mined a block
	// if we don't do this, all the subtrees will never be removed from memory
	ba.jobStore.DeleteAll()

	return &blockassembly_api.OKResponse{
		Ok: true,
	}, nil
}

func (ba *BlockAssembly) checkSubmittedTimeDifficulty(ctx context.Context, jobID string, candidate *model.MiningCandidate, parent *chainhash.Hash, nTime uint32) error {
	if !minDifficultyRule(ba.blockAssembler.settings.ChainCfgParams) || nTime == candidate.Time {
		return nil
	}

	requiredBits, err := ba.blockchainClient.GetNextWorkRequired(ctx, parent, int64(nTime))
	if err != nil {
		return errors.NewProcessingError("[BlockAssembly][%s] cannot check the difficulty required at submitted nTime %d", jobID, nTime, err)
	}

	if !bytes.Equal(requiredBits.CloneBytes(), candidate.NBits) {
		return errors.NewProcessingError("[BlockAssembly][%s] the candidate nBits %x are not the nBits %x required at submitted nTime %d, so every peer would reject the block; submit with the candidate time", jobID, candidate.NBits, requiredBits.CloneBytes(), nTime)
	}

	return nil
}

func (ba *BlockAssembly) createMerkleTreeFromSubtrees(jobID string, subtreesInJob []*subtreepkg.Subtree, subtreeHashes []chainhash.Hash, coinbaseTxIDHash *chainhash.Hash) (*chainhash.Hash, error) {
	// Mirror model.Block.CheckMerkleRoot's Length-based lift so blocks produced
	// here validate after a disk round-trip. The first subtree's Length() is the
	// canonical full size; if the final subtree is shorter, replace its hash
	// with the lifted root computed against the first subtree's height.
	// subtreeHashes is mutated in place because the downstream
	// computeCoinbaseBUMP call must see the same hashes that the topTree was
	// built from.
	if len(subtreesInJob) > 1 {
		first := subtreesInJob[0]
		last := subtreesInJob[len(subtreesInJob)-1]

		if last.Length() < first.Length() {
			liftedRoot, err := last.RootHashPadded(first.Height)
			if err != nil {
				return nil, errors.NewProcessingError("[BlockAssembly][%s] failed lifting final subtree", jobID, err)
			}

			subtreeHashes[len(subtreeHashes)-1] = *liftedRoot
		}
	}

	// Create a new subtree with the subtreeHashes of the subtrees
	topTree, err := subtreepkg.NewTreeByLeafCount(subtreepkg.CeilPowerOfTwo(len(subtreesInJob)))
	if err != nil {
		return nil, errors.NewProcessingError("[BlockAssembly][%s] failed to create topTree", jobID, err)
	}

	// Mirror model.Block.CheckMerkleRoot's CVE-2012-2459-style duplicate detection
	// so assembly cannot silently emit a block the validator will reject.
	seen := make(map[chainhash.Hash]struct{}, len(subtreeHashes))

	for _, hash := range subtreeHashes {
		if _, dup := seen[hash]; dup {
			return nil, errors.NewProcessingError("[BlockAssembly][%s] duplicate subtree root hash in top-level merkle tree: %s", jobID, hash.String())
		}

		seen[hash] = struct{}{}

		if err = topTree.AddNode(hash, 1, 0); err != nil {
			return nil, errors.NewProcessingError("[BlockAssembly][%s] failed to add node to topTree", jobID, err)
		}
	}

	var (
		hashMerkleRoot *chainhash.Hash
	)

	if len(subtreesInJob) == 0 {
		hashMerkleRoot = coinbaseTxIDHash
	} else {
		calculatedMerkleRoot := topTree.RootHash()

		if hashMerkleRoot, err = chainhash.NewHash(calculatedMerkleRoot[:]); err != nil {
			return nil, errors.NewProcessingError("[BlockAssembly][%s] failed to convert hashMerkleRoot", jobID, err)
		}
	}

	return hashMerkleRoot, nil
}

// computeCoinbaseBUMP computes the coinbase transaction's merkle proof in BUMP format (BRC-74).
// It builds the proof from the coinbase (at subtree index 0, tx index 0) to the block merkle root.
// Returns nil if any step fails — callers should treat nil as "proof not available".
func (ba *BlockAssembly) computeCoinbaseBUMP(jobID string, subtreesInJob []*subtreepkg.Subtree, subtreeHashes []chainhash.Hash, blockHeight uint32) []byte {
	// Convert subtree hashes to pointer slice to match bump.ComputeCoinbaseBUMP signature
	subtreeHashPtrs := make([]*chainhash.Hash, len(subtreeHashes))
	for i := range subtreeHashes {
		subtreeHashPtrs[i] = &subtreeHashes[i]
	}

	bumpBytes, err := bump.ComputeCoinbaseBUMP(subtreesInJob[0], subtreeHashPtrs, blockHeight)
	if err != nil {
		ba.logger.Warnf("[computeCoinbaseBUMP][%s] failed to compute coinbase BUMP: %v", jobID, err)
		return nil
	}

	return bumpBytes
}

// PrepareBlock hands a block that block validation has started validating to the subtree
// processor, which builds its transaction map ahead of the block being added if the block is on
// its current tip and its subtree list is bound to its header. The map is only used for a block
// with that hash and subtree list, after it has been validated and added.
func (ba *BlockAssembly) PrepareBlock(ctx context.Context, req *blockassembly_api.PrepareBlockRequest) (*blockassembly_api.EmptyMessage, error) {
	block, err := model.NewBlockFromBytes(req.Block)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("[PrepareBlock] invalid block", err))
	}

	_, _, endSpan := tracing.Tracer("blockassembly").Start(ctx, "PrepareBlock",
		tracing.WithParentStat(ba.stats),
		tracing.WithDebugLogMessage(ba.logger, "[PrepareBlock][%s] called", block.String()),
	)
	defer endSpan()

	ba.blockAssembler.subtreeProcessor.PrepareBlock(block)

	return &blockassembly_api.EmptyMessage{}, nil
}

// GetCandidateBlock retrieves the block metadata for an existing mining candidate.
// It looks up the job by candidate ID, creates a default coinbase transaction,
// computes the merkle root, and builds the 80-byte block header.
// This is used by the asset service to stream the block in standard Bitcoin wire format
// for pre-validation against an SVNode.
func (ba *BlockAssembly) GetCandidateBlock(ctx context.Context, req *blockassembly_api.GetCandidateBlockRequest) (*blockassembly_api.GetCandidateBlockResponse, error) {
	candidateID := util.ReverseAndHexEncodeSlice(req.Id)

	_, _, endSpan := tracing.Tracer("blockassembly").Start(ctx, "GetCandidateBlock",
		tracing.WithParentStat(ba.stats),
		tracing.WithDebugLogMessage(ba.logger, "[GetCandidateBlock] called for candidate %s", candidateID),
	)
	defer endSpan()

	storeID, err := chainhash.NewHash(req.Id)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewInvalidArgumentError("invalid candidate ID", err))
	}

	// the job's subtrees stay mapped until this returns, even if the job leaves the store
	hold := ba.readerPins.NewHold()
	defer hold.Release()

	job := ba.holdJob(hold, *storeID)
	if job == nil {
		return nil, errors.WrapGRPC(errors.NewNotFoundError("[GetCandidateBlock][%s] candidate not found", candidateID))
	}

	// The coinbase the job was issued with, so this block is the one a coinbase-less solution to the
	// candidate would mine.
	if len(job.MiningCandidate.CoinbaseTx) == 0 {
		return nil, errors.WrapGRPC(errors.NewProcessingError("[GetCandidateBlock][%s] job has no coinbase, because block assembly could not build one from miner_wallet_private_keys", candidateID))
	}

	coinbaseTx, err := bt.NewTxFromBytes(job.MiningCandidate.CoinbaseTx)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewProcessingError("[GetCandidateBlock][%s] job holds no usable coinbase tx", candidateID, err))
	}

	coinbaseTxIDHash := coinbaseTx.TxIDChainHash()

	if ba.beforeJobSubtreesRead != nil {
		ba.beforeJobSubtreesRead()
	}

	// Duplicate subtrees and replace coinbase placeholder in the first subtree
	subtreesInJob := make([]*subtreepkg.Subtree, len(job.Subtrees))
	subtreeHashes := make([]chainhash.Hash, len(job.Subtrees))
	transactionCount := uint64(0)

	if len(job.Subtrees) > 0 {
		for i, st := range job.Subtrees {
			if i == 0 {
				subtreesInJob[i] = st.Duplicate()
				subtreesInJob[i].ReplaceRootNode(coinbaseTxIDHash, 0, uint64(coinbaseTx.Size()))
			} else {
				subtreesInJob[i] = st
			}

			rootHash := subtreesInJob[i].RootHash()
			subtreeHashes[i] = chainhash.Hash(rootHash[:])

			transactionCount += uint64(st.Length())
		}
	} else {
		transactionCount = 1
	}

	// Compute merkle root from subtrees
	hashMerkleRoot, err := ba.createMerkleTreeFromSubtrees(candidateID, subtreesInJob, subtreeHashes, coinbaseTxIDHash)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewProcessingError("[GetCandidateBlock][%s] failed to create merkle tree", candidateID, err))
	}

	hashPrevBlock, err := chainhash.NewHash(job.MiningCandidate.PreviousHash)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewProcessingError("[GetCandidateBlock][%s] failed to convert hashPrevBlock", candidateID, err))
	}

	bits, err := model.NewNBitFromSlice(job.MiningCandidate.NBits)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewProcessingError("[GetCandidateBlock][%s] failed to convert bits", candidateID, err))
	}

	// Build the 80-byte block header with nonce=0 (PoW is skipped in proposal mode)
	header := &model.BlockHeader{
		Version:        job.MiningCandidate.Version,
		HashPrevBlock:  hashPrevBlock,
		HashMerkleRoot: hashMerkleRoot,
		Timestamp:      job.MiningCandidate.Time,
		Bits:           *bits,
		Nonce:          0,
	}

	// Collect original subtree hashes (before coinbase replacement) for the response
	// The asset service uses these to stream transactions from the subtree store
	subtreeHashBytes := make([][]byte, len(job.Subtrees))
	for i, st := range job.Subtrees {
		subtreeHashBytes[i] = st.RootHash()[:]
	}

	ba.logger.Infof("[GetCandidateBlock][%s] returning candidate block with %d txs, %d subtrees",
		candidateID, transactionCount, len(job.Subtrees))

	return &blockassembly_api.GetCandidateBlockResponse{
		Header:           header.Bytes(),
		CoinbaseTx:       coinbaseTx.Bytes(),
		SubtreeHashes:    subtreeHashBytes,
		TransactionCount: transactionCount,
	}, nil
}

// SubtreeCount returns the current number of subtrees managed by the block assembler.
// This method provides a real-time count of active subtrees that are available for
// inclusion in mining candidates. The count reflects the current state of the block
// assembly process and is used for monitoring, metrics, and operational visibility.
//
// The subtree count is an important indicator of the block assembler's current
// capacity and workload. It helps operators understand how many transaction
// groups are ready for block inclusion and can be used to monitor the health
// and performance of the transaction processing pipeline.
//
// Returns:
//   - int: The current number of active subtrees in the block assembler
func (ba *BlockAssembly) SubtreeCount() int {
	return ba.blockAssembler.SubtreeCount()
}

// reset runs the reset a reset RPC asked for and waits for its result. It is an operator reset
// when the call carries OperatorResetMetadataKey with the value "true", as the
// resetblockassembly command's does, and an ordinary one otherwise. While halted on a deep reorg
// an ordinary reset is refused, unless it is merged with an operator reset queued beside it. A
// caller whose deadline ends may get its context error while its reset still runs.
func (ba *BlockAssembly) reset(ctx context.Context, fullReset, validateInputs bool) error {
	switch {
	case isOperatorReset(ctx):
		return ba.blockAssembler.OperatorResetAndWait(ctx, fullReset, validateInputs)
	default:
		return ba.blockAssembler.resetAndWait(ctx, resetRequest{FullReset: fullReset, ValidateInputs: validateInputs})
	}
}

func (ba *BlockAssembly) ResetBlockAssembly(ctx context.Context, _ *blockassembly_api.EmptyMessage) (*blockassembly_api.EmptyMessage, error) {
	_, _, deferFn := tracing.Tracer("blockassembly").Start(ctx, "ResetBlockAssembly",
		tracing.WithParentStat(ba.stats),
		tracing.WithLogMessage(ba.logger, "[ResetBlockAssembly] called"),
	)
	defer deferFn()

	// Check if unmined transactions are still being loaded
	if ba.blockAssembler.unminedTransactionsLoading.Load() {
		ba.logger.Warnf("[ResetBlockAssembly] service not ready - unmined transactions are still being loaded")
		return nil, errors.WrapGRPC(errors.NewServiceNotReadyError(errServiceNotReadyUnminedLoading))
	}

	if err := ba.reset(ctx, false, false); err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &blockassembly_api.EmptyMessage{}, nil
}

func (ba *BlockAssembly) ResetBlockAssemblyFully(ctx context.Context, _ *blockassembly_api.EmptyMessage) (*blockassembly_api.EmptyMessage, error) {
	_, _, deferFn := tracing.Tracer("blockassembly").Start(ctx, "ResetBlockAssemblyFully",
		tracing.WithParentStat(ba.stats),
		tracing.WithLogMessage(ba.logger, "[ResetBlockAssemblyFully] called"),
	)
	defer deferFn()

	// Check if unmined transactions are still being loaded
	if ba.blockAssembler.unminedTransactionsLoading.Load() {
		ba.logger.Warnf("[ResetBlockAssemblyFully] service not ready - unmined transactions are still being loaded")
		return nil, errors.WrapGRPC(errors.NewServiceNotReadyError(errServiceNotReadyUnminedLoading))
	}

	if err := ba.reset(ctx, true, false); err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &blockassembly_api.EmptyMessage{}, nil
}

// ResetBlockAssemblyValidateInputs performs a reset with UTXO input validation.
// Uses index-based scan (not full scan) for performance — only iterates unmined txs.
// For each unmined transaction, verifies that its inputs are still spent by this transaction.
// If an input is spent by a different tx, marks the tx as conflicting and excludes it.
// Use this to recover from corrupted UTXO state (e.g. after a double-spend incident).
func (ba *BlockAssembly) ResetBlockAssemblyValidateInputs(ctx context.Context, _ *blockassembly_api.EmptyMessage) (*blockassembly_api.EmptyMessage, error) {
	_, _, deferFn := tracing.Tracer("blockassembly").Start(ctx, "ResetBlockAssemblyValidateInputs",
		tracing.WithParentStat(ba.stats),
		tracing.WithLogMessage(ba.logger, "[ResetBlockAssemblyValidateInputs] called"),
	)
	defer deferFn()

	if ba.blockAssembler.unminedTransactionsLoading.Load() {
		ba.logger.Warnf("[ResetBlockAssemblyValidateInputs] service not ready - unmined transactions are still being loaded")
		return nil, errors.WrapGRPC(errors.NewServiceNotReadyError(errServiceNotReadyUnminedLoading))
	}

	if err := ba.reset(ctx, false, true); err != nil {
		return nil, errors.WrapGRPC(err)
	}

	return &blockassembly_api.EmptyMessage{}, nil
}

// CheckBlockAssemblyValidateInputs checks unmined tx inputs for validity without modifying state.
// Iterates all unmined transactions and verifies each input is still spent by that transaction.
// Unlike ResetBlockAssemblyValidateInputs, this method makes no changes to the UTXO store.
// Returns an error if any unmined transactions are found with invalid inputs.
func (ba *BlockAssembly) CheckBlockAssemblyValidateInputs(ctx context.Context, _ *blockassembly_api.EmptyMessage) (*blockassembly_api.EmptyMessage, error) {
	_, _, deferFn := tracing.Tracer("blockassembly").Start(ctx, "CheckBlockAssemblyValidateInputs",
		tracing.WithParentStat(ba.stats),
		tracing.WithLogMessage(ba.logger, "[CheckBlockAssemblyValidateInputs] called"),
	)
	defer deferFn()

	if ba.blockAssembler.unminedTransactionsLoading.Load() {
		ba.logger.Warnf("[CheckBlockAssemblyValidateInputs] service not ready - unmined transactions are still being loaded")
		return nil, errors.WrapGRPC(errors.NewServiceNotReadyError(errServiceNotReadyUnminedLoading))
	}

	invalidCount, err := ba.blockAssembler.CheckInputValidation(ctx)
	if err != nil {
		return nil, err
	}

	if invalidCount > 0 {
		return nil, errors.NewProcessingError("found %d unmined transactions with invalid inputs", invalidCount)
	}

	ba.logger.Infof("[CheckBlockAssemblyValidateInputs] all unmined transactions have valid inputs")
	return &blockassembly_api.EmptyMessage{}, nil
}

// GetBlockAssemblyState retrieves the current state of the block assembly service: its
// running state, subtree and transaction counts, queue depth, the current block's height
// and the processed block.
//
// Every field is an atomic read, so the call never waits on the subtree-processor main
// loop, and block validation's readiness wait is not held behind a block move.
//
// CurrentHeight is the current block, which a move sets when it starts: a reset reports
// its target before the target range's coinbases exist. ProcessedBlock is the block whose
// move finished, with a generation that changes whenever a reorg or reset takes blocks
// off the chain (BlockAssembler.ProcessedBlock). It is unset until Start has published
// it; ReportsProcessedBlock tells a caller that this block assembly sets it.
//
// Parameters:
//   - ctx: Context for cancellation
//   - _: Empty message request (unused)
//
// Returns:
//   - *blockassembly_api.StateMessage: The state
//   - error: Any error encountered while gathering state information
func (ba *BlockAssembly) GetBlockAssemblyState(ctx context.Context, _ *blockassembly_api.EmptyMessage) (*blockassembly_api.StateMessage, error) {
	_, _, deferFn := tracing.Tracer("blockassembly").Start(ctx, "GetBlockAssemblyState",
		tracing.WithParentStat(ba.stats),
		tracing.WithDebugLogMessage(ba.logger, "[GetBlockAssemblyState] called"),
	)
	defer deferFn()

	subtreeCountUint32, err := safeconversion.IntToUint32(ba.blockAssembler.SubtreeCount())
	if err != nil {
		return nil, errors.NewProcessingError("[GetBlockAssemblyState] error converting subtree count", err)
	}

	_, currentHeight := ba.blockAssembler.CurrentBlock()

	state := &blockassembly_api.StateMessage{
		BlockAssemblyState:    StateStrings[ba.blockAssembler.GetCurrentRunningState()],
		SubtreeCount:          subtreeCountUint32,
		TxCount:               ba.blockAssembler.TxCount(),
		QueueCount:            ba.blockAssembler.QueueLength(),
		CurrentHeight:         currentHeight,
		ReportsProcessedBlock: true,
	}

	if processed, ok := ba.blockAssembler.ProcessedBlock(); ok {
		state.ProcessedBlock = &blockassembly_api.ProcessedBlockMessage{
			Height:     processed.Height,
			Hash:       processed.Hash.CloneBytes(),
			Generation: processed.Generation,
		}
	}

	return state, nil
}

// GetBlockAssemblyQueueStats returns a slim view of the ingest queue (depth +
// head-batch age) for high-frequency control reads such as the validator's Kafka
// backpressure controller. It reads atomic values, and the held count waits only
// while the running cap records a move between the pool and its dropped set, so
// it never blocks on the subtree-processor main loop and returns promptly even
// while that loop is stalled.
//
// The reported double-spend window makes the signal self-describing: the head
// age structurally includes this process's drain floor, and the reader that
// subtracts it lives in a different process with its own settings context. It is
// read from the same setting the drain loop applies, so the description cannot
// drift from the behaviour it describes.
//
// Parameters:
//   - ctx: Context for cancellation
//   - _: Empty message request (unused)
//
// Returns:
//   - *blockassembly_api.QueueStatsMessage: Queue depth, head-batch age, the applied double-spend window, the enforced item cap, and the held count with its limit
//   - error: Always nil; both queue values are atomic loads that cannot fail
func (ba *BlockAssembly) GetBlockAssemblyQueueStats(_ context.Context, _ *blockassembly_api.EmptyMessage) (*blockassembly_api.QueueStatsMessage, error) {
	return &blockassembly_api.QueueStatsMessage{
		QueueCount:              ba.blockAssembler.QueueLength(),
		QueueHeadAgeMillis:      ba.blockAssembler.QueueHeadAge().Milliseconds(),
		DoubleSpendWindowMillis: ba.settings.BlockAssembly.DoubleSpendWindow.Milliseconds(),
		QueueMaxItems:           ba.blockAssembler.QueueMaxItems(),
		HeldCount:               ba.blockAssembler.HeldCount(),
		MaxHeld:                 ba.blockAssembler.MaxTransactionsInMemory(),
	}, nil
}

func (ba *BlockAssembly) GetBlockAssemblyTxs(ctx context.Context, _ *blockassembly_api.EmptyMessage) (*blockassembly_api.GetBlockAssemblyTxsResponse, error) {
	_, _, deferFn := tracing.Tracer("blockassembly").Start(ctx, "GetBlockAssemblyTxsResponse",
		tracing.WithParentStat(ba.stats),
		tracing.WithDebugLogMessage(ba.logger, "[GetBlockAssemblyTxsResponse] called"),
	)
	defer deferFn()

	txHashes := ba.blockAssembler.subtreeProcessor.GetTransactionHashes(ctx)
	if txHashes == nil && ctx.Err() != nil {
		return nil, errors.WrapGRPC(ctx.Err())
	}

	txHashesStrings := make([]string, 0, len(txHashes))
	for i, hash := range txHashes {
		if i%1024 == 0 {
			select {
			case <-ctx.Done():
				return nil, errors.WrapGRPC(ctx.Err())
			default:
			}
		}
		// The coinbase placeholder is block assembly's own marker for the coinbase
		// slot at the head of the first subtree. It is not a transaction, so it is
		// not reported, and TxCount counts only real transactions.
		if hash.IsEqual(subtreepkg.CoinbasePlaceholderHash) {
			continue
		}

		txHashesStrings = append(txHashesStrings, hash.String())
	}

	lenUint64, err := safeconversion.IntToUint64(len(txHashesStrings))
	if err != nil {
		return nil, errors.NewProcessingError("error converting transaction count", err)
	}

	return &blockassembly_api.GetBlockAssemblyTxsResponse{
		TxCount: lenUint64,
		Txs:     txHashesStrings,
	}, nil
}

// GetCurrentDifficulty retrieves the current mining difficulty target.
//
// This method provides access to the current difficulty target required for valid
// proof-of-work, which is critical information for miners. The difficulty is returned
// as a floating-point value derived from the current network state and consensus rules.
// This value determines how much computational work is required to find a valid block solution.
//
// Parameters:
//   - ctx: Context for cancellation (unused in current implementation)
//   - _: Empty message request (unused)
//
// Returns:
//   - *blockassembly_api.GetCurrentDifficultyResponse: Response containing the current difficulty
//   - error: Any error encountered during retrieval
func (ba *BlockAssembly) GetCurrentDifficulty(_ context.Context, _ *blockassembly_api.EmptyMessage) (resp *blockassembly_api.GetCurrentDifficultyResponse, err error) {
	blockHeader, _ := ba.blockAssembler.CurrentBlock()

	nBits, err := ba.blockAssembler.getNextNbits(blockHeader, ba.blockAssembler.currentDifficultyTime(blockHeader))
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewProcessingError("error getting next nbits", err))
	}

	f, _ := nBits.CalculateDifficulty().Float64()

	return &blockassembly_api.GetCurrentDifficultyResponse{
		Difficulty: f,
		BlockHash:  blockHeader.Hash().CloneBytes(),
	}, nil
}

// GenerateBlocks generates the given number of blocks.
//
// This method provides a block generation capability primarily used for testing and
// development environments. It sequentially creates blocks by:
//   - Retrieving a mining candidate block template
//   - Finding a valid proof-of-work solution through mining
//   - Submitting the solution to add the block to the blockchain
//
// The operation requires the GenerateSupported flag to be enabled in chain configuration.
// An optional address parameter allows specifying where mining rewards should be sent.
//
// Parameters:
//   - ctx: Context for cancellation
//   - req: Block generation request containing count and optional reward address
//
// Returns:
//   - *blockassembly_api.EmptyMessage: Empty response on success
//   - error: Any error encountered during block generation
func (ba *BlockAssembly) GenerateBlocks(ctx context.Context, req *blockassembly_api.GenerateBlocksRequest) (*blockassembly_api.EmptyMessage, error) {
	_, _, deferFn := tracing.Tracer("blockassembly").Start(ctx, "GenerateBlocks",
		tracing.WithParentStat(ba.stats),
		tracing.WithHistogram(prometheusBlockAssemblerGenerateBlocks),
		tracing.WithLogMessage(ba.logger, "[generateBlocks] called"),
	)
	defer deferFn()

	// Check if unmined transactions are still being loaded
	if ba.blockAssembler.unminedTransactionsLoading.Load() {
		ba.logger.Warnf("[GenerateBlocks] service not ready - unmined transactions are still being loaded")
		return nil, errors.WrapGRPC(errors.NewServiceNotReadyError(errServiceNotReadyUnminedLoading))
	}

	if !ba.blockAssembler.settings.ChainCfgParams.GenerateSupported {
		return nil, errors.NewProcessingError("generate is not supported")
	}

	for i := 0; i < int(req.Count); i++ {
		err := ba.generateBlock(ctx, req.Address)
		if err != nil {
			ba.logger.Errorf("[GenerateBlocks] failed to generate block %d of %d: %v", i+1, req.Count, err)
			return nil, errors.WrapGRPC(errors.NewProcessingError("error generating block %d of %d", i+1, req.Count, err))
		}
	}

	return &blockassembly_api.EmptyMessage{}, nil
}

// CheckBlockAssembly checks the block assembly state
func (ba *BlockAssembly) CheckBlockAssembly(_ context.Context, _ *blockassembly_api.EmptyMessage) (*blockassembly_api.OKResponse, error) {
	err := ba.blockAssembler.subtreeProcessor.CheckSubtreeProcessor()

	if err != nil {
		return nil, errors.WrapGRPC(errors.NewProcessingError("error found in block assembly", err))
	}

	return &blockassembly_api.OKResponse{
		Ok: true,
	}, nil
}

// GetBlockAssemblyBlockCandidate retrieves the current block assembly block candidate.
//
// Parameters:
//   - ctx: Context for cancellation
//   - message: Empty message request
//
// Returns:
//   - *blockassembly_api.OKResponse: Response indicating success
func (ba *BlockAssembly) GetBlockAssemblyBlockCandidate(ctx context.Context, _ *blockassembly_api.EmptyMessage) (*blockassembly_api.GetBlockAssemblyBlockCandidateResponse, error) {
	// get a mining candidate
	hold := ba.readerPins.NewHold()
	defer hold.Release()

	candidate, subtrees, err := ba.blockAssembler.GetMiningCandidate(ctx, hold)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewProcessingError("[CheckBlockAssemblyBlockTemplate] error getting mining candidate", err))
	}

	subtreeHashes := make([]*chainhash.Hash, len(subtrees))
	for i, subtree := range subtrees {
		subtreeHashes[i] = subtree.RootHash()
	}

	hashPrevBlock := chainhash.Hash(candidate.PreviousHash)

	// create a new nbits object with 0 difficulty
	nbits := model.NBit([4]byte{0xff, 0xff, 0xff, 0xff})

	// fake address for the coinbase tx
	address := "1MUMxUTXcPQ1kAqB7MtJWneeAwVW4cHzzp"

	blockSubsidy := util.GetBlockSubsidyForHeight(candidate.Height, ba.settings.ChainCfgParams)

	subtreeFees := uint64(0)
	for _, subtree := range subtrees {
		subtreeFees += subtree.Fees
	}

	coinbaseTx, err := model.CreateCoinbase(candidate.Height, blockSubsidy+subtreeFees, "block template", []string{address})
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewProcessingError("[CheckBlockAssemblyBlockTemplate] error creating coinbase tx", err))
	}

	coinbaseSize := coinbaseTx.Size()

	coinbaseSizeUint64, err := safeconversion.IntToUint64(coinbaseSize)
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewProcessingError("[CheckBlockAssemblyBlockTemplate] error converting coinbase size", err))
	}

	merkleSubtreeHashes := make([]chainhash.Hash, len(subtrees))

	if len(subtrees) > 0 {
		ba.logger.Infof("[CheckBlockAssemblyBlockTemplate] submit job has subtrees: %d", len(subtrees))

		for i, subtree := range subtrees {
			// the job subtree hash needs to be stored for the block, before the coinbase is replaced in the first
			// subtree, which changes the id of the subtree
			if i == 0 {
				rootHash, err := subtrees[i].RootHashWithReplaceRootNode(coinbaseTx.TxIDChainHash(), 0, coinbaseSizeUint64)
				if err != nil {
					return nil, errors.WrapGRPC(errors.NewProcessingError("[CheckBlockAssemblyBlockTemplate] error replacing root node in subtree", err))
				}

				merkleSubtreeHashes[i] = *rootHash
			} else {
				merkleSubtreeHashes[i] = *subtree.RootHash()
			}
		}
	}

	hashMerkleRoot, err := ba.createMerkleTreeFromSubtrees("CheckBlockAssemblyBlockTemplate", subtrees, merkleSubtreeHashes, coinbaseTx.TxIDChainHash())
	if err != nil {
		return nil, errors.NewProcessingError("[CheckBlockAssemblyBlockTemplate] failed to create merkle tree", err)
	}

	// create the block from the candidate
	block := &model.Block{
		Header: &model.BlockHeader{
			Version:        candidate.Version,
			HashPrevBlock:  &hashPrevBlock,
			HashMerkleRoot: hashMerkleRoot,
			Timestamp:      candidate.Time,
			Bits:           nbits,
			Nonce:          0,
		},
		CoinbaseTx: coinbaseTx,
		// NumTxs leaves the coinbase out, and the block's count includes it. An empty candidate
		// carries 0, which block validation rejects on a body with no subtrees.
		TransactionCount: uint64(candidate.NumTxs) + 1,
		SizeInBytes:      candidate.GetSizeWithoutCoinbase() + coinbaseSizeUint64,
		Subtrees:         subtreeHashes,
		Height:           candidate.Height,
	}

	blockBytes, err := block.Bytes()
	if err != nil {
		return nil, errors.WrapGRPC(errors.NewProcessingError("[CheckBlockAssemblyBlockTemplate] error converting block to bytes", err))
	}

	return &blockassembly_api.GetBlockAssemblyBlockCandidateResponse{
		Block: blockBytes,
	}, nil
}

// generateBlock creates a new block by getting a mining candidate and mining it.
//
// Parameters:
//   - ctx: Context for cancellation
//   - address: Optional address for mining rewards
//
// Returns:
//   - error: Any error encountered during block generation
func (ba *BlockAssembly) generateBlock(ctx context.Context, address *string) error {
	// Block assembly learns about a new tip from an asynchronous notification, so
	// wait for its view to catch up — and for the transition that moved it to
	// finish — before building a candidate (issue 764).
	if err := ba.waitForAssemblerTip(ctx); err != nil {
		return err
	}

	// get a mining candidate
	miningCandidate, err := ba.GetMiningCandidate(ctx, &blockassembly_api.GetMiningCandidateRequest{})
	if err != nil {
		return errors.NewProcessingError("error getting mining candidate", err)
	}

	// mine the block
	miningSolution, err := mining.Mine(ctx, ba.blockAssembler.settings, miningCandidate, address)
	if err != nil {
		return errors.NewProcessingError("error mining block", err)
	}

	// submit the block
	req := &BlockSubmissionRequest{
		SubmitMiningSolutionRequest: &blockassembly_api.SubmitMiningSolutionRequest{
			Id:         miningSolution.Id,
			Nonce:      miningSolution.Nonce,
			CoinbaseTx: miningSolution.Coinbase,
			Time:       miningSolution.Time,
			Version:    miningSolution.Version,
		},
	}

	// Store the current best block hash before submission
	previousBestHeader, _ := ba.blockAssembler.CurrentBlock()
	if previousBestHeader == nil {
		// Defensive: GetMiningCandidate and Mine above have already succeeded here, which
		// implies a loaded best block, so this branch is not reached in normal operation
		// (and is not exercised by the test suite, which always starts the assembler —
		// Start sets bestBlock synchronously). Without it, previousBestHeader.Hash() below
		// — which is nil-safe, so this is a bogus-hash logic bug, not a panic — would
		// derive previousBestHash from a nil header and compare against a garbage value.
		// Return a clean error instead.
		return errors.NewProcessingError("[generateBlock] no current best block yet")
	}

	previousBestHash := previousBestHeader.Hash()

	resp, err := ba.submitMiningSolution(ctx, req)
	if err != nil {
		ba.logger.Errorf("[generateBlock] error submitting block: %v", err)
		return errors.NewProcessingError("error submitting block", err)
	}

	if !resp.Ok {
		return bt.ErrTxNil
	}

	// Wait for the best block header to be updated after successful submission
	// This prevents the "already mining on top of the same block" error when generating multiple blocks
	return ba.waitForBestBlockHeaderUpdate(ctx, previousBestHash)
}

// tipWaitReconcileGrace is how long the wait tolerates a mismatch before asking
// the assembler to reconcile. A transition already in flight resolves on its own
// in milliseconds, and nudging then would add work to the very path being waited
// on; a mismatch still present after this long is the shape that never converges.
const tipWaitReconcileGrace = time.Second

// Tip-poll interval bounds. The wait starts fine and backs off - see the comment
// in waitForAssemblerTip for why each end is where it is.
const (
	minTipPollInterval = 5 * time.Millisecond
	maxTipPollInterval = 250 * time.Millisecond
)

// waitForAssemblerTip waits, bounded, for block assembly to become level with the
// chain tip AND return to its Running state.
//
// Two conditions, not one. Level-with-the-tip alone is satisfied too early on the
// very path this exists for: reset() publishes the new tip optimistically before
// SubtreeProcessor.Reset runs (see the "Update the internal best block reference
// before SubtreeProcessor.Reset" comment in BlockAssembler.reset), so a wait keyed
// on the tip alone returns while the subtree processor is still being torn down and
// the unmined set reloaded. The running state is the reliable done signal:
// processNewBlockAnnouncement only transitions back to Running in its deferred exit,
// after handleReorg and reset have returned. Requiring it also means a call cannot
// start while the assembler is in MovingUp; that is a consequence of waiting for
// Running, not a guarantee this wait offers - nothing here stops the assembler
// entering MovingUp again once the wait has returned.
//
// No state is treated as unwaitable. Starting looks like one — an assembler that
// was never started never leaves it — but Start sets Running from a goroutine, so
// a generate arriving just after startup is legitimately in Starting and would be
// failed spuriously by a fail-fast rule. The state alone cannot separate the two,
// so the bound is what distinguishes them.
//
// The chain tip is re-read each pass so a chain that advances while waiting is not
// waited out in full. A failed read is logged and retried rather than abandoning the
// guard: the wait is cheap and already bounded, so a transient blockchain-service
// blip should cost one poll, not the whole protection.
//
// Exceeding the bound is an error rather than a silent proceed, and costs nothing:
// while the assembler is still inside reset() its CurrentBlock is the invalidated
// pre-reorg tip, so a call that proceeded would build on that parent and be rejected
// as stale anyway. The error changes the text, not the outcome — but "did not reach
// the chain tip, state resetting" tells an operator what to retry, where "candidate
// is stale" does not.
//
// The bound cannot cover the whole awaited path and does not claim to.
// subtreeProcessor.WaitForPendingBlocks runs ahead of the tip publish under
// retry.WithInfiniteRetry, so it ends when the pending set drains or the assembler's
// own context dies — never on this deadline. What the default is sized against is the
// bounded component, waitForBlockMinedSet: 45 retries at 20ms base, factor 2, capped
// at 2s, is ~78s worst case per invalid moveBack block.
func (ba *BlockAssembly) waitForAssemblerTip(ctx context.Context) error {
	timeout := ba.settings.BlockAssembly.GenerateTipWaitTimeout
	if timeout <= 0 {
		timeout = settings.DefaultGenerateTipWaitTimeout
	}

	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Start fine because of what runs immediately before this on a multi-block
	// generate: waitForBestBlockHeaderUpdate returns as soon as the assembler's
	// tip changes, which happens at setBestBlockHeader, before the deferred
	// return to StateRunning. So the next block's readiness check can arrive a
	// few instructions early and pay a tick for it.
	//
	// Then back off, because that window closes within tens of milliseconds and
	// past it the fine tick buys nothing. Each pass costs a GetBestBlockHeader
	// round trip aimed at the blockchain service - the same dependency whose
	// latency is the reason for waiting, and which is concurrently serving the
	// GetBlockIsMined polls waitForBlockMinedSet is issuing for the very work
	// being awaited. Holding 200 reads/second for the rest of the bound would aim
	// load at exactly the wrong place; backing off also means tick and bound no
	// longer have to be weighed against each other whenever either moves.
	interval := minTipPollInterval
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	// The assembler learns of a new tip from an asynchronous notification, and
	// the blockchain client drops notifications to a subscriber it cannot feed
	// fast enough. If that has happened, nothing in this loop converges on its
	// own and "retry once it has caught up" would advise an action that fails
	// identically every time - on regtest especially, where generate is the only
	// source of new blocks and no later arrival re-triggers anything. Asking for
	// a reconcile is a non-blocking send that coalesces by construction, so the
	// cost of being wrong is nil.
	start := time.Now()
	nudged := false

	for {
		bestHeader, _, err := ba.blockchainClient.GetBestBlockHeader(waitCtx)

		switch {
		case err != nil:
			// Do not misreport an expired deadline as a read failure: the ticker
			// and waitCtx.Done() can become ready in the same instant and select
			// may take the tick, leaving this call to fail on the dead context.
			if waitCtx.Err() == nil {
				ba.logger.Warnf("[generateBlock] could not read the chain tip to sync against, retrying: %v", err)
			}
		case ba.assemblerReady(bestHeader):
			return nil
		case !nudged && time.Since(start) > tipWaitReconcileGrace:
			nudged = true

			ba.logger.Warnf("[generateBlock] block assembly still behind the chain tip after %s, asking it to reconcile", tipWaitReconcileGrace)
			ba.blockAssembler.triggerReconcile()
		}

		select {
		case <-waitCtx.Done():
			return ba.tipWaitExpiredError(ctx, timeout)
		case <-ticker.C:
			if interval < maxTipPollInterval {
				interval *= 2
				ticker.Reset(interval)
			}
		}
	}
}

// tipWaitExpiredError distinguishes the two ways the bounded wait ends, because
// they call for opposite actions and the effective bound is the smaller of the
// two. On the generate RPC the caller's deadline is rpc_timeout, which defaults
// to 30s and so sits below the configured bound: on that path the caller giving
// up first is the ordinary expiry, not the rare one, and reporting it as "block
// assembly did not catch up in 90s" would name a budget that was never spent.
func (ba *BlockAssembly) tipWaitExpiredError(ctx context.Context, timeout time.Duration) error {
	state := StateStrings[ba.blockAssembler.GetCurrentRunningState()]

	if ctx.Err() != nil {
		return errors.NewProcessingError(
			"[generateBlock] caller gave up before block assembly reached the chain tip (state %s) - the effective bound is the smaller of blockassembly_generateTipWaitTimeout (%s) and the caller's own deadline, which on the generate RPC is rpc_timeout; raise both together",
			state, timeout)
	}

	return errors.NewProcessingError(
		"[generateBlock] block assembly did not reach the chain tip within %s (state %s) - retry once it has caught up",
		timeout, state)
}

// assemblerReady reports whether block assembly is level with bestHeader and has
// finished whatever transition brought it there. A nil current header means the
// assembler has not loaded its best block yet, which is a wait condition rather
// than a failure. The transition includes the queue drain the subtree processor
// runs after answering MoveForwardBlock: a candidate taken before it finishes
// has none of the queued transactions.
func (ba *BlockAssembly) assemblerReady(bestHeader *model.BlockHeader) bool {
	currentHeader, _ := ba.blockAssembler.CurrentBlock()
	if currentHeader == nil || !currentHeader.Hash().IsEqual(bestHeader.Hash()) {
		return false
	}

	if ba.blockAssembler.GetCurrentRunningState() != StateRunning {
		return false
	}

	return ba.blockAssembler.subtreeProcessor == nil || !ba.blockAssembler.subtreeProcessor.DrainingAfterBlock()
}

// waitForBestBlockHeaderUpdate waits for the best block header to be updated after block submission
func (ba *BlockAssembly) waitForBestBlockHeaderUpdate(ctx context.Context, previousBestHash *chainhash.Hash) error {
	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-waitCtx.Done():
			ba.logger.Warnf("[generateBlock] timeout waiting for best block header update after submitting block")
			// Continue anyway - the block was submitted successfully
			return nil
		case <-ticker.C:
			currentBestHeader, _ := ba.blockAssembler.CurrentBlock()
			if currentBestHeader == nil {
				// Best block not loaded yet (CurrentBlock() returns nil). Skip this tick
				// and keep polling until it loads or waitCtx times out. Without this,
				// Hash() below — nil-safe, so no panic — would derive a bogus hash from
				// the nil header that spuriously fails the "changed" check and returns
				// early. Do not error — a nil header is exactly what this loop waits for.
				continue
			}

			currentBestHash := currentBestHeader.Hash()
			if !currentBestHash.IsEqual(previousBestHash) {
				// Best block has been updated
				return nil
			}
		}
	}
}

// SetSkipWaitForPendingBlocks sets the flag to skip waiting for pending blocks during startup.
// This is primarily used in test environments to prevent blocking on pending blocks.
func (ba *BlockAssembly) SetSkipWaitForPendingBlocks(skip bool) {
	ba.skipWaitForPendingBlocks = skip
	if ba.blockAssembler != nil {
		ba.blockAssembler.SetSkipWaitForPendingBlocks(skip)
	}
}
