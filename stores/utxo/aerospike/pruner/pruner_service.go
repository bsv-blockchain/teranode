package pruner

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/pruner"
	"github.com/bsv-blockchain/teranode/stores/utxo/txparse"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/ordishs/gocore"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"golang.org/x/sync/errgroup"
	"golang.org/x/text/language"
	"golang.org/x/text/message"
)

// Ensure Store implements the Pruner Service interface
var _ pruner.Service = (*Service)(nil)

var IndexName, _ = gocore.Config().Get("pruner_IndexName", "pruner_dah_index")

// TimeoutError indicates that a query operation timed out or encountered a network error.
// This error type is used to distinguish retriable timeout errors from other errors.
type TimeoutError struct {
	cause error
}

func (e *TimeoutError) Error() string {
	return fmt.Sprintf("query timeout or network error: %v", e.cause)
}

func (e *TimeoutError) Unwrap() error {
	return e.cause
}

// prometheusUtxoRecordsSkippedUnmined counts records the pruner kept because they are currently unmined.
// It is registered at package init, outside the metrics Once, so it is never nil in tests that
// initialise the other collectors themselves. Distinct from the defensive-mode skip count.
var prometheusUtxoRecordsSkippedUnmined = promauto.NewCounter(prometheus.CounterOpts{
	Name: "utxo_pruner_records_skipped_unmined_total",
	Help: "Total number of records kept by the pruner because they are currently unmined and not conflicting",
})

// prometheusUtxoDAHClearedUnmined counts records whose deleteAtHeight the pruner cleared because they
// are unmined. Package-level for the same reason as prometheusUtxoRecordsSkippedUnmined.
var prometheusUtxoDAHClearedUnmined = promauto.NewCounter(prometheus.CounterOpts{
	Name: "utxo_pruner_dah_cleared_unmined_total",
	Help: "Total number of records whose deleteAtHeight was cleared because they are unmined",
})

// prometheusUtxoDAHClearedLosers counts records, masters and pages, whose deleteAtHeight the pruner
// cleared because their transaction lost a double spend and utxostore_laneMigration lanes keeps it.
var prometheusUtxoDAHClearedLosers = promauto.NewCounter(prometheus.CounterOpts{
	Name: "utxo_pruner_dah_cleared_losers_total",
	Help: "Total number of records whose deleteAtHeight was cleared because their transaction lost a double spend and utxostore_laneMigration lanes keeps it",
})

var (
	prometheusMetricsInitOnce                 sync.Once
	prometheusUtxoCleanupBatch                prometheus.Histogram
	prometheusUtxoRecordErrors                prometheus.Counter
	prometheusUtxoBatchQueryError             prometheus.Counter
	prometheusUtxoRecordsDeleted              prometheus.Counter
	prometheusUtxoRecordsDeletedSkipped       prometheus.Counter
	prometheusUtxoExternalFilesDeleted        prometheus.Counter
	prometheusUtxoExternalFilesDeletedSkipped prometheus.Counter
	prometheusUtxoRetryAttempts               prometheus.Counter
	prometheusUtxoTimeoutEvents               prometheus.Counter
)

// Options contains configuration options for the cleanup service
type Options struct {
	// Logger is the logger to use
	Logger ulogger.Logger

	// Ctx is the context to use to signal shutdown
	Ctx context.Context

	// IndexWaiter is used to wait for Aerospike indexes to be built
	IndexWaiter IndexWaiter

	// Client is the Aerospike client to use
	Client *uaerospike.Client

	// ExternalStore is the external blob store to use for external transactions
	ExternalStore blob.Store

	// Namespace is the Aerospike namespace to use
	Namespace string

	// Set is the Aerospike set to use
	Set string

	// GetPersistedHeight returns the last block height processed by block persister
	// Used to coordinate cleanup with block persister progress (can be nil)
	GetPersistedHeight func() uint32

	// ClearParentRefs removes the references surviving parents hold to a transaction about to be
	// deleted. In defensive mode the pruner calls it for every conflicting record it reaps and
	// keeps a record whose references could not be cleared.
	ClearParentRefs func(ctx context.Context, txHash *chainhash.Hash) error

	// MoveOwedSlots moves each slot to its spender's own lane position and removes it from the slot
	// moves the spender's record owes. The lane rule's slot check calls it for a parent it keeps for
	// a slot the spender's record lists as owed (checkUnminedSlots). nil moves nothing.
	MoveOwedSlots func(ctx context.Context, owed []OwedSlot) error

	// Observers is a list of observers to notify when pruning completes
	Observers []pruner.Observer
}

// Service manages background jobs for cleaning up records based on block height
// Service implements the pruner.Service interface for Aerospike-backed UTXO stores.
// This service extracts configuration values as fields during initialization rather than
// storing the settings object, optimizing for performance in hot paths where settings
// are accessed millions of times (e.g., utxoBatchSize in per-record processing loops).
type Service struct {
	logger      ulogger.Logger
	settings    *settings.Settings
	client      *uaerospike.Client
	external    blob.Store
	namespace   string
	set         string
	ctx         context.Context
	indexWaiter IndexWaiter
	indexReady  atomic.Bool
	notifier    *PrunerEventNotifier

	// Configuration values extracted from settings for performance
	utxoBatchSize        int
	blockHeightRetention uint32
	// laneDepth is the lane depth (settings.LaneDepth): how far the lane rule's push-back moves a kept
	// parent's delete height (pushBack), the depth at which the rule next calls its spender settled.
	laneDepth        uint32
	defensiveEnabled bool
	// verifyChildren is whether processRecordChunk reads the spenders of a parent and keeps the
	// parent for an unstable one (batchVerifyChildrenSafety): defensive mode, except at
	// utxostore_laneMigration lanes, where the lane rule decides and the unminedSince and blockHeights
	// the check reads are not kept up to date.
	verifyChildren                 bool
	clearParentRefs                func(ctx context.Context, txHash *chainhash.Hash) error
	moveOwedSlots                  func(ctx context.Context, owed []OwedSlot) error
	defensiveBatchReadSize         int
	chunkSize                      int
	chunkGroupLimit                int
	progressLogInterval            time.Duration
	partitionQueries               int     // Number of parallel partition queries (0 = auto-detect)
	connectionPoolWarningThreshold float64 // Threshold for connection pool auto-adjustment (0.0-1.0)
	utxoSetTTL                     bool    // Use TTL expiration instead of hard delete

	// Commit level for the pruner's own record removals only. Every write outside the
	// pruner stays on COMMIT_ALL — see prune_policies.go.
	removalCommitLevel aerospike.CommitLevel

	partitionWorkerFn func(ctx context.Context, blockHeight uint32, partitionStart int, partitionCount int) (int64, int64, error)
	beforeRawQueryFn  func() // tests only: runs after the node precheck

	// Cached field names (avoid repeated String() allocations in hot paths)
	fieldTxID, fieldUtxos, fieldInputs, fieldExternal                              string
	fieldDeleteAtHeight, fieldTotalExtraRecs, fieldUnminedSince, fieldBlockHeights string
	fieldConflicting                                                               string

	// batchOperateFn overrides the batch calls of the unmined guard; tests only.
	batchOperateFn func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) error

	// readMastersFn overrides readMasters; tests only.
	readMastersFn func(keys []*aerospike.Key) ([]masterRead, error)

	// Internally reused variables
	queryPolicy *aerospike.QueryPolicy
	writePolicy *aerospike.WritePolicy
	batchPolicy *aerospike.BatchPolicy
	// lanePageReadsStale counts the lane rule's page reads that outlived lanePageReadTimeout and are
	// still running in the Aerospike client; while any is, no new page read starts.
	lanePageReadsStale atomic.Int32
	// laneJudgeDeadline ends the current pass's lane judging, nil for no limit
	// (startLanePass); laneBudgetLogged is whether the pass logged that it spent its budget.
	laneJudgeDeadline atomic.Pointer[time.Time]
	laneBudgetLogged  atomic.Bool
	// laneGate is set at utxostore_laneMigration rows and lanes, where a record today deletes goes
	// only when the lane rule deletes it too or it is a conflict loser (lane_gate.go). At lanes
	// dropUnminedRecords takes the losers out first.
	// laneIndexWaitUntil ends the current
	// pass's wait for the lane index's tip (waitLaneIndex).
	laneGate           bool
	laneIndexWaitUntil atomic.Pointer[time.Time]
	// unminedSinceStale is set at utxostore_laneMigration lanes, where the mined write that clears a
	// record's unminedSince is to stop, so the bin no longer says a record is unmined:
	// dropUnminedRecords protects nothing on it, and the lane gate alone keeps an unmined record. The
	// query and the page-master read do not ask for the bin. At lanes dropUnminedRecords holds back the
	// double spend losers instead, and clearUnminedDAH clears theirs.
	unminedSinceStale bool
}

// externalFileInfo holds information about external files to delete
type externalFileInfo struct {
	txHash   *chainhash.Hash
	fileType fileformat.FileType
	// masterKey is the key of the record the blob belongs to, the same pointer the
	// deletions carry, so the blob is deleted only once that record's delete is confirmed.
	masterKey *aerospike.Key
}

// NewService creates a new cleanup service
func NewService(settings *settings.Settings, opts Options) (*Service, error) {
	if opts.Logger == nil {
		return nil, errors.NewProcessingError("logger is required")
	}

	if opts.Client == nil {
		return nil, errors.NewProcessingError("client is required")
	}

	if opts.IndexWaiter == nil {
		return nil, errors.NewProcessingError("index waiter is required")
	}

	if opts.Namespace == "" {
		return nil, errors.NewProcessingError("namespace is required")
	}

	if opts.Set == "" {
		return nil, errors.NewProcessingError("set is required")
	}

	if opts.ExternalStore == nil {
		return nil, errors.NewProcessingError("external store is required")
	}

	// Initialize prometheus metrics if not already initialized
	prometheusMetricsInitOnce.Do(func() {
		prometheusUtxoCleanupBatch = promauto.NewHistogram(prometheus.HistogramOpts{
			Name:    "utxo_cleanup_batch_duration_seconds",
			Help:    "Time taken to process a batch of cleanup jobs",
			Buckets: []float64{0.1, 0.5, 1, 2, 5, 10, 30, 60, 120},
		})
		prometheusUtxoRecordErrors = promauto.NewCounter(prometheus.CounterOpts{
			Name: "utxo_pruner_record_errors_total",
			Help: "Total number of Aerospike record-level errors during pruning",
		})
		prometheusUtxoBatchQueryError = promauto.NewCounter(prometheus.CounterOpts{
			Name: "utxo_pruner_batch_query_errors_total",
			Help: "Total number of Aerospike batch query errors during child verification",
		})
		prometheusUtxoRecordsDeleted = promauto.NewCounter(prometheus.CounterOpts{
			Name: "utxo_pruner_records_deleted_total",
			Help: "Total number of UTXO records deleted during pruning (updated incrementally)",
		})
		prometheusUtxoRecordsDeletedSkipped = promauto.NewCounter(prometheus.CounterOpts{
			Name: "utxo_pruner_records_deleted_skipped_total",
			Help: "Total number of UTXO records skipped during pruning (updated incrementally)",
		})
		prometheusUtxoExternalFilesDeleted = promauto.NewCounter(prometheus.CounterOpts{
			Name: "utxo_pruner_external_files_deleted_total",
			Help: "Total number of external files deleted during pruning (updated incrementally)",
		})
		prometheusUtxoExternalFilesDeletedSkipped = promauto.NewCounter(prometheus.CounterOpts{
			Name: "utxo_pruner_external_files_deleted_skipped_total",
			Help: "Total number of external files skipped during pruning (updated incrementally)",
		})
		prometheusUtxoRetryAttempts = promauto.NewCounter(prometheus.CounterOpts{
			Name: "utxo_pruner_retry_attempts_total",
			Help: "Total number of retry attempts across all pruning operations (indicates catchup with timeouts)",
		})
		prometheusUtxoTimeoutEvents = promauto.NewCounter(prometheus.CounterOpts{
			Name: "utxo_pruner_timeout_events_total",
			Help: "Total number of timeout events requiring retry during pruning operations",
		})
	})

	// Use the configured query policy from settings (configured via aerospike_queryPolicy URL)
	queryPolicy := util.GetAerospikeQueryPolicy(settings)
	queryPolicy.IncludeBinData = true // Need to include bin data for cleanup processing

	// Use the configured write policy from settings
	writePolicy := util.GetAerospikeWritePolicy(settings, 0)

	// Use the configured batch policy from settings (configured via aerospike_batchPolicy URL)
	batchPolicy := util.GetAerospikeBatchPolicy(settings)

	unminedSinceStale := stopsMinedWrite(settings.UtxoStore.LaneMigration)
	verifyChildren := verifiesChildren(settings.Pruner.UTXODefensiveEnabled, settings.UtxoStore.LaneMigration)

	if settings.Pruner.UTXODefensiveEnabled && !verifyChildren {
		opts.Logger.Infof("[pruner] pruner_utxoDefensiveEnabled is set and the child check is off at utxostore_laneMigration=%s, where the lane rule decides instead and conflicting records are kept", settings.UtxoStore.LaneMigration)
	}

	notifier := NewPrunerEventNotifier()
	for _, observer := range opts.Observers {
		notifier.AddObserver(observer)
	}

	service := &Service{
		logger:                         opts.Logger,
		client:                         opts.Client,
		settings:                       settings,
		external:                       opts.ExternalStore,
		namespace:                      opts.Namespace,
		set:                            opts.Set,
		ctx:                            opts.Ctx,
		indexWaiter:                    opts.IndexWaiter,
		notifier:                       notifier,
		queryPolicy:                    queryPolicy,
		writePolicy:                    writePolicy,
		batchPolicy:                    batchPolicy,
		utxoBatchSize:                  settings.UtxoStore.UtxoBatchSize,
		blockHeightRetention:           settings.GetUtxoStoreBlockHeightRetention(),
		laneDepth:                      settings.LaneDepth(),
		laneGate:                       gatesOnLaneRule(settings.UtxoStore.LaneMigration),
		unminedSinceStale:              unminedSinceStale,
		defensiveEnabled:               settings.Pruner.UTXODefensiveEnabled,
		verifyChildren:                 verifyChildren,
		clearParentRefs:                opts.ClearParentRefs,
		moveOwedSlots:                  opts.MoveOwedSlots,
		defensiveBatchReadSize:         settings.Pruner.UTXODefensiveBatchReadSize,
		chunkSize:                      settings.Pruner.UTXOChunkSize,
		chunkGroupLimit:                settings.Pruner.UTXOChunkGroupLimit,
		progressLogInterval:            settings.Pruner.UTXOProgressLogInterval,
		partitionQueries:               settings.Pruner.UTXOPartitionQueries,
		connectionPoolWarningThreshold: settings.Pruner.ConnectionPoolWarningThreshold,
		utxoSetTTL:                     settings.Pruner.UTXOSetTTL,
		removalCommitLevel:             removalCommitLevel(settings.Pruner.RelaxRemovalCommitLevel),
		fieldTxID:                      fields.TxID.String(),
		fieldUtxos:                     fields.Utxos.String(),
		fieldInputs:                    fields.Inputs.String(),
		fieldExternal:                  fields.External.String(),
		fieldDeleteAtHeight:            fields.DeleteAtHeight.String(),
		fieldTotalExtraRecs:            fields.TotalExtraRecs.String(),
		fieldUnminedSince:              fields.UnminedSince.String(),
		fieldBlockHeights:              fields.BlockHeights.String(),
		fieldConflicting:               fields.Conflicting.String(),
	}

	service.partitionWorkerFn = service.partitionWorker

	return service, nil
}

// Start starts the cleanup service and waits for the required index to be ready.
// This method returns immediately and starts a goroutine to wait for index readiness.
func (s *Service) Start(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}

	// Validate connection pool settings and auto-adjust if necessary
	s.validateConnectionPoolSettings()

	go func() {
		if err := s.indexWaiter.WaitForIndexReady(ctx, IndexName); err != nil {
			s.logger.Errorf("Timeout or error waiting for index to be built: %v", err)
			return
		}
		s.indexReady.Store(true)
		s.logger.Infof("[AerospikeCleanupService] index ready")
	}()
}

// AddObserver adds an observer to be notified when pruning completes.
// This method is thread-safe and can be called after service creation.
func (s *Service) AddObserver(observer pruner.Observer) {
	s.notifier.AddObserver(observer)
}

// getConfigValue queries Aerospike for a specific configuration parameter
func (s *Service) getConfigValue(configParam string) (string, error) {
	// Get the first node in the cluster
	nodes := s.client.GetNodes()
	if len(nodes) == 0 {
		return "", errors.NewProcessingError("no Aerospike nodes available")
	}
	node := nodes[0]

	// Request the service context configuration
	info, err := node.RequestInfo(aerospike.NewInfoPolicy(), "get-config:context=service")
	if err != nil {
		return "", errors.NewProcessingError("failed to get Aerospike config info: %v", err)
	}

	// The response is a map; the value for our key is a semicolon-separated string
	configStr, ok := info["get-config:context=service"]
	if !ok {
		return "", errors.NewProcessingError("service config not found in response")
	}

	// Parse the config string to find the requested parameter
	configPairs := strings.Split(configStr, ";")
	for _, pair := range configPairs {
		kv := strings.SplitN(pair, "=", 2)
		if len(kv) == 2 && kv[0] == configParam {
			return kv[1], nil
		}
	}

	return "", errors.NewProcessingError("config parameter %s not found", configParam)
}

// calculatePartitionWorkers determines the optimal number of partition workers
// based on CPU cores and Aerospike's query-threads-limit configuration
func (s *Service) calculatePartitionWorkers() int {
	maxPartitions := aerospike.NewPartitionFilterAll().Count // Total partitions in Aerospike (4096)

	// If explicitly configured, use that value
	if s.partitionQueries > 0 {
		return min(s.partitionQueries, maxPartitions) // Cap at total partitions
	}

	// Auto-detect based on CPU cores and Aerospike query-threads-limit
	queryThreadsLimitStr, err := s.getConfigValue("query-threads-limit")
	if err != nil {
		s.logger.Warnf("Failed to get query-threads-limit from Aerospike: %v, defaulting to runtime.NumCPU()", err)
		return runtime.NumCPU()
	}

	queryThreadsLimit, err := strconv.ParseInt(queryThreadsLimitStr, 10, 64)
	if err != nil {
		s.logger.Warnf("Failed to parse query-threads-limit: %v, defaulting to runtime.NumCPU()", err)
		return runtime.NumCPU()
	}

	// Check that queryThreadsLimit fits in int before conversion
	if queryThreadsLimit > int64(math.MaxInt) || queryThreadsLimit < int64(math.MinInt) {
		s.logger.Warnf("query-threads-limit value %d out of range, defaulting to runtime.NumCPU()", queryThreadsLimit)
		return runtime.NumCPU()
	}

	numPartitionQueries := runtime.NumCPU()

	// Ensure we don't exceed query-threads-limit, assuming each partition query uses up to 4 threads
	queryLimits := int(queryThreadsLimit) / 4
	if queryThreadsLimit > 0 && numPartitionQueries > queryLimits {
		numPartitionQueries = queryLimits
	}

	// Ensure at least 1 worker, cap at total partitions
	return max(1, min(numPartitionQueries, maxPartitions))
}

// getConnectionQueueSize returns the Aerospike connection pool size from the client.
// Returns 128 as fallback if client doesn't support the method.
func (s *Service) getConnectionQueueSize() int {
	if s.client != nil {
		return s.client.GetConnectionQueueSize()
	}
	return 128 // Default fallback
}

// validateConnectionPoolSettings validates that pruner concurrency settings won't exceed
// the Aerospike connection pool. If they would, automatically adjusts chunkGroupLimit
// to prevent connection pool exhaustion and logs a WARNING.
func (s *Service) validateConnectionPoolSettings() {
	// Get Aerospike ConnectionQueueSize from client
	connectionQueueSize := s.getConnectionQueueSize()

	// Calculate max concurrent connections pruner will use
	numWorkers := s.calculatePartitionWorkers()
	maxPrunerConnections := (numWorkers * s.chunkGroupLimit) + numWorkers

	// Calculate recommended max using configured threshold
	recommendedMax := int(float64(connectionQueueSize) * s.connectionPoolWarningThreshold)

	if maxPrunerConnections > recommendedMax {
		// Auto-adjust chunkGroupLimit to prevent connection pool exhaustion
		adjusted := recommendedMax / (numWorkers + 1)
		if adjusted < 1 {
			adjusted = 1 // Ensure at least 1
		}

		s.logger.Warnf(
			"Pruner concurrency would exhaust Aerospike connection pool. "+
				"Max pruner connections: %d, ConnectionQueueSize: %d, Recommended max: %d. "+
				"Auto-adjusting pruner_utxoChunkGroupLimit from %d to %d to prevent exhaustion.",
			maxPrunerConnections, connectionQueueSize, recommendedMax,
			s.chunkGroupLimit, adjusted,
		)
		s.chunkGroupLimit = adjusted
	} else {
		s.logger.Infof(
			"Pruner connection pool validation passed. Max pruner connections: %d, "+
				"ConnectionQueueSize: %d (%.1f%% utilization)",
			maxPrunerConnections, connectionQueueSize,
			float64(maxPrunerConnections)/float64(connectionQueueSize)*100,
		)
	}
}

// partitionWorker processes a range of Aerospike partitions and returns counts
// This is a hybrid approach combining:
// - Partition queries from unmined_iterator.go (parallel Aerospike queries)
// - Chunk processing from current pruner (parallel chunk operations)
func (s *Service) partitionWorker(
	ctx context.Context,
	blockHeight uint32,
	partitionStart int,
	partitionCount int,
) (processed int64, skipped int64, err error) {

	// Each worker creates its own policy for complete independence (no shared state)
	policy := *s.queryPolicy

	// Create statement with delete_at_height filter
	stmt := aerospike.NewStatement(s.namespace, s.set)

	// Set the filter to find records with delete_at_height <= blockHeight
	if err := stmt.SetFilter(aerospike.NewRangeFilter(s.fieldDeleteAtHeight, 1, int64(blockHeight))); err != nil {
		return 0, 0, err
	}

	// Fetch bins based on defensive mode
	// Note: DeleteAtHeight is only used in query filter (server-side), not in processing logic
	// UnminedSince (except at lanes, where it is stale) and Conflicting are needed to protect
	// currently-unmined records, and at lanes double spend losers (see dropUnminedRecords).
	// The inputs bin is not scanned: nothing reads a record's inputs to update its parents any more, and
	// an external record reads them from its blob.
	stmt.BinNames = s.queryBinNames()

	// Create partition filter for this worker's range
	partitionFilter := aerospike.NewPartitionFilterByRange(partitionStart, partitionCount)

	// An empty cluster fails the prune, as QueryPartitions' own check did. A partition that
	// becomes unowned while the cluster remains available is counted instead.
	if len(s.client.GetNodes()) == 0 {
		s.logger.Errorf("[partitionWorker] Aerospike partition query failed (partitions %d-%d): %v",
			partitionStart, partitionStart+partitionCount-1, aerospike.ErrClusterIsEmpty)

		return 0, 0, aerospike.ErrClusterIsEmpty
	}
	if s.beforeRawQueryFn != nil {
		s.beforeRawQueryFn()
	}

	var totalProcessed, totalSkipped int64
	var mu sync.Mutex

	chunkGroup := &errgroup.Group{}
	util.SafeSetLimit(s.logger, chunkGroup, s.chunkGroupLimit)

	// At shadow the lane rule judges this worker's chunks on a goroutine of its own, so no delete
	// batch waits on it; the pass ends once it has judged them.
	judger := s.newLaneJudger()
	defer judger.close()

	submitChunk := func(chunkToProcess []*aerospike.Result) {
		chunkGroup.Go(func() error {
			processed, skipped, err := s.processRecordChunkWith(ctx, blockHeight, chunkToProcess, judger)
			if err != nil {
				return err
			}
			mu.Lock()
			totalProcessed += int64(processed)
			totalSkipped += int64(skipped)
			mu.Unlock()

			if processed > 0 {
				prometheusUtxoRecordsDeleted.Add(float64(processed))
			}
			if skipped > 0 {
				prometheusUtxoRecordsDeletedSkipped.Add(float64(skipped))
			}
			return nil
		})
	}

	// The query hands each record to a handler in the goroutine of the node command that read it, and
	// the handler submits full chunks there, so there is no per-record channel. A full chunk group
	// blocks that goroutine, which slows the wire read.
	handlers := newRawRecordHandlerSet(ctx, s.namespace, s.set, stmt.BinNames, s.chunkSize, submitChunk)

	queryDone := make(chan error, 1)

	go func() {
		queryDone <- s.client.QueryPartitionsRawContext(ctx, &policy, stmt, partitionFilter, handlers.newHandler)
	}()

	var queryErr error

	select {
	case queryErr = <-queryDone:
	case <-ctx.Done():
		// The query sees the cancellation at its next record, or only at SocketTimeout when a node
		// has stopped sending, and in-flight chunks may hold a delete batch. Neither is waited for.
		// A handler checks ctx before each submit, but not atomically with it, so a chunk can still
		// be handed over just after the cancellation.
	}

	// A query the cancellation stopped can return before the select sees ctx done, so ctx decides.
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}

	// The records read before a query error are pruned, as they were when the record stream stopped.
	// From here the worker waits for the chunks it has started, as it did once the record stream
	// ended, and a cancellation does not cut that wait short. A flush the cancellation stopped leaves
	// records unsubmitted, so the worker then fails rather than report the range pruned.
	if err := handlers.finish(chunkGroup.Wait); err != nil {
		return 0, 0, err
	}

	// The raw query can see an empty cluster after the precheck and before assigning any
	// partitions. Compare the exact client error here: errors.Is also matches other
	// INVALID_NODE_ERRORs, including a partition that becomes unowned mid-query.
	if queryErr != nil && queryErr.Error() == aerospike.ErrClusterIsEmpty.Error() {
		return totalProcessed, totalSkipped, queryErr
	}

	if err := s.queryErrorOutcome(queryErr, partitionStart, partitionCount); err != nil {
		return totalProcessed, totalSkipped, err
	}

	return totalProcessed, totalSkipped, nil
}

// queryErrorOutcome is what a partition worker returns for the error its query returned. A timeout or
// network error becomes a TimeoutError, so PruneWithPartitions retries the range. The client has
// already retried it itself, so it means the client's own retries ran out. Any other error counts as
// a record error and the range is not retried, as when the record stream delivered it; the records it
// missed keep their deleteAtHeight for the next pass.
func (s *Service) queryErrorOutcome(queryErr error, partitionStart, partitionCount int) error {
	if queryErr == nil {
		return nil
	}

	var asErr aerospike.Error
	if errors.As(queryErr, &asErr) {
		if asErr.Matches(types.TIMEOUT, types.NETWORK_ERROR, types.NO_RESPONSE, types.SERVER_NOT_AVAILABLE) {
			s.logger.Infof("Partition range [%d-%d] hit timeout/network error, stopping reader: %v",
				partitionStart, partitionStart+partitionCount-1, queryErr)

			return &TimeoutError{cause: queryErr}
		}
	}

	prometheusUtxoRecordErrors.Inc()
	s.logger.Errorf("Aerospike record errors in partition range [%d-%d]: query failed: %v",
		partitionStart, partitionStart+partitionCount-1, queryErr)

	return nil
}

// queryBinNames is the bins the delete-at-height query reads: unminedSince except at lanes, and the
// utxos bin only for the child check (verifyChildren). When the process has a lane reader, at
// utxostore_laneMigration shadow or lanes, also those the lane rule needs (laneQueryBins).
func (s *Service) queryBinNames() []string {
	laneShadow := lanereader.Current() != nil

	binNames := []string{s.fieldTxID, s.fieldExternal, s.fieldTotalExtraRecs}

	// At lanes the bin is never cleared, so it says nothing about a record (dropUnminedRecords).
	if !s.unminedSinceStale {
		binNames = append(binNames, s.fieldUnminedSince)
	}

	binNames = append(binNames, s.fieldConflicting)

	// The utxos bin is read for the child check only; the lane rule does not need it (laneQueryBins).
	if s.verifyChildren {
		binNames = append(binNames, s.fieldUtxos)
	}

	if laneShadow {
		binNames = s.laneQueryBins(binNames)
	}

	return binNames
}

// partitionRange represents a contiguous range of Aerospike partitions assigned to a worker
type partitionRange struct {
	start int
	count int
}

// workerResult holds the result from a partition worker
type workerResult struct {
	processed      int64
	skipped        int64
	err            error
	partitionStart int
	partitionCount int
}

// PruneWithPartitions implements parallel partition-based pruning with retry logic for timeout handling.
// This method splits the Aerospike keyspace (4096 partitions) across multiple workers
// for maximum throughput, achieving 100x performance improvement over sequential queries.
//
// Timeout Handling: When a worker encounters a timeout or network error, only the failed partition
// ranges are retried — successfully completed ranges are skipped. This prevents a feedback loop
// where re-processing already-deleted records generates KEY_NOT_FOUND errors and additional load.
// All operations are idempotent, so partial retries are safe.
func (s *Service) PruneWithPartitions(ctx context.Context, blockHeight uint32, blockHashStr string, numPartitionQueries int) (int64, error) {
	startTime := time.Now()
	maxRetries := 10 // Reasonable limit to prevent infinite loop

	s.startLanePass()
	var lastErr error

	// Build initial partition ranges from the distribution logic
	totalPartitions := aerospike.NewPartitionFilterAll().Count
	partitionsPerQuery := totalPartitions / numPartitionQueries
	remainingPartitions := totalPartitions % numPartitionQueries

	pendingRanges := make([]partitionRange, 0, numPartitionQueries)
	partitionStart := 0
	for i := 0; i < numPartitionQueries; i++ {
		partitionCount := partitionsPerQuery
		if i < remainingPartitions {
			partitionCount++ // Distribute remainder
		}
		pendingRanges = append(pendingRanges, partitionRange{start: partitionStart, count: partitionCount})
		partitionStart += partitionCount
	}

	// Cumulative counters persist across retry attempts
	var cumulativeProcessed, cumulativeSkipped int64

	// Retry loop: on timeout, only retry the partition ranges that failed
	for attempt := 1; attempt <= maxRetries; attempt++ {
		if attempt > 1 {
			prometheusUtxoRetryAttempts.Inc()
		}

		s.logger.Infof("[pruner][%s:%d] phase 2: pruning attempt %d with %d partition workers (total partitions: %d)",
			blockHashStr, blockHeight, attempt, len(pendingRanges), totalPartitions)

		// Launch partition workers for pending ranges only
		results := make(chan workerResult, len(pendingRanges))
		var wg sync.WaitGroup

		for _, pr := range pendingRanges {
			wg.Add(1)
			go func(r partitionRange) {
				defer wg.Done()
				processed, skipped, err := s.partitionWorkerFn(ctx, blockHeight, r.start, r.count)
				results <- workerResult{
					processed:      processed,
					skipped:        skipped,
					err:            err,
					partitionStart: r.start,
					partitionCount: r.count,
				}
			}(pr)
		}

		go func() {
			wg.Wait()
			close(results)
		}()

		// Classify each worker result as success or timeout
		var attemptProcessed, attemptSkipped int64
		var failedRanges []partitionRange
		var hasTimeout bool
		var nonTimeoutErr error

		for result := range results {
			attemptProcessed += result.processed
			attemptSkipped += result.skipped

			if result.err != nil {
				var timeoutErr *TimeoutError
				if errors.As(result.err, &timeoutErr) {
					hasTimeout = true
					failedRanges = append(failedRanges, partitionRange{
						start: result.partitionStart,
						count: result.partitionCount,
					})
				} else {
					nonTimeoutErr = result.err
				}
			}
		}

		// Accumulate partial progress from this attempt (including from timed-out workers)
		cumulativeProcessed += attemptProcessed
		cumulativeSkipped += attemptSkipped

		// Non-timeout errors fail immediately (even if some workers also timed out)
		if nonTimeoutErr != nil {
			s.logger.Errorf("[pruner][%s:%d] phase 2: partition worker error (non-timeout): %v", blockHashStr, blockHeight, nonTimeoutErr)
			return 0, nonTimeoutErr
		}

		if hasTimeout {
			prometheusUtxoTimeoutEvents.Inc()

			p := message.NewPrinter(language.English)
			s.logger.Infof("[pruner][%s:%d] phase 2: timeout on attempt %d, %d/%d workers timed out, processed %s records so far. Retrying failed partition ranges...",
				blockHashStr, blockHeight, attempt, len(failedRanges), len(pendingRanges), p.Sprintf("%d", cumulativeProcessed))

			lastErr = errors.NewProcessingError("timeout in %d partition ranges", len(failedRanges))
			pendingRanges = failedRanges // Only retry the failed ranges
			continue
		}

		// Success — all pending partitions processed without timeout
		elapsed := time.Since(startTime)
		tps := float64(cumulativeProcessed) / elapsed.Seconds()

		var tpsStr string
		if tps >= 1_000_000 {
			tpsStr = fmt.Sprintf("%.1fM records/sec", tps/1_000_000)
		} else if tps >= 1_000 {
			tpsStr = fmt.Sprintf("%.1fK records/sec", tps/1_000)
		} else {
			tpsStr = fmt.Sprintf("%.2f records/sec", tps)
		}

		p := message.NewPrinter(language.English)
		formattedTotal := p.Sprintf("%d", cumulativeProcessed)
		formattedSkipped := p.Sprintf("%d", cumulativeSkipped)

		var modeStr string

		switch {
		case s.verifyChildren:
			modeStr = ", defensive logic"
		case s.defensiveEnabled:
			modeStr = ", defensive logic, no child check"
		}

		if s.utxoSetTTL {
			modeStr += ", TTL mode"
		}

		var attemptsStr string
		if attempt > 1 {
			attemptsStr = fmt.Sprintf(" (after %d attempts)", attempt)
		}

		s.logger.Infof("[pruner][%s:%d] phase 2: completed parallel pruning in %v: pruned %s records, skipped %s records (%s%s)%s",
			blockHashStr, blockHeight, elapsed, formattedTotal, formattedSkipped, tpsStr, modeStr, attemptsStr)

		prometheusUtxoCleanupBatch.Observe(float64(elapsed.Microseconds()) / 1_000_000)

		s.notifier.NotifyPruneComplete(blockHeight, cumulativeProcessed)

		return cumulativeProcessed, nil
	}

	// Max retries exceeded
	s.logger.Warnf("[pruner][%s:%d] phase 2: max retries (%d) exceeded for pruning, processed %d records before giving up, last error: %v",
		blockHashStr, blockHeight, maxRetries, cumulativeProcessed, lastErr)
	return 0, errors.NewProcessingError("max retries (%d) exceeded: %v", maxRetries, lastErr)
}

// Prune removes transactions marked for deletion at or before the specified height.
// Returns the number of records processed and any error encountered.
// This method is synchronous and blocks until pruning completes or context is cancelled.
func (s *Service) Prune(ctx context.Context, blockHeight uint32, blockHashStr string) (int64, error) {
	if blockHeight == 0 {
		return 0, errors.NewProcessingError("block height cannot be zero")
	}

	// Wait for index to be ready
	if !s.indexReady.Load() {
		return 0, errors.NewProcessingError("index not ready yet")
	}

	// Calculate optimal number of partition workers
	numWorkers := s.calculatePartitionWorkers()

	// Log pruner trigger
	s.logger.Debugf("[pruner][%s:%d] phase 2: DAH pruner triggered with %d partition workers",
		blockHashStr, blockHeight, numWorkers)

	if s.utxoSetTTL {
		s.logger.Infof("Pruner operating in TTL mode (records expire via nsup)")
	}

	// Always use partition-based approach (even if numWorkers=1)
	return s.PruneWithPartitions(ctx, blockHeight, blockHashStr, numWorkers)
}

// processRecordChunk processes a chunk of parent records with batched child verification, judging
// the lane rule inline. Returns: (processedCount, skippedCount, error)
func (s *Service) processRecordChunk(ctx context.Context, blockHeight uint32, chunk []*aerospike.Result) (int, int, error) {
	return s.processRecordChunkWith(ctx, blockHeight, chunk, nil)
}

// processRecordChunkWith is processRecordChunk handing the lane rule's judging to judger, inline when
// judger is nil. At utxostore_laneMigration rows and lanes the lane rule judges the chunk before its
// delete batch instead, and a record today deletes goes only when the lane rule allows it too or it
// is a conflict loser, which at lanes is kept before it (lane_gate.go).
func (s *Service) processRecordChunkWith(ctx context.Context, blockHeight uint32, chunk []*aerospike.Result, judger *laneJudger) (int, int, error) {
	if len(chunk) == 0 {
		return 0, 0, nil
	}

	if s.laneGate {
		s.waitLaneIndex(ctx, blockHeight)
	}

	// At utxostore_laneMigration shadow, the lane rule judges every record of the chunk beside
	// today's decision, after the delete batch (lane_shadow.go); nil at off.
	lanes := s.newLaneShadow(chunk, blockHeight)

	if s.laneGate && lanes == nil {
		s.warnNoLaneReader(len(chunk))

		return 0, len(chunk), nil
	}

	// Do not delete a record that is currently unmined, unless it is conflicting, nor at lanes a
	// conflicting one, which lost a double spend. The unmined ones are counted apart from the
	// defensive skip count. At rows and lanes a page goes only with its master.
	chunk, _, clears := s.dropUnminedRecords(chunk, s.laneGate)
	s.clearUnminedDAH(ctx, clears)

	if len(chunk) == 0 {
		if s.laneGate {
			lanes.gate(ctx, nil)
			lanes.finish()
		} else {
			judger.judge(lanes)
		}

		return 0, 0, nil
	}

	// Defensive child verification is conditional on the UTXODefensiveEnabled setting, and is off at
	// utxostore_laneMigration lanes (verifyChildren). When off, parents are deleted without verifying
	// children are stable
	var safetyMap map[string]bool
	var parentToChildren map[string][]string

	// Track record errors for batch-level reporting (avoid log flooding)
	var recordErrorCount int
	var firstRecordError error

	if !s.verifyChildren {
		// No child check - allow all deletions without child verification
		safetyMap = make(map[string]bool)
		parentToChildren = make(map[string][]string)
	} else {
		// Step 1: Extract ALL unique spending children from chunk
		// For each parent record, we extract all spending child TX hashes from spent UTXOs
		// We must verify EVERY child is stable before deleting the parent
		uniqueSpendingChildren := make(map[string][]byte, 1000)  // hex hash -> bytes (typical: ~50-100 children per chunk)
		parentToChildren = make(map[string][]string, len(chunk)) // parent record key -> child hashes

		for _, rec := range chunk {
			if rec.Err != nil || rec.Record == nil || rec.Record.Bins == nil {
				// Skip errored/empty records - errors will be tracked in main processing loop
				continue
			}

			// Extract all spending children from this parent's UTXOs
			utxosRaw, hasUtxos := rec.Record.Bins[s.fieldUtxos]
			if !hasUtxos {
				continue
			}

			utxosList, ok := utxosRaw.([]interface{})
			if !ok {
				continue
			}

			parentKey := rec.Record.Key.String()
			childrenForThisParent := make([]string, 0, 16) // Pre-allocate for typical ~10 spent UTXOs per tx

			// Scan all UTXOs for spending data
			for _, utxoRaw := range utxosList {
				utxoBytes, ok := utxoRaw.([]byte)
				if !ok || len(utxoBytes) < 68 { // 32 (utxo hash) + 36 (spending data)
					continue
				}

				// spending_data starts at byte 32, first 32 bytes of spending_data is child TX hash
				childTxHashBytes := utxoBytes[32:64]

				// Check if this is actual spending data (not all zeros)
				hasSpendingData := false
				for _, b := range childTxHashBytes {
					if b != 0 {
						hasSpendingData = true
						break
					}
				}

				if hasSpendingData {
					hexHash := chainhash.Hash(childTxHashBytes).String()
					uniqueSpendingChildren[hexHash] = childTxHashBytes
					childrenForThisParent = append(childrenForThisParent, hexHash)
					// s.logger.Debugf("Worker %d: Extracted spending child from UTXO: %s", workerID, hexHash[:8])
				}
			}

			if len(childrenForThisParent) > 0 {
				parentToChildren[parentKey] = childrenForThisParent
			}
		}

		// Step 2: Batch verify all unique children (single BatchGet call for entire chunk)
		if len(uniqueSpendingChildren) > 0 {
			safetyMap = s.batchVerifyChildrenSafety(uniqueSpendingChildren, blockHeight)
		} else {
			safetyMap = make(map[string]bool)
		}
	}

	// Step 3: Accumulate operations for entire chunk, then flush once (efficient batching)
	allDeletions := make([]*aerospike.Key, 0, 1000)      // Accumulate all deletions for chunk
	allExternalFiles := make([]*externalFileInfo, 0, 10) // Accumulate external files (<1%)
	processedCount := 0
	skippedCount := 0

	// The records today's rule deletes, in chunk order, and their txids.
	todayDeletes := make([]*aerospike.Result, 0, len(chunk))
	todayHashes := make([]*chainhash.Hash, 0, len(chunk))

	for _, rec := range chunk {
		if rec.Err != nil {
			if firstRecordError == nil {
				firstRecordError = rec.Err
			}
			recordErrorCount++
			prometheusUtxoRecordErrors.Inc()
			continue
		}
		if rec.Record == nil || rec.Record.Bins == nil {
			continue
		}

		txIDBytes, ok := rec.Record.Bins[s.fieldTxID].([]byte)
		if !ok || len(txIDBytes) != 32 {
			continue
		}

		txHash, err := chainhash.NewHash(txIDBytes)
		if err != nil {
			continue
		}

		// Check if children are safe (defensive mode only)
		// parentToChildren is only filled in defensive mode. Key.String formats the
		// key with fmt.Sprintf, ~6% of the pruner's CPU when done for every record,
		// so skip it when there is nothing to look up.
		var childrenHashes []string

		var hasChildren bool

		if len(parentToChildren) > 0 {
			childrenHashes, hasChildren = parentToChildren[rec.Record.Key.String()]
		}

		if hasChildren && len(childrenHashes) > 0 {
			allSafe := true
			var unsafeChild string
			for _, childHash := range childrenHashes {
				if !safetyMap[childHash] {
					allSafe = false
					unsafeChild = childHash
					break
				}
			}

			if !allSafe {
				// Skip this record - at least one child not stable
				s.logger.Infof("Defensive skip - parent %s cannot be deleted due to unstable child %s (%d children total)",
					txHash.String(), unsafeChild, len(childrenHashes))
				skippedCount++
				continue
			}
		}

		todayDeletes = append(todayDeletes, rec)
		todayHashes = append(todayHashes, txHash)
	}

	// At rows and lanes the lane rule keeps some of them, before any blob is read or reference
	// cleared for them.
	var keptByLanes map[*aerospike.Result]struct{}

	if s.laneGate {
		keptByLanes = lanes.gate(ctx, todayDeletes)
		skippedCount += len(keptByLanes)
	}

	for i, rec := range todayDeletes {
		if _, kept := keptByLanes[rec]; kept {
			continue
		}

		txHash := todayHashes[i]

		var err error

		if s.defensiveEnabled && s.clearParentRefs != nil {
			if conflicting, _ := rec.Record.Bins[s.fieldConflicting].(bool); conflicting {
				if err = s.clearParentRefs(ctx, txHash); err != nil {
					s.logger.Errorf("Defensive skip - conflicting tx %s kept, failed to clear parent references: %v", txHash.String(), err)

					skippedCount++

					continue
				}
			}
		}

		// Safe to delete. An external record's blob type depends on whether the transaction has
		// inputs, so only an external record reads them; an internal one needs nothing from them.
		external, isExternal := rec.Record.Bins[s.fieldExternal].(bool)
		if isExternal && external {
			inputs, err := s.getTxInputsFromBins(ctx, blockHeight, rec.Record.Bins, txHash)
			if err != nil {
				lanes.abandon()

				return 0, 0, err
			}

			fileType := fileformat.FileTypeOutputs
			if len(inputs) > 0 {
				fileType = fileformat.FileTypeTx
			}

			allExternalFiles = append(allExternalFiles, &externalFileInfo{
				txHash:    txHash,
				fileType:  fileType,
				masterKey: rec.Record.Key,
			})
		}

		// Accumulate deletions (master + child records)
		allDeletions = append(allDeletions, rec.Record.Key)
		lanes.markDeleted(rec)

		if totalExtraRecs, hasExtraRecs := rec.Record.Bins[s.fieldTotalExtraRecs].(int); hasExtraRecs && totalExtraRecs > 0 {
			for i := 1; i <= totalExtraRecs; i++ {
				childKeySource := uaerospike.CalculateKeySourceInternal(txHash, uint32(i))
				childKey, err := aerospike.NewKey(s.namespace, s.set, childKeySource)
				if err == nil {
					allDeletions = append(allDeletions, childKey)
				}
			}
		}

		processedCount++
	}

	// The lane rule needs a paged parent's pages, which the batch deletes with their master.
	lanes.readPagesBeforeDelete()

	// Flush all accumulated operations in one batch per chunk. Blocks on
	// Aerospike network I/O.
	if err := s.flushCleanupBatches(ctx, allDeletions, allExternalFiles); err != nil {
		lanes.abandon()

		return 0, 0, err
	}

	if s.laneGate {
		lanes.finish()
	} else {
		judger.judge(lanes)
	}

	// Report record-level errors once per chunk (avoid log flooding)
	if recordErrorCount > 0 {
		s.logger.Errorf("Aerospike record errors in chunk: %d records failed (sample error: %v)", recordErrorCount, firstRecordError)
	}

	return processedCount, skippedCount, nil
}

// masterRead is the result of reading one master record's unminedSince (except at lanes) and
// conflicting bins.
type masterRead struct {
	record *aerospike.Record
	err    error
}

// readMasters reads the unminedSince and conflicting bins of the given master keys in one batch. At
// lanes it reads conflicting alone: unminedSince is stale there. A returned error means the whole
// batch failed.
func (s *Service) readMasters(keys []*aerospike.Key) ([]masterRead, error) {
	if s.readMastersFn != nil {
		return s.readMastersFn(keys)
	}

	readPolicy := aerospike.NewBatchReadPolicy()
	readPolicy.ReadModeSC = aerospike.ReadModeSCSession

	binNames := []string{s.fieldUnminedSince, s.fieldConflicting}
	if s.unminedSinceStale {
		binNames = binNames[1:]
	}

	batchRecords := make([]aerospike.BatchRecordIfc, len(keys))
	for i, key := range keys {
		batchRecords[i] = aerospike.NewBatchRead(readPolicy, key, binNames)
	}

	if err := s.batchOperate(batchRecords); err != nil {
		return nil, err
	}

	reads := make([]masterRead, len(keys))
	for i := range batchRecords {
		br := batchRecords[i].BatchRec()
		reads[i] = masterRead{record: br.Record, err: br.Err}
	}

	return reads, nil
}

// dropUnminedRecords removes from the chunk every record that is currently unmined (unminedSince set)
// and not conflicting, and returns the remaining records plus the number dropped. At
// utxostore_laneMigration lanes (unminedSinceStale) it removes the double spend losers (conflicting)
// instead, whatever their unminedSince, and does not count them. At every step it holds back
// pagination records as described below.
//
// This is defence in depth, not a guarantee. A transaction marked unmined by
// MarkTransactionsOnLongestChain(false) keeps its deleteAtHeight, so the DAH query can return it.
// Deleting it would lose a transaction that may be mined again. Below lanes conflicting transactions
// get a DAH while unmined and must stay prunable. The state is read from the query stream and the
// deletes are unconditional, so a transaction that becomes unmined between the query and the delete
// can still be deleted. TTL-based deletion (utxoSetTTL) is likewise not covered once a record has
// been touched.
//
// A record protected on positive evidence (not on an uncertain read) is returned in clears so that
// its deleteAtHeight, and that of its pagination records, can be cleared with clearUnminedDAH. That
// matches the store invariant (Lua setDeleteAtHeight clears the DAH of an unmined record) and takes
// the record out of the DAH index. Records kept because a read failed keep their DAH and are retried
// next cycle.
//
// Masters are identified by the totalExtraRecs bin. A master written without that bin is also handled:
// it is the record stored under the bare txid, found by comparing key digests.
//
// Pagination records of large transactions carry their own deleteAtHeight but have no unminedSince bin,
// so they are judged by their master record, which is read in one batch. Otherwise the pagination
// records would be deleted from under a protected master. A page keeps the conflicting flag its create
// wrote, which setConflicting changes only on the master, so at lanes only the master's flag counts.
// The page is kept whenever the answer is uncertain (batch failure, per-record error other than
// key-not-found, empty result, key build error); the next prune cycle retries it. A page whose master
// does not exist (orphan) is deleted.
//
// With followMaster, at utxostore_laneMigration rows and lanes, a page whose master exists is dropped
// too, with no write and not counted: it goes only with its master's delete, which takes its pages by
// key, so a master the lane rule keeps never loses a page.
//
// At lanes (unminedSinceStale) a record keeps the unminedSince its create wrote once the mined
// write stops, so nothing is protected on it: the lane gate keeps an unmined record and pushes its
// delete height back, where a clear here would erase the height its last spend set. A double spend
// loser is kept instead, since a later block may mine it and its children already carry its lane
// position. It is returned in clears, which removes a delete height stamped on it before lanes kept
// losers, or by a server that ignores the rule.
func (s *Service) dropUnminedRecords(chunk []*aerospike.Result, followMaster bool) ([]*aerospike.Result, int, []*dahClear) {
	isProtected := func(bins aerospike.BinMap) bool {
		conflicting, _ := bins[s.fieldConflicting].(bool)

		if s.unminedSinceStale {
			return conflicting
		}

		if v, ok := bins[s.fieldUnminedSince]; !ok || v == nil {
			return false
		}

		return !conflicting
	}

	type pagination struct {
		idx       int
		masterKey *aerospike.Key
	}

	var pages []pagination

	protected := make([]bool, len(chunk))
	dropped := 0
	uncounted := 0 // held back but not counted in dropped: losers, and pages that follow their master

	protect := func(i int) {
		protected[i] = true
		dropped++
	}

	// protectFound holds back a record isProtected answered true for. At lanes that is a loser, not an
	// unmined record.
	protectFound := func(i int) {
		if s.unminedSinceStale {
			protected[i] = true
			uncounted++

			return
		}

		protect(i)
	}

	clearsByMaster := make(map[string]*dahClear)

	addClear := func(masterKey *aerospike.Key, pageKeys ...*aerospike.Key) {
		c, ok := clearsByMaster[string(masterKey.Digest())]
		if !ok {
			c = &dahClear{masterKey: masterKey}
			clearsByMaster[string(masterKey.Digest())] = c
		}

		for _, pk := range pageKeys {
			d := string(pk.Digest())
			if _, dup := c.seen[d]; dup {
				continue
			}

			if c.seen == nil {
				c.seen = make(map[string]struct{}, len(pageKeys))
			}

			c.seen[d] = struct{}{}
			c.pageKeys = append(c.pageKeys, pk)
		}
	}

	for i, rec := range chunk {
		if rec.Err != nil || rec.Record == nil || rec.Record.Bins == nil {
			continue
		}

		bins := rec.Record.Bins

		if extraRecs, isMaster := bins[s.fieldTotalExtraRecs]; isMaster {
			if isProtected(bins) {
				protectFound(i)

				var pageKeys []*aerospike.Key

				if n, _ := extraRecs.(int); n > 0 {
					if h, herr := chainhash.NewHash(bytesBin(bins[s.fieldTxID])); herr == nil {
						for num := 1; num <= n; num++ {
							if k, kerr := aerospike.NewKey(s.namespace, s.set, uaerospike.CalculateKeySourceInternal(h, uint32(num))); kerr == nil { //nolint:gosec
								pageKeys = append(pageKeys, k)
							}
						}
					}
				}

				addClear(rec.Record.Key, pageKeys...)
			}

			continue
		}

		// No totalExtraRecs bin: either a master from a writer that does not set it, or a pagination
		// record. Only the master record is stored under the bare txid.
		txIDBytes, ok := bins[s.fieldTxID].([]byte)
		if !ok || len(txIDBytes) != chainhash.HashSize {
			continue
		}

		txHash, err := chainhash.NewHash(txIDBytes)
		if err != nil {
			continue
		}

		masterKey, err := aerospike.NewKey(s.namespace, s.set, uaerospike.CalculateKeySourceInternal(txHash, 0))
		if err != nil {
			// cannot tell whether this is the master or a page, so keep it
			protect(i)

			continue
		}

		isOwnMaster := bytes.Equal(masterKey.Digest(), rec.Record.Key.Digest())

		// At lanes a page's own conflicting flag says nothing, so only a master is judged on its bins.
		if (isOwnMaster || !s.unminedSinceStale) && isProtected(bins) {
			protectFound(i)

			if isOwnMaster {
				addClear(rec.Record.Key) // legacy master
			}

			continue
		}

		if isOwnMaster {
			continue // this record is the master and is not protected
		}

		pages = append(pages, pagination{idx: i, masterKey: masterKey})
	}

	if len(pages) > 0 {
		keys := make([]*aerospike.Key, len(pages))
		for i, p := range pages {
			keys[i] = p.masterKey
		}

		reads, batchErr := s.readMasters(keys)
		if batchErr != nil {
			s.logger.Errorf("[pruner] failed to read master records of %d pagination records, keeping them: %v", len(pages), batchErr)
		}

		for i, p := range pages {
			keep := batchErr != nil || len(reads) != len(pages)
			if !keep {
				r := reads[i]

				switch {
				case r.err != nil:
					var asErr aerospike.Error
					// only a missing master (orphan page) may be deleted
					keep = !(errors.As(r.err, &asErr) && asErr.Matches(types.KEY_NOT_FOUND_ERROR))
				case r.record == nil || r.record.Bins == nil:
					keep = true // neither an error nor a record: ambiguous
				case isProtected(r.record.Bins):
					// positively unmined, or at lanes a loser: the master and this page lose their DAH
					protectFound(p.idx)
					addClear(p.masterKey, chunk[p.idx].Record.Key)
				case followMaster:
					protected[p.idx] = true
					uncounted++
				}
			}

			if keep {
				protect(p.idx)
			}
		}
	}

	if dropped+uncounted == 0 {
		return chunk, 0, nil
	}

	if dropped > 0 {
		prometheusUtxoRecordsSkippedUnmined.Add(float64(dropped))
	}

	kept := make([]*aerospike.Result, 0, len(chunk)-dropped-uncounted)
	for i, rec := range chunk {
		if !protected[i] {
			kept = append(kept, rec)
		}
	}

	clears := make([]*dahClear, 0, len(clearsByMaster))
	for _, c := range clearsByMaster {
		clears = append(clears, c)
	}

	return kept, dropped, clears
}

// dahClear names a protected master whose deleteAtHeight, and that of the listed pagination
// records, is to be cleared.
type dahClear struct {
	masterKey *aerospike.Key
	pageKeys  []*aerospike.Key
	seen      map[string]struct{} // digests of pageKeys, to dedupe in O(1)
}

func bytesBin(v interface{}) []byte {
	b, _ := v.([]byte)
	return b
}

// batchOperate runs a batch; batchOperateFn overrides it in tests.
func (s *Service) batchOperate(records []aerospike.BatchRecordIfc) error {
	return s.batchOperateWithPolicy(s.batchPolicy, records)
}

func (s *Service) batchOperateWithPolicy(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) error {
	if s.batchOperateFn != nil {
		return s.batchOperateFn(policy, records)
	}

	return s.client.BatchOperate(policy, records)
}

// hadDAH reports whether a clear write found a deleteAtHeight to clear. The write reads the bin
// before clearing it, so the result is the old value, either bare or as the first operation result.
func (s *Service) hadDAH(br *aerospike.BatchRecord) bool {
	if br.Record == nil || br.Record.Bins == nil {
		return false
	}

	switch v := br.Record.Bins[s.fieldDeleteAtHeight].(type) {
	case int:
		return true
	case aerospike.OpResults:
		return len(v) > 0 && v[0] != nil
	case []interface{}:
		return len(v) > 0 && v[0] != nil
	}

	return false
}

// masterDAHVersion returns the master's version as the clear read it back, if the write returned it.
func (s *Service) masterDAHVersion(br *aerospike.BatchRecord) (int64, bool) {
	if br.Record == nil || br.Record.Bins == nil {
		return 0, false
	}

	return readDAHVersion(br.Record.Bins[fields.DAHVersion.String()])
}

// readDAHVersion reads the master's dahVer from an operate result: an int, or a list whose last element is the final read.
func readDAHVersion(raw interface{}) (int64, bool) {
	var list []interface{}

	switch v := raw.(type) {
	case int:
		return int64(v), true
	case aerospike.OpResults:
		list = []interface{}(v)
	case []interface{}:
		list = v
	}

	if len(list) > 0 {
		if last, ok := list[len(list)-1].(int); ok {
			return int64(last), true
		}
	}

	return 0, false
}

func isFilteredOutErr(err error) bool {
	var asErr aerospike.Error

	return errors.As(err, &asErr) && asErr.Matches(types.FILTERED_OUT)
}

// versionedPageWritePolicy is the policy of a pagination record's delete-height write that carries
// its master's version: it updates an existing page only while the page holds no version or an
// older one, so a later master write that a page already carries is not undone.
func versionedPageWritePolicy(version int64) *aerospike.BatchWritePolicy {
	versionBin := fields.DAHVersion.String()

	policy := aerospike.NewBatchWritePolicy()
	policy.RecordExistsAction = aerospike.UPDATE_ONLY
	policy.FilterExpression = aerospike.ExpCond(
		aerospike.ExpBinExists(versionBin), aerospike.ExpLess(aerospike.ExpIntBin(versionBin), aerospike.ExpIntVal(version)),
		aerospike.ExpBoolVal(true),
	)

	return policy
}

// maxPageClearBatch bounds one pagination-record write in clearUnminedDAH. It matches the store's
// maxChildDAHPagesPerBatch (stores/utxo/aerospike), which bounds the same kind of write.
const maxPageClearBatch = 4096

// clearUnminedDAH clears deleteAtHeight on protected masters and then on their pagination records,
// one batch each, and returns how many records actually had a DAH cleared. The protected records are
// the unmined ones, or at utxostore_laneMigration lanes the double spend losers, counted and logged
// apart. The master write only applies while the record is still unmined and not conflicting, at
// lanes still conflicting, and not preserved, so a concurrent re-mine, or a loser winning, is not
// undone; when it is filtered out the pages are left alone too. The pages are written only after
// their master succeeded.
//
// A master that has no DAH itself (it was reached through a page, or an earlier cycle cleared it)
// is not counted, but its pages are still cleared: otherwise a page that kept its DAH would be returned
// by the DAH query every cycle.
//
// If the master is re-mined between the master clear and the page clear, a page can end up without a
// DAH while the master has one. That does not leak: the pages are deleted by computed key together
// with their master when the master is pruned.
//
// A failure is only logged: nothing is deleted on its account and the records are returned by the DAH
// query again next cycle. Nothing is written when deletions are skipped (dry run) or ctx is done.
func (s *Service) clearUnminedDAH(ctx context.Context, clears []*dahClear) int {
	if len(clears) == 0 || s.settings.Pruner.SkipDeletions || ctx.Err() != nil {
		return 0
	}

	kind, counter := "unmined", prometheusUtxoDAHClearedUnmined
	if s.unminedSinceStale {
		kind, counter = "loser", prometheusUtxoDAHClearedLosers
	}

	// read the old DAH first so only records that had one are counted
	clearOps := []*aerospike.Operation{
		aerospike.GetBinOp(s.fieldDeleteAtHeight),
		aerospike.PutOp(aerospike.NewBin(s.fieldDeleteAtHeight, nil)),
	}

	// the master clear is a write of its deleteAtHeight, so it bumps the version, and the page clear
	// carries the version read back so an older page write cannot undo it
	versionBin := fields.DAHVersion.String()
	masterOps := append(append([]*aerospike.Operation{}, clearOps...),
		aerospike.AddOp(aerospike.NewBin(versionBin, 1)),
		aerospike.GetBinOp(versionBin),
	)

	masterPolicy := aerospike.NewBatchWritePolicy()
	masterPolicy.RecordExistsAction = aerospike.UPDATE_ONLY
	masterPolicy.FilterExpression = aerospike.ExpAnd(
		aerospike.ExpBinExists(s.fieldUnminedSince),
		aerospike.ExpNot(aerospike.ExpBinExists(fields.PreserveUntil.String())),
		aerospike.ExpOr(
			aerospike.ExpNot(aerospike.ExpBinExists(s.fieldConflicting)),
			aerospike.ExpNot(aerospike.ExpBoolBin(s.fieldConflicting)),
		),
	)

	if s.unminedSinceStale {
		// A loser that has won since the query keeps the delete height its win gave it.
		masterPolicy.FilterExpression = aerospike.ExpAnd(
			aerospike.ExpCond(aerospike.ExpBinExists(s.fieldConflicting), aerospike.ExpBoolBin(s.fieldConflicting), aerospike.ExpBoolVal(false)),
			aerospike.ExpNot(aerospike.ExpBinExists(fields.PreserveUntil.String())),
		)
	}

	masterBatch := make([]aerospike.BatchRecordIfc, len(clears))
	for i, c := range clears {
		masterBatch[i] = aerospike.NewBatchWrite(masterPolicy, c.masterKey, masterOps...)
	}

	if err := s.batchOperate(masterBatch); err != nil {
		s.logger.Errorf("[pruner] failed to clear deleteAtHeight of %d %s records, retrying next cycle: %v", len(clears), kind, err)
		return 0
	}

	var pageBatch []aerospike.BatchRecordIfc

	masters, pages, failed := 0, 0, 0

	for i, c := range clears {
		br := masterBatch[i].BatchRec()
		if br.Err != nil {
			var asErr aerospike.Error
			if errors.As(br.Err, &asErr) && asErr.Matches(types.FILTERED_OUT, types.KEY_NOT_FOUND_ERROR) {
				continue // re-mined, conflicting (at lanes, no longer), preserved or gone: leave it alone
			}

			failed++

			continue
		}

		if s.hadDAH(br) {
			masters++
		}

		pagePolicy := aerospike.NewBatchWritePolicy()
		pagePolicy.RecordExistsAction = aerospike.UPDATE_ONLY
		pageOps := clearOps

		if version, ok := s.masterDAHVersion(br); ok {
			pagePolicy = versionedPageWritePolicy(version)
			pageOps = append(append([]*aerospike.Operation{}, clearOps...), aerospike.PutOp(aerospike.NewBin(versionBin, version)))
		}

		for _, pk := range c.pageKeys {
			pageBatch = append(pageBatch, aerospike.NewBatchWrite(pagePolicy, pk, pageOps...))
		}
	}

	var (
		missing      int
		missingPages []string
	)

	// Sent in chunks, as the store side does for child DAH writes: a chunk holding a few large
	// unmined external txs would otherwise be one write too big to finish before its timeout.
	for start := 0; start < len(pageBatch) && ctx.Err() == nil; start += maxPageClearBatch {
		chunk := pageBatch[start:min(start+maxPageClearBatch, len(pageBatch))]

		if err := s.batchOperate(chunk); err != nil {
			s.logger.Errorf("[pruner] failed to clear deleteAtHeight of %d pagination records, retrying next cycle: %v", len(chunk), err)
			continue
		}

		for _, r := range chunk {
			br := r.BatchRec()

			switch {
			case br.Err != nil && isFilteredOutErr(br.Err):
				// the page already carries this master version or a later one
			case br.Err != nil:
				// a page that is already gone has nothing left to clear and nothing to retry,
				// but under a still-protected master it is lost data: leave a trace
				var asErr aerospike.Error
				if !errors.As(br.Err, &asErr) || !asErr.Matches(types.KEY_NOT_FOUND_ERROR) {
					failed++
				} else {
					if len(missingPages) < 10 {
						missingPages = append(missingPages, fmt.Sprintf("%x", br.Key.Digest()))
					}

					missing++
				}
			case s.hadDAH(br):
				pages++
			}
		}
	}

	if failed > 0 {
		s.logger.Errorf("[pruner] failed to clear deleteAtHeight of %d %s records, retrying next cycle", failed, kind)
	}

	if missing > 0 {
		s.logger.Warnf("[pruner] %d pagination records of %s transactions were already deleted (first key digests: %v)", missing, kind, missingPages)
	}

	if cleared := masters + pages; cleared > 0 {
		counter.Add(float64(cleared))
		s.logger.Infof("[pruner] cleared deleteAtHeight of %d %s records (%d masters, %d pagination records)", cleared, kind, masters, pages)
	}

	return masters + pages
}

// batchVerifyChildrenSafety checks multiple child transactions at once to determine if their parents
// can be safely deleted. This is much more efficient than checking each child individually.
//
// Safety guarantee: A parent can only be deleted if ALL spending children have been mined and stable
// for at least 288 blocks. This prevents orphaning children by ensuring we never delete a parent while
// ANY of its spending children might still be reorganized out of the chain.
//
// The spending children are extracted from the parent's UTXO spending_data (embedded in each spent UTXO).
// This ensures we verify EVERY child that spent any output, not just one representative child.
//
// Parameters:
//   - spendingChildrenHashes: Map of child TX hashes to verify (32 bytes each) - ALL unique children
//   - currentBlockHeight: Current block height for safety window calculation
//
// Returns:
//   - map[string]bool: Map of childHash (hex string) -> isSafe (true = this child is stable)
func (s *Service) batchVerifyChildrenSafety(lastSpenderHashes map[string][]byte, currentBlockHeight uint32) map[string]bool {
	if len(lastSpenderHashes) == 0 {
		return make(map[string]bool)
	}

	safetyMap := make(map[string]bool, len(lastSpenderHashes))

	// Process children in batches to avoid overwhelming Aerospike
	batchSize := s.defensiveBatchReadSize
	if batchSize <= 0 {
		batchSize = 1024 // Default batch size if not configured
	}

	// Convert map to slice for batching. A child the pruner already deleted answers KEY_NOT_FOUND,
	// which processBatchOfChildren counts as safe.
	hashEntries := make([]childHashEntry, 0, len(lastSpenderHashes))
	for hexHash, hashBytes := range lastSpenderHashes {
		hashEntries = append(hashEntries, childHashEntry{hexHash: hexHash, hashBytes: hashBytes})
	}

	// Process in batches
	for i := 0; i < len(hashEntries); i += batchSize {
		end := i + batchSize
		if end > len(hashEntries) {
			end = len(hashEntries)
		}
		batch := hashEntries[i:end]

		s.processBatchOfChildren(batch, safetyMap, currentBlockHeight)
	}

	return safetyMap
}

// childHashEntry holds a child transaction hash for batch processing
type childHashEntry struct {
	hexHash   string
	hashBytes []byte
}

// processBatchOfChildren verifies a batch of child transactions
func (s *Service) processBatchOfChildren(batch []childHashEntry, safetyMap map[string]bool, currentBlockHeight uint32) {
	// Create batch read operations
	batchPolicy := aerospike.NewBatchPolicy()
	batchPolicy.MaxRetries = 3
	batchPolicy.TotalTimeout = 120 * time.Second

	readPolicy := aerospike.NewBatchReadPolicy()
	readPolicy.ReadModeSC = aerospike.ReadModeSCSession

	batchRecords := make([]aerospike.BatchRecordIfc, 0, len(batch))
	hashToKey := make(map[string]string, len(batch)) // hex hash -> key for mapping

	for _, entry := range batch {
		hexHash := entry.hexHash
		hashBytes := entry.hashBytes
		if len(hashBytes) != 32 {
			s.logger.Warnf("[batchVerifyChildrenSafety] Invalid hash length for %s", hexHash)
			safetyMap[hexHash] = false
			continue
		}

		childHash, err := chainhash.NewHash(hashBytes)
		if err != nil {
			s.logger.Warnf("[batchVerifyChildrenSafety] Failed to create hash: %v", err)
			safetyMap[hexHash] = false
			continue
		}

		key, err := aerospike.NewKey(s.namespace, s.set, childHash[:])
		if err != nil {
			s.logger.Warnf("[batchVerifyChildrenSafety] Failed to create key for child %s: %v", childHash.String(), err)
			safetyMap[hexHash] = false
			continue
		}

		batchRecords = append(batchRecords, aerospike.NewBatchRead(
			readPolicy,
			key,
			[]string{s.fieldUnminedSince, s.fieldBlockHeights},
		))
		hashToKey[hexHash] = key.String()
	}

	if len(batchRecords) == 0 {
		return
	}

	// Execute batch operation
	err := s.client.BatchOperate(batchPolicy, batchRecords)
	if err != nil {
		s.logger.Errorf("[processBatchOfChildren] Batch operation failed (affected %d child records): %v", len(batchRecords), err)
		prometheusUtxoBatchQueryError.Inc()
		// Mark all in this batch as unsafe on batch error
		for hexHash := range hashToKey {
			safetyMap[hexHash] = false
		}
		return
	}

	// Process results - use configured retention setting as safety window
	safetyWindow := s.blockHeightRetention

	// Build reverse map for O(1) lookup instead of O(n²) nested loop
	// This avoids scanning all batch records for each child hash
	keyToRecord := make(map[string]*aerospike.BatchRecord, len(batchRecords))
	for _, batchRec := range batchRecords {
		keyToRecord[batchRec.BatchRec().Key.String()] = batchRec.BatchRec()
	}

	// Track individual record errors in batch (avoid log flooding)
	var batchRecordErrorCount int
	var firstBatchRecordError error

	for hexHash, keyStr := range hashToKey {
		// O(1) map lookup instead of O(n) scan
		record := keyToRecord[keyStr]
		if record == nil {
			safetyMap[hexHash] = false
			continue
		}

		if record.Err != nil {
			// Check if this is a "key not found" error - child was already deleted
			// This can happen due to race conditions when processing chunks in parallel:
			// - Chunk 1 deletes child C
			// - Chunk 2 already loaded parent A and now queries child C
			// - Child C is gone, so we get KEY_NOT_FOUND_ERROR
			// In this case, the child is ALREADY deleted, so it's safe to consider it stable
			if aerospikeErr, ok := record.Err.(*aerospike.AerospikeError); ok {
				if aerospikeErr.ResultCode == types.KEY_NOT_FOUND_ERROR {
					// Idempotent race handling: Child already deleted by concurrent partition processing
					// This is safe - the child is gone
					safetyMap[hexHash] = true
					continue
				}
			}
			// Any other error → be conservative, don't delete parent
			// Track for batch-level reporting (avoid log flooding)
			if firstBatchRecordError == nil {
				firstBatchRecordError = record.Err
			}
			batchRecordErrorCount++
			safetyMap[hexHash] = false
			continue
		}

		if record.Record == nil || record.Record.Bins == nil {
			safetyMap[hexHash] = false
			continue
		}

		bins := record.Record.Bins

		// Check unmined status
		unminedSince, hasUnminedSince := bins[s.fieldUnminedSince]
		if hasUnminedSince && unminedSince != nil {
			// Child is unmined, not safe
			safetyMap[hexHash] = false
			continue
		}

		// Check block heights
		blockHeightsRaw, hasBlockHeights := bins[s.fieldBlockHeights]
		if !hasBlockHeights {
			// No block heights, treat as not safe
			safetyMap[hexHash] = false
			continue
		}

		blockHeightsList, ok := blockHeightsRaw.([]interface{})
		if !ok || len(blockHeightsList) == 0 {
			safetyMap[hexHash] = false
			continue
		}

		// Find maximum block height
		var maxChildBlockHeight uint32
		for _, heightRaw := range blockHeightsList {
			height, ok := heightRaw.(int)
			if ok && uint32(height) > maxChildBlockHeight {
				maxChildBlockHeight = uint32(height)
			}
		}

		if maxChildBlockHeight == 0 {
			safetyMap[hexHash] = false
			continue
		}

		// Check if child has been stable long enough
		if currentBlockHeight < maxChildBlockHeight+safetyWindow {
			safetyMap[hexHash] = false
		} else {
			safetyMap[hexHash] = true
		}
	}

	// Report individual record errors from this batch (avoid log flooding)
	if batchRecordErrorCount > 0 {
		s.logger.Warnf("[batchVerifyChildrenSafety] %d child record errors in batch (sample error: %v)", batchRecordErrorCount, firstBatchRecordError)
	}
}

// extractInputReference extracts only the previous TX reference from input bytes
// without deserializing the full Input object. This is 5-10x faster than Input.ReadFrom()
// because it skips parsing ScriptSig (which can be 0-10KB) and Sequence fields.
//
// Input wire format:
//
//	Bytes 0-31:   Previous TX ID (32 bytes)
//	Bytes 32-35:  Previous output index (4 bytes, little-endian uint32)
//	Bytes 36+:    ScriptSig length + ScriptSig + Sequence (not needed to find the inputs)
//
// Returns:
//   - prevTxID: Previous transaction ID (32 bytes)
//   - prevIndex: Previous output index
//   - error: If input bytes are malformed
func extractInputReference(inputBytes []byte) (prevTxID []byte, prevIndex uint32, err error) {
	if len(inputBytes) < 36 {
		return nil, 0, errors.NewProcessingError("input bytes too short: %d bytes (need 36)", len(inputBytes))
	}

	// Bytes 0-31: Previous TX ID
	prevTxID = inputBytes[0:32]

	// Bytes 32-35: Previous output index (little-endian)
	prevIndex = binary.LittleEndian.Uint32(inputBytes[32:36])

	return prevTxID, prevIndex, nil
}

func (s *Service) getTxInputsFromBins(ctx context.Context, blockHeight uint32, bins aerospike.BinMap, txHash *chainhash.Hash) ([]*bt.Input, error) {
	var inputs []*bt.Input

	external, ok := bins[s.fieldExternal].(bool)
	if ok && external {
		// OPTIMIZATION: Use streaming parser that only extracts input references (prevTxID + prevIndex),
		// skipping all scripts and outputs. This avoids downloading and deserializing the entire
		// transaction which can be megabytes, achieving ~90% bandwidth reduction for external txs.
		reader, err := s.external.GetIoReader(ctx, txHash.CloneBytes(), fileformat.FileTypeTx)
		if err != nil {
			if errors.Is(err, errors.ErrNotFound) {
				// Check if outputs exist (sometimes only outputs are stored)
				exists, err := s.external.Exists(ctx, txHash.CloneBytes(), fileformat.FileTypeOutputs)
				if err != nil {
					return nil, errors.NewProcessingError("error checking existence of outputs for external tx %s at height %d: %v", txHash.String(), blockHeight, err)
				}

				if exists {
					// Only outputs exist, no inputs needed for cleanup
					return nil, nil
				}

				// Idempotent: External file missing (cleaned by LocalDAH or previous run)
				// We can still proceed with record deletion - return empty inputs list
				s.logger.Debugf("external tx %s already deleted from blob store at height %d, proceeding to delete Aerospike record",
					txHash.String(), blockHeight)
				return []*bt.Input{}, nil
			}
			// Other errors should still be reported
			return nil, errors.NewProcessingError("error getting external tx %s at height %d: %v", txHash.String(), blockHeight, err)
		}
		defer reader.Close()

		inputs, err = txparse.ParseInputReferencesFromExtendedTx(reader)
		if err != nil {
			return nil, errors.NewProcessingError("failed to parse input references for external tx %s at height %d: %v", txHash.String(), blockHeight, err)
		}
	} else {
		// get the inputs from the record directly (internal transactions)
		inputsValue := bins[s.fieldInputs]
		if inputsValue == nil {
			// Inputs field might be nil for certain records (e.g., coinbase)
			return []*bt.Input{}, nil
		}

		inputInterfaces, ok := inputsValue.([]interface{})
		if !ok {
			// Log more helpful error with actual type
			return nil, errors.NewProcessingError("inputs field has unexpected type %T (expected []interface{}) at height %d",
				inputsValue, blockHeight)
		}

		inputs = make([]*bt.Input, len(inputInterfaces))

		// OPTIMIZATION: Use fast extraction instead of full Input deserialization
		// This skips parsing ScriptSig (can be 0-10KB) and Sequence fields
		// 5-10x faster than Input.ReadFrom() which parses the entire input
		for i, inputInterface := range inputInterfaces {
			inputBytes := inputInterface.([]byte)

			// Fast path: extract only PreviousTxID and Index (36 bytes)
			prevTxID, prevIndex, err := extractInputReference(inputBytes)
			if err != nil {
				return nil, errors.NewProcessingError("failed to extract input reference at height %d: %v", blockHeight, err)
			}

			// Create minimal Input object with only the fields needed to find the blob type
			prevHash, err := chainhash.NewHash(prevTxID)
			if err != nil {
				return nil, errors.NewProcessingError("invalid previous tx id at height %d: %v", blockHeight, err)
			}

			inputs[i] = &bt.Input{
				PreviousTxOutIndex: prevIndex,
				// UnlockingScript and SequenceNumber not needed to find the inputs - left as zero values
			}
			if err := inputs[i].PreviousTxIDAdd(prevHash); err != nil {
				return nil, errors.NewProcessingError("failed to add previous tx id at height %d: %v", blockHeight, err)
			}
		}
	}

	return inputs, nil
}

// flushCleanupBatches deletes the accumulated records, then the external blobs of the records
// whose delete was confirmed.
//
// This batch writes no replay markers to a surviving parent: a replay of a pruned transaction is
// refused when it is spent, from the height stored with the spend. Other parts of the cycle still
// write to records they keep: defensive mode unspends a conflicting transaction's inputs on its
// surviving parents before the delete (clearParentRefs), and an unmined record can have its
// deleteAtHeight cleared.
//
// A blob goes only after its own record's delete is confirmed, and every confirmed record's blob
// goes even when another delete in the batch failed. A record that is gone is never found again by
// the deleteAtHeight scan, so its blob would otherwise stay for good. With
// pruner_skipDeletions on, nothing is deleted: a blob deleted under a record that stays would
// leave a transaction that can never be read back.
func (s *Service) flushCleanupBatches(ctx context.Context, deletions []*aerospike.Key, externalFiles []*externalFileInfo) error {
	if s.settings.Pruner.SkipDeletions {
		return nil
	}

	confirmed, deleteErr := s.executeBatchDeletions(ctx, deletions)

	blobs := make([]*externalFileInfo, 0, len(externalFiles))

	for _, file := range externalFiles {
		if _, ok := confirmed[file.masterKey]; ok {
			blobs = append(blobs, file)
		}
	}

	if len(blobs) > 0 {
		if blobErr := s.executeBatchExternalFileDeletions(ctx, blobs); blobErr != nil && deleteErr == nil {
			return blobErr
		}
	}

	return deleteErr
}

// executeBatchDeletions removes the pruned records from Aerospike and returns the keys whose
// removal is confirmed: deleted, or already gone.
//
// IDEMPOTENCY: This operation is safely re-runnable:
// - Already-deleted records (KEY_NOT_FOUND) are counted as success
// - Multiple delete attempts on same record are harmless
// - Partial batch failures can be retried without side effects
//
// A record is confirmed only by its own answer: OK, or KEY_NOT_FOUND. That holds when the batch
// call itself returns an error too. A batch that times out on one node still carries the answers
// of the nodes that replied, and a record those nodes deleted is never found again by the
// deleteAtHeight scan, so dropping its confirmation would strand its blob. A record no node
// answered keeps the client's NO_RESPONSE code and is not confirmed. When the context ends before
// the batch is sent, nothing is confirmed.
func (s *Service) executeBatchDeletions(ctx context.Context, keys []*aerospike.Key) (map[*aerospike.Key]struct{}, error) {
	if len(keys) == 0 {
		return nil, nil
	}

	batchRecords := buildDeletionBatchRecords(keys, s.utxoSetTTL, s.removalCommitLevel)

	// Check context before expensive operation
	select {
	case <-ctx.Done():
		s.logger.Infof("Context cancelled, skipping deletion batch")
		return nil, ctx.Err()
	default:
	}

	batchErr := s.batchOperate(batchRecords)
	if batchErr != nil {
		s.logger.Errorf("Batch deletion failed for %d records: %v", len(keys), batchErr)
	}

	errorCount := 0

	confirmed := make(map[*aerospike.Key]struct{}, len(keys))

	for i, rec := range batchRecords {
		switch rec.BatchRec().ResultCode {
		case types.OK, types.KEY_NOT_FOUND_ERROR:
			// KEY_NOT_FOUND: already deleted by concurrent pruning or a previous run.
			confirmed[keys[i]] = struct{}{}
		default:
			if batchErr == nil {
				s.logger.Errorf("Deletion error for key %v: %v", rec.BatchRec().Key, rec.BatchRec().Err)
			}

			errorCount++
		}
	}

	if batchErr != nil {
		return confirmed, errors.NewStorageError("batch deletion failed", batchErr)
	}

	if errorCount > 0 {
		return confirmed, errors.NewStorageError("%d deletion operations failed", errorCount)
	}

	return confirmed, nil
}

// executeBatchExternalFileDeletions performs Phase 3: removes external blob files
// for transactions that have been deleted from Aerospike (the record deletes).
//
// IDEMPOTENCY: This operation is safely re-runnable:
// - Already-deleted files (ErrNotFound) are counted as success
// - Files deleted by LocalDAH cleanup are handled gracefully
// - Partial batch failures can be retried without side effects
//
// This runs after the record deletes but can run concurrently with other blocks.
func (s *Service) executeBatchExternalFileDeletions(ctx context.Context, files []*externalFileInfo) error {
	if len(files) == 0 {
		return nil
	}

	successCount := 0
	alreadyDeletedCount := 0
	errorCount := 0

	for _, fileInfo := range files {
		// Check context before each deletion
		select {
		case <-ctx.Done():
			s.logger.Infof("Context cancelled, stopping external file deletions")
			return ctx.Err()
		default:
		}

		// A repeated create can leave both types under one record. Once the record is
		// gone, neither blob has another cleanup path.
		otherType := fileformat.FileTypeTx
		if fileInfo.fileType == fileformat.FileTypeTx {
			otherType = fileformat.FileTypeOutputs
		}
		// Only the expected type is counted: the other is normally absent, and the file store
		// reports deleting an absent file as success. A record that really had both files (a
		// repeated create after trimming was turned on) is counted as one; an exact count would need
		// an existence check per record, another round trip on a remote store.
		for _, fileType := range []fileformat.FileType{fileInfo.fileType, otherType} {
			expected := fileType == fileInfo.fileType

			err := s.external.Del(ctx, fileInfo.txHash.CloneBytes(), fileType)

			switch {
			case err == nil:
				if expected {
					successCount++
				}
			case errors.Is(err, errors.ErrNotFound):
				// Idempotent: File already deleted by LocalDAH cleanup, concurrent pruning, or previous run
				// This operation is safely re-runnable - treat as success
				if expected {
					alreadyDeletedCount++
					s.logger.Debugf("External file for tx %s (type %s) already deleted", fileInfo.txHash.String(), fileType)
				}
			default:
				s.logger.Errorf("Failed to delete external file for tx %s (type %s): %v", fileInfo.txHash.String(), fileType, err)
				errorCount++
			}
		}
	}

	s.logger.Debugf("External file deletion batch - success: %d, already deleted: %d, errors: %d", successCount, alreadyDeletedCount, errorCount)

	// Update metric with successful deletions
	if successCount > 0 {
		prometheusUtxoExternalFilesDeleted.Add(float64(successCount))
	}

	if alreadyDeletedCount > 0 {
		prometheusUtxoExternalFilesDeletedSkipped.Add(float64(alreadyDeletedCount))
	}

	// Return error if any deletions failed
	if errorCount > 0 {
		return errors.NewStorageError("%d external file deletions failed", errorCount)
	}

	return nil
}
