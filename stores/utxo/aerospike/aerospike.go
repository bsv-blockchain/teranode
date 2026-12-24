// Package aerospike provides an Aerospike-based implementation of the UTXO store interface.
// It offers high performance, distributed storage capabilities with support for large-scale
// UTXO sets and complex operations like freezing, reassignment, and batch processing.
//
// # Architecture
//
// The implementation uses a combination of Aerospike Key-Value store and Lua scripts
// for atomic operations. Transactions are stored with the following structure:
//   - Main Record: Contains transaction metadata and up to utxostore_utxoBatchSize UTXOs (default 128)
//   - Pagination Records: Additional records for transactions with more outputs than utxostore_utxoBatchSize (default 128)
//   - External Storage: Optional blob storage for large transactions
//
// # Features
//
//   - Efficient UTXO lifecycle management (create, spend, unspend)
//   - Support for batched operations with LUA scripting
//   - Automatic cleanup of spent UTXOs through DAH
//   - Alert system integration for freezing/unfreezing UTXOs
//   - Metrics tracking via Prometheus
//   - Support for large transactions through external blob storage
//
// # Usage
//
//	store, err := aerospike.New(ctx, logger, settings, &url.URL{
//	    Scheme: "aerospike",
//	    Host:   "localhost:3000",
//	    Path:   "/test/utxos",
//	    RawQuery: "expiration=3600&set=txmeta",
//	})
//
// # Database Structure
//
// Normal Transaction:
//   - inputs: Transaction input data
//   - outputs: Transaction output data
//   - utxos: List of UTXO hashes
//   - totalUtxos: Total number of UTXOs
//   - spentUtxos: Number of spent UTXOs
//   - blockIDs: Block references
//   - isCoinbase: Coinbase flag
//   - spendingHeight: Coinbase maturity height
//   - frozen: Frozen status
//
// Large Transaction with External Storage:
//   - Same as normal but with external=true
//   - Transaction data stored in blob storage
//   - Multiple records when outputs exceed utxostore_utxoBatchSize
//
// # Thread Safety
//
// The implementation is fully thread-safe and supports concurrent access through:
//   - Atomic operations via Lua scripts
//   - Batched operations for better performance
//   - Lock-free reads with optimistic concurrency
package aerospike

import (
	"context"
	"fmt"
	"log"
	"math"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	asl "github.com/bsv-blockchain/aerospike-client-go/v8/logger"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-batcher/v2"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	safeconversion "github.com/bsv-blockchain/go-safe-conversion"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/aerospike/pruner"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/batchermetrics"
	"github.com/bsv-blockchain/teranode/util/tracing"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
)

// Ensure Store implements the utxo.Store interface
var _ utxo.Store = (*Store)(nil)

const MaxTxSizeInStoreInBytes = 32 * 1024

var (
	binNames = []fields.FieldName{
		fields.Locked,
		fields.Fee,
		fields.SizeInBytes,
		fields.LockTime,
		fields.Utxos,
		fields.TxInpoints,
		fields.BlockIDs,
		fields.UtxoSpendableIn,
		fields.Conflicting,
	}
)

type batcherIfc[T any] interface {
	Put(item *T, payloadSize ...int)
	PutCtx(ctx context.Context, item *T, payloadSize ...int)
	// PutBatch / PutBatchCtx enqueue a whole group of items in a single channel
	// send instead of one send per item. Used by producers that already have all
	// their items ready together (e.g. all inputs of one tx in Spend, all hashes
	// in SetLocked). Batch size is always honoured — a group larger than the
	// configured size is split into full-size batches, never one oversized batch.
	PutBatch(items []*T, payloadSize ...int)
	PutBatchCtx(ctx context.Context, items []*T, payloadSize ...int)
	Trigger()
	SetDrainMode(enabled bool)
	SetTickInterval(d time.Duration)
	// Close signals the batcher to drain any queued items, dispatch them via
	// the configured callback, and shut down its worker goroutines. Must not
	// be called concurrently with Put / PutCtx.
	Close()
}

// shutdownPanicText is the runtime's message when a send targets a closed
// channel. That is how go-batcher v2 surfaces Put-after-Close; see
// batcher.Batcher.Close, which documents that Put must not be called after it.
const shutdownPanicText = "send on closed channel"

// recoverBatcherShutdown turns the send-on-closed-channel panic into a returned
// error and re-panics everything else. Store.Close closes the batchers during
// graceful shutdown while external callers (block validation, assembly, …) may
// still be enqueuing; that race must abort the operation rather than crash the
// process. Any other panic — a nil batcher, a future go-batcher failure mode — is
// a genuine bug and must not be relabelled as an orderly shutdown.
//
// Matching is on the rendered text, not the concrete type: the runtime panics
// with a runtime.plainError, so a type switch would pass in tests that fake the
// panic with a string and miss in production. Rendering also has to happen before
// the value reaches errors.New, which consumes a trailing error argument as the
// wrapped error instead of formatting it — orphaning the %v verb and mislabelling
// the result as wrapping an UNKNOWN (0).
//
// ERR_SERVICE_UNAVAILABLE is deliberate — it keeps this inside
// errors.IsTransientLocalError so a shutdown is not reported to peers as an
// invalid block. Do not align with handleSpendPanic's ERR_UNKNOWN.
func recoverBatcherShutdown(r any, who string, err *error) {
	text := fmt.Sprint(r)

	if !strings.Contains(text, shutdownPanicText) {
		panic(r)
	}

	*err = errors.NewServiceUnavailableError("[%s] aerospike batcher unavailable (store shutting down): %v", who, text)
}

// safeBatcherPutCtx enqueues item into b, converting a Put-after-Close panic into
// a returned error. who labels the call site.
func safeBatcherPutCtx[T any](b batcherIfc[T], ctx context.Context, item *T, who string) (err error) {
	defer func() {
		if r := recover(); r != nil {
			recoverBatcherShutdown(r, who, &err)
		}
	}()

	b.PutCtx(ctx, item)

	return nil
}

// safeBatcherPut is the Put (no-context) counterpart of safeBatcherPutCtx.
func safeBatcherPut[T any](b batcherIfc[T], item *T, who string) (err error) {
	defer func() {
		if r := recover(); r != nil {
			recoverBatcherShutdown(r, who, &err)
		}
	}()

	b.Put(item)

	return nil
}

// safeBatcherPutBatchCtx is the PutBatchCtx counterpart. PutBatch* enqueues the
// whole group in a single channel send, so a rejected send rejects every item:
// callers must complete all of them, or the shared group.Wait parks for its full
// timeout and then reports a misleading timeout instead of the shutdown.
func safeBatcherPutBatchCtx[T any](b batcherIfc[T], ctx context.Context, items []*T, who string) (err error) {
	defer func() {
		if r := recover(); r != nil {
			recoverBatcherShutdown(r, who, &err)
		}
	}()

	b.PutBatchCtx(ctx, items)

	return nil
}

// Store implements the UTXO store interface using Aerospike.
// It is thread-safe for concurrent access.
type Store struct {
	utxo.LanePositions
	creatingConflictEvictor func([]chainhash.Hash)

	// laneSlotWrites is whether the server records a spend's lane position in the parent's slot,
	// which the start-up probe checks with lane positions on. Below lanes it only decides how spends
	// are counted, as a spend carries its position either way; at lanes the store does not open
	// without it, on any node (requireLaneSlotsOnEveryNode).
	laneSlotWrites atomic.Bool

	// lanesDAHProven is whether the server set a delete height on a fully spent unmined record when
	// the spend carried lanesDAH, which the same start-up probe checks at
	// utxostore_laneMigration lanes, on every node. It only decides what the probe logs.
	lanesDAHProven atomic.Bool

	// laneParentReplies is whether the server reports the spent record's own lane position in a
	// spend reply, which the same start-up probe checks. Below lanes it only decides how a spend
	// without one is counted (countLaneParentPositions); at lanes the store does not open without it.
	laneParentReplies atomic.Bool

	// laneSlotReplies is whether the server reports, in the reply to a repeated spend by the same
	// spender, the position the slot holds, which the same start-up probe checks. Without it two
	// validators racing on one transaction cannot converge on one position (utxo.AdoptedLanePosition),
	// so at lanes the store does not open without it.
	laneSlotReplies atomic.Bool

	// conflictWALScans counts this store's WAL reads that scanned the set, as the process-wide
	// metric does for every store.
	conflictWALScans atomic.Int64

	ctx                 context.Context // store the global context for things that run in the background
	url                 *url.URL
	client              *uaerospike.Client
	namespace           string
	setName             string
	logger              ulogger.Logger
	settings            *settings.Settings
	batchID             atomic.Uint64
	storeBatcher        batcherIfc[BatchStoreItem]
	getBatcher          batcherIfc[batchGetItem]
	spendBatcher        batcherIfc[batchSpend]
	spendCircuitBreaker *circuitBreaker
	outpointBatcher     batcherIfc[batchOutpoint]
	incrementBatcher    batcherIfc[batchIncrement]
	setDAHBatcher       batcherIfc[batchDAH]

	lockedBatcher   batcherIfc[batchLocked]
	finalizeBatcher batcherIfc[batchFinalize]
	externalStore   blob.Store
	// trimOutputBoundForTest, when set, replaces the reader bound TrimExternalTx and the trim at
	// create check kept output indexes against (trimOutputBound).
	trimOutputBoundForTest uint64
	// trimInputLimitForTest, when set, replaces the input count above which nothing is trimmed
	// (trimInputLimit).
	trimInputLimitForTest int
	utxoBatchSize         int

	// externalTxCache caches whatever GetTxFromExternalStore returned for a txid:
	// the full externally-stored transaction when a .tx blob exists, otherwise the
	// UTXO-set reconstruction built from the .outputs blob, which has no inputs and
	// nil entries at every index that was not a live UTXO at snapshot time. Both
	// shapes are cached under the same key because both are the answer to the same
	// question — "the transaction as this store has it" — and consumers separate
	// them with meta.Data.TxIsSerializable, not by which cache they read.
	externalTxCache *util.ExpiringConcurrentCache[chainhash.Hash, *bt.Tx]

	// externalOutputsCache caches the outpoint lookups' form of an external parent
	// (externalParentOutputs): its outputs as a pointer-free table and script slab,
	// keyed by txid and era, because the same parent read for each era keeps
	// different outputs. It is separate from externalTxCache, whose value is the
	// whole transaction. It is bounded by the bytes it holds
	// (utxostore_externalOutputsCacheMaxBytes), not by entry count: 1,024 entries of
	// 238 KB parents were too few for a block spending 2,125 of them, and 1,024 of
	// 5 MB parents would be 5 GB.
	externalOutputsCache *util.ExpiringConcurrentCache[outpointsCacheKey, *externalOutputs]

	// externalIndexCache caches the output index of 2.0 external files (outputIndex), so a
	// lookup of one output reads the trailer and footer of a parent once a minute rather than
	// once per batch. An index is about 0.2% of its file: 11 KB for a parent of 182,701 outputs.
	externalIndexCache *util.ExpiringConcurrentCache[externalIndexKey, *outputIndex]

	externalStoreSem chan struct{} // Semaphore to limit concurrent external storage operations
	indexMutex       sync.Mutex    // Mutex for index creation operations
	indexOnce        sync.Once     // Ensures index creation/wait is only done once per process
	spendLuaPackages []string      // Pre-initialized array of Lua package names for spend operations

	// useNativeTeranodeOps caches whether the store should issue mod-teranode
	// invocations through the native operate-path (TeranodeModifyOp, wire op
	// type 200) rather than the legacy UDF path. Both the Aerospike setting
	// and a server-capability probe (see detectNativeTeranodeOpSupport) must
	// agree; otherwise calls fall back to UDF transparently. Atomic because a
	// runtime PARAMETER_ERROR demotes it back to false while batch goroutines
	// read it concurrently (see demoteNativeOnUnsupported in native_op.go).
	useNativeTeranodeOps atomic.Bool
	// nativeReplayProtection records whether the native dispatcher proved the
	// replay-protection semantics (probeNativeReplayProtection). When false the
	// sub-ops that carry them stay on the UDF path; see useNativeForSubOp.
	nativeReplayProtection atomic.Bool
	// nativeOutpointOnly records whether the native dispatcher proved it honours an outpoint-only
	// spend item (probeNativeOutpointOnly). When false those spends run on the UDF path; see
	// createBatchRecords.
	nativeOutpointOnly atomic.Bool
	// outpointOnly records whether the server proved it skips the utxo hash for an outpoint-only
	// spend and its undo on the UDF route (probeOutpointOnly). OutpointOnlySpendReady reports it.
	outpointOnly atomic.Bool

	// useNativeMarkLongestChain is whether the server also serves native sub-op 14, markLongestChain,
	// which MarkTransactionsOnLongestChain uses in place of its expression write. Set by its own
	// start-up probe (detectNativeMarkLongestChainSupport) and cleared on a runtime PARAMETER_ERROR
	// from that sub-op only, so an older server keeps every other native op.
	useNativeMarkLongestChain atomic.Bool

	// conflictingIndexState is whether this process trusts the conflicting index
	// (conflictingIndexUnchecked/Usable/Unusable); see conflicting_index.go.
	// conflictingIndexCancel and conflictingIndexDone stop and await the
	// background self-test that sets it.
	conflictingIndexState  atomic.Int32
	conflictingIndexCancel context.CancelFunc
	conflictingIndexDone   chan struct{}
	// conflictingIndexProbeMisses counts probes in a row the index failed;
	// only the self-test goroutine touches it.
	conflictingIndexProbeMisses int

	// utxo.BlockStateFields supplies the chain-tip height and median block time
	// as one atomic snapshot, and with them the Store interface's six
	// block-state methods. SetBlockHeight and SetBlockState are declared below
	// so this store can also mirror the height into its external blob store.
	utxo.BlockStateFields

	// nativeOpBatchWritePolicy is the shared BatchWritePolicy used by every
	// NewBatchWrite the native-op path constructs in teranodeBatchRecord.
	// Allocated once in initNativeTeranodeOps; the Aerospike client only
	// reads from it during BatchOperate, so concurrent reads from many
	// goroutines are safe. Sharing one policy instead of allocating a
	// fresh one per batch record reverses the per-record alloc the
	// original PR-828 implementation introduced.
	nativeOpBatchWritePolicy *aerospike.BatchWritePolicy

	// batchKeysPool is a per-Store sync.Pool of *[]*aerospike.Key slices reused
	// across SetMinedMulti calls. Per-Store scoping ensures the Key's intrinsic
	// namespace/setName never crosses Store instances.
	batchKeysPool sync.Pool

	// nativeProbes is a test-only override for the start-up probes initNativeTeranodeOps runs; nil
	// means the store's own.
	nativeProbes *nativeSupportProbes

	// batchOperateFn is a test-only override for s.client.BatchOperate; nil means use the real client.
	batchOperateFn func(*aerospike.BatchPolicy, []aerospike.BatchRecordIfc) aerospike.Error

	// shedWriteFn is a test-only wrapper around each write of a shed rollback to the backend; nil
	// means the write runs as it is.
	shedWriteFn func(step string, write func() aerospike.Error) aerospike.Error

	// rollbackBeforeProbe is a test-only hook that rollbackPartialSpends runs right before its
	// spender-existence probe; nil outside tests. A test uses it to prune the spender in that gap.
	rollbackBeforeProbe func()

	// lockPutFn is a test-only override for the creation lock's s.client.PutBins; nil means use the real client.
	lockPutFn func(*aerospike.WritePolicy, *aerospike.Key, ...*aerospike.Bin) aerospike.Error

	// lockDeleteFn is a test-only override for the creation lock's s.client.Delete; nil means use the real client.
	lockDeleteFn func(*aerospike.WritePolicy, *aerospike.Key) (bool, aerospike.Error)

	// stuckFlagOperateFn is a test-only override for the stuck-flag clear's s.client.Operate; nil means
	// use the real client.
	stuckFlagOperateFn func(*aerospike.WritePolicy, *aerospike.Key, ...*aerospike.Operation) (*aerospike.Record, aerospike.Error)

	// stuckFlagRecheckFn is a test-only override for the stuck-flag clear's master recheck read
	// (s.client.Get); nil means use the real client.
	stuckFlagRecheckFn func(*aerospike.BasePolicy, *aerospike.Key, ...string) (*aerospike.Record, aerospike.Error)

	// masterReadFn is a test-only override for s.client.Get on the master reads that find the lane
	// position for the pages (finalize and duplicate-create recovery); nil means use the real client.
	masterReadFn func(*aerospike.BasePolicy, *aerospike.Key, ...string) (*aerospike.Record, aerospike.Error)

	// batcherWait bounds how long a submitter waits for a batcher to deliver a
	// result before giving up, so a wedged dispatch fn can never park a caller
	// for the life of the process. Computed once from the batch policy.
	batcherWait time.Duration
}

// SetCreatingConflictEvictor registers publication of txmeta DELETEs for records
// demoted by create-first recovery. Set this before the store serves requests.
func (s *Store) SetCreatingConflictEvictor(evict func([]chainhash.Hash)) {
	s.creatingConflictEvictor = evict
}

// CreatingConflictEvictor returns the callback installed by the store owner.
func (s *Store) CreatingConflictEvictor() func([]chainhash.Hash) {
	return s.creatingConflictEvictor
}

// batchOperate runs a batch through the underlying Aerospike client, honouring
// the test-only batchOperateFn override when set. Centralising the call lets
// unit tests drive the dispatch functions' panic/error/result paths without a
// live Aerospike instance.
func (s *Store) batchOperate(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
	if s.batchOperateFn != nil {
		return s.batchOperateFn(policy, records)
	}

	return s.client.BatchOperate(policy, records)
}

// batchOperateWithin runs a batch write that must not start after the deadline of ctx. A ctx with
// no deadline is the plain batchOperate. See uaerospike.Client.BatchOperateBefore.
//
// The first result reports whether the outcome is an answer of the backend. It is false when the
// context of the caller had ended, or when its deadline left no time for the write or for the
// repeat of an overloaded one. The error is then the refusal of this side.
func (s *Store) batchOperateWithin(ctx context.Context, policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) (bool, error) {
	if err := boundConflictBatchPolicy(ctx, policy); err != nil {
		return false, err
	}

	if deadline, bounded := ctx.Deadline(); bounded && s.batchOperateFn == nil {
		return s.client.BatchOperateBefore(deadline, policy, records)
	}

	return true, s.batchOperate(policy, records)
}

// batchOperateInChunks is batchOperate in batches of at most maxBatchKeys.
func (s *Store) batchOperateInChunks(records []aerospike.BatchRecordIfc) error {
	for start := 0; start < len(records); start += maxBatchKeys {
		if err := s.batchOperate(util.GetAerospikeBatchPolicy(s.settings), records[start:min(start+maxBatchKeys, len(records))]); err != nil {
			return err
		}
	}

	return nil
}

// resolveBatcherMaxConcurrent returns the effective per-batcher concurrency cap.
// A per-batcher override > 0 takes precedence; otherwise the shared
// BatcherMaxConcurrent is used. A non-positive perBatcher value is treated as
// "unset" so the shared knob still governs (and the caller's `> 0` guard keeps
// the "both 0 = leave uncapped" path byte-identical to the pre-split behaviour).
func resolveBatcherMaxConcurrent(perBatcher, shared int) int {
	if perBatcher > 0 {
		return perBatcher
	}

	return shared
}

// New creates a new Aerospike-based UTXO store.
// The URL format is: aerospike://host:port/namespace?set=setname&
// URL parameters:
//   - set: Aerospike set name (default: txmeta)
//   - or blob storage of large transactions
func New(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, aerospikeURL *url.URL) (*Store, error) {
	InitPrometheusMetrics()

	if tSettings.UtxoStore.ExternalOutputsCacheMaxBytes < 0 {
		return nil, errors.NewInvalidArgumentError("utxostore_externalOutputsCacheMaxBytes must be 0 (no byte bound) or more, got %d", tSettings.UtxoStore.ExternalOutputsCacheMaxBytes)
	}

	// Expression spends (useExpressionSpend) record no spender lane position in the parent's slot,
	// which lanes needs, so a store that would send them does not open there.
	if tSettings.UtxoStore.LaneMigration.StopsMinedWrites() && tSettings.Aerospike.EnableSpendFilterExpressions && tSettings.UtxoStore.UtxoBatchSize == 1 {
		return nil, errors.NewConfigurationError("utxostore_laneMigration=lanes cannot run with aerospike_enable_spend_filter_expressions on and utxostore_utxoBatchSize 1: those spends record no lane position. Turn aerospike_enable_spend_filter_expressions off")
	}

	if tSettings.Aerospike.Debug {
		asl.Logger.SetLevel(asl.DEBUG)
	}

	namespace, setName, err := namespaceAndSet(aerospikeURL)
	if err != nil {
		return nil, err
	}

	client, err := util.GetAerospikeClient(logger, aerospikeURL, tSettings)
	if err != nil {
		return nil, err
	}

	// Set once: every New used to rewrite it while other stores' batchers read it.
	placeholderKeyOnce.Do(func() {
		placeholderKey, err = aerospike.NewKey(namespace, "placeholderKey", "placeHolderKey")
	})
	if err != nil {
		log.Fatal("Failed to init placeholder key")
	}

	externalStore, err := openExternalStore(logger, aerospikeURL, tSettings)
	if err != nil {
		return nil, err
	}

	// It's very dangerous to change this number after a node has been running for a while
	// Do not change this value after starting, it is used to calculate the offset for the output
	utxoBatchSize := tSettings.UtxoStore.UtxoBatchSize
	if utxoBatchSize < 1 || utxoBatchSize > math.MaxUint32 {
		return nil, errors.NewInvalidArgumentError("utxoBatchSize must be between 1 and %d", math.MaxUint32)
	}

	// the external tx cache is used to cache externally stored transactions for a short time after being read from
	// the store. Transactions with lots of outputs, being spent at the same time, benefit greatly from this cache,
	// since external cache takes care of concurrent reads to the same transaction.
	//
	// Two separate instances, never shared: the full transaction and the outpoint
	// lookups' outputs are different shapes for the same txid. See the field
	// comments on Store.
	var (
		externalTxCache      *util.ExpiringConcurrentCache[chainhash.Hash, *bt.Tx]
		externalOutputsCache *util.ExpiringConcurrentCache[outpointsCacheKey, *externalOutputs]
	)

	// Bounded: external storage is the path taken by the largest transactions. The
	// full-transaction cache is bounded by entry count, the outputs cache by bytes.
	// An eviction costs a refetch, not correctness.
	if tSettings.UtxoStore.UseExternalTxCache {
		maxItems := tSettings.UtxoStore.ExternalTxCacheMaxItems
		externalTxCache = util.NewExpiringConcurrentCacheWithMaxSize[chainhash.Hash, *bt.Tx](10*time.Second, maxItems)
		externalOutputsCache = util.NewExpiringConcurrentCacheWithMaxWeight[outpointsCacheKey, *externalOutputs](10*time.Second,
			tSettings.UtxoStore.ExternalOutputsCacheMaxBytes, (*externalOutputs).heldBytes)
	}

	externalIndexCache := util.NewExpiringConcurrentCacheWithMaxWeight[externalIndexKey, *outputIndex](externalIndexCacheTTL,
		externalIndexCacheMaxBytes, (*outputIndex).heldBytes)

	// Initialize external store semaphore if concurrency limit is set
	var externalStoreSem chan struct{}
	if tSettings.UtxoStore.ExternalStoreConcurrency > 0 {
		externalStoreSem = make(chan struct{}, tSettings.UtxoStore.ExternalStoreConcurrency)
	}

	s := &Store{
		ctx:       ctx,
		url:       aerospikeURL,
		client:    client,
		namespace: namespace,
		setName:   setName,
		logger:    logger,

		settings:             tSettings,
		externalStore:        externalStore,
		utxoBatchSize:        utxoBatchSize,
		externalTxCache:      externalTxCache,
		externalOutputsCache: externalOutputsCache,
		externalIndexCache:   externalIndexCache,
		externalStoreSem:     externalStoreSem,
		batcherWait:          batcherWaitTimeout(tSettings),
	}

	s.NameLaneBurns(laneStoreName)
	s.NameLaneReturns(laneStoreName)

	// Initialize spendLuaPackages array with configurable count
	if s.settings.Aerospike.SeparateSpendUDFModuleCount > 0 {
		s.spendLuaPackages = make([]string, s.settings.Aerospike.SeparateSpendUDFModuleCount)
		for i := 0; i < s.settings.Aerospike.SeparateSpendUDFModuleCount; i++ {
			s.spendLuaPackages[i] = LuaPackage + "_" + fmt.Sprintf("%d", i)
		}
	}

	// Decide once whether to use the native operate-path for mod-teranode
	// invocations. Falls back to UDF transparently if the setting is off
	// or the cluster doesn't support the new opcode. See native_op.go.
	s.initNativeTeranodeOps(ctx)

	// Record utxostore_utxoBatchSize in the namespace on first open and
	// refuse any later open that disagrees - the value is part of every
	// coin's stored address. See layout_marker.go.
	if err := s.enforceLayoutMarker(ctx); err != nil {
		return nil, err
	}

	// Ensure index creation/wait is only done once per process
	if pruner.IndexName != "" {
		s.indexOnce.Do(func() {
			if s.client != nil && s.client.Client != nil {
				exists, err := s.indexExists(pruner.IndexName)
				if err != nil {
					s.logger.Errorf("Failed to check index existence: %v", err)
					return
				}

				if !exists {
					// Only one process should try to create the index
					err := s.CreateIndexIfNotExists(ctx, pruner.IndexName, fields.DeleteAtHeight.String(), aerospike.NUMERIC)
					if err != nil {
						s.logger.Errorf("Failed to create index: %v", err)
					}
				}

				unminedSinceIndexName := "unminedSinceIndex"

				exists, err = s.indexExists(unminedSinceIndexName)
				if err != nil {
					s.logger.Errorf("Failed to check unminedSinceIndex existence: %v", err)
					return
				}

				if !exists {
					// Only one process should try to create the index
					err := s.CreateIndexIfNotExists(ctx, unminedSinceIndexName, fields.UnminedSince.String(), aerospike.NUMERIC)
					if err != nil {
						s.logger.Errorf("Failed to create unminedSinceIndex: %v", err)
					}
				}

				// Required by ProcessExpiredPreservations' range query over PreserveUntil (pruner Phase 1b).
				preserveUntilIndexName := "preserveUntilIndex"

				exists, err = s.indexExists(preserveUntilIndexName)
				if err != nil {
					s.logger.Errorf("Failed to check preserveUntilIndex existence: %v", err)
					return
				}

				if !exists {
					// Only one process should try to create the index
					err := s.CreateIndexIfNotExists(ctx, preserveUntilIndexName, fields.PreserveUntil.String(), aerospike.NUMERIC)
					if err != nil {
						s.logger.Errorf("Failed to create preserveUntilIndex: %v", err)
					}
				}

				// Read by ConflictingTxHashes. Without it (no right to create
				// indexes, or a failed create) block validation stays on its
				// per-transaction fallback, which is correct but slow.
				exists, err = s.indexExists(conflictingIndexName)
				if err != nil {
					s.logger.Errorf("Failed to check %s existence: %v", conflictingIndexName, err)
					return
				}

				if !exists {
					if err := s.createExpressionIndexIfNotExists(conflictingIndexName, conflictingIndexExpression()); err != nil {
						s.logger.Warnf("Failed to create %s (expression indexes need Aerospike 8.1, the minimum Teranode supports); block validation will read every transaction of an already-validated subtree: %v", conflictingIndexName, err)
					}
				}
			}
		})
	}

	// Read by PendingConflictIntents at Block Assembly startup. Not gated on the pruner index:
	// without it that read walks the whole namespace.
	s.ensureConflictWALIndex()

	storeBatchSize := tSettings.UtxoStore.StoreBatcherSize
	storeBatchDuration, deprecatedDuration := storeBatcherDuration(tSettings)
	if deprecatedDuration {
		logger.Warnf("[Aerospike] aerospike_storeBatcherDuration is deprecated, use utxostore_storeBatcherDurationMillis; using %s", storeBatchDuration)
	}

	batcherMaxConcurrent := tSettings.UtxoStore.BatcherMaxConcurrent
	batcherBackground := tSettings.BatcherBackground

	otelTracer := tracing.Tracer("aerospike").OTelTracer()
	batcherOpts := func(name string) []batcher.Option {
		return []batcher.Option{
			batcher.WithName(name),
			batcher.WithLogger(logger),
			batcher.WithMetrics(batchermetrics.Provider()),
			batcher.WithTracer(otelTracer),
		}
	}

	storeBatcherInst := batcher.NewWithPool(storeBatchSize, storeBatchDuration, s.sendStoreBatch, batcherBackground, append(batcherOpts("aerospike_store"), batcher.WithGreedyAccumulate(tSettings.UtxoStore.StoreBatcherGreedyAccumulate))...)
	if batcherMaxConcurrent > 0 {
		storeBatcherInst.SetMaxConcurrent(batcherMaxConcurrent)
	}
	s.storeBatcher = storeBatcherInst

	getBatchSize := s.settings.UtxoStore.GetBatcherSize
	getBatchDurationStr := s.settings.UtxoStore.GetBatcherDurationMillis
	getBatchDuration := time.Duration(getBatchDurationStr) * time.Millisecond
	getBatcherInst := batcher.NewWithPool(getBatchSize, getBatchDuration, s.sendGetBatch, batcherBackground, append(batcherOpts("aerospike_get"), batcher.WithGreedyAccumulate(tSettings.UtxoStore.GetBatcherGreedyAccumulate))...)
	if batcherMaxConcurrent > 0 {
		getBatcherInst.SetMaxConcurrent(batcherMaxConcurrent)
	}
	s.getBatcher = getBatcherInst

	// Make sure the udf lua scripts are installed in the cluster
	// update the version of the lua script when a new version is launched, do not re-use the old one
	if err = registerLuaIfNecessary(logger, client, LuaPackage, teranodeLUA); err != nil {
		return nil, errors.NewStorageError("Failed to register udfLUA", err)
	}

	// register separate lua scripts for spending utxos in batches
	if s.settings.Aerospike.SeparateSpendUDFModuleCount > 0 {
		for _, packageName := range s.spendLuaPackages {
			if err = registerLuaIfNecessary(logger, client, packageName, teranodeLUA); err != nil {
				return nil, errors.NewStorageError("Failed to register udfLUA for spend batcher", err)
			}
		}
	}

	// Make sure the udf lua scripts are installed in the cluster
	// update the version of the lua script when a new version is launched, do not re-use the old one
	if err = registerLuaIfNecessary(logger, client, LuaPackageMined, teranodeLUA); err != nil {
		return nil, errors.NewStorageError("Failed to register udfLUA mined", err)
	}

	// Spend by outpoint below the checkpoint only on a server that proves it skips the utxo hash
	// for those spends and their undos, on the UDF registered above. Any other server keeps
	// today's validation.
	s.outpointOnly.Store(s.probeOutpointOnly(ctx))
	s.publishNativeRouting()

	// With lane positions on, check that the server records a spender's lane position in the
	// parent's slot, on the route spends take; with them off it does not run. At shadow it probes
	// one server and only decides how spends are counted. At lanes every node must pass, or the
	// store does not open, and it also logs whether each honours lanesDAH.
	switch {
	case tSettings.UtxoStore.LaneMigration.StopsMinedWrites():
		if err = s.requireLaneSlotsOnEveryNode(ctx); err != nil {
			// Closed in full even when ctx has ended: Close evicts the client every store on the host
			// shares, and a later open could otherwise pick it up first.
			_ = s.Close(context.WithoutCancel(ctx))

			return nil, err
		}
	case s.laneShadow():
		s.laneSlotWrites.Store(s.probeLaneSlotWrites(ctx))
	}

	spendBatchSize := s.settings.UtxoStore.SpendBatcherSize
	spendBatchDurationStr := s.settings.UtxoStore.SpendBatcherDurationMillis
	spendBatchDuration := time.Duration(spendBatchDurationStr) * time.Millisecond
	spendBatcherInst := batcher.NewWithPool(spendBatchSize, spendBatchDuration, s.sendSpendBatchLua, batcherBackground, append(batcherOpts("aerospike_spend"), batcher.WithGreedyAccumulate(tSettings.UtxoStore.SpendBatcherGreedyAccumulate))...)
	if batcherMaxConcurrent > 0 {
		spendBatcherInst.SetMaxConcurrent(batcherMaxConcurrent)
	}
	s.spendBatcher = spendBatcherInst

	if failureThreshold := tSettings.UtxoStore.SpendCircuitBreakerFailureCount; failureThreshold > 0 {
		s.spendCircuitBreaker = newCircuitBreaker(
			failureThreshold,
			tSettings.UtxoStore.SpendCircuitBreakerHalfOpenMax,
			tSettings.UtxoStore.SpendCircuitBreakerCooldown,
		)
	}

	outpointBatchSize := s.settings.UtxoStore.OutpointBatcherSize
	outpointBatchDurationStr := s.settings.UtxoStore.OutpointBatcherDurationMillis
	outpointBatchDuration := time.Duration(outpointBatchDurationStr) * time.Millisecond
	outpointBatcherInst := batcher.NewWithPool(outpointBatchSize, outpointBatchDuration, s.sendOutpointBatch, batcherBackground, append(batcherOpts("aerospike_outpoint"), batcher.WithGreedyAccumulate(tSettings.UtxoStore.OutpointBatcherGreedyAccumulate))...)
	if mc := resolveBatcherMaxConcurrent(tSettings.UtxoStore.OutpointBatcherMaxConcurrent, batcherMaxConcurrent); mc > 0 {
		outpointBatcherInst.SetMaxConcurrent(mc)
	}
	s.outpointBatcher = outpointBatcherInst

	incrementBatchSize := tSettings.UtxoStore.IncrementBatcherSize
	incrementBatchDurationStr := tSettings.UtxoStore.IncrementBatcherDurationMillis
	incrementBatchDuration := time.Duration(incrementBatchDurationStr) * time.Millisecond
	incrementBatcherInst := batcher.NewWithPool(incrementBatchSize, incrementBatchDuration, s.sendIncrementBatch, batcherBackground, batcherOpts("aerospike_increment")...)
	if batcherMaxConcurrent > 0 {
		incrementBatcherInst.SetMaxConcurrent(batcherMaxConcurrent)
	}
	s.incrementBatcher = incrementBatcherInst

	setDAHBatchSize := tSettings.UtxoStore.SetDAHBatcherSize
	setDAHBatchDurationStr := tSettings.UtxoStore.SetDAHBatcherDurationMillis
	setDAHBatchDuration := time.Duration(setDAHBatchDurationStr) * time.Millisecond
	setDAHBatcherInst := batcher.NewWithPool(setDAHBatchSize, setDAHBatchDuration, s.sendSetDAHBatch, batcherBackground, batcherOpts("aerospike_set_dah")...)
	if batcherMaxConcurrent > 0 {
		setDAHBatcherInst.SetMaxConcurrent(batcherMaxConcurrent)
	}
	s.setDAHBatcher = setDAHBatcherInst

	lockedBatcherSize := tSettings.UtxoStore.LockedBatcherSize
	lockedBatchDurationStr := tSettings.UtxoStore.LockedBatcherDurationMillis
	lockedBatchDuration := time.Duration(lockedBatchDurationStr) * time.Millisecond
	lockedBatcherInst := batcher.NewWithPool(lockedBatcherSize, lockedBatchDuration, s.setLockedBatch, batcherBackground, append(batcherOpts("aerospike_locked"), batcher.WithGreedyAccumulate(tSettings.UtxoStore.LockedBatcherGreedyAccumulate))...)
	if batcherMaxConcurrent > 0 {
		lockedBatcherInst.SetMaxConcurrent(batcherMaxConcurrent)
	}
	s.lockedBatcher = lockedBatcherInst

	// finalizeBatcher clears the create-first "creating" flag; it reuses the locked
	// batcher's size/duration since both are small per-tx flag flips.
	finalizeBatcherInst := batcher.NewWithPool(lockedBatcherSize, lockedBatchDuration, s.sendFinalizeBatch, batcherBackground, batcherOpts("aerospike_finalize")...)
	if batcherMaxConcurrent > 0 {
		finalizeBatcherInst.SetMaxConcurrent(batcherMaxConcurrent)
	}
	s.finalizeBatcher = finalizeBatcherInst

	// Per-batcher drain mode: each batcher can be independently configured.
	// Drain mode is beneficial for stages that receive bursts (Get, Create)
	// but harmful for stages where items trickle in one-at-a-time (Spend,
	// SetLocked) — single-item batches trigger Aerospike executeSingle fallback.
	// Outpoint sits between the two. Benchmarking the post-#893
	// BatchPreviousOutputsDecorate fan-out (drain on vs off, see
	// BenchmarkBatchPreviousOutputsDecorateDrainMode) showed drain mode is
	// bimodal/heavy-tailed on that concurrent path: at mid tx counts (~64-256)
	// drain=false is rock-stable while drain=true has an unpredictable mean
	// (some runs several× slower). A node's concurrent decorate path wants
	// predictable latency, so it stays default off there. The clean win is the
	// single-producer, separate-process caller cmd/rewindblockchain, where each
	// PreviousOutputsDecorate otherwise idles the full 10 ms timer with nothing
	// else to fill the batch. Operators opt in.
	if tSettings.UtxoStore.GetBatcherDrainMode {
		s.getBatcher.SetDrainMode(true)
	}
	if tSettings.UtxoStore.SpendBatcherDrainMode {
		s.spendBatcher.SetDrainMode(true)
	}
	if tSettings.UtxoStore.StoreBatcherDrainMode {
		s.storeBatcher.SetDrainMode(true)
	}
	if tSettings.UtxoStore.LockedBatcherDrainMode {
		s.lockedBatcher.SetDrainMode(true)
		s.finalizeBatcher.SetDrainMode(true)
	}
	if tSettings.UtxoStore.OutpointBatcherDrainMode {
		s.outpointBatcher.SetDrainMode(true)
	}

	// Per-batcher tick interval (fixed-cadence flushing). Applied after drain mode
	// so go-batcher's mutual-exclusion guard sees the final drain state: when a
	// batcher is in drain mode SetTickInterval is a no-op and logs a warning
	// (drain wins). Default 0 = disabled, so behaviour is unchanged.
	if ms := tSettings.UtxoStore.StoreBatcherTickerIntervalMillis; ms > 0 {
		s.storeBatcher.SetTickInterval(time.Duration(ms) * time.Millisecond)
	}
	if ms := tSettings.UtxoStore.GetBatcherTickerIntervalMillis; ms > 0 {
		s.getBatcher.SetTickInterval(time.Duration(ms) * time.Millisecond)
	}
	if ms := tSettings.UtxoStore.SpendBatcherTickerIntervalMillis; ms > 0 {
		s.spendBatcher.SetTickInterval(time.Duration(ms) * time.Millisecond)
	}
	if ms := tSettings.UtxoStore.OutpointBatcherTickerIntervalMillis; ms > 0 {
		s.outpointBatcher.SetTickInterval(time.Duration(ms) * time.Millisecond)
	}
	if ms := tSettings.UtxoStore.IncrementBatcherTickerIntervalMillis; ms > 0 {
		s.incrementBatcher.SetTickInterval(time.Duration(ms) * time.Millisecond)
	}
	if ms := tSettings.UtxoStore.SetDAHBatcherTickerIntervalMillis; ms > 0 {
		s.setDAHBatcher.SetTickInterval(time.Duration(ms) * time.Millisecond)
	}
	if ms := tSettings.UtxoStore.LockedBatcherTickerIntervalMillis; ms > 0 {
		s.lockedBatcher.SetTickInterval(time.Duration(ms) * time.Millisecond)
		s.finalizeBatcher.SetTickInterval(time.Duration(ms) * time.Millisecond)
	}

	logger.Infof("[Aerospike] map txmeta store initialised with namespace: %s, set: %s", namespace, setName)

	// Every process checks the conflicting index itself, whichever process
	// created it. It starts last: the probe needs the Lua module registered
	// above, and a failed New must not leave it running.
	s.startConflictingIndexSelfTest(ctx)

	return s, nil
}

// Logger is the store's logger, which a conflict run borrows to end a record it finds stopped.
func (s *Store) Logger() ulogger.Logger {
	return s.logger
}

// SetLogger updates the logger instance used by the store.
// This method is safe to call concurrently.
func (s *Store) SetLogger(logger ulogger.Logger) {
	s.logger = logger
}

// GetClient returns the underlying Aerospike client instance.
// This method is safe to call concurrently and is primarily used for testing
// and advanced operations that require direct access to the Aerospike client.
func (s *Store) GetClient() *uaerospike.Client {
	return s.client
}

// CloseClient closes the Aerospike client and evicts it from the per-host
// connection cache, without draining the store's batchers or closing its
// external blob store. The test daemon uses it to emulate a crash. Evicting
// matters: a later store for the same host, such as a restarted daemon, would
// otherwise reuse the closed client and fail with INVALID_NODE_ERROR.
func (s *Store) CloseClient() {
	if s.client != nil {
		util.CloseAerospikeClient(s.url.Host)
	}
}

// GetNamespace returns the Aerospike namespace used by this store.
// This method is safe to call concurrently.
func (s *Store) GetNamespace() string {
	return s.namespace
}

// GetSet returns the Aerospike set name used by this store.
// This method is safe to call concurrently.
func (s *Store) GetSet() string {
	return s.setName
}

// SetBlockHeight also mirrors the height into the external blob store, whose
// own retention bookkeeping needs it; the snapshot itself is the embedded
// utxo.BlockStateFields' business.
func (s *Store) SetBlockHeight(blockHeight uint32) error {
	if err := s.BlockStateFields.SetBlockHeight(blockHeight); err != nil {
		return err
	}

	s.logger.Debugf("setting block height to %d", blockHeight)
	s.externalStore.SetCurrentBlockHeight(blockHeight)

	return nil
}

// effectiveBlockHeight resolves the block height to use for DAH computation,
// falling back to the store's current cached block height when the caller did not
// supply one (blockHeight == 0). Paths that know the operation's block height (the
// mined block height, or the spend's block height) pass it; paths that don't get
// the current block height, preserving the historical behaviour.
func (s *Store) effectiveBlockHeight(blockHeight uint32) uint32 {
	if blockHeight == 0 {
		return s.GetBlockHeight()
	}

	return blockHeight
}

// deleteAtHeightFor returns the delete-at-height (DAH) to stamp on a record that
// becomes prunable at blockHeight — blockHeight + the configured retention window —
// and whether retention is enabled. When retention is 0 ("don't use automatic
// retention") the second return is false and no DAH should be set. A blockHeight of
// 0 falls back to the current block height (see effectiveBlockHeight).
//
// This is the single source of truth for the Go DAH formula and the retention
// guard, shared by the create, spend and setMined paths so they cannot drift. The
// Aerospike filter-expression path (buildDeleteAtHeightOps) and the Lua
// setDeleteAtHeight UDF compute the same blockHeight + retention and MUST be kept
// in sync with this function.
func (s *Store) deleteAtHeightFor(blockHeight uint32) (uint32, bool) {
	retention := s.settings.GetUtxoStoreSpentDeleteRetention()
	if retention == 0 {
		return 0, false
	}

	return s.effectiveBlockHeight(blockHeight) + retention, true
}

// conflictingDeleteAtHeight is the delete height of a record marked conflicting, or held by a block
// check, at blockHeight: deleteAtHeightFor's, and at utxostore_laneMigration lanes the loser delete
// height, which is never below blockHeight plus the lane depth, nor below the height at which the
// subtree files of blockHeight are gone. The second return is false when retention is 0.
func (s *Store) conflictingDeleteAtHeight(blockHeight uint32) (uint32, bool) {
	deleteAt, enabled := s.deleteAtHeightFor(blockHeight)
	if !enabled || !s.lanesDAH() {
		return deleteAt, enabled
	}

	height := s.effectiveBlockHeight(blockHeight)

	return max(deleteAt, height+s.settings.LaneDepth(), height+s.settings.GetSubtreeValidationBlockHeightRetention()+1), true
}

// reportedDeleteAtHeight returns the master record's stamped DAH when the Lua package
// reported it with a DAHSET signal. The master's stamp is floored at its mined height,
// so child records must take it rather than a height derived from the caller's tip. A
// Lua package that does not report it (mixed deployment) yields false.
func reportedDeleteAtHeight(res *LuaMapResponse) (uint32, bool) {
	if res == nil || !res.HasDeleteAtHeight || res.DeleteAtHeight <= 0 {
		return 0, false
	}

	dah, err := safeconversion.IntToUint32(res.DeleteAtHeight)
	if err != nil {
		return 0, false
	}

	return dah, true
}

// childDeleteAtHeightFor returns the DAH to stamp on a paginated tx's child records
// after a DAHSET signal: the master's reported stamp, else deleteAtHeightFor(blockHeight).
func (s *Store) childDeleteAtHeightFor(res *LuaMapResponse, blockHeight uint32) (uint32, bool) {
	dah, enabled := s.deleteAtHeightFor(blockHeight)
	if !enabled {
		return 0, false
	}

	if reported, ok := reportedDeleteAtHeight(res); ok {
		return reported, true
	}

	return dah, true
}

// reportedDAHVersion returns the master's delete-at-height version as the response reports it. A Lua
// package that does not report it yields an unversioned, unconditional page write.
func reportedDAHVersion(res *LuaMapResponse) dahVersion {
	if res == nil || !res.HasDAHVersion {
		return dahVersion{}
	}

	return dahVersion{value: res.DAHVersion, known: true}
}

// reconcileChildDAH stamps or clears the child pages of a paginated master from the master's
// delete-at-height as the response reports it. It writes the pages on every response for a master
// with children, whatever the signal, so the pages are reconciled on every evaluation of the master.
// A lost response or a crash between the master write and the page write is repaired by the next
// evaluation of that master. The cost is one filtered round trip per page per evaluation, because
// the write carries the version the response reported and a page that already holds that version or
// a newer one refuses it. An absent stamp clears the pages. A package that reports no stamp is
// honoured only on a DAHSET signal. A response that is older than a later transition of the master
// cannot overwrite the pages that transition wrote.
func (s *Store) reconcileChildDAH(txID *chainhash.Hash, res *LuaMapResponse, blockHeight uint32) error {
	if res.ChildCount <= 0 {
		return nil
	}

	dah, enabled := s.childDeleteAtHeightFor(res, blockHeight)
	if !enabled {
		return nil
	}

	if res.Signal != LuaSignalDAHSet && !res.HasDeleteAtHeight {
		dah = 0
	}

	return s.setDAHForChildRecordsAt(txID, res.ChildCount, dah, reportedDAHVersion(res))
}

func (s *Store) SetMedianBlockTime(medianTime uint32) error {
	s.logger.Debugf("setting median block time to %d", medianTime)

	return s.BlockStateFields.SetMedianBlockTime(medianTime)
}

// SetBlockState mirrors the height into the external blob store as
// SetBlockHeight does; see utxo.Store for why the pair is published together.
func (s *Store) SetBlockState(blockHeight, medianTime uint32) error {
	if err := s.BlockStateFields.SetBlockState(blockHeight, medianTime); err != nil {
		return err
	}

	s.logger.Debugf("setting block state to height %d, median time %d", blockHeight, medianTime)
	s.externalStore.SetCurrentBlockHeight(blockHeight)

	return nil
}

// Close drains all batched-write workers and releases the Aerospike client.
//
// Closing the batchers blocks until any items still queued have been
// dispatched through their configured callbacks (this is the contract
// of go-batcher's Close — see batcher.go:Close, which closes the input
// channel, drains it, and dispatches the residual batch with reason
// "shutdown"). Without this drain, a SIGTERM mid-flight silently loses
// the in-channel items: the caller has already received a successful
// Create/Spend/etc. return because background batchers ack on enqueue,
// not on dispatch, so the parent block gets committed elsewhere but the
// UTXO write never reaches Aerospike. On restart, blocks that spend
// those outputs fail with missing-parent errors.
//
// Close honors the context for the overall drain timeout. Implementations
// of batcherIfc.Close are expected to drain promptly; if the context
// deadline expires first, an error is returned but draining — and the
// release of the Aerospike client and external blob store — continues
// best-effort. The client and external store are released inside the drain
// goroutine so they are not leaked even when ctx expires first; leaking the
// client in particular would leave a closed-or-stale entry that a later
// in-process restart for the same host would reuse and fail with
// INVALID_NODE_ERROR.
func (s *Store) Close(ctx context.Context) error {
	done := make(chan struct{})

	var extErr error

	go func() {
		defer close(done)

		// Order is dependency-driven: a batcher whose drain callback enqueues
		// into another batcher MUST be closed before that downstream batcher,
		// otherwise the drain Puts into an already-closed input channel and
		// go-batcher panics with "send on closed channel". The only such edge
		// is the spend batcher: sendSpendBatchLua -> processSpendBatchResults
		// -> SetDAHForChildRecords / IncrementSpentRecords enqueue into
		// setDAHBatcher (spend.go) and incrementBatcher (spend.go). So spend
		// must be drained before setDAH and increment.
		//
		// We therefore drain the producer/durable writers first (store, then
		// spend), then spend's downstream consumers (setDAH, increment), then
		// the remaining independent batchers (get, outpoint, locked). store
		// feeds no other batcher; get/outpoint/locked are not fed by any
		// batcher drain. (Closing each batcher blocks until its worker has
		// drained — go-batcher v2.0.4.)
		if s.storeBatcher != nil {
			s.storeBatcher.Close()
		}
		if s.spendBatcher != nil {
			s.spendBatcher.Close()
		}
		// Downstream consumers of the spend drain — must come after spend.
		if s.setDAHBatcher != nil {
			s.setDAHBatcher.Close()
		}
		if s.incrementBatcher != nil {
			s.incrementBatcher.Close()
		}
		// Independent batchers (no inbound batcher-drain edge).
		if s.getBatcher != nil {
			s.getBatcher.Close()
		}
		if s.outpointBatcher != nil {
			s.outpointBatcher.Close()
		}
		if s.lockedBatcher != nil {
			s.lockedBatcher.Close()
		}
		if s.finalizeBatcher != nil {
			s.finalizeBatcher.Close()
		}

		if s.externalTxCache != nil {
			s.externalTxCache.Stop()
		}

		// The outpoint batcher has drained, so nothing reads this cache any more.
		if s.externalOutputsCache != nil {
			s.externalOutputsCache.Stop()
		}

		if s.externalIndexCache != nil {
			s.externalIndexCache.Stop()
		}

		// Drains complete; close the external blob store (created in
		// Store.New) so its handles/connections are not leaked.
		if s.externalStore != nil {
			extErr = s.externalStore.Close(ctx)
		}

		// Close the Aerospike client. The client is shared per host via
		// util's connection cache, so close-and-evict it rather than closing
		// in place — otherwise the cache would keep a closed client and a
		// later store for the same host (e.g. an in-process daemon restart)
		// would reuse it and fail with INVALID_NODE_ERROR. Done inside the
		// goroutine so it still runs even when ctx has already expired.
		// The self-test uses the client, so it stops before the client closes,
		// and after the drains so a probe in flight cannot delay them.
		s.stopConflictingIndexSelfTest()

		if s.client != nil {
			util.CloseAerospikeClient(s.url.Host)
		}
	}()

	select {
	case <-done:
		return extErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

// SupportsOutpointOnlySpend reports true: the store can hold the records the below-checkpoint
// outpoint-only fast path writes. A create with SkipExtendedInputs writes fee 0 and zeroed parent
// data for each input, and a spend with SkipUTXOHashCheck addresses each output by outpoint alone:
// the server skips the utxo-hash comparison for it and keeps the hash the record holds. Whether
// this process may spend that way is OutpointOnlySpendReady.
func (s *Store) SupportsOutpointOnlySpend() bool { return true }

// OutpointOnlySpendReady reports whether the server proved, at start-up, that it skips the utxo
// hash for an outpoint-only spend and its undo (probeOutpointOnly). On the BSV fork every
// teranode UDF runs the mod-teranode C module, so a server whose module predates the skip reports
// false, and block validation reads parent outputs and spends with their hashes as before. Such
// spends go through the UDF unless the native dispatcher proved the skip too
// (probeNativeOutpointOnly).
func (s *Store) OutpointOnlySpendReady() bool { return s.outpointOnly.Load() }

// SupportsCreateFirst reports create-first support: the creating bin gates both
// spend paths (expression filter and Lua), FinalizeTransaction clears it (finalize.go),
// and QueryStaleCreatingTxs finds abandoned tentative records (creating_query.go).
func (s *Store) SupportsCreateFirst() bool { return true }

func (s *Store) Health(ctx context.Context, checkLiveness bool) (int, string, error) {
	/* As written by one of the Aerospike developers, Go contexts are not supported:

	The Aerospike Go Client is a high performance library that supports hundreds of thousands
	of transactions per second per instance. Context support would require us to spawn a new
	goroutine for every request, adding significant overhead to the scheduler and GC.

	I am convinced that most users would benchmark their code with the context support and
	decide against using it after noticing the incurred penalties.

	Therefore, we will extract the Deadline from the context and use it as a timeout for the
	operation.
	*/
	var timeout time.Duration

	deadline, ok := ctx.Deadline()
	if ok {
		timeout = time.Until(deadline)
	}

	writePolicy := aerospike.NewWritePolicy(0, 0)
	if timeout > 0 {
		writePolicy.TotalTimeout = timeout
	}

	details := "Aerospike store" // don't include sensitive info like url, password, etc

	// Trying to put and get a record to test the connection
	key, err := aerospike.NewKey(s.namespace, s.setName, "key")
	if err != nil {
		return http.StatusServiceUnavailable, details, err
	}

	bin := aerospike.NewBin("bin", "value")

	err = s.client.PutBins(writePolicy, key, bin)
	if err != nil {
		return http.StatusServiceUnavailable, details, err
	}

	policy := aerospike.NewPolicy()
	if timeout > 0 {
		policy.TotalTimeout = timeout
	}

	_, err = s.client.Get(policy, key)
	if err != nil {
		return http.StatusServiceUnavailable, details, err
	}

	nodes := s.client.GetNodes()
	if len(nodes) == 0 {
		return http.StatusServiceUnavailable, details, errors.NewStorageUnavailableError("no aerospike nodes available")
	}

	infoPolicy := aerospike.NewInfoPolicy()
	if timeout > 0 {
		infoPolicy.Timeout = timeout
	}

	nsKey := "namespace/" + s.namespace
	for _, node := range nodes {
		infoMap, err := node.RequestInfo(infoPolicy, nsKey)
		if err != nil {
			return http.StatusServiceUnavailable, details, errors.NewStorageError("failed to get namespace info from node %s: %v", node.GetName(), err)
		}

		if nsStr, ok := infoMap[nsKey]; ok {
			for pair := range strings.SplitSeq(nsStr, ";") {
				if pair == "stop_writes=true" || pair == "clock_skew_stop_writes=true" {
					return http.StatusServiceUnavailable, details, errors.NewStorageUnavailableError("aerospike namespace %s on node %s has %s", s.namespace, node.GetName(), pair)
				}
			}
		}
	}

	return http.StatusOK, details, nil
}

// calculateOffsetForOutput calculates the offset within a batch for a given output index.
// This is used to determine which batch record contains a specific UTXO when transactions
// have more outputs than can fit in a single Aerospike record.
//
// Parameters:
//   - vout: The output index to calculate the offset for
//
// Returns:
//   - uint32: The offset within the batch, or 0 if utxoBatchSize is invalid
func (s *Store) calculateOffsetForOutput(vout uint32) uint32 {
	if s.utxoBatchSize <= 0 {
		s.logger.Errorf("utxoBatchSize is zero or negative, cannot calculate offset (vout=%d)", vout)
		return 0
	}

	// Check if utxoBatchSize exceeds the maximum value of uint32
	if s.utxoBatchSize > math.MaxUint32 {
		s.logger.Errorf("utxoBatchSize (%d) exceeds uint32 max value", s.utxoBatchSize)
		return 0
	}

	return vout % uint32(s.utxoBatchSize)
}

// CreateIndexIfNotExists creates an index only if it doesn't already exist
// This method allows one caller to create the index in the background while
// other callers can immediately continue without waiting
func (s *Store) CreateIndexIfNotExists(ctx context.Context, indexName, binName string, indexType aerospike.IndexType) error {
	if s.client.Client == nil {
		return nil // For unit tests, we don't have a client
	}

	// First, check if the index already exists without a lock
	exists, err := s.indexExists(indexName)
	if err != nil {
		return err
	}

	if exists {
		return nil
	}

	// Check if the index exists again but this time with a lock
	s.indexMutex.Lock()

	exists, err = s.indexExists(indexName)
	if err != nil {
		s.indexMutex.Unlock()
		return err
	}

	if exists {
		s.indexMutex.Unlock()
		return nil
	}

	// Create the index (synchronously)
	policy := aerospike.NewWritePolicy(0, 0)

	s.logger.Infof("Creating index %s:%s:%s", s.namespace, s.setName, indexName)

	if _, err := s.client.CreateIndex(policy, s.namespace, s.setName, indexName, binName, indexType); err != nil {
		s.logger.Errorf("Failed to create index %s:%s:%s: %v", s.namespace, s.setName, indexName, err)
		s.indexMutex.Unlock()

		return err
	}

	// Unlock the mutex and allow the index to continue being created in the background
	s.indexMutex.Unlock()

	return nil
}

// waitForIndexReady polls Aerospike until the index is ready or times out
func (s *Store) waitForIndexReady(ctx context.Context, indexName string) error {
	if s.client.Client == nil {
		return nil // For unit tests, we don't have a client
	}

	s.logger.Infof("Waiting for index %s:%s:%s to be built", s.namespace, s.setName, indexName)

	start := time.Now()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()

		default:
			// Query index status
			node, err := s.client.Client.Cluster().GetRandomNode()
			if err != nil {
				return err
			}

			policy := aerospike.NewInfoPolicy()

			infoMap, err := node.RequestInfo(policy, "sindex")
			if err != nil {
				return err
			}

			for _, v := range infoMap {
				if strings.Contains(v, fmt.Sprintf("ns=%s:indexname=%s:set=%s", s.namespace, indexName, s.setName)) && strings.Contains(v, "RW") {
					s.logger.Infof("Index %s:%s:%s built in %s", s.namespace, s.setName, indexName, time.Since(start))

					return nil // Index is ready
				}
			}

			time.Sleep(1 * time.Second)
		}
	}
}

// indexExists checks if an index with the given name exists in the namespace
func (s *Store) indexExists(indexName string) (bool, error) {
	return s.indexExistsInSet(indexName, s.setName)
}

// indexExistsInSet is indexExists for an index over setName.
func (s *Store) indexExistsInSet(indexName, setName string) (bool, error) {
	// Get a random node from the cluster
	node, err := s.client.Client.Cluster().GetRandomNode()
	if err != nil {
		return false, err
	}

	// Create an info policy
	policy := aerospike.NewInfoPolicy()

	// Request index information from the node
	infoMap, err := node.RequestInfo(policy, "sindex")
	if err != nil {
		return false, err
	}

	// Parse the response to check for the index
	for _, v := range infoMap {
		if strings.Contains(v, fmt.Sprintf("ns=%s:indexname=%s:set=%s", s.namespace, indexName, setName)) {
			return true, nil
		}
	}

	return false, nil
}

// QueryOldUnminedTransactions returns transaction hashes for unmined transactions older than the cutoff height.
// This method is used by the store-agnostic cleanup implementation.
func (s *Store) QueryOldUnminedTransactions(ctx context.Context, cutoffBlockHeight uint32) ([]chainhash.Hash, error) {
	s.logger.Debugf("[QueryOldUnminedTransactions] Querying unmined transactions older than block height %d", cutoffBlockHeight)

	// Create a query to find all unmined transactions using the unminedSinceIndex
	stmt := aerospike.NewStatement(s.namespace, s.setName)

	// Query for records where UnminedSince <= cutoffBlockHeight
	// This leverages the secondary index on the UnminedSince field for efficient querying
	err := stmt.SetFilter(aerospike.NewRangeFilter(fields.UnminedSince.String(), 1, int64(cutoffBlockHeight)))
	if err != nil {
		return nil, errors.NewProcessingError("failed to set filter for unmined transaction query", err)
	}

	stmt.BinNames = []string{
		fields.TxID.String(), // We only need the TxID field for cleanup
	}

	// Use query to get old unmined transactions
	queryPolicy := aerospike.NewQueryPolicy()
	queryPolicy.MaxRetries = 3
	queryPolicy.SocketTimeout = 30 * time.Second
	queryPolicy.TotalTimeout = 120 * time.Second

	recordset, err := s.client.Query(queryPolicy, stmt)
	if err != nil {
		return nil, errors.NewProcessingError("failed to query old unmined transactions", err)
	}
	defer recordset.Close()

	txHashes := make([]chainhash.Hash, 0, 1024) // Preallocate for performance

	// Process each unmined transaction
	for res := range recordset.Results() {
		if res.Err != nil {
			s.logger.Errorf("[QueryOldUnminedTransactions] Error reading record: %v", res.Err)
			continue
		}

		record := res.Record
		if record == nil {
			continue
		}

		// The query already filtered by UnminedSince <= cutoffBlockHeight
		// so all records here are candidates for cleanup

		// Get the transaction hash from the record
		txIDBytes, exists := record.Bins[fields.TxID.String()]
		if !exists {
			s.logger.Warnf("[QueryOldUnminedTransactions] Record missing TxID field")
			continue
		}

		txIDBytesSlice, ok := txIDBytes.([]byte)
		if !ok || len(txIDBytesSlice) != 32 {
			s.logger.Warnf("[QueryOldUnminedTransactions] Invalid TxID format")
			continue
		}

		txHash := chainhash.Hash{}
		copy(txHash[:], txIDBytesSlice)
		txHashes = append(txHashes, txHash)
	}

	s.logger.Debugf("[QueryOldUnminedTransactions] Found %d old unmined transactions", len(txHashes))

	return txHashes, nil
}

// PreserveTransactions marks transactions to be preserved from deletion until a specific block height.
// This clears any existing DeleteAtHeight and sets PreserveUntil to the specified height.
// Used to protect parent transactions when cleaning up unmined transactions.
//
// PRUNE-ELIGIBILITY GATE: only transactions that already carry a deleteAtHeight stamp (eligible
// now) or are already being preserved (so renewal still works) are preserved. A record with
// neither is not fully spent, so it is not at risk of pruning and needs no protection; preserving
// it would be pointless work and would feed a not-fully-spent tx into the expiry path. The gate is
// enforced via a server-side FilterExpression in both the UDF path and the expression path (the
// Lua UDF itself is unchanged). ProcessExpiredPreservations remains the setter-side safety net for
// an eligible tx that is later un-spent by a reorg.
//
// The gate assumes preservation re-runs each pruner cycle for still-needed parents: a parent that
// has no DAH when a cycle runs is skipped, but if it later becomes fully spent it gains a DAH via
// the normal setDAH path and a subsequent cycle re-admits and re-protects it — well within the
// retention window before the pruner would act.
//
// IDEMPOTENCY: This operation is safely re-runnable:
// - Missing transactions (LuaErrorCodeTxNotFound) are logged as debug, not errors
// - Multiple preservation attempts with same preserveUntil are idempotent
// - Batch operations handle per-record failures independently
// - Returns nil even if some transactions aren't found (partial success is OK)
func (s *Store) PreserveTransactions(ctx context.Context, txIDs []chainhash.Hash, preserveUntilHeight uint32) error {
	if len(txIDs) == 0 {
		return nil
	}

	if s.settings.Aerospike.EnablePreserveFilterExpressions {
		return s.PreserveTransactionsWithExpressions(ctx, txIDs, preserveUntilHeight)
	}

	batchPolicy := util.GetAerospikeBatchPolicy(s.settings)
	batchUDFPolicy := aerospike.NewBatchUDFPolicy()

	// Prune-eligibility gate (see method doc): only run the preserveUntil UDF on records that
	// already carry a deleteAtHeight stamp (eligible now) or are already being preserved
	// (preserveUntil set, so renewal still works). Records with neither are not fully spent,
	// not at risk of pruning, and return FILTERED_OUT — treated as a benign skip below. Done as
	// a server-side filter (not a Lua change) so it applies without re-registering the UDF
	// module, which is keyed by name and would otherwise need a version bump to update.
	batchUDFPolicy.FilterExpression = aerospike.ExpOr(
		aerospike.ExpBinExists(fields.DeleteAtHeight.String()),
		aerospike.ExpBinExists(fields.PreserveUntil.String()),
	)

	var (
		tally    luaPreserveTally
		pagesErr error
	)

	err := forEachPreserveChunk(ctx, txIDs, utxo.PreserveChunkSize(s.settings), func(chunk []chainhash.Hash) error {
		chunkPagesErr, chunkErr := s.preserveChunkLua(ctx, chunk, preserveUntilHeight, batchPolicy, batchUDFPolicy, &tally)
		pagesErr = errors.JoinCapped(10, pagesErr, chunkPagesErr)

		return chunkErr
	})

	tally.log(s.logger, len(txIDs))

	if err != nil {
		return err
	}

	if pagesErr != nil {
		return errors.NewStorageError("[PreserveTransactions] failed to clear the deleteAtHeight of the pagination records of preserved txs", pagesErr)
	}

	return nil
}

// forEachPreserveChunk calls fn on consecutive sub-slices of txIDs of at most chunkSize, in order.
// It stops at the first chunk that fails: the pruner skips its deletion phase on any error and
// re-runs every preservation next cycle, so later chunks would protect nothing extra, and on a
// cluster that is failing they would only add a timeout each. It also stops when ctx is done,
// since BatchOperate does not watch the context.
func forEachPreserveChunk(ctx context.Context, txIDs []chainhash.Hash, chunkSize int, fn func(chunk []chainhash.Hash) error) error {
	for start := 0; start < len(txIDs); start += chunkSize {
		if err := ctx.Err(); err != nil {
			return errors.NewStorageError("[PreserveTransactions] stopped after %d of %d transactions", start, len(txIDs), err)
		}

		end := min(start+chunkSize, len(txIDs))

		if err := fn(txIDs[start:end]); err != nil {
			return errors.NewStorageError("[PreserveTransactions] failed to preserve transactions %d-%d of %d", start, end-1, len(txIDs), err)
		}
	}

	return nil
}

// luaPreserveTally adds up the Lua path's per-record outcomes across chunks, so the summary lines
// describe the whole call.
type luaPreserveTally struct {
	preserved, skipped, keyErrors, parseErrors, luaErrors, noResponse int
}

func (t *luaPreserveTally) log(logger ulogger.Logger, total int) {
	if t.keyErrors > 0 {
		logger.Errorf("[PreserveTransactions] Failed to create keys for %d/%d transactions", t.keyErrors, total)
	}

	if t.parseErrors > 0 || t.luaErrors > 0 || t.noResponse > 0 {
		logger.Errorf("[PreserveTransactions] Errors processing %d transactions: %d parse failures, %d lua errors, %d missing responses", total, t.parseErrors, t.luaErrors, t.noResponse)
	}

	logger.Debugf("[PreserveTransactions] Successfully preserved %d out of %d transactions (%d skipped: not prune-eligible)", t.preserved, total, t.skipped)
}

// preserveChunkLua preserves one chunk on the Lua path. err is the chunk's BatchOperate failure;
// pagesErr is a failed page follow-up for masters the chunk did preserve.
func (s *Store) preserveChunkLua(ctx context.Context, txIDs []chainhash.Hash, preserveUntilHeight uint32,
	batchPolicy *aerospike.BatchPolicy, batchUDFPolicy *aerospike.BatchUDFPolicy, tally *luaPreserveTally) (pagesErr, err error) {
	// Build batchRecords via append so a failed NewKey doesn't leave a nil
	// entry in the slice — client.BatchOperate can nil-deref on nil entries.
	// recordTxIDs tracks the original txID for each surviving batch record so
	// result-handling logs reference the right hash.
	batchRecords := make([]aerospike.BatchRecordIfc, 0, len(txIDs))
	recordTxIDs := make([]chainhash.Hash, 0, len(txIDs))

	for _, txID := range txIDs {
		key, keyErr := aerospike.NewKey(s.namespace, s.setName, txID[:])
		if keyErr != nil {
			tally.keyErrors++
			continue
		}

		batchRecords = append(batchRecords, s.teranodeBatchRecord(
			batchUDFPolicy, LuaPackage, key, subOpPreserveUntil, "preserveUntil",
			int(preserveUntilHeight),
		))
		recordTxIDs = append(recordTxIDs, txID)
	}

	if len(batchRecords) == 0 {
		return nil, nil
	}

	if batchErr := s.batchOperate(batchPolicy, batchRecords); batchErr != nil {
		return nil, errors.NewStorageError("failed to preserve %d transactions: %s", len(txIDs), batchErr.Error(), batchErr)
	}

	// external masters that were preserved: their pagination records need their DAH cleared too
	var preservedExternal []preservedMaster

	for i, record := range batchRecords {
		if record == nil {
			tally.noResponse++
			s.logger.Warnf("[PreserveTransactions][%s] missing batch record; %s", recordTxIDs[i].String(), describeAerospikeBatchRecord(record))
			continue
		}

		batchRecord := record.BatchRec()
		if batchRecord == nil {
			tally.noResponse++
			s.logger.Warnf("[PreserveTransactions][%s] missing batch record; %s", recordTxIDs[i].String(), describeAerospikeBatchRecord(record))
			continue
		}

		if batchRecord.Err != nil {
			s.demoteNativeOnUnsupported(batchRecord.Err)

			// Missing record: the UDF path reports this as a Lua TX_NOT_FOUND
			// status, which the switch below deliberately does not count as an
			// error. Under the native path's UPDATE_ONLY policy the same
			// condition arrives as a per-record KEY_NOT_FOUND — skip it the
			// same way.
			if isKeyNotFound(batchRecord.Err) {
				continue
			}

			// FILTERED_OUT: not prune-eligible (no deleteAtHeight and not already preserved) —
			// a deliberate skip by the eligibility gate, not an error.
			var aErr *aerospike.AerospikeError
			if errors.As(batchRecord.Err, &aErr) && aErr.ResultCode == types.FILTERED_OUT {
				tally.skipped++
				continue
			}

			s.logger.Warnf("[PreserveTransactions][%s] failed to preserve tx; %s: %v", recordTxIDs[i].String(), describeAerospikeBatchRecord(record), batchRecord.Err)
			continue
		}

		response := batchRecord.Record
		if response != nil && response.Bins != nil && response.Bins[LuaSuccess.String()] != nil {
			rawResponse := response.Bins[LuaSuccess.String()]
			res, parseErr := s.ParseLuaMapResponse(rawResponse)
			if parseErr != nil {
				tally.parseErrors++
				s.logger.Warnf("[PreserveTransactions][%s] failed to parse response bin %q (value %s); %s: %v", recordTxIDs[i].String(), LuaSuccess.String(), describeAerospikeValue(rawResponse), describeAerospikeBatchRecord(record), parseErr)
				continue
			}

			switch res.Status {
			case LuaStatusOK:
				tally.preserved++

				// Not gated on LuaSignalPreserve: the follow-up reads External itself, so this does
				// not depend on the native op emitting the same signal as the UDF.
				preservedExternal = append(preservedExternal, preservedMaster{txID: recordTxIDs[i], version: reportedDAHVersion(res)})
			case LuaStatusError:
				if res.ErrorCode != LuaErrorCodeTxNotFound {
					tally.luaErrors++
					s.logger.Warnf("[PreserveTransactions][%s] preserveUntil returned error: %s", recordTxIDs[i].String(), res.Message)
				}
			}
		} else {
			tally.noResponse++
			s.logger.Warnf("[PreserveTransactions][%s] missing expected response bin %q; %s", recordTxIDs[i].String(), LuaSuccess.String(), describeAerospikeBatchRecord(record))
		}
	}

	return s.clearPreservedPagesDAH(ctx, preservedExternal), nil
}

// preservedMaster is a master PreserveTransactions preserved on the Lua path, with the dahVer its
// preserveUntil response reported (unknown from a native op, which does not report it).
type preservedMaster struct {
	txID    chainhash.Hash
	version dahVersion
}

// clearPreservedPagesDAH clears the deleteAtHeight of the pagination records of external masters
// that PreserveTransactions just preserved, on the Lua path. txIDs are all the masters preserved;
// the read of External and TotalExtraRecs picks the external ones.
//
// preserveUntil (teranode.lua, and the native op) clears only the master's DAH and signals PRESERVE
// without a child count, so the count is read here, in one batch, and only for the external masters.
// The Lua package reports the master's dahVer in the same response, so the page clear carries the
// version of the write it follows; a native op reports none and its page clear is unversioned. The
// expressions path reads the count and the version in the preserve write itself. Both then use the
// shared child follow-up (unset, chunked, retried once).
//
// Failures are returned. The pruner skips its deletion phase when preservation fails, and it
// selects pages by their own DAH, so a page left with its DAH would otherwise be deleted in the
// same cycle that preserved its master. The follow-up is versioned and each preserve bumps the master's
// version, so the next run still heals it.
func (s *Store) clearPreservedPagesDAH(ctx context.Context, preserved []preservedMaster) error {
	if len(preserved) == 0 {
		return nil
	}

	var readErr error

	readPolicy := aerospike.NewBatchReadPolicy()
	records := make([]aerospike.BatchRecordIfc, 0, len(preserved))
	ids := make([]chainhash.Hash, 0, len(preserved))
	versions := make([]dahVersion, 0, len(preserved))

	for _, p := range preserved {
		txID := p.txID

		key, err := aerospike.NewKey(s.namespace, s.setName, txID[:])
		if err != nil {
			readErr = errors.JoinCapped(10, readErr, errors.NewProcessingError("[PreserveTransactions][%s] failed to create key", txID.String(), err))
			continue
		}

		records = append(records, aerospike.NewBatchRead(readPolicy, key, []string{fields.External.String(), fields.TotalExtraRecs.String()}))
		ids = append(ids, txID)
		versions = append(versions, p.version)
	}

	if err := s.batchOperate(util.GetAerospikeBatchPolicy(s.settings), records); err != nil {
		return errors.NewStorageError("[PreserveTransactions] failed to read the pagination record count of %d preserved txs", len(ids), err)
	}

	var childDAH childDAHFollowUps

	for i, rec := range records {
		br := rec.BatchRec()
		if br.Err != nil || br.Record == nil {
			// a record deleted since the preserve has no pages to follow up; anything else repeats next run
			if br.Err != nil && !isKeyNotFound(br.Err) {
				readErr = errors.JoinCapped(10, readErr, errors.NewStorageError("[PreserveTransactions][%s] failed to read the pagination record count", ids[i].String(), br.Err))
			}

			continue
		}

		state, err := s.parseSetMinedState(br.Record.Bins)
		if err != nil {
			readErr = errors.JoinCapped(10, readErr, errors.NewProcessingError("[PreserveTransactions][%s] failed to parse the pagination record count", ids[i].String(), err))
			continue
		}

		state.DAHVersion = versions[i]
		childDAH.collectPreserved(&ids[i], state)
	}

	applied := s.applyChildDAHFollowUps(ctx, &childDAH)

	return errors.JoinCapped(10, readErr, applied.unsetErr)
}

// ProcessExpiredPreservations handles transactions whose preservation period has expired.
// For each transaction with PreserveUntil <= currentHeight, it sets an appropriate DeleteAtHeight
// and clears the PreserveUntil field. It is called from the live pruner cycle (worker.go, Phase 1b).
//
// The range query below relies on a NUMERIC secondary index over the PreserveUntil bin. New()
// creates it at startup in the indexOnce block, alongside the DeleteAtHeight and UnminedSince
// indexes — but only when pruner.IndexName != "" (the same guard that gates the other two). If that
// guard is empty the index is absent and this query degrades to a full set scan.
func (s *Store) ProcessExpiredPreservations(ctx context.Context, currentHeight uint32) error {
	// Create a query to find records with expired PreserveUntil
	stmt := aerospike.NewStatement(s.namespace, s.setName)

	// Query for records where PreserveUntil <= currentHeight
	err := stmt.SetFilter(aerospike.NewRangeFilter(fields.PreserveUntil.String(), 1, int64(currentHeight)))
	if err != nil {
		return errors.NewStorageError("failed to set filter for expired preservations", err)
	}

	queryPolicy := aerospike.NewQueryPolicy()
	queryPolicy.MaxRetries = 3
	queryPolicy.SocketTimeout = 5 * time.Minute
	queryPolicy.TotalTimeout = 30 * time.Minute

	recordset, err := s.client.Query(queryPolicy, stmt)
	if err != nil {
		return errors.NewStorageError("failed to query expired preservations", err)
	}
	defer recordset.Close()

	// Process records in batches
	batchSize := 100
	batch := make([]aerospike.BatchRecordIfc, 0, batchSize)
	txIDs := make([]chainhash.Hash, 0, batchSize)
	preserveUntils := make([]int, 0, batchSize) // the queried preserveUntil, to restore on failure

	processedCount := 0
	var readErrors, keyErrors, batchErrors int
	var firstBatchErr error

	for res := range recordset.Results() {
		if res.Err != nil {
			readErrors++
			continue
		}

		record := res.Record
		if record == nil {
			continue
		}

		// Get the transaction ID
		txIDBytes, exists := record.Bins[fields.TxID.String()]
		if !exists {
			continue
		}

		txIDBytesSlice, ok := txIDBytes.([]byte)
		if !ok || len(txIDBytesSlice) != 32 {
			continue
		}

		txHash := chainhash.Hash{}
		copy(txHash[:], txIDBytesSlice)

		key, err := aerospike.NewKey(s.namespace, s.setName, txHash[:])
		if err != nil {
			keyErrors++
			continue
		}

		batchWritePolicy := util.GetAerospikeBatchWritePolicy(s.settings)
		// UPDATE_ONLY, not UPDATE: a record deleted between the secondary-index query and this write
		// must not be recreated as an empty phantom. Matches PreserveTransactionsWithExpressions.
		batchWritePolicy.RecordExistsAction = aerospike.UPDATE_ONLY

		// Clear the preservation, then re-evaluate deleteAtHeight against the SAME
		// eligibility rule as the canonical setDeleteAtHeight (mined + on the longest
		// chain + fully spent, or conflicting). Writing the DAH bin directly here —
		// as the previous implementation did — would stamp a transaction that still
		// has live outputs (e.g. a parent whose now-resolved mempool child spent only
		// some of its outputs), and the DAH pruner deletes purely on that stamp, so a
		// live UTXO would be lost. The expressions clear the bin for ineligible
		// transactions and never lower an existing DAH for eligible ones; the store's
		// normal DAH mechanism re-stamps them if and when they actually become
		// eligible. This restores "DAH set ⟹ safe to delete".
		//
		// The preserveUntil clear is an earlier op of the same operate; the expressions' preserve
		// guard sees that in-flight write (TestExpressionSeesInFlightOperateChanges).
		//
		// The DAH is read before and after so the pagination records of an external master can
		// follow the master (see processBatchExpiredPreservations).
		ops := []*aerospike.Operation{}

		blockHeightRetention := s.settings.GetUtxoStoreSpentDeleteRetention()
		if blockHeightRetention > 0 {
			ops = append(ops,
				aerospike.GetBinOp(fields.DeleteAtHeight.String()),
				aerospike.GetBinOp(fields.External.String()),
				aerospike.GetBinOp(fields.TotalExtraRecs.String()),
			)
		}

		ops = append(ops, aerospike.PutOp(aerospike.NewBin(fields.PreserveUntil.String(), nil)))

		if blockHeightRetention > 0 {
			ops = append(ops, s.buildDeleteAtHeightOps(currentHeight, blockHeightRetention, false, s.lanesDAH())...)
			ops = append(ops, aerospike.GetBinOp(fields.DeleteAtHeight.String()))
		}

		batch = append(batch, aerospike.NewBatchWrite(batchWritePolicy, key, ops...))

		txIDs = append(txIDs, txHash)

		// A non-int preserveUntil cannot be restored faithfully (restoring would write 0, which the
		// expiry query's range filter, starting at 1, never matches again, while the expressions'
		// preserve guard would see the bin and never stamp a DAH). Record 0 so the restore step
		// leaves the record out; the write itself and its child follow-ups still run.
		preserveUntil, ok := record.Bins[fields.PreserveUntil.String()].(int)
		if !ok {
			s.logger.Warnf("[ProcessExpiredPreservations] tx %s has a non-int preserveUntil (%T), it will not be restored on failure", txHash.String(), record.Bins[fields.PreserveUntil.String()])

			preserveUntil = 0
		}

		preserveUntils = append(preserveUntils, preserveUntil)

		// Process batch when full
		if len(batch) >= batchSize {
			if err := s.processBatchExpiredPreservations(ctx, batch, txIDs, preserveUntils); err != nil {
				batchErrors++
				if firstBatchErr == nil {
					firstBatchErr = err
				}
			} else {
				processedCount += len(batch)
			}

			batch = batch[:0]
			txIDs = txIDs[:0]
			preserveUntils = preserveUntils[:0]
		}
	}

	// Process remaining records
	if len(batch) > 0 {
		if err := s.processBatchExpiredPreservations(ctx, batch, txIDs, preserveUntils); err != nil {
			batchErrors++
			if firstBatchErr == nil {
				firstBatchErr = err
			}
		} else {
			processedCount += len(batch)
		}
	}

	s.logger.Infof("[ProcessExpiredPreservations] Processed %d expired preservations at height %d", processedCount, currentHeight)

	// Surface partial failures to the caller so the pruner's error metric fires and the duration
	// metric is not recorded as a clean success. processedCount still reflects what did succeed.
	if readErrors > 0 || keyErrors > 0 || batchErrors > 0 {
		return errors.NewStorageError("[ProcessExpiredPreservations] completed with errors at height %d: %d read failures, %d key failures, %d batch failures (first: %v)", currentHeight, readErrors, keyErrors, batchErrors, firstBatchErr)
	}

	return nil
}

// processBatchExpiredPreservations is a helper function to process a batch of expired preservations
func (s *Store) processBatchExpiredPreservations(ctx context.Context, batch []aerospike.BatchRecordIfc, txIDs []chainhash.Hash, preserveUntils []int) error {
	batchPolicy := util.GetAerospikeBatchPolicy(s.settings)

	// A top-level error (for example one node timing out) does not mean nothing was written: records
	// with no per-record error and a result were applied, with preserveUntil already cleared, so they
	// still need their follow-ups. The error is returned at the end.
	var batchErr error
	if err := s.batchOperate(batchPolicy, batch); err != nil {
		batchErr = err
	}

	// Log any failures, and collect the pagination-record DAH follow-ups for external masters
	// whose DAH was set, raised or cleared by the expressions (the Lua DAHSET/DAHUNSET signals).
	var childDAH childDAHFollowUps

	oldDAH := make(map[chainhash.Hash]*uint32)
	newDAH := make(map[chainhash.Hash]*uint32)
	preserved := make(map[chainhash.Hash]int)

	for i, record := range batch {
		br := record.BatchRec()
		if br.Err != nil {
			s.logger.Warnf("[ProcessExpiredPreservations] Failed to update tx %s: %v",
				txIDs[i].String(), br.Err)

			continue
		}

		if br.Record == nil || br.Record.Bins == nil {
			continue
		}

		state, parseErr := s.parseSetMinedState(br.Record.Bins)
		if parseErr != nil {
			s.logger.Warnf("[ProcessExpiredPreservations] tx %s: could not parse the write result, no child follow-up or restore: %v", txIDs[i].String(), parseErr)
			continue
		}

		childDAH.collect(&txIDs[i], state)
		oldDAH[txIDs[i]] = state.OldDeleteAtHeight
		newDAH[txIDs[i]] = state.NewDeleteAtHeight
		preserved[txIDs[i]] = preserveUntils[i]
	}

	// Unsets run before sets, in bounded chunks, each retried once (applyChildDAHFollowUps).
	//
	// A failed child write is data-deleting here, not just a leak. preserveUntil was cleared by the
	// same write, so the record no longer matches the expiry query and nothing revisits it:
	//   - failed UNSET: children keep a stale DAH under a master that has none;
	//   - failed RAISE (X -> Y): children stay at the lower X while the master is at Y, so they can
	//     be pruned before the master.
	// In both cases restore the master (preserveUntil and the old DAH) so the next run redoes the
	// whole transition. A failed first-time SET (nil -> X) only leaks: the master carries the DAH,
	// the children carry none, so they cannot be pruned early; it is reported, not rolled back.
	applied := s.applyChildDAHFollowUps(ctx, &childDAH)

	restore := applied.failedUnsets
	for _, item := range applied.failedSets {
		if oldDAH[*item.TxID] != nil {
			restore = append(restore, item)
		}
	}

	var restoreErr error

	if len(restore) > 0 {
		items := make([]dahRestore, 0, len(restore))

		for _, item := range restore {
			id := *item.TxID

			if preserved[id] <= 0 {
				continue
			}

			key, keyErr := aerospike.NewKey(s.namespace, s.setName, id[:])
			if keyErr != nil {
				restoreErr = errors.JoinCapped(10, restoreErr, keyErr)
				continue
			}

			// Only restore a master still in the post-expiry state: preserveUntil absent and the
			// DAH exactly as the expiry left it. If another writer changed either bin the record
			// is theirs and is left alone. For a concurrent DAH stamp the writer's own nil -> X
			// follow-up rewrites the pages. A concurrent PreserveTransactions
			// clears the master's DAH and, since PreserveTransactions follows up the pagination
			// records too, theirs; this write is filtered out when it lands after, and the
			// follow-ups never create a page (UPDATE_ONLY), so a page deleted meanwhile is not
			// recreated as a txid-less stub.
			items = append(items, dahRestore{
				ID:   id.String(),
				Key:  key,
				Bins: expiredPreservationRestoreBins(preserved[id], oldDAH[id]),
				Filter: aerospike.ExpAnd(
					aerospike.ExpNot(aerospike.ExpBinExists(fields.PreserveUntil.String())),
					dahUnchangedExpression(newDAH[id]),
				),
			})
		}

		restoreErr = errors.JoinCapped(10, restoreErr, s.restoreDAHBatch(ctx, items, prometheusTxMetaAerospikeExpiredPreservationRestoreFailed))
	}

	if followUpErr := errors.JoinCapped(10, batchErr, applied.unsetErr, applied.setErr, restoreErr); followUpErr != nil {
		s.logger.Warnf("[ProcessExpiredPreservations] child DAH follow-up failed: %v", followUpErr)
		return followUpErr
	}

	return nil
}

// expiredPreservationRestoreBins is the pre-expiry state of the two bins the expiry write
// changes: the queried preserveUntil, and the previous DAH (a nil bin deletes it when there was none).
func expiredPreservationRestoreBins(preserveUntil int, oldDAH *uint32) []*aerospike.Bin {
	dahBin := aerospike.NewBin(fields.DeleteAtHeight.String(), nil)
	if oldDAH != nil {
		dahBin = aerospike.NewBin(fields.DeleteAtHeight.String(), int(*oldDAH))
	}

	return []*aerospike.Bin{aerospike.NewBin(fields.PreserveUntil.String(), preserveUntil), dahBin}
}

// storeBatcherDuration returns the store (Create) batcher timeout. It reads
// utxostore_storeBatcherDurationMillis like every other UTXO batcher, unless the
// deprecated aerospike_storeBatcherDuration is set, in which case that wins and
// the second return value is true.
func storeBatcherDuration(tSettings *settings.Settings) (time.Duration, bool) {
	if d := tSettings.Aerospike.StoreBatcherDuration; d > 0 {
		return d, true
	}

	return time.Duration(tSettings.UtxoStore.StoreBatcherDurationMillis) * time.Millisecond, false
}
