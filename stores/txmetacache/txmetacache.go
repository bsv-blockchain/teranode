// Package txmetacache provides a memory-efficient caching layer for transaction metadata
// in the Teranode blockchain system. It serves as a performance optimization layer
// that wraps around an underlying UTXO store to reduce database load and improve
// transaction processing throughput.
//
// Key features:
//   - Implements a configurable memory caching mechanism for transaction metadata
//   - Per-shard FIFO eviction handled by the chosen backend (ImprovedCache ring
//     buffer or PointerCache key ring)
//   - Integrates with Prometheus for operational metrics and monitoring
//   - Provides both single and batch operations for transaction metadata retrieval and updates
//   - Supports parallel processing for improved performance on multi-core systems
//
// The package works by intercepting calls to the underlying UTXO store, caching results
// in memory, and proxying other calls through to the underlying store. This architecture
// significantly reduces database load for frequently accessed transaction data during
// block validation and mempool management.
package txmetacache

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/pruner"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/cespare/xxhash/v2"
	"golang.org/x/sync/errgroup"
)

// metrics holds atomic counters for collecting operational statistics about the cache.
// These metrics are exposed via Prometheus for monitoring cache effectiveness and performance.
// All counters use atomic operations to ensure thread-safety in concurrent environments.
//
// These metrics are critical for operational monitoring and can help identify:
// - Cache hit ratio (hits vs. misses) to evaluate cache effectiveness
// - Insertion and eviction rates to detect memory pressure
type metrics struct {
	insertions stripedCounter // Tracks number of items inserted into the cache; indicates write throughput
	hits       stripedCounter // Tracks number of successful cache retrievals; indicates cache effectiveness
	misses     stripedCounter // Tracks number of failed cache retrievals; helps identify sizing issues
	evictions  stripedCounter // Tracks number of items evicted from the cache; indicates memory pressure
	getOrigin  atomic.Uint64  // Tracks origin-store metadata retrievals
}

const (
	txMetaCacheReadBufferInitialCapacity = 1024
	txMetaCacheReadBufferMaxRetain       = 64 * 1024
)

var txMetaCacheReadBufferPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 0, txMetaCacheReadBufferInitialCapacity)
		return &buf
	},
}

func getTxMetaCacheReadBuffer() *[]byte {
	buf := txMetaCacheReadBufferPool.Get().(*[]byte)
	*buf = (*buf)[:0]
	return buf
}

func putTxMetaCacheReadBuffer(buf *[]byte) {
	if cap(*buf) > txMetaCacheReadBufferMaxRetain {
		*buf = make([]byte, 0, txMetaCacheReadBufferInitialCapacity)
	} else {
		*buf = (*buf)[:0]
	}

	txMetaCacheReadBufferPool.Put(buf)
}

// TxMetaCache wraps a utxo.Store implementation and adds caching capabilities for transaction metadata.
// This significantly improves performance for frequently accessed transaction information while providing the
// same interface but adding caching capabilities.
//
// The cache is designed for high-throughput blockchain environments where transaction metadata
// is frequently accessed during validation, mining, and mempool management operations.
// Eviction is delegated to the backend: ImprovedCache overwrites the oldest
// entries in its per-bucket byte ring, PointerCache evicts the oldest key in
// its per-bucket FIFO ring. In both cases capacity is configured in MB at
// construction time.
//
// Thread-safety: All operations are thread-safe and can be called concurrently from multiple goroutines.
type TxMetaCache struct {
	utxoStore                     utxo.Store                    // The underlying UTXO store that this cache wraps; provides persistence
	cache                         cacheBackend                  // Storage primitive (ImprovedCache or PointerCache) chosen by BucketType at construction
	metrics                       metrics                       // Performance metrics for monitoring cache efficiency and throughput
	logger                        ulogger.Logger                // Logger for operational logging and diagnostic information
	noOfBlocksToKeepInTxMetaCache uint32                        // Cache retention horizon (blocks); kept for compatibility with the height-based expiration plumbing in ImprovedCache
	lanes                         [writeBackLanes]writeBackLane // BatchDecorate write-back, one writer per bucket range (see writeback_lanes.go)
	tombstones                    *tombstones                   // txs DeleteDemoted evicted; every write path evicts them again (see DeleteDemoted)
	// laneShadow is whether lane positions are on (utxostore_laneMigration shadow or later), when
	// an entry keeps the transaction's own lane position for the subtree's lane bitmaps.
	laneShadow bool
	// laneStrict is strict lane input (settings.UtxoStoreSettings.LaneStrict): every value the
	// cache admits, and every entry GetMeta and GetMetaCachedInto hand out, must carry a valid own
	// lane position. GetMetaCached and GetMetaCachedMulti, which no production path calls, do not
	// check.
	laneStrict bool
	// laneParents is utxostore_laneMigration lanes, when an entry also keeps one lane position per
	// parent for the subtree's lane positions file, and only an entry with all of them is kept or
	// handed out. GetMetaCached and GetMetaCachedMulti, as for laneStrict, do not check.
	laneParents bool
}

// admitStrict refuses, under strict lane input, a batch of cache values unless every one is the
// cache form with a valid own lane position (meta.OwnCacheBytesView), and at
// utxostore_laneMigration lanes with one per parent too (meta.LaneCacheBytesView). It checks the
// whole batch before anything is written, so a refused batch inserts nothing.
func (t *TxMetaCache) admitStrict(values [][]byte) error {
	if !t.laneStrict {
		return nil
	}

	view := meta.OwnCacheBytesView
	if t.laneParents {
		view = meta.LaneCacheBytesView
	}

	bad, missing, noParents, first := 0, 0, 0, -1

	for i, v := range values {
		if _, _, err := view(v); err != nil {
			bad++

			// Plain MetaBytes lack only the position; anything else does not check out at all.
			switch {
			case meta.OwnCachePositionMissing(v):
				missing++
			case t.laneParents && meta.LaneCacheParentsMissing(v):
				noParents++
			}

			if first < 0 {
				first = i
			}
		}
	}

	if bad == 0 {
		return nil
	}

	lane.CountStrictRefusal("txmetacache", lane.StrictCacheAdmit, lane.StrictReasonOwnMissing, missing)
	lane.CountStrictRefusal("txmetacache", lane.StrictCacheAdmit, lane.StrictReasonParentMissing, noParents)
	lane.CountStrictRefusal("txmetacache", lane.StrictCacheAdmit, lane.StrictReasonMalformed, bad-missing-noParents)

	return errors.NewProcessingError("txmeta cache refused %d of %d values without valid lane positions under strict lane input, the first at %d", bad, len(values), first)
}

// hasParentPositions reports whether md carries what an entry needs for its parents: below
// utxostore_laneMigration lanes nothing, at lanes one valid lane position per parent.
func (t *TxMetaCache) hasParentPositions(md *meta.Data) bool {
	return !t.laneParents || lane.TxPositions{Parents: md.ParentLanePositions}.HasParents(len(md.TxInpoints.ParentTxHashes))
}

// checkedGetter is a byte backend whose read tells a present entry that does not decode from a miss.
type checkedGetter interface {
	GetChecked(hash chainhash.Hash) (*meta.Data, bool, error)
}

// cacheGet is t.cache.Get, except that under strict lane input a present entry that does not decode
// is an error rather than a miss.
func (t *TxMetaCache) cacheGet(hash chainhash.Hash) (*meta.Data, bool, error) {
	checked, isChecked := t.cache.(checkedGetter)
	if !t.laneStrict || !isChecked {
		data, ok := t.cache.Get(hash)

		return data, ok, nil
	}

	data, ok, err := checked.GetChecked(hash)
	if err != nil {
		lane.CountStrictRefusal("txmetacache", lane.StrictCacheRead, lane.StrictReasonMalformed, 1)

		return nil, false, errors.NewProcessingError("txmeta cache entry for %s does not decode under strict lane input", hash, err)
	}

	return data, ok, nil
}

// readStrict refuses, under strict lane input, a cached entry for hash whose own lane position is
// missing or invalid, and at utxostore_laneMigration lanes one without a valid position for each of
// its parents: such an entry can only have got in before strict input, and is an error, not a miss.
func (t *TxMetaCache) readStrict(hash *chainhash.Hash, position uint64, parents []uint64, parentCount int) error {
	if !t.laneStrict {
		return nil
	}

	reason, what := lane.StrictReasonOwnMissing, "own lane position"

	if lane.Valid(position) {
		if !t.laneParents || (lane.TxPositions{Parents: parents}).HasParents(parentCount) {
			return nil
		}

		reason, what = lane.StrictReasonParentMissing, "lane position for each parent"
	}

	lane.CountStrictRefusal("txmetacache", lane.StrictCacheRead, reason, 1)

	// Evicted, so a later read misses and goes to the store instead of failing again.
	t.cache.Del(hash[:])

	return errors.NewProcessingError("txmeta cache entry for %s has no valid %s under strict lane input", hash, what)
}

// CreatingConflictEvictor forwards recovery eviction through the cache wrapper.
func (t *TxMetaCache) CreatingConflictEvictor() func([]chainhash.Hash) {
	if publisher, ok := utxo.As[utxo.CreatingConflictEvictorProvider](t.utxoStore); ok {
		return publisher.CreatingConflictEvictor()
	}

	return nil
}

// CacheStats provides statistical information about the current state of the cache.
// These statistics are useful for monitoring cache utilization and performance.
// The metrics exposed through this struct are critical for operational monitoring,
// capacity planning, and performance tuning of the transaction metadata cache.
type CacheStats struct {
	TrimCount          uint64 // Number of trim operations performed; indicates memory management activity
	TotalMapSize       uint64 // Total size of all map buckets in the cache; reflects memory consumption
	TotalElementsAdded uint64 // Cumulative count of all elements added to the cache; measures total throughput

	// EntriesCount is the current number of entries in the cache map.
	// This includes both valid and stale entries.
	// Use ValidEntriesCount for the actual number of readable entries.
	// EntriesCount uint64

	// ValidEntriesCount is the number of valid (readable) entries.
	// This equals CurrentGenEntries + PreviousGenEntries.
	ValidEntriesCount uint64

	// CurrentGenEntries is the count of entries written in the current generation.
	CurrentGenEntries uint64

	// PreviousGenEntries is the count of valid entries from the previous generation
	// that have not yet been overwritten.
	PreviousGenEntries uint64

	// LaneWaits counts the times a lockfree-cache writer found every lane busy.
	LaneWaits uint64

	// Evictions is the number of entries the cache dropped to make room (ring
	// wraps); only the lockfree cache reports it. Explicit deletes are counted
	// in the cache's own metrics.
	Evictions uint64

	Bytes         uint64
	CapacityBytes uint64
}

// BucketType defines the allocation strategy for the cache's internal buckets.
// This affects memory usage patterns and performance characteristics of the cache.
// The choice of bucket type has significant implications for memory allocation,
// startup time, and runtime performance in high-throughput environments.
type BucketType int

const (
	// Unallocated indicates that memory for buckets will be allocated on demand.
	// This strategy minimizes initial memory usage and is suitable for environments
	// with constrained resources or where cache usage patterns are unpredictable.
	// However, it may lead to more frequent memory allocations during operation.
	Unallocated BucketType = iota

	// Preallocated indicates that memory for buckets will be allocated upfront.
	// This strategy improves runtime performance by avoiding allocations during
	// high-throughput operations, but increases initial memory consumption and
	// startup time. Recommended for production environments with predictable load.
	Preallocated

	// Trimmed indicates that the cache should maintain a trimmed state,
	// which can help control memory usage. This strategy periodically removes
	// less frequently used entries to maintain a smaller memory footprint.
	// Suitable for long-running services with memory constraints.
	Trimmed

	// Native uses Go's native map (Swiss Tables in Go 1.24+) for the bucket index
	// instead of the dolthub Swiss map. Recommended for general-purpose use as it
	// benefits from Go runtime optimisations and avoids external dependencies.
	// Offers the best read/write throughput in most workloads.
	Native

	// Pointer selects the experimental pointer-backed cache implementation
	// (see pointer_cache.go). Entries are stored as *meta.Data with no
	// serialisation on write or deserialisation on read; eviction is per-shard
	// FIFO via a fixed-size key ring.
	//
	// Trade-off vs the other bucket types: every live entry is a Go heap
	// allocation reachable from a sharded map, so GC scan cost grows with the
	// number of cached entries. Use only behind benchmark gating until the
	// trade-off is measured for your workload.
	Pointer

	// Lockfree selects LaneCache (lockfree_lanes.go): off-heap per-writer
	// rings with a set-associative index, lock-free reads and writes, and no
	// index rebuild when a ring wraps. Pair it with GetMetaCachedInto for reads that allocate
	// nothing per entry. Like ImprovedCache, its off-heap memory is never
	// unmapped; a cache lives for the life of the process.
	Lockfree
)

// NewTxMetaCache creates a new transaction metadata cache that wraps an existing UTXO store.
// The cache intercepts and handles transaction metadata operations to improve performance
// while maintaining the same interface as the underlying store.
//
// Parameters:
// - ctx: Context for lifecycle management and cancellation
// - tSettings: Teranode settings containing cache configuration parameters
// - logger: Logger for operational logging and diagnostics
// - utxoStore: The underlying UTXO store that this cache will wrap
// - bucketType: Strategy for memory allocation in the cache (Unallocated, Preallocated, or Trimmed)
// - maxMBOverride: Optional override for the cache size in MB (defaults to config value if not provided)
//
// Returns:
// - A utxo.Store interface that can be used in place of the original store
// - Error if initialization fails
//
// The function registers the cache with the package-level Prometheus updater, which publishes
// aggregate metrics for all active TxMetaCache instances in the process.
func NewTxMetaCache(
	ctx context.Context,
	tSettings *settings.Settings,
	logger ulogger.Logger,
	utxoStore utxo.Store,
	bucketType BucketType,
	maxMBOverride ...int,
) (utxo.Store, error) {
	if _, ok := utxoStore.(*TxMetaCache); ok {
		// txMetaStore is a TxMetaCache, this is not allowed
		return nil, errors.NewServiceError("Cannot use TxMetaCache as the underlying store for TxMetaCache")
	}

	if tSettings.SubtreeValidation.TxMetaTombstoneWindow <= 0 {
		// a non-positive window forgets every demotion at once, so writes re-cache demoted txs
		return nil, errors.NewConfigurationError("subtreevalidation_txMetaTombstoneWindow must be positive, got %s", tSettings.SubtreeValidation.TxMetaTombstoneWindow)
	}

	initPrometheusMetrics()

	// base size (MB) from the tagged setting
	maxMB := tSettings.SubtreeValidation.TxMetaCacheMaxMB
	// override if caller passed one
	if len(maxMBOverride) > 0 && maxMBOverride[0] > 0 {
		maxMB = maxMBOverride[0]
	}

	var cache cacheBackend

	if bucketType == Pointer {
		pc, err := NewPointerCache(maxMB * 1024 * 1024)
		if err != nil {
			return nil, errors.NewProcessingError("error creating pointer cache", err)
		}

		pc.parents = tSettings.UtxoStore.LaneMigration.StoresReorgFiles()
		cache = pc
	} else if bucketType == Lockfree {
		lc, err := NewLaneCache(maxMB * 1024 * 1024)
		if err != nil {
			return nil, errors.NewProcessingError("error creating lock-free cache", err)
		}

		cache = &lockFreeBackend{cache: lc, positions: tSettings.UtxoStore.LaneMigration.Stamps(), parents: tSettings.UtxoStore.LaneMigration.StoresReorgFiles()}
	} else {
		LogCacheConfig(logger, BucketsCount, MapInitialCapacity)

		c, err := New(maxMB*1024*1024, bucketType, tSettings.SubtreeValidation.TxMetaCacheTrimRatio)
		if err != nil {
			return nil, errors.NewProcessingError("error creating cache", err)
		}

		cache = &improvedCacheBackend{cache: c, positions: tSettings.UtxoStore.LaneMigration.Stamps(), parents: tSettings.UtxoStore.LaneMigration.StoresReorgFiles()}
	}

	const percentageOfGlobalBlockHeightRetentionToKeep = 10

	var noOfBlocksToKeepInTxMetaCache uint32

	if tSettings.GlobalBlockHeightRetention < percentageOfGlobalBlockHeightRetentionToKeep {
		noOfBlocksToKeepInTxMetaCache = 1
	} else {
		noOfBlocksToKeepInTxMetaCache = tSettings.GlobalBlockHeightRetention / percentageOfGlobalBlockHeightRetentionToKeep
	}

	m := &TxMetaCache{
		utxoStore:                     utxoStore,
		cache:                         cache,
		metrics:                       metrics{},
		logger:                        logger,
		noOfBlocksToKeepInTxMetaCache: noOfBlocksToKeepInTxMetaCache,
		tombstones:                    newTombstones(tSettings.SubtreeValidation.TxMetaTombstoneWindow, time.Now),
		laneShadow:                    tSettings.UtxoStore.LaneMigration.Stamps(),
		laneStrict:                    tSettings.UtxoStore.LaneStrict(),
		laneParents:                   tSettings.UtxoStore.LaneMigration.StoresReorgFiles(),
	}

	if bucketType == Pointer {
		logger.Infof("txMetaCache: pointer-backed mode active (experimental) — %d MB", maxMB)
	}

	unregisterMetrics := registerTxMetaCacheMetrics(m)
	go func() {
		<-ctx.Done()
		unregisterMetrics()
	}()

	return m, nil
}

// SetCache adds or updates transaction metadata in the cache for a given transaction hash.
// Eviction is handled by the backend (FIFO ring per shard for both ImprovedCache and
// PointerCache); no explicit expiration metadata is recorded with the entry.
//
// Parameters:
// - hash: Transaction hash to use as the cache key
// - txMeta: Transaction metadata to store in the cache
//
// Returns:
// - Error if the cache operation fails
func (t *TxMetaCache) SetCache(hash *chainhash.Hash, txMeta *meta.Data) error {
	if t.laneStrict && !lane.Valid(txMeta.LanePosition) {
		lane.CountStrictRefusal("txmetacache", lane.StrictCacheAdmit, lane.StrictReasonOwnMissing, 1)

		return errors.NewProcessingError("txmeta cache refused %s without a valid own lane position under strict lane input", hash)
	}

	if !t.hasParentPositions(txMeta) {
		lane.CountStrictRefusal("txmetacache", lane.StrictCacheAdmit, lane.StrictReasonParentMissing, 1)

		return errors.NewProcessingError("txmeta cache refused %s without a valid lane position for each parent under strict lane input", hash)
	}

	if t.skipTombstoned(hash[:]) {
		return nil
	}

	err := t.cache.Set(hash, txMeta)
	t.evictTombstoned(hash[:])

	if err != nil {
		return err
	}

	t.metrics.insertions.Add(1)

	return nil
}

// SetCacheFromBytes adds or updates transaction metadata in the cache using raw byte slices.
// This is a lower-level alternative to SetCache that avoids unnecessary conversions
// when the cache key and metadata are already available as byte slices.
//
// Parameters:
// - key: Raw byte slice to use as the cache key (typically a transaction hash)
// - txMetaBytes: Serialized transaction metadata to store in the cache
//
// Returns:
// - Error if the cache operation fails
func (t *TxMetaCache) SetCacheFromBytes(key, txMetaBytes []byte) error {
	if err := t.admitStrict([][]byte{txMetaBytes}); err != nil {
		return err
	}

	if t.skipTombstoned(key) {
		return nil
	}

	err := t.cache.SetFromBytes(key, txMetaBytes)
	t.evictTombstoned(key)

	if err != nil {
		return err
	}

	t.metrics.insertions.Add(1)

	return nil
}

// SetCacheMulti performs a batch operation to add or update multiple transaction metadata
// entries in the cache simultaneously. This is more efficient than calling SetCacheFromBytes
// multiple times when many transactions need to be cached at once.
//
// Parameters:
// - keys: Slice of raw byte slices to use as cache keys (typically transaction hashes)
// - values: Slice of serialized transaction metadata to store in the cache, corresponding to keys
//
// Returns:
// - Error if the batch cache operation fails
func (t *TxMetaCache) SetCacheMulti(keys [][]byte, values [][]byte) error {
	if err := t.admitStrict(values); err != nil {
		return err
	}

	keys, values, _ = t.withoutTombstoned(keys, values, nil)

	err := t.cache.SetMultiFromBytes(keys, values)
	t.evictTombstoned(keys...)

	if err != nil {
		return err
	}

	t.metrics.insertions.Add(uint64(len(keys)))

	return nil
}

// SetCacheMultiSequential is the partition-aware twin of SetCacheMulti. It
// delegates to ImprovedCache.SetMultiSequential, which performs all
// bucket writes on the calling goroutine without errgroup fan-out.
//
// Use this in receivers that already have parallelism elsewhere (one
// goroutine per Kafka partition, partitions aligned with disjoint cache
// bucket ranges). See SetMultiSequential's doc for the throughput rationale.
func (t *TxMetaCache) SetCacheMultiSequential(keys [][]byte, values [][]byte) error {
	if len(keys) == 0 {
		return nil
	}

	if err := t.admitStrict(values); err != nil {
		return err
	}

	keys, values, _ = t.withoutTombstoned(keys, values, nil)

	err := t.cache.SetMultiSequential(keys, values)
	t.evictTombstoned(keys...)

	if err != nil {
		return err
	}

	t.metrics.insertions.Add(uint64(len(keys)))

	return nil
}

// SetCacheMultiSequentialWithHashes is SetCacheMultiSequential with caller-
// supplied xxhash values, allowing the v2 txmeta receiver to skip its own
// xxhash by reading the hash from the wire format. hashes[i] MUST equal
// xxhash.Sum64(keys[i]) — see ImprovedCache.SetMultiSequentialWithHashes.
func (t *TxMetaCache) SetCacheMultiSequentialWithHashes(keys [][]byte, values [][]byte, hashes []uint64) error {
	if len(keys) == 0 {
		return nil
	}

	if err := t.admitStrict(values); err != nil {
		return err
	}

	keys, values, hashes = t.withoutTombstoned(keys, values, hashes)

	err := t.cache.SetMultiSequentialWithHashes(keys, values, hashes)
	t.evictTombstoned(keys...)

	if err != nil {
		return err
	}

	t.metrics.insertions.Add(uint64(len(keys)))

	return nil
}

// SetCacheMultiValuesRaw stores values as given (no block height is appended)
// on the calling goroutine. It deliberately avoids SetMultiFromBytes: its
// per-bucket goroutine fan-out, run from every concurrent BatchDecorate under a
// miss burst, flooded the scheduler and the bucket locks and starved the Kafka
// txmeta handler.
func (t *TxMetaCache) SetCacheMultiValuesRaw(keys [][]byte, values [][]byte) error {
	if err := t.admitStrict(values); err != nil {
		return err
	}

	keys, values, _ = t.withoutTombstoned(keys, values, nil)

	err := t.cache.SetMultiSequential(keys, values)
	t.evictTombstoned(keys...)

	if err != nil {
		return err
	}

	t.metrics.insertions.Add(uint64(len(keys)))

	return nil
}

// GetMetaCached retrieves transaction metadata from the cache without falling back to the
// underlying store — callers receive nothing if the entry is absent and do not
// fall back to the UTXO store from this method (use GetMeta for that).
//
// Parameters:
// - ctx: Context for the operation (unused; kept for symmetry with GetMeta)
// - hash: Transaction hash to use as the cache key
//
// Returns:
//   - *meta.Data, true on a cache hit. The returned pointer is shared with
//     every other concurrent reader in pointer mode and freshly allocated in
//     byte mode; in both cases callers must treat it as read-only.
//   - nil, false on miss. No error is returned — a miss is the normal path.
//
// Hit/miss counts are exposed via the standard txmetacache Prometheus metrics.
func (t *TxMetaCache) GetMetaCached(_ context.Context, hash chainhash.Hash) (*meta.Data, bool) {
	d, ok := t.cache.Get(hash)
	if !ok || t.tombstones.contains(hash[:]) {
		t.metrics.misses.Add(1)
		return nil, false
	}

	t.metrics.hits.Add(1)

	return d, true
}

// GetMetaCachedMulti is GetMetaCached for many hashes: out[i] is the cached
// entry for hashes[i], or nil on a miss. Lookups that share a cache bucket take
// its read lock once, so pass hashes grouped by ProbeRangeOf to get the
// benefit. keyHashes, if non-nil, holds KeyHash(&hashes[i]) so the cache does
// not hash them again. Same read-only contract as GetMetaCached.
func (t *TxMetaCache) GetMetaCachedMulti(_ context.Context, hashes []chainhash.Hash, keyHashes []uint64, out []*meta.Data) {
	t.cache.GetMulti(hashes, keyHashes, out)

	for _, i := range t.tombstones.matchesHashes(hashes, nil) {
		out[i] = nil
	}

	hits := 0

	for _, d := range out[:len(hashes)] {
		if d != nil {
			hits++
		}
	}

	t.metrics.hits.Add(uint64(hits))                 //nolint:gosec // non-negative count
	t.metrics.misses.Add(uint64(len(hashes) - hits)) //nolint:gosec // non-negative count
}

// intoScratch is GetMetaCachedInto's per-call working memory: the serialised
// entries and their spans. Nothing decoded keeps a reference to it, so it is
// pooled. (Allocations over 32 KB come from the heap under one global lock;
// allocating these per call serialised every concurrent reader on it.)
type intoScratch struct {
	raw   []byte
	spans [][2]int
}

var intoScratchPool = sync.Pool{
	New: func() any { return &intoScratch{} },
}

// intoScratchMaxRetain caps the raw buffer kept in the pool, so one oversized
// batch does not pin its buffer for the life of the process.
const intoScratchMaxRetain = 4 * 1024 * 1024

// intoScratchBytesPerEntry is the room reserved per lookup when a scratch has
// to grow: a little above a typical entry (fee, size, flags and one or two
// parents). The pool loses its scratches on every GC; reserving for the batch
// up front replaces the doubling growth the reads would otherwise go through.
const intoScratchBytesPerEntry = 128

// reserve makes sure raw has room for n entries, up to intoScratchMaxRetain.
func (sc *intoScratch) reserve(n int) {
	need := min(n*intoScratchBytesPerEntry, intoScratchMaxRetain)
	if cap(sc.raw) < need {
		sc.raw = make([]byte, 0, need)
	}
}

// Decoded parent hashes and vouts are carved from chunks that are never
// reused, because callers keep the TxInpoints. A chunk is held by a per-P
// carver in intoCarverPool until it is used up, so the heap's global span lock
// is taken once per chunk (a few thousand lookups) rather than once per
// call: allocating a slab per call serialised every concurrent reader on that
// lock once more than ~32 readers ran. A chunk stays alive while any caller
// still holds a TxInpoints carved from it; idle carvers are dropped on GC.
const (
	intoParentChunk = 256 * 1024 / chainhash.HashSize
	intoVoutChunk   = 256 * 1024 / 4
)

type intoCarver struct {
	parents   []chainhash.Hash
	vouts     []uint32
	positions []uint64 // parents' lane positions, at utxostore_laneMigration lanes only
	// headers holds the slice headers that results' ParentLanePositions point at, one per hit with
	// positions, at utxostore_laneMigration lanes only
	headers [][]uint64
}

var intoCarverPool = sync.Pool{
	New: func() any { return &intoCarver{} },
}

// take returns room for at least needP parent hashes and needV vout words,
// starting a new chunk when the current one is too short.
func (cv *intoCarver) take(needP, needV int) ([]chainhash.Hash, []uint32) {
	if needP > len(cv.parents) {
		cv.parents = make([]chainhash.Hash, max(needP, intoParentChunk))
	}

	if needV > len(cv.vouts) {
		cv.vouts = make([]uint32, max(needV, intoVoutChunk))
	}

	return cv.parents, cv.vouts
}

// takePositions returns room for at least n parent lane positions, starting a new
// chunk when the current one is too short.
func (cv *intoCarver) takePositions(n int) []uint64 {
	if n > len(cv.positions) {
		cv.positions = make([]uint64, max(n, intoParentChunk))
	}

	return cv.positions
}

// header stores positions' slice header in the current chunk and returns where, starting a new
// chunk when the current one is used up. An element is handed out once.
func (cv *intoCarver) header(positions []uint64) *[]uint64 {
	if len(cv.headers) == 0 {
		cv.headers = make([][]uint64, intoParentChunk)
	}

	h := &cv.headers[0]
	*h, cv.headers = positions, cv.headers[1:]

	return h
}

// advance marks np parents and nv vouts as handed out.
func (cv *intoCarver) advance(np, nv int) {
	cv.parents, cv.vouts = cv.parents[np:], cv.vouts[nv:]
}

// GetMetaCachedInto looks up hashes and decodes each hit into out[i], setting
// found[i]. It allocates no *meta.Data: hits' parent hashes and vouts are
// decoded into shared chunks (see intoCarver) that the returned TxInpoints
// reference, each capped to its own entry. Chunks are never reused, so results
// may be kept for as long as the caller likes.
//
// keyHashes, if non-nil, holds KeyHash(&hashes[i]) and saves backends that place
// entries by it from hashing again (see GetMetaCachedMulti).
//
// Entries that fail to decode are evicted and count as misses. Under strict lane
// input every entry that does not decode, or carries no valid own lane position, is
// evicted and left unfound, and after the whole batch the call returns an error
// naming how many, with the hits counted. Otherwise it returns the number of hits, or an error if out, found
// or a non-nil keyHashes is shorter than hashes. Only a call that returns no
// error updates the hit and miss metrics, once.
func (t *TxMetaCache) GetMetaCachedInto(_ context.Context, hashes []chainhash.Hash, keyHashes []uint64, out []CachedMeta, found []bool) (int, error) {
	n := len(hashes)
	if len(out) < n || len(found) < n || (keyHashes != nil && len(keyHashes) < n) {
		return 0, errors.NewProcessingError("GetMetaCachedInto: %d hashes but room for %d results and %d flags", n, len(out), len(found))
	}

	if n == 0 {
		return 0, nil
	}

	sc := intoScratchPool.Get().(*intoScratch)

	defer func() {
		if cap(sc.raw) > intoScratchMaxRetain {
			sc.raw = nil
		}

		sc.raw = sc.raw[:0]
		intoScratchPool.Put(sc)
	}()

	if cap(sc.spans) < n {
		sc.spans = make([][2]int, n)
	}

	spans := sc.spans[:n]

	sc.reserve(n)
	t.cache.GetRawMulti(hashes, keyHashes, &sc.raw, spans)

	for _, i := range t.tombstones.matchesHashes(hashes, nil) {
		spans[i] = [2]int{-1, -1}
	}

	carver := intoCarverPool.Get().(*intoCarver)
	defer intoCarverPool.Put(carver)

	hits := 0

	// Under strict lane input, how many present entries were refused and the first refusal. The
	// whole batch is walked first, so every bad entry is evicted and counted and one retry of the
	// batch reads them all from the store, rather than one retry per bad entry.
	var (
		refused      int
		firstRefusal error
	)

	refuse := func(i int, err error) {
		out[i], found[i] = CachedMeta{}, false
		refused++

		if firstRefusal == nil {
			firstRefusal = err
		}
	}

	for i, sp := range spans {
		if sp[0] < 0 {
			out[i], found[i] = CachedMeta{}, false
			continue
		}

		entry := sc.raw[sp[0]:sp[1]]
		needParents, needVouts, needPositions := metaArenaNeed(entry)
		parents, vouts := carver.take(needParents, needVouts)

		var positions []uint64
		if t.laneParents {
			positions = carver.takePositions(needPositions)
		}

		m, held, np, nv, err := decodeCachedMeta(entry, parents, vouts, positions)
		if err != nil {
			t.cache.Del(hashes[i][:])

			if t.laneStrict {
				// A present entry that does not decode is an error, not a miss.
				lane.CountStrictRefusal("txmetacache", lane.StrictCacheRead, lane.StrictReasonMalformed, 1)
				refuse(i, errors.NewProcessingError("txmeta cache entry for %s does not decode under strict lane input", hashes[i], err))

				continue
			}

			out[i], found[i] = CachedMeta{}, false

			continue
		}

		if err = t.readStrict(&hashes[i], m.LanePosition, held, len(m.TxInpoints.ParentTxHashes)); err != nil {
			refuse(i, err)

			continue
		}

		// The decoder above already walked the entry to an exact 8-byte own position, which
		// readStrict checked, but it ignores flag bits past the five it decodes; strict input
		// refuses those, as admission and the single read do.
		if t.laneStrict && entry[16]&^0b11111 != 0 {
			lane.CountStrictRefusal("txmetacache", lane.StrictCacheRead, lane.StrictReasonMalformed, 1)
			t.cache.Del(hashes[i][:])
			refuse(i, errors.NewProcessingError("txmeta cache entry for %s has unknown flag bits under strict lane input", hashes[i]))

			continue
		}

		carver.advance(np, nv)

		if held != nil {
			carver.positions = carver.positions[len(held):]
			m.ParentLanePositions = carver.header(held)
		}

		out[i], found[i] = m, true
		hits++
	}

	if refused > 0 {
		return hits, errors.NewProcessingError("txmeta cache refused %d of %d present entries under strict lane input, each evicted; the first", refused, refused+hits, firstRefusal)
	}

	t.metrics.hits.Add(uint64(hits))       //nolint:gosec // non-negative count
	t.metrics.misses.Add(uint64(n - hits)) //nolint:gosec // non-negative count

	return hits, nil
}

// ProbeRanges is the number of disjoint, contiguous cache bucket ranges that
// batched cache lookups are grouped by (see ProbeRangeOf). With the production
// bucket count each range spans 32 buckets.
const ProbeRanges = min(256, BucketsCount)

// KeyHash is the hash the cache places a transaction's entry by.
func KeyHash(hash *chainhash.Hash) uint64 {
	return xxhash.Sum64(hash[:])
}

// ProbeRangeOf returns the bucket range of the entry whose KeyHash is
// keyHash. Grouping a large lookup by range and handing each group to
// GetMetaCachedMulti makes every bucket's read lock be taken once per group
// instead of once per key.
func ProbeRangeOf(keyHash uint64) int {
	return int(keyHash % BucketsCount / (BucketsCount / ProbeRanges))
}

// BucketLocality reports whether grouping a large lookup by ProbeRangeOf pays
// off on this cache's backend. The bucketed backends take a lock per bucket,
// so a grouped batch takes each lock once. The lockfree cache has one global
// index and no locks; for it the grouping only scatters the caller's result
// writes, and it ignores keyHashes.
func (t *TxMetaCache) BucketLocality() bool {
	_, lockfree := t.cache.(*lockFreeBackend)

	return !lockfree
}

// GetMeta retrieves transaction metadata for a given transaction hash, first checking the cache
// and falling back to the underlying store if needed.
//
// Parameters:
// - ctx: Context for the operation
// - hash: Transaction hash to retrieve metadata for
// - data: Pre-allocated meta.Data struct to populate with the retrieved metadata
//
// Returns:
// - Error if retrieval fails
//
// This is one of the primary interface methods that proxies calls to the underlying store
// with a caching layer in between for improved performance.
func (t *TxMetaCache) GetMeta(ctx context.Context, hash *chainhash.Hash, data *meta.Data) error {
	cached, ok, err := t.cacheGet(*hash)
	if err != nil && !t.tombstones.contains(hash[:]) {
		return err
	}

	if ok && !t.tombstones.contains(hash[:]) {
		// In pointer mode the cache hands out the same *meta.Data to every
		// concurrent reader. *data = *cached copies the struct but
		// ParentTxHashes still points at the cache's backing slice — a
		// caller doing append(data.TxInpoints.ParentTxHashes, …) would
		// corrupt every other reader. Deep-clone TxInpoints to break the
		// aliasing. Byte mode is unaffected (its Get returns a freshly
		// allocated *meta.Data already), and the hot validator path uses
		// GetMetaCached which keeps the shared-pointer read-only contract.
		if _, isPointer := t.cache.(*PointerCache); isPointer {
			inpoints, err := cloneTxInpoints(cached.TxInpoints)
			if err != nil {
				// Clone failure is pathological (the cached entry was
				// already cloned on insert). Treat as a cache miss so the
				// caller gets a fresh copy from the underlying store
				// instead of aliased data.
				t.metrics.misses.Add(1)
				goto fromStore
			}

			*data = *cached
			data.TxInpoints = inpoints
			data.ParentLanePositions = slices.Clone(cached.ParentLanePositions)
		} else {
			*data = *cached
		}

		if err := t.readStrict(hash, data.LanePosition, data.ParentLanePositions, len(data.TxInpoints.ParentTxHashes)); err != nil {
			return err
		}

		t.metrics.hits.Add(1)
		data.BlockIDs = make([]uint32, 0) // expected behavior, needs to be non-nil

		return nil
	}

fromStore:

	t.metrics.misses.Add(1)
	t.logger.Warnf("txMetaCache GetMeta miss for %s", hash.String())

	if err := t.utxoStore.GetMeta(ctx, hash, data); err != nil {
		return err
	}

	t.metrics.getOrigin.Add(1)

	// add to cache, but only if the blockIDs have not been set and the tx is not conflicting.
	// GetMeta reads no lane position, so at shadow it caches nothing unless the position came with
	// it: an entry without the position would be a hit that leaves the transaction out of its
	// subtree's lane bitmaps. Every GetMeta for the transaction reads the store until a read that
	// names fields.LanePosition, subtree validation's BatchDecorate, caches it with its position.
	// At lanes the same holds for the parents' positions.
	if len(data.BlockIDs) == 0 && !data.Conflicting && (!t.laneShadow || lane.Valid(data.LanePosition)) && t.hasParentPositions(data) {
		// don't return errors from SetCache, as it is not critical if the cache fails to set
		_ = t.SetCache(hash, data)
	}

	return nil
}

// Get retrieves transaction data from the underlying store.
// It never uses a caching mechanism, because the Get function by default
// returns fields that are never cached in the txmetacache
//
// Parameters:
// - ctx: Context for the operation
// - hash: Hash of the transaction to retrieve metadata for
// - fields: Optional list of specific metadata fields to retrieve
//
// Returns:
// - Transaction data if found
// - Error if retrieval fails
func (t *TxMetaCache) Get(ctx context.Context, hash *chainhash.Hash, f ...fields.FieldName) (*meta.Data, error) {
	return t.utxoStore.Get(ctx, hash, f...)
}

const (
	metaBytesBufInitialCapacity = 256
	metaBytesBufMaxRetain       = 64 * 1024
)

// metaBytesBufPool recycles the per-transaction MetaBytes serialization buffers
// used to repopulate the cache in BatchDecorate. The initial capacity covers the
// common single-parent transaction (17-byte header + a few dozen inpoint bytes)
// with headroom; larger transactions grow their buffer on first use.
var metaBytesBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, metaBytesBufInitialCapacity)
		return &b
	},
}

// putMetaBytesBuf returns a buffer to metaBytesBufPool, mirroring the max-retain
// guard on putTxMetaCacheReadBuffer: an occasional large-parent tx must not pin a
// hundreds-of-KB backing array in the pool forever and ratchet up process RSS, so
// any buffer grown past metaBytesBufMaxRetain is dropped for a fresh initial-cap one.
func putMetaBytesBuf(bp *[]byte) {
	if cap(*bp) > metaBytesBufMaxRetain {
		*bp = make([]byte, 0, metaBytesBufInitialCapacity)
	} else {
		*bp = (*bp)[:0]
	}

	metaBytesBufPool.Put(bp)
}

// UnderlyingStore returns the store this cache wraps, so a caller that knows its
// reads cannot benefit from caching can go straight to the origin.
//
// The block-validation path is the case this exists for: it reads a whole
// block's transactions exactly once, and setMined evicts them immediately
// afterwards, so routing it through the cache only serializes and inserts
// entries that are never read back — and evicts the ingest path's hot working
// set to make room. Measured on the scaling cluster while revalidating a single
// block: 0 cache hits against ~755k insertions/s.
//
// Callers must not use this to bypass the cache for writes or for reads that
// could be served from it; it is a read-through escape hatch only.
func (t *TxMetaCache) UnderlyingStore() utxo.Store {
	return t.utxoStore
}

// BatchDecorate retrieves metadata for multiple transactions in a single batch operation.
// This is more efficient than calling Get for each transaction individually.
//
// Parameters:
// - ctx: Context for the operation
// - hashes: List of unresolved transaction metadata objects to populate
// - fields: Optional list of specific metadata fields to retrieve
//
// Returns:
// - Error if the batch operation fails
//
// The method optimizes retrieval by first checking the cache for each transaction,
// then batching any cache misses into a single call to the underlying store.
func (t *TxMetaCache) BatchDecorate(ctx context.Context, hashes []*utxo.UnresolvedMetaData, readFields ...fields.FieldName) error {
	if err := t.utxoStore.BatchDecorate(ctx, hashes, readFields...); err != nil {
		return err
	}

	// A coinbase has no parents, so empty inpoints say nothing about whether they were read. Its
	// meta is complete only when the read asked for them: a reduced-field read can ask for the
	// coinbase flag and not the inpoints.
	inpointsRead := len(readFields) == 0 || slices.Contains(readFields, fields.TxInpoints)

	t.metrics.getOrigin.Add(uint64(len(hashes)))

	// Batch cache population: build keys/values once and hand them to writeBack.
	// Note: values are serialized the same way SetCache() does (meta.CacheBytesInto).
	keys := make([][]byte, 0, len(hashes))
	values := make([][]byte, 0, len(hashes))

	// The per-tx MetaBytes serialization buffers are recycled through a pool:
	// writeBack copies the value bytes into the cache's
	// own chunk storage before returning, so each buffer is dead afterwards.
	// They are held in `values` until then, so return them only after the cache
	// write completes (deferred), not per iteration.
	bufPtrs := make([]*[]byte, 0, len(hashes))

	defer func() {
		for _, bp := range bufPtrs {
			putMetaBytesBuf(bp)
		}
	}()

	for _, data := range hashes {
		if data == nil || data.Data == nil {
			continue
		}

		if len(data.Data.BlockIDs) > 0 || data.Data.Conflicting {
			// Skip transactions that have already been mined or are marked as conflicting
			continue
		}

		// Never cache a partial meta. A cached entry must be complete enough to
		// serialize for subtree validation, which requires TxInpoints (the parent
		// tx hashes). A reduced-field BatchDecorate (one asking only for
		// BlockIDs and BlockHeights, say) leaves TxInpoints
		// empty, so caching it would poison the cache: a later subtree-meta
		// serialize rejects the inpoints-less node and the block wedges forever.
		// Every non-coinbase tx has at least one parent, so empty ParentTxHashes
		// here means the field was not populated; skip caching it and let the
		// store (which can reconstruct inpoints from its inputs) serve the read.
		if len(data.Data.TxInpoints.ParentTxHashes) == 0 && (!data.Data.IsCoinbase || !inpointsRead) {
			continue
		}

		// Under strict lane input only an entry with its own position may go in. A read that did
		// not name fields.LanePosition brings none; its caller decides whether that is an error.
		// Nor may one of a record still being created or rolled back: the cache refuses its flag
		// bit, and with it the whole batch.
		if t.laneStrict && (!lane.Valid(data.Data.LanePosition) || data.Data.Creating || data.Data.RollingBack) {
			continue
		}

		// The same at lanes for the parents' positions.
		if !t.hasParentPositions(data.Data) {
			continue
		}

		if len(data.Data.TxInpoints.ParentTxHashes) > 48 {
			t.logger.Warnf("stored tx meta maybe too big for txmeta cache, size: %d, parent hash count: %d", data.Data.SizeInBytes, len(data.Data.TxInpoints.ParentTxHashes))
		}

		// Serialize into a pooled buffer; the cache copies it on insert.
		bufPtr := metaBytesBufPool.Get().(*[]byte)

		// The cache form: MetaBytes, and the lane positions when the read asked for them.
		txMetaBytes, err := cacheFormInto(data.Data, t.laneParents, (*bufPtr)[:0])
		if err != nil {
			putMetaBytesBuf(bufPtr)

			if errors.Is(err, errors.ErrProcessing) {
				t.logger.Debugf("error serializing txMeta for [%s]: %v", data.Hash.String(), err)
			} else {
				t.logger.Errorf("error serializing txMeta for [%s]: %v", data.Hash.String(), err)
			}

			continue
		}

		*bufPtr = txMetaBytes // keep the (possibly grown) backing array for reuse
		bufPtrs = append(bufPtrs, bufPtr)

		keys = append(keys, data.Hash.CloneBytes())
		values = append(values, txMetaBytes)
	}

	if len(keys) > 0 {
		if err := t.writeBack(keys, values); err != nil {
			// Preserve prior behavior: cache population failures are logged but don't fail BatchDecorate.
			if errors.Is(err, errors.ErrProcessing) {
				t.logger.Debugf("error setting cache batch for %d txMeta entries: %v", len(keys), err)
			} else {
				t.logger.Errorf("error setting cache batch for %d txMeta entries: %v", len(keys), err)
			}
		}
	}

	return nil
}

// SetMined marks a transaction as mined in the underlying store and evicts it
// from the cache. The cache is populated on read only for txs with no block IDs
// and not flagged conflicting (see GetMeta), so a newly mined tx must not stay
// in the cache; subsequent reads will go through to the store.
//
// Parameters:
// - ctx: Context for the operation
// - hash: Hash of the transaction to mark as mined
// - minedBlockInfo: Information about the block where the transaction was mined
//
// Returns:
// - The block IDs returned by the underlying store for this tx
// - Error if the underlying store fails
func (t *TxMetaCache) SetMined(ctx context.Context, hash *chainhash.Hash, minedBlockInfo utxo.MinedBlockInfo) ([]uint32, error) {
	blockIDsMap, err := t.SetMinedMulti(ctx, []*chainhash.Hash{hash}, minedBlockInfo)
	if err != nil {
		return nil, err
	}

	return blockIDsMap[*hash], nil
}

// SetMinedMulti marks transactions as mined in the underlying store and evicts
// them from the cache. The cache read path skips entries with block IDs (see
// GetMeta), so mined txs must not remain in the cache; subsequent reads go to
// the store. Eviction is best-effort: Delete never errors.
//
// Parameters:
// - ctx: Context for the operation
// - hashes: List of transaction hashes to mark as mined
// - minedBlockInfo: Information about the block where the transactions were mined
//
// Returns:
// - The store's blockIDsMap on success
// - Error if the underlying store fails
func (t *TxMetaCache) SetMinedMulti(ctx context.Context, hashes []*chainhash.Hash, minedBlockInfo utxo.MinedBlockInfo) (map[chainhash.Hash][]uint32, error) {
	blockIDsMap, err := t.utxoStore.SetMinedMulti(ctx, hashes, minedBlockInfo)
	if err != nil {
		return nil, err
	}

	// Defensive postcondition (see stores/utxo/Interface.go SetMinedMulti
	// docstring): as an implementation of utxo.Store, re-verify coverage even
	// when the wrapped store says success. Catches regressions in any backend
	// before the cache layer hides them.
	if !minedBlockInfo.UnsetMined {
		for _, h := range hashes {
			bIDs, ok := blockIDsMap[*h]
			if !ok {
				return nil, errors.NewTxNotFoundError("setMinedMulti coverage gap: tx absent from store result", h.String())
			}

			found := false
			for _, bID := range bIDs {
				if bID == minedBlockInfo.BlockID {
					found = true
					break
				}
			}

			if !found {
				return nil, errors.NewProcessingError("setMinedMulti coverage gap: tx present but missing current blockID", h.String())
			}
		}
	}

	for _, hash := range hashes {
		_ = t.Delete(ctx, hash)
	}

	return blockIDsMap, nil
}

// SetMinedMultiParallel marks multiple transactions as mined in a specific block using parallel processing.
// This method provides better performance for large transaction batches by distributing the work
// across multiple goroutines.
//
// Parameters:
// - ctx: Context for the operation
// - hashes: List of transaction hashes to mark as mined
// - blockID: ID of the block where the transactions were mined
//
// Returns:
// - Error if updating the cache for any transaction fails
func (t *TxMetaCache) SetMinedMultiParallel(ctx context.Context, hashes []*chainhash.Hash, blockID uint32) (err error) {
	err = t.setMinedInCacheParallel(ctx, hashes, blockID)
	if err != nil {
		return err
	}

	return nil
}

func (t *TxMetaCache) GetUnminedTxIterator() (utxo.UnminedTxIterator, error) {
	return nil, errors.NewProcessingError("not implemented")
}

func (t *TxMetaCache) ScanInconsistentUnminedTxs() (utxo.ConsistencyScanIterator, error) {
	return nil, errors.NewProcessingError("not implemented")
}

func (t *TxMetaCache) GetPrunableUnminedTxIterator(cutoffBlockHeight uint32) (utxo.UnminedTxIterator, error) {
	return t.utxoStore.GetPrunableUnminedTxIterator(cutoffBlockHeight)
}

func (t *TxMetaCache) GetConflictingTxIterator() (utxo.UnminedTxIterator, error) {
	return t.utxoStore.GetConflictingTxIterator()
}

// ConflictingTxHashes asks the underlying store; the cache holds no conflicting set.
func (t *TxMetaCache) ConflictingTxHashes(ctx context.Context) ([]chainhash.Hash, bool, error) {
	return t.utxoStore.ConflictingTxHashes(ctx)
}

func (t *TxMetaCache) RemoveFromConflictingChildren(ctx context.Context, removals []utxo.ConflictingChildRemoval) error {
	return t.utxoStore.RemoveFromConflictingChildren(ctx, removals)
}

func (t *TxMetaCache) RemoveBlockIDs(ctx context.Context, removals []utxo.BlockIDsRemoval) error {
	return t.utxoStore.RemoveBlockIDs(ctx, removals)
}

// setMinedInCacheParallel evicts the cache entries for a batch of newly-mined
// transactions, in parallel. Eviction is the only safe response — neither
// backend can round-trip BlockIDs through the cached format (ImprovedCache's
// MetaBytes wire format omits the field, and PointerCache's metadataOnly
// strips it to match), so any SetCache here would silently drop the new
// blockID. After eviction the next read on each hash falls through to the
// underlying store which has the up-to-date BlockIDs.
//
// Matches the eviction pattern used by SetMinedMulti above. Parameters:
//   - ctx:     used for tracing; not currently consulted for cancellation
//     because Delete is a fast in-memory op and the errgroup's semantics
//     handle early-return naturally.
//   - hashes:  the mined transactions to evict.
//   - blockID: accepted for API symmetry with the byte path; not consulted —
//     the actual store update happens before this method is invoked.
func (t *TxMetaCache) setMinedInCacheParallel(ctx context.Context, hashes []*chainhash.Hash, _ uint32) error {
	g := new(errgroup.Group)
	util.SafeSetLimit(t.logger, g, 100)

	for _, hash := range hashes {
		hash := hash

		g.Go(func() error {
			return t.Delete(ctx, hash)
		})
	}

	return g.Wait()
}

// Delete removes a transaction's metadata from the cache.
// This is typically used when a transaction becomes invalid or is no longer needed.
// Unlike other methods that delegate to the underlying store, this method only affects
// the in-memory cache and does not modify the persistent storage.
//
// Parameters:
// - ctx: Context for the operation (unused but required by interface)
// - hash: Hash of the transaction to delete
//
// Returns:
// - Error if deletion from the cache fails (currently always returns nil)
//
// This method is used internally by operations that modify transaction state, such as
// FreezeUTXOs and ReAssignUTXO, to ensure cache consistency with the underlying store.
// It also increments the evictions metric to track manual cache removals.
func (t *TxMetaCache) Delete(_ context.Context, hash *chainhash.Hash) error {
	t.cache.Del(hash[:])
	t.metrics.evictions.Add(1)

	return nil
}

// DeleteDemoted evicts txs just demoted to conflicting and keeps them out of the
// cache for subtreevalidation_txMetaTombstoneWindow. Unlike Delete, it also
// blocks any write that lands after it: a txmeta ADD consumed late from another
// partition, or a read-through write (GetMeta, BatchDecorate) whose store read
// returned the tx before the demotion.
//
// It records the tombstones before it deletes, and every write path checks them
// after its write, so either the write sees the tombstone and evicts again, or
// it finished before the tombstone was recorded and the delete below removes it.
// A write that checked before the tombstone existed can still land after this
// returns and stay readable until its own post-write eviction, so every read
// path also checks the tombstones after reading: once this returns, no read
// returns these txs.
func (t *TxMetaCache) DeleteDemoted(hashes []chainhash.Hash) {
	t.tombstones.add(hashes)

	for i := range hashes {
		t.cache.Del(hashes[i][:])
	}

	t.metrics.evictions.Add(uint64(len(hashes)))
}

// Every write path drops tombstoned entries before its write, so a demoted tx
// is not readable even briefly, and evicts tombstoned keys after it, for a
// DeleteDemoted that ran during the write. With no tombstones each is one
// atomic load.

// skipTombstoned reports whether key is tombstoned and must not be written.
func (t *TxMetaCache) skipTombstoned(key []byte) bool {
	if !t.tombstones.contains(key) {
		return false
	}

	prometheusTxMetaCacheTombstonedWritesEvicted.Inc()

	return true
}

// withoutTombstoned returns the batch without its tombstoned entries. It copies
// only when there is one; hashes may be nil.
func (t *TxMetaCache) withoutTombstoned(keys, values [][]byte, hashes []uint64) ([][]byte, [][]byte, []uint64) {
	drop := t.tombstones.matches(keys, nil)
	if len(drop) == 0 {
		return keys, values, hashes
	}

	prometheusTxMetaCacheTombstonedWritesEvicted.Add(float64(len(drop)))

	keptKeys := make([][]byte, 0, len(keys)-len(drop))
	keptValues := make([][]byte, 0, len(keys)-len(drop))

	var keptHashes []uint64
	if hashes != nil {
		keptHashes = make([]uint64, 0, len(keys)-len(drop))
	}

	for i := range keys {
		if len(drop) > 0 && drop[0] == i {
			drop = drop[1:]
			continue
		}

		keptKeys = append(keptKeys, keys[i])
		keptValues = append(keptValues, values[i])

		if hashes != nil {
			keptHashes = append(keptHashes, hashes[i])
		}
	}

	return keptKeys, keptValues, keptHashes
}

// evictTombstoned evicts the written keys a concurrent DeleteDemoted tombstoned.
func (t *TxMetaCache) evictTombstoned(keys ...[]byte) {
	for _, i := range t.tombstones.matches(keys, nil) {
		t.cache.Del(keys[i])
		prometheusTxMetaCacheTombstonedWritesEvicted.Inc()
	}
}

// DeleteComplete removes the transaction from the durable store completely
// (master record, pagination children and external blob(s)) via the wrapped
// store, then drops the cache entry. Unlike Delete — which is cache-only — this
// reaches the underlying store, so a caller that needs the whole record gone
// gets it.
//
// The eviction is UNCONDITIONAL: it happens whether the durable delete succeeded
// or failed, so this method carries no precondition on which store it may wrap.
// A caller that reads this cache for presence — the validator's shed unwind reads
// the record back after the delete to decide whether it may unspend the inputs —
// therefore cannot be answered "still present" for a transaction whose master is
// already gone, which is the answer that would send the unwind down the
// record-still-present arm and leave the inputs spent.
//
// The separate, larger gap is Delete, which is cache-only and reaches no record
// at all; that is a different method with its own callers and is documented by
// TestTxMetaCache_DeleteIsCacheOnly_KnownContractGap.
func (t *TxMetaCache) DeleteComplete(ctx context.Context, hash *chainhash.Hash) error {
	// Evict BEFORE inspecting the error. The backing cascade removes the master
	// record first, so a failure can mean the record is already gone — and a
	// surviving cache entry would then answer "present" for a transaction that is
	// not. A miss is never less correct than a stale hit: GetMeta falls through to
	// the underlying store on a miss, so the worst cost of evicting early is one
	// read-through.
	err := t.utxoStore.DeleteComplete(ctx, hash)

	t.cache.Del(hash[:])
	t.metrics.evictions.Add(1)

	return err
}

// DeleteCompleteAndUnspend runs the call on the underlying store and evicts the cache entry
// whatever the outcome, for the same reason DeleteComplete does.
func (t *TxMetaCache) DeleteCompleteAndUnspend(ctx context.Context, hash *chainhash.Hash, spends []*utxo.Spend, created bool) error {
	err := t.utxoStore.DeleteCompleteAndUnspend(ctx, hash, spends, created)

	t.cache.Del(hash[:])
	t.metrics.evictions.Add(1)

	return err
}

// EndCreateFirstRollback ends the rollback of a record in the underlying store and evicts the
// cache entry whatever the outcome, for the same reason DeleteComplete does.
func (t *TxMetaCache) EndCreateFirstRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte) error {
	err := t.utxoStore.EndCreateFirstRollback(ctx, hash, attempt)

	t.cache.Del(hash[:])
	t.metrics.evictions.Add(1)

	return err
}

// TakeRollbackHold delegates to the wrapped store and evicts the cache entry, which would keep
// reporting the record as it was before the hold was taken.
func (t *TxMetaCache) TakeRollbackHold(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error) {
	took, err := t.utxoStore.TakeRollbackHold(ctx, hash, attempt)

	t.cache.Del(hash[:])
	t.metrics.evictions.Add(1)

	return took, err
}

// ReleaseRollbackHold delegates to the wrapped store.
func (t *TxMetaCache) ReleaseRollbackHold(ctx context.Context, hash *chainhash.Hash, attempt []byte) error {
	return t.utxoStore.ReleaseRollbackHold(ctx, hash, attempt)
}

// SpendRollbackTimeout returns the rollback bound of the wrapped store, so that the shared
// rollback and roll-forward run under the same bound through the cache. Zero when the wrapped
// store names none.
func (t *TxMetaCache) SpendRollbackTimeout() time.Duration {
	if b, ok := t.utxoStore.(interface{ SpendRollbackTimeout() time.Duration }); ok {
		return b.SpendRollbackTimeout()
	}

	return 0
}

// SpendWaitTimeout returns the spend wait of the wrapped store, zero when it names none.
func (t *TxMetaCache) SpendWaitTimeout() time.Duration {
	if b, ok := t.utxoStore.(interface{ SpendWaitTimeout() time.Duration }); ok {
		return b.SpendWaitTimeout()
	}

	return 0
}

// ReadRecordLanes returns what the wrapped store reads of a record's lane position, so a
// roll-forward through the cache carries it; lane.None when that store reads none.
func (t *TxMetaCache) ReadRecordLanes(ctx context.Context, txid *chainhash.Hash) (uint64, utxo.OwedSlotMoves, error) {
	if reader, ok := utxo.As[utxo.RecordLaneReader](t.utxoStore); ok {
		return reader.ReadRecordLanes(ctx, txid)
	}

	return lane.None, utxo.OwedSlotMoves{}, nil
}

// TakeSpendLease delegates to the wrapped store.
func (t *TxMetaCache) TakeSpendLease(ctx context.Context, hash *chainhash.Hash, attempt []byte) ([]byte, bool, error) {
	return t.utxoStore.TakeSpendLease(ctx, hash, attempt)
}

// ReleaseSpendLease delegates to the wrapped store.
func (t *TxMetaCache) ReleaseSpendLease(ctx context.Context, hash *chainhash.Hash, attempt, lease []byte) error {
	return t.utxoStore.ReleaseSpendLease(ctx, hash, attempt, lease)
}

// SpendLeasesLive delegates to the wrapped store.
func (t *TxMetaCache) SpendLeasesLive(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error) {
	return t.utxoStore.SpendLeasesLive(ctx, hash, attempt)
}

// ClearCreateFirstHold clears a hold in the underlying store and evicts the cache entry
// whatever the outcome, for the same reason DeleteComplete does.
func (t *TxMetaCache) ClearCreateFirstHold(ctx context.Context, hash *chainhash.Hash, adopt bool) (bool, error) {
	cleared, err := t.utxoStore.ClearCreateFirstHold(ctx, hash, adopt)

	t.cache.Del(hash[:])
	t.metrics.evictions.Add(1)

	return cleared, err
}

// BeginCreateFirstRollback marks a creating record as rolling back in the underlying store
// and evicts the cache entry whatever the outcome, for the same reason DeleteComplete does:
// a cached entry would keep reporting the record as an ordinary creating one.
func (t *TxMetaCache) BeginCreateFirstRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error) {
	began, err := t.utxoStore.BeginCreateFirstRollback(ctx, hash, attempt)

	t.cache.Del(hash[:])
	t.metrics.evictions.Add(1)

	return began, err
}

// GetCacheStats retrieves current operational statistics from the underlying cache.
// These statistics are useful for monitoring cache performance and behavior.
//
// Returns:
// - A CacheStats structure containing current statistical information about the cache
//
// This method is primarily used by the metrics reporting goroutine to collect and expose
// cache performance data via Prometheus, but can also be used for debugging or diagnostics.
func (t *TxMetaCache) GetCacheStats() *CacheStats {
	s := &Stats{}

	t.cache.UpdateStats(s)

	return &CacheStats{
		// EntriesCount:        s.EntriesCount,
		TrimCount:          s.TrimCount,
		TotalMapSize:       s.TotalMapSize,
		TotalElementsAdded: s.TotalElementsAdded,
		ValidEntriesCount:  s.ValidEntriesCount,
		CurrentGenEntries:  s.CurrentGenEntries,
		PreviousGenEntries: s.PreviousGenEntries,
		LaneWaits:          s.LaneWaits,
		Evictions:          s.Evictions,
		Bytes:              s.Bytes,
		CapacityBytes:      s.CapacityBytes,
	}
}

// Health performs a health check on both the cache and the underlying store.
// This is used for monitoring and operational status reporting.
//
// Parameters:
// - ctx: Context for the operation
// - checkLiveness: Whether to perform additional liveness checks
//
// Returns:
// - HTTP status code indicating health status
// - Descriptive message about the health state
// - Error if the health check encounters a problem
func (t *TxMetaCache) Health(ctx context.Context, checkLiveness bool) (int, string, error) {
	return t.utxoStore.Health(ctx, checkLiveness)
}

// SupportsOutpointOnlySpend delegates to the wrapped store.
func (t *TxMetaCache) SupportsOutpointOnlySpend() bool {
	return t.utxoStore.SupportsOutpointOnlySpend()
}

// OutpointOnlySpendReady forwards the wrapped store's answer.
func (t *TxMetaCache) OutpointOnlySpendReady() bool {
	return utxo.OutpointOnlySpendReady(t.utxoStore)
}

// NetsBelowCheckpoint forwards the wrapped store's answer.
func (t *TxMetaCache) NetsBelowCheckpoint() bool {
	return utxo.NetsBelowCheckpoint(t.utxoStore)
}

// SupportsCreateFirst delegates to the wrapped store.
func (t *TxMetaCache) SupportsCreateFirst() bool { return t.utxoStore.SupportsCreateFirst() }

// FinalizeTransaction delegates and invalidates the cached meta so a stale
// Creating=true entry cannot be served after the flag is cleared.
func (t *TxMetaCache) FinalizeTransaction(ctx context.Context, tx *bt.Tx, attempt, lease []byte) error {
	err := t.utxoStore.FinalizeTransaction(ctx, tx, attempt, lease)
	if err != nil && !utxo.IsAlreadyFinal(err) {
		return err
	}

	_ = t.Delete(ctx, tx.TxIDChainHash())

	return err
}

// QueryStaleCreatingTxs delegates to the wrapped store.
func (t *TxMetaCache) QueryStaleCreatingTxs(ctx context.Context, unminedSinceBefore uint32, limit int) ([]chainhash.Hash, error) {
	return t.utxoStore.QueryStaleCreatingTxs(ctx, unminedSinceBefore, limit)
}

// QueryCreatingTxsInRange delegates to the wrapped store.
func (t *TxMetaCache) QueryCreatingTxsInRange(ctx context.Context, from, before uint32) ([]utxo.CreatingTx, error) {
	return t.utxoStore.QueryCreatingTxsInRange(ctx, from, before)
}

// Close delegates to the wrapped UTXO store so its in-flight batched writes
// are drained on shutdown. The cache itself holds only in-memory state; no
// extra teardown is required here beyond letting it be garbage-collected
// alongside the wrapped store.
func (t *TxMetaCache) Close(ctx context.Context) error {
	return t.utxoStore.Close(ctx)
}

// GetSpend retrieves information about a specific UTXO spend attempt.
// This method delegates directly to the underlying UTXO store without caching.
//
// Parameters:
// - ctx: Context for the operation
// - spend: The spend object containing information about the UTXO being spent
//
// Returns:
// - SpendResponse containing the result of the spend attempt
// - Error if the retrieval fails
func (t *TxMetaCache) GetSpend(ctx context.Context, spend *utxo.Spend) (*utxo.SpendResponse, error) {
	return t.utxoStore.GetSpend(ctx, spend)
}

// SpendAndCreate delegates the combined spend+create operation to the underlying
// store and caches the returned metadata the same way Create does. The metadata
// is nil (and nothing is cached) on error or with WithSpendOnly.
func (t *TxMetaCache) SpendAndCreate(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) (*meta.Data, []*utxo.Spend, error) {
	txMeta, spends, err := t.utxoStore.SpendAndCreate(ctx, tx, blockHeight, opts...)
	if err != nil || txMeta == nil {
		return txMeta, spends, err
	}

	options := &utxo.CreateOptions{}
	for _, opt := range opts {
		opt(options)
	}

	var txHash *chainhash.Hash

	if options.TxID != nil {
		txHash = options.TxID
	} else {
		txHash = tx.TxIDChainHash()
	}

	// add to cache, but only if the blockIDs have not been set
	if len(txMeta.BlockIDs) == 0 && !txMeta.Conflicting {
		if cached, ok := t.withParentPositions(tx, txMeta, options.ParentLanePositions, spends); ok {
			// don't return errors from SetCache, as it is not critical if the cache fails to set
			_ = t.SetCache(txHash, cached)
		}
	}

	return txMeta, spends, nil
}

// withParentPositions returns md as SpendAndCreate and SpendAndCreateMulti cache it. Below
// utxostore_laneMigration lanes that is md. At lanes it is a copy holding one lane position per
// parent, from the create's options or from the spends' answers, and false when neither holds them,
// when nothing is cached.
func (t *TxMetaCache) withParentPositions(tx *bt.Tx, md *meta.Data, parents []uint64, spends []*utxo.Spend) (*meta.Data, bool) {
	if t.hasParentPositions(md) {
		return md, true
	}

	if parents == nil {
		parents = utxo.SpendLanePositions(tx, spends)
	}

	cached := *md
	cached.ParentLanePositions = parents

	return &cached, t.hasParentPositions(&cached)
}

// SpendAndCreateMulti forwards the list to the underlying store, never to
// utxo.DefaultSpendAndCreateMulti over this wrapper, so a store's own
// implementation is always the one that runs. It then caches the metadata of
// each MultiTxCreated transaction under the same rule SpendAndCreate uses.
func (t *TxMetaCache) SpendAndCreateMulti(ctx context.Context, txs []*bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) ([]utxo.SpendAndCreateMultiResult, error) {
	results, err := t.utxoStore.SpendAndCreateMulti(ctx, txs, blockHeight, opts...)
	if len(results) != len(txs) {
		return results, err
	}

	options := &utxo.CreateOptions{}
	for _, opt := range opts {
		opt(options)
	}

	for i, r := range results {
		if r.Status != utxo.MultiTxCreated || r.Meta == nil {
			continue
		}

		var txHash *chainhash.Hash
		if len(options.TxIDs) == len(txs) {
			txHash = &options.TxIDs[i]
		} else {
			txHash = txs[i].TxIDChainHash()
		}

		if len(r.Meta.BlockIDs) == 0 && !r.Meta.Conflicting {
			// The options' positions are one transaction's, so a list takes them from its spends.
			if cached, ok := t.withParentPositions(txs[i], r.Meta, nil, r.Spends); ok {
				_ = t.SetCache(txHash, cached)
			}
		}
	}

	return results, err
}

// Unspend marks previously spent UTXOs as unspent.
// This method delegates directly to the underlying UTXO store without caching.
//
// Parameters:
// - ctx: Context for the operation
// - spends: Array of Spend objects to mark as unspent
// - flagAsLocked: Optional flag to mark the UTXOs as locked
//
// Returns:
// - Error if the unspend operation fails
func (t *TxMetaCache) Unspend(ctx context.Context, spends []*utxo.Spend, flagAsLocked ...bool) error {
	return t.utxoStore.Unspend(ctx, spends, flagAsLocked...)
}

// PreviousOutputsDecorate populates previous output information for a list of outpoints.
// This method delegates directly to the underlying UTXO store without caching.
//
// Parameters:
// - ctx: Context for the operation
// - outpoints: List of previous outputs to decorate with additional information
//
// Returns:
// - Error if the decoration operation fails
func (t *TxMetaCache) PreviousOutputsDecorate(ctx context.Context, tx *bt.Tx) error {
	return t.utxoStore.PreviousOutputsDecorate(ctx, tx)
}

// ParentOutputsForValidation delegates to the underlying store. Parent outputs
// are not cached here: the txmeta cache holds no outputs.
func (t *TxMetaCache) ParentOutputsForValidation(ctx context.Context, outpoints []utxo.Outpoint, opts ...utxo.ParentOutputOption) ([]utxo.ParentOutput, error) {
	return t.utxoStore.ParentOutputsForValidation(ctx, outpoints, opts...)
}

// BatchPreviousOutputsDecorate fetches previous output information for inputs across
// multiple transactions in bulk, delegating to the underlying store.
func (t *TxMetaCache) BatchPreviousOutputsDecorate(ctx context.Context, txs []*bt.Tx) error {
	return t.utxoStore.BatchPreviousOutputsDecorate(ctx, txs)
}

// FreezeUTXOs marks UTXOs as frozen and not spendable in the underlying store
// and removes any related entries from the cache to ensure consistency.
//
// Parameters:
// - ctx: Context for the operation
// - spends: Array of Spend objects representing UTXOs to freeze
// - tSettings: Transaction settings that control the freeze behavior
//
// Returns:
// - Error if the freeze operation fails
//
// This method ensures cache consistency by removing any cached entries for
// transactions affected by the freeze operation.
func (t *TxMetaCache) FreezeUTXOs(ctx context.Context, spends []*utxo.Spend, tSettings *settings.Settings) error {
	if err := t.utxoStore.FreezeUTXOs(ctx, spends, tSettings); err != nil {
		return err
	}

	for _, spend := range spends {
		_ = t.Delete(ctx, spend.TxID)
	}

	return nil
}

// UnFreezeUTXOs removes the frozen status from UTXOs in the underlying store.
// This method ensures that the cache remains consistent with the underlying store.
//
// Parameters:
// - ctx: Context for the operation
// - spends: Array of Spend objects representing UTXOs to unfreeze
// - tSettings: Transaction settings that control the unfreeze behavior
//
// Returns:
// - Error if the unfreeze operation fails
func (t *TxMetaCache) UnFreezeUTXOs(ctx context.Context, spends []*utxo.Spend, tSettings *settings.Settings) error {
	if err := t.utxoStore.UnFreezeUTXOs(ctx, spends, tSettings); err != nil {
		return err
	}

	for _, spend := range spends {
		_ = t.Delete(ctx, spend.TxID)
	}

	return nil
}

// ReAssignUTXO reassigns a UTXO from one transaction to another in the underlying store
// and ensures cache consistency by removing any related entries.
//
// Parameters:
// - ctx: Context for the operation
// - utxo: The original UTXO to reassign
// - newUtxo: The new UTXO to assign to
// - tSettings: Transaction settings that control the reassignment behavior
//
// Returns:
// - Error if the reassignment operation fails
//
// This method maintains cache consistency by removing both the original and new
// transaction entries from the cache after the reassignment is complete.
func (t *TxMetaCache) ReAssignUTXO(ctx context.Context, utxo *utxo.Spend, newUtxo *utxo.Spend, tSettings *settings.Settings) error {
	if err := t.utxoStore.ReAssignUTXO(ctx, utxo, newUtxo, tSettings); err != nil {
		return err
	}

	return t.Delete(ctx, utxo.TxID)
}

// GetCounterConflicting retrieves a list of transactions that are in conflict with the specified transaction.
// This method delegates directly to the underlying UTXO store without caching.
func (t *TxMetaCache) GetCounterConflicting(ctx context.Context, txHash chainhash.Hash) ([]chainhash.Hash, error) {
	return t.utxoStore.GetCounterConflicting(ctx, txHash)
}

// GetConflictingChildren retrieves a list of child transactions that conflict with the specified transaction.
// This method delegates directly to the underlying UTXO store without caching.
//
// Parameters:
// - ctx: Context for the operation
// - txHash: Hash of the transaction to check for conflicting children
//
// Returns:
// - Array of transaction hashes that are conflicting children of the specified transaction
// - Error if the retrieval fails
func (t *TxMetaCache) GetConflictingChildren(ctx context.Context, txHash chainhash.Hash) ([]chainhash.Hash, error) {
	return t.utxoStore.GetConflictingChildren(ctx, txHash)
}

// SetConflicting marks transactions as conflicting or non-conflicting in the underlying store.
// This method delegates directly to the underlying UTXO store without caching.
//
// Parameters:
// - ctx: Context for the operation
// - txHashes: Array of transaction hashes to mark as conflicting or non-conflicting
// - setValue: Whether to mark the transactions as conflicting (true) or non-conflicting (false)
//
// Returns:
// - Array of Spend objects representing the affected UTXOs
// - Array of transaction hashes that were successfully marked
// - Error if the operation fails
func (t *TxMetaCache) SetConflicting(ctx context.Context, txHashes []chainhash.Hash, setValue bool) ([]*utxo.Spend, []chainhash.Hash, error) {
	affectedSpends, spendingChildren, err := t.utxoStore.SetConflicting(ctx, txHashes, setValue)
	if err != nil {
		return nil, nil, err
	}

	for _, txHash := range txHashes {
		_ = t.Delete(ctx, &txHash)
	}

	return affectedSpends, spendingChildren, nil
}

// ReadStuckFlags implements utxo.StuckFlagClearer by passing the call to the wrapped store. A clear
// leaves the cache as SetLocked(false) does: neither updates a cached entry's locked bit.
func (t *TxMetaCache) ReadStuckFlags(ctx context.Context, hash chainhash.Hash) (*utxo.StuckFlagState, error) {
	clearer, ok := utxo.As[utxo.StuckFlagClearer](t.utxoStore)
	if !ok {
		return nil, errors.NewProcessingError("[TxMetaCache] the wrapped UTXO store cannot clear stuck flags")
	}

	return clearer.ReadStuckFlags(ctx, hash)
}

// ClearStuckFlags implements utxo.StuckFlagClearer by passing the call to the wrapped store.
func (t *TxMetaCache) ClearStuckFlags(ctx context.Context, hash chainhash.Hash, decide utxo.StuckFlagDecision) (*utxo.StuckFlagState, []utxo.StuckFlagRecord, error) {
	clearer, ok := utxo.As[utxo.StuckFlagClearer](t.utxoStore)
	if !ok {
		return nil, nil, errors.NewProcessingError("[TxMetaCache] the wrapped UTXO store cannot clear stuck flags")
	}

	return clearer.ClearStuckFlags(ctx, hash, decide)
}

// SetLocked marks transactions as locked and not spendable.
//
// Parameters:
// - ctx: Context for the operation
// - txHashes: Array of transaction hashes to mark as locked or not locked
// - setValue: Whether to mark the transactions as locked (true) or not locked (false)
//
// Returns:
// - Error if the operation fails
func (t *TxMetaCache) SetLocked(ctx context.Context, txHashes []chainhash.Hash, setValue bool) error {
	return t.utxoStore.SetLocked(ctx, txHashes, setValue)
}

// LockUnmined delegates to the wrapped store.
func (t *TxMetaCache) LockUnmined(ctx context.Context, txHashes []chainhash.Hash) ([]chainhash.Hash, []chainhash.Hash, error) {
	return t.utxoStore.LockUnmined(ctx, txHashes)
}

// BeginConflictIntent delegates to the wrapped store. The conflict-resolution
// write-ahead log lives in the durable backend, not the in-memory cache.
func (t *TxMetaCache) BeginConflictIntent(ctx context.Context, intent utxo.ConflictIntent) error {
	return t.utxoStore.BeginConflictIntent(ctx, intent)
}

// CompleteConflictIntent delegates to the wrapped store.
func (t *TxMetaCache) CompleteConflictIntent(ctx context.Context, intentID chainhash.Hash) error {
	return t.utxoStore.CompleteConflictIntent(ctx, intentID)
}

// PendingConflictIntents delegates to the wrapped store.
func (t *TxMetaCache) PendingConflictIntents(ctx context.Context) ([]utxo.ConflictIntent, error) {
	return t.utxoStore.PendingConflictIntents(ctx)
}

// MarkTransactionsOnLongestChain marks transactions as being on the longest chain or not.
//
// Parameters:
// - ctx: Context for the operation
// - txHashes: Array of transaction hashes to mark as on/not on longest chain
// - onLongestChain: Whether transactions are on the longest chain
//
// Returns:
// - Error if the operation fails
func (t *TxMetaCache) MarkTransactionsOnLongestChain(ctx context.Context, txHashes []chainhash.Hash, onLongestChain bool) error {
	return t.utxoStore.MarkTransactionsOnLongestChain(ctx, txHashes, onLongestChain)
}

// SetBlockHeight updates the current block height in the underlying store.
// This is critical for cache expiration as it determines which cached entries are considered stale.
// The block height is a fundamental parameter for the cache's LRU-like eviction policy, which
// removes entries based on their age relative to the current blockchain tip.
//
// Parameters:
// - height: The new blockchain height to set
//
// Returns:
// - Error if updating the block height fails
//
// This method should be called whenever a new block is added to the blockchain to ensure
// that the cache properly manages its entries based on the latest blockchain state.
func (t *TxMetaCache) SetBlockHeight(height uint32) error {
	return t.utxoStore.SetBlockHeight(height)
}

// GetBlockHeight retrieves the current blockchain height from the underlying store.
// This height is used to determine which cache entries should be considered expired.
//
// Returns:
// - The current blockchain height
func (t *TxMetaCache) GetBlockHeight() uint32 {
	return t.utxoStore.GetBlockHeight()
}

// SetMedianBlockTime updates the median block time in the underlying store.
// This is used for transaction validation and other time-based operations.
// The median block time is a critical parameter for validating time-locked transactions
// and ensuring that transactions with time-based conditions are properly processed.
//
// Parameters:
// - height: Block height used to calculate the median time
//
// Returns:
// - Error if updating the median block time fails
//
// This method should be called whenever the blockchain tip changes to ensure
// that time-based transaction validations use the most current median time value.
func (t *TxMetaCache) SetMedianBlockTime(height uint32) error {
	return t.utxoStore.SetMedianBlockTime(height)
}

// GetMedianBlockTime retrieves the current median block time from the underlying store.
// This time value is used for validating time-based transaction conditions.
// The median time is calculated from a window of recent blocks and provides a more
// stable time reference than using the latest block's timestamp directly.
//
// Returns:
// - The current median block time as a Unix timestamp (seconds since epoch)
//
// This method is typically used during transaction validation to check time-locked
// transactions (using nLockTime or CHECKLOCKTIMEVERIFY) against the blockchain's
// consensus-determined time.
func (t *TxMetaCache) GetMedianBlockTime() uint32 {
	return t.utxoStore.GetMedianBlockTime()
}

// SetBlockState publishes block height and median block time to the
// underlying store as one atomic snapshot; see utxo.Store.
func (t *TxMetaCache) SetBlockState(height, medianTime uint32) error {
	return t.utxoStore.SetBlockState(height, medianTime)
}

func (t *TxMetaCache) GetBlockState() utxo.BlockState {
	return t.utxoStore.GetBlockState()
}

// Stamper forwards to the underlying UTXO store, whose stamp it is.
func (t *TxMetaCache) Stamper() pruner.Stamper {
	return t.utxoStore.Stamper()
}

// QueryOldUnminedTransactions forwards the query request to the underlying UTXO store.
// The cache doesn't directly manage unmined transactions, so this is a pass-through operation.
func (t *TxMetaCache) QueryOldUnminedTransactions(ctx context.Context, cutoffBlockHeight uint32) ([]chainhash.Hash, error) {
	return t.utxoStore.QueryOldUnminedTransactions(ctx, cutoffBlockHeight)
}

// PreserveTransactions forwards the preservation request to the underlying UTXO store.
// The cache doesn't directly manage transaction preservation, so this is a pass-through operation.
func (t *TxMetaCache) PreserveTransactions(ctx context.Context, txIDs []chainhash.Hash, preserveUntilHeight uint32) error {
	return t.utxoStore.PreserveTransactions(ctx, txIDs, preserveUntilHeight)
}

// ProcessExpiredPreservations forwards the request to the underlying UTXO store.
// The cache doesn't directly manage preservation expiry, so this is a pass-through operation.
func (t *TxMetaCache) ProcessExpiredPreservations(ctx context.Context, currentHeight uint32) error {
	return t.utxoStore.ProcessExpiredPreservations(ctx, currentHeight)
}

// SpendsMadeBy passes through. There is nothing to cache: it is asked only when undoing a
// conflict resolution, which is a reorg or a crash replay, and the answer describes coins whose
// state the same operation is about to change.
func (t *TxMetaCache) SpendsMadeBy(ctx context.Context, txHash chainhash.Hash) ([]*utxo.Spend, error) {
	return t.utxoStore.SpendsMadeBy(ctx, txHash)
}

func (t *TxMetaCache) LoadConflictRecovery(ctx context.Context, id chainhash.Hash) (*utxo.ConflictRecovery, error) {
	return t.utxoStore.LoadConflictRecovery(ctx, id)
}
func (t *TxMetaCache) SaveConflictRecovery(ctx context.Context, id chainhash.Hash, r *utxo.ConflictRecovery) error {
	return t.utxoStore.SaveConflictRecovery(ctx, id, r)
}
func (t *TxMetaCache) RestoreConflictSpends(ctx context.Context, spends []*utxo.Spend, height uint32) error {
	return t.utxoStore.RestoreConflictSpends(ctx, spends, height)
}
func (t *TxMetaCache) SetConflictLocks(ctx context.Context, id chainhash.Hash, parents []chainhash.Hash, locked bool) error {
	return t.utxoStore.SetConflictLocks(ctx, id, parents, locked)
}

func (t *TxMetaCache) ReleaseConflictLocks(ctx context.Context, id chainhash.Hash, parents []chainhash.Hash) error {
	return t.utxoStore.ReleaseConflictLocks(ctx, id, parents)
}
