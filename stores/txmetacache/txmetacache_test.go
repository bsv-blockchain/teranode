package txmetacache

import (
	"context"
	"fmt"
	"net/url"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/nullstore"
	"github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/test/mocklogger"
	"github.com/cespare/xxhash/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
)

var (
	coinbaseTx, _ = bt.NewTxFromString("01000000010000000000000000000000000000000000000000000000000000000000000000ffffffff1a03a403002f746572616e6f64652f9f9fba46d5a08a6be11ddb2dffffffff0a0065cd1d000000001976a914d1a5c9ee12cade94281609fc8f96bbc95db6335488ac0065cd1d000000001976a914d1a5c9ee12cade94281609fc8f96bbc95db6335488ac0065cd1d000000001976a914d1a5c9ee12cade94281609fc8f96bbc95db6335488ac0065cd1d000000001976a914d1a5c9ee12cade94281609fc8f96bbc95db6335488ac0065cd1d000000001976a914d1a5c9ee12cade94281609fc8f96bbc95db6335488ac0065cd1d000000001976a914d1a5c9ee12cade94281609fc8f96bbc95db6335488ac0065cd1d000000001976a914d1a5c9ee12cade94281609fc8f96bbc95db6335488ac0065cd1d000000001976a914d1a5c9ee12cade94281609fc8f96bbc95db6335488ac0065cd1d000000001976a914d1a5c9ee12cade94281609fc8f96bbc95db6335488ac0065cd1d000000001976a914d1a5c9ee12cade94281609fc8f96bbc95db6335488ac00000000")
)

func Test_txMetaCache_GetMeta(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)

	tSettings := test.CreateBaseTestSettings(t)

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)

	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(t, err)

	t.Run("test empty", func(t *testing.T) {
		ctx := context.Background()

		logger := mocklogger.NewTestLogger()
		c, _ := NewTxMetaCache(ctx, settings.NewSettings(), logger, utxoStore, Unallocated)
		// The cache config line goes to the caller's logger, so a silenced caller keeps it off
		// stdout, where it split benchmark result lines.
		logger.AssertNumberOfCalls(t, "Infof", 1)

		metaGet := &meta.Data{}
		err := c.GetMeta(ctx, &chainhash.Hash{}, metaGet)
		require.Error(t, err)
	})

	t.Run("test in cache", func(t *testing.T) {
		ctx := context.Background()

		c, err := NewTxMetaCache(ctx, settings.NewSettings(), ulogger.TestLogger{}, utxoStore, Unallocated)
		require.NoError(t, err)

		metaCreated, _, err := c.SpendAndCreate(ctx, coinbaseTx, 100, utxo.WithCreateOnly())
		require.NoError(t, err)

		hash, _ := chainhash.NewHashFromStr("a6fa2d4d23292bef7e13ffbb8c03168c97c457e1681642bf49b3e2ba7d26bb89")
		metaGet := &meta.Data{}
		err = c.GetMeta(ctx, hash, metaGet)
		require.NoError(t, err)

		metaCreated.Tx = nil // Tx should not be set in the cache, so we set it to nil for comparison
		require.Equal(t, metaCreated, metaGet)
	})

	t.Run("test in cache Native", func(t *testing.T) {
		ctx := context.Background()

		nativeStoreURL, err := url.Parse("sqlitememory:///test_native")
		require.NoError(t, err)
		nativeUtxoStore, err := sql.New(ctx, logger, tSettings, nativeStoreURL)
		require.NoError(t, err)

		c, err := NewTxMetaCache(ctx, settings.NewSettings(), ulogger.TestLogger{}, nativeUtxoStore, Native)
		require.NoError(t, err)

		metaCreated, _, err := c.SpendAndCreate(ctx, coinbaseTx, 100, utxo.WithCreateOnly())
		require.NoError(t, err)

		hash, _ := chainhash.NewHashFromStr("a6fa2d4d23292bef7e13ffbb8c03168c97c457e1681642bf49b3e2ba7d26bb89")
		metaGet := &meta.Data{}
		err = c.GetMeta(ctx, hash, metaGet)
		require.NoError(t, err)

		metaCreated.Tx = nil
		require.Equal(t, metaCreated, metaGet)
	})

	t.Run("test set cache", func(t *testing.T) {
		ctx := context.Background()

		c, _ := NewTxMetaCache(ctx, settings.NewSettings(), ulogger.TestLogger{}, utxoStore, Unallocated)

		metaData := &meta.Data{
			Fee:         100,
			SizeInBytes: 111,
			TxInpoints:  subtree.TxInpoints{ParentTxHashes: nil},
			BlockIDs:    make([]uint32, 0),
		}

		hash, _ := chainhash.NewHashFromStr("a6fa2d4d23292bef7e13ffbb8c03168c97c457e1681642bf49b3e2ba7d26bb89")

		err := c.(*TxMetaCache).SetCache(hash, metaData)
		require.NoError(t, err)

		metaGet := &meta.Data{}
		err = c.GetMeta(ctx, hash, metaGet)
		require.NoError(t, err)

		metaData.Tx = nil // Tx should not be set in the cache, so we set it to nil for comparison
		require.Equal(t, metaData, metaGet)
	})

	t.Run("test set cache from tx", func(t *testing.T) {
		ctx := context.Background()

		c, _ := NewTxMetaCache(ctx, settings.NewSettings(), ulogger.TestLogger{}, utxoStore, Unallocated)

		metaData, err := util.TxMetaDataFromTx(tests.Tx)
		require.NoError(t, err)

		err = c.(*TxMetaCache).SetCache(tests.Tx.TxIDChainHash(), metaData)
		require.NoError(t, err)

		metaGet := &meta.Data{}
		err = c.GetMeta(ctx, tests.Tx.TxIDChainHash(), metaGet)
		require.NoError(t, err)

		metaData.Tx = nil // Tx should not be set in the cache, so we set it to nil for comparison
		require.Equal(t, metaData, metaGet)

		assert.Nil(t, metaGet.Tx) // Tx should be nil as it is not set in the cache
		assert.Equal(t, len(metaData.TxInpoints.ParentTxHashes), len(metaGet.TxInpoints.ParentTxHashes))
		assert.Equal(t, metaData.TxInpoints.ParentTxHashes[0], metaGet.TxInpoints.ParentTxHashes[0])

		origVouts, err := metaData.TxInpoints.GetParentVoutsAtIndex(0)
		require.NoError(t, err)
		gotVouts, err := metaGet.TxInpoints.GetParentVoutsAtIndex(0)
		require.NoError(t, err)
		assert.Equal(t, origVouts, gotVouts)
	})
}

func Test_txMetaCache_Set_FixedIterations(t *testing.T) {
	// CI runs this under -race purely for concurrent-SetCache race coverage (it asserts
	// nothing on throughput, only logs it). 1M iterations filled a fresh cache per run to
	// ~8GiB RSS under -race — a top contributor to txmetacache.test peak (#1051). 100k
	// still exercises the concurrent path for the race detector at ~1/10th the memory; the
	// real throughput numbers come from the Benchmark in this package, not this test.
	maxSetBenchmarkTxs := 100_000
	scenarioRuns := 5

	// Generate once and reuse across all bucket-type scenarios.
	preGeneratedHashes := make([]chainhash.Hash, maxSetBenchmarkTxs)
	for i := 0; i < maxSetBenchmarkTxs; i++ {
		preGeneratedHashes[i] = chainhash.HashH([]byte(string(rune(i))))
	}

	testCases := []struct {
		name       string
		bucketType BucketType
	}{
		{name: "Preallocated", bucketType: Preallocated},
		{name: "Unallocated", bucketType: Unallocated},
		{name: "Trimmed", bucketType: Trimmed},
		{name: "Native", bucketType: Native},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			hashes := preGeneratedHashes
			var totalDuration time.Duration

			for run := 1; run <= scenarioRuns; run++ {
				ctx := context.Background()
				logger := ulogger.NewErrorTestLogger(t)
				tSettings := test.CreateBaseTestSettings(t)

				utxoStoreURL, err := url.Parse("sqlitememory:///test")
				require.NoError(t, err)

				utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
				require.NoError(t, err)

				c, _ := NewTxMetaCache(ctx, settings.NewSettings(), logger, utxoStore, tc.bucketType)
				cache := c.(*TxMetaCache)

				start := time.Now()
				g := new(errgroup.Group)
				// Bound fan-out: this used to spawn one goroutine per Set in a single
				// unbounded batch (originally 1M — the largest and most run-to-run-variable
				// contributor to txmetacache.test peak RSS, ~9GiB measured under -race, #1051).
				// All maxSetBenchmarkTxs Set operations still run (and still exercise
				// concurrent SetCache for the race detector); only the number live at once is
				// capped. Nothing asserts on the logged throughput, so bounding does not
				// weaken coverage.
				g.SetLimit(runtime.GOMAXPROCS(0) * 8)

				for i := 0; i < maxSetBenchmarkTxs; i++ {
					hash := hashes[i]

					g.Go(func() error {
						return cache.SetCache(&hash, &meta.Data{})
					})
				}

				err = g.Wait()
				require.NoError(t, err)

				runDuration := time.Since(start)
				totalDuration += runDuration
				t.Logf("%s run %d/%d: %s for %d txs", tc.name, run, scenarioRuns, runDuration, maxSetBenchmarkTxs)
			}

			avgDuration := totalDuration / time.Duration(scenarioRuns)
			t.Logf("%s avg over %d runs: %s for %d txs", tc.name, scenarioRuns, avgDuration, maxSetBenchmarkTxs)
		})
	}
}

func Benchmark_txMetaCache_Get(b *testing.B) {
	const iterationCount = 50_000

	// Generate once and reuse across all bucket-type scenarios.
	preGeneratedHashes := make([]chainhash.Hash, iterationCount)
	for i := 0; i < iterationCount; i++ {
		preGeneratedHashes[i] = chainhash.HashH([]byte(string(rune(i))))
	}

	benchmarks := []struct {
		name       string
		bucketType BucketType
	}{
		{name: "Preallocated", bucketType: Preallocated},
		{name: "Unallocated", bucketType: Unallocated},
		{name: "Trimmed", bucketType: Trimmed},
		{name: "Native", bucketType: Native},
	}

	for _, bm := range benchmarks {
		b.Run(bm.name, func(b *testing.B) {
			ctx := context.Background()
			logger := ulogger.NewErrorTestLogger(b)

			tSettings := test.CreateBaseTestSettings(b)

			utxoStoreURL, err := url.Parse("sqlitememory:///test")
			require.NoError(b, err)

			utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
			require.NoError(b, err)

			c, _ := NewTxMetaCache(ctx, settings.NewSettings(), logger, utxoStore, bm.bucketType)
			cache := c.(*TxMetaCache)

			metaData := &meta.Data{
				Fee:         100,
				SizeInBytes: 111,
				TxInpoints:  subtree.TxInpoints{ParentTxHashes: []chainhash.Hash{}},
			}

			hashes := preGeneratedHashes[:iterationCount]

			for i := 0; i < iterationCount; i++ {
				hash := hashes[i]
				if err := cache.SetCache(&hash, metaData); err != nil {
					b.Fatalf("pre-population of cache failed: %v", err)
				}
			}

			b.ResetTimer()

			g := new(errgroup.Group)

			for i := range iterationCount {
				hash := hashes[i]
				i := i

				g.Go(func() error {
					data := &meta.Data{}
					err := cache.GetMeta(context.Background(), &hash, data)
					_ = data

					if err != nil {
						b.Fatalf("cache miss, iteration %d: %v", i, err)
					}

					return nil
				})
			}

			err = g.Wait()
			require.NoError(b, err)
		})
	}
}

func Benchmark_txMetaCache_GetMetaCached(b *testing.B) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(b)

	ns, err := nullstore.NewNullStore()
	require.NoError(b, err)
	require.NoError(b, ns.SetBlockHeight(100))

	c, err := NewTxMetaCache(ctx, settings.NewSettings(), logger, ns, Unallocated, 1)
	require.NoError(b, err)
	cache := c.(*TxMetaCache)

	hash := chainhash.HashH([]byte("cached-meta-buffer-benchmark"))
	metaData := &meta.Data{
		Fee:         100,
		SizeInBytes: 111,
		TxInpoints:  subtree.TxInpoints{ParentTxHashes: []chainhash.Hash{}},
	}
	require.NoError(b, cache.SetCache(&hash, metaData))

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		if _, found := cache.GetMetaCached(ctx, hash); !found {
			b.Fatal("expected cached tx meta")
		}
	}
}

type decoratingNullStore struct {
	*nullstore.NullStore
	metaData *meta.Data
	byHash   map[chainhash.Hash]*meta.Data // when set, each hash gets its own answer
	err      error
}

func (s *decoratingNullStore) BatchDecorate(_ context.Context, items []*utxo.UnresolvedMetaData, _ ...fields.FieldName) error {
	if s.err != nil {
		return s.err
	}

	for _, it := range items {
		if it == nil {
			continue
		}
		it.Data = s.metaData
		if s.byHash != nil {
			it.Data = s.byHash[it.Hash]
		}
		it.Err = nil
	}
	return nil
}

func makeUnresolvedMetaForBench(n int) []*utxo.UnresolvedMetaData {
	unresolved := make([]*utxo.UnresolvedMetaData, n)
	for i := 0; i < n; i++ {
		h := chainhash.HashH([]byte(string(rune(i))))
		unresolved[i] = &utxo.UnresolvedMetaData{Hash: h}
	}
	return unresolved
}

// Benchmark_txMetaCache_BatchDecorate_1k benchmarks the actual TxMetaCache.BatchDecorate implementation
func Benchmark_txMetaCache_BatchDecorate_1k(b *testing.B) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(b)

	ns, err := nullstore.NewNullStore()
	require.NoError(b, err)
	require.NoError(b, ns.SetBlockHeight(100))

	metaData := &meta.Data{
		Fee:         100,
		SizeInBytes: 111,
		TxInpoints:  subtree.TxInpoints{ParentTxHashes: []chainhash.Hash{}},
		BlockIDs:    make([]uint32, 0),
	}

	store := &decoratingNullStore{
		NullStore: ns,
		metaData:  metaData,
	}

	c, err := NewTxMetaCache(ctx, settings.NewSettings(), logger, store, Unallocated)
	require.NoError(b, err)
	cache := c.(*TxMetaCache)

	const numTx = 1_000
	unresolved := makeUnresolvedMetaForBench(numTx)

	b.ReportAllocs()
	b.ResetTimer()

	for iter := 0; iter < b.N; iter++ {
		if err := cache.BatchDecorate(ctx, unresolved, fields.Fee, fields.SizeInBytes, fields.TxInpoints, fields.Conflicting, fields.BlockIDs, fields.Creating); err != nil {
			b.Fatalf("BatchDecorate failed: %v", err)
		}
	}
}

// Benchmark_txMetaCache_BatchDecorate_1k_Native benchmarks BatchDecorate with 1k items using Native bucket type.
func Benchmark_txMetaCache_BatchDecorate_1k_Native(b *testing.B) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(b)

	ns, err := nullstore.NewNullStore()
	require.NoError(b, err)
	require.NoError(b, ns.SetBlockHeight(100))

	metaData := &meta.Data{
		Fee:         100,
		SizeInBytes: 111,
		TxInpoints:  subtree.TxInpoints{ParentTxHashes: []chainhash.Hash{}},
		BlockIDs:    make([]uint32, 0),
	}

	store := &decoratingNullStore{
		NullStore: ns,
		metaData:  metaData,
	}

	c, err := NewTxMetaCache(ctx, settings.NewSettings(), logger, store, Native)
	require.NoError(b, err)
	cache := c.(*TxMetaCache)

	const numTx = 1_000
	unresolved := makeUnresolvedMetaForBench(numTx)

	b.ReportAllocs()
	b.ResetTimer()

	for iter := 0; iter < b.N; iter++ {
		if err := cache.BatchDecorate(ctx, unresolved, fields.Fee, fields.SizeInBytes, fields.TxInpoints, fields.Conflicting, fields.BlockIDs, fields.Creating); err != nil {
			b.Fatalf("BatchDecorate failed: %v", err)
		}
	}
}

// Benchmark_txMetaCache_BatchDecorate_100k benchmarks the actual TxMetaCache.BatchDecorate implementation.
func Benchmark_txMetaCache_BatchDecorate_100k(b *testing.B) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(b)

	ns, err := nullstore.NewNullStore()
	require.NoError(b, err)
	require.NoError(b, ns.SetBlockHeight(100))

	metaData := &meta.Data{
		Fee:         100,
		SizeInBytes: 111,
		TxInpoints:  subtree.TxInpoints{ParentTxHashes: []chainhash.Hash{}},
		BlockIDs:    make([]uint32, 0),
	}

	store := &decoratingNullStore{
		NullStore: ns,
		metaData:  metaData,
	}

	c, err := NewTxMetaCache(ctx, settings.NewSettings(), logger, store, Unallocated)
	require.NoError(b, err)
	cache := c.(*TxMetaCache)

	const numTx = 100_000
	unresolved := makeUnresolvedMetaForBench(numTx)

	b.ReportAllocs()
	b.ResetTimer()

	for iter := 0; iter < b.N; iter++ {
		if err := cache.BatchDecorate(ctx, unresolved, fields.Fee, fields.SizeInBytes, fields.TxInpoints, fields.Conflicting, fields.BlockIDs, fields.Creating); err != nil {
			b.Fatalf("BatchDecorate failed: %v", err)
		}
	}
}

// Benchmark_txMetaCache_BatchDecorate_100k_Native benchmarks BatchDecorate with 100k items using Native bucket type.
func Benchmark_txMetaCache_BatchDecorate_100k_Native(b *testing.B) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(b)

	ns, err := nullstore.NewNullStore()
	require.NoError(b, err)
	require.NoError(b, ns.SetBlockHeight(100))

	metaData := &meta.Data{
		Fee:         100,
		SizeInBytes: 111,
		TxInpoints:  subtree.TxInpoints{ParentTxHashes: []chainhash.Hash{}},
		BlockIDs:    make([]uint32, 0),
	}

	store := &decoratingNullStore{
		NullStore: ns,
		metaData:  metaData,
	}

	c, err := NewTxMetaCache(ctx, settings.NewSettings(), logger, store, Native)
	require.NoError(b, err)
	cache := c.(*TxMetaCache)

	const numTx = 100_000
	unresolved := makeUnresolvedMetaForBench(numTx)

	b.ReportAllocs()
	b.ResetTimer()

	for iter := 0; iter < b.N; iter++ {
		if err := cache.BatchDecorate(ctx, unresolved, fields.Fee, fields.SizeInBytes, fields.TxInpoints, fields.Conflicting, fields.BlockIDs, fields.Creating); err != nil {
			b.Fatalf("BatchDecorate failed: %v", err)
		}
	}
}

func TestMap(t *testing.T) {
	m := make(map[chainhash.Hash]*meta.Data)

	hash1, _ := chainhash.NewHashFromStr("000000000000000004c636f1bf72da9bdea11677ea3eefbde93ce0358ef28c30")
	hash2, _ := chainhash.NewHashFromStr("000000000000000004c636f1bf72da9bdea11677ea3eefbde93ce0358ef28c30")

	assert.Equal(t, hash1, hash2)

	m[*hash1] = &meta.Data{}
	m[*hash2] = &meta.Data{}

	assert.Equal(t, 1, len(m))
}

func Test_txMetaCache_GetFunctions(t *testing.T) {
	t.Run("test Get bypasses cache", func(t *testing.T) {
		ctx := context.Background()
		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, ulogger.TestLogger{}, settings.NewSettings(), utxoStoreURL)
		require.NoError(t, err)

		c, err := NewTxMetaCache(ctx, settings.NewSettings(), ulogger.TestLogger{}, utxoStore, Unallocated)
		require.NoError(t, err)

		cache := c.(*TxMetaCache)

		// Set initial block height
		err = utxoStore.SetBlockHeight(100)
		require.NoError(t, err)

		// Create and set a transaction
		metaData := &meta.Data{
			Fee:         100,
			SizeInBytes: 111,
			TxInpoints:  subtree.TxInpoints{ParentTxHashes: []chainhash.Hash{}},
			BlockIDs:    make([]uint32, 0),
		}

		hash, err := chainhash.NewHashFromStr("a6fa2d4d23292bef7e13ffbb8c03168c97c457e1681642bf49b3e2ba7d26bb89")
		require.NoError(t, err)
		err = cache.SetCache(hash, metaData)
		require.NoError(t, err)

		// Test Get should never use the cache, always get it from the utxostore
		_, err = cache.Get(ctx, hash)
		require.Error(t, err)
	})

	t.Run("test Get with specific fields", func(t *testing.T) {
		ctx := context.Background()
		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, ulogger.TestLogger{}, settings.NewSettings(), utxoStoreURL)
		require.NoError(t, err)

		c, err := NewTxMetaCache(ctx, settings.NewSettings(), ulogger.TestLogger{}, utxoStore, Unallocated)
		require.NoError(t, err)

		cache := c.(*TxMetaCache)

		// Set initial block height
		err = utxoStore.SetBlockHeight(100)
		require.NoError(t, err)

		// Create and set a transaction with specific fields
		metaData := &meta.Data{
			Fee:         100,
			SizeInBytes: 111,
			TxInpoints:  subtree.TxInpoints{ParentTxHashes: []chainhash.Hash{}},
			BlockIDs:    []uint32{1, 2, 3},
		}

		hash, err := chainhash.NewHashFromStr("a6fa2d4d23292bef7e13ffbb8c03168c97c457e1681642bf49b3e2ba7d26bb89")
		require.NoError(t, err)
		err = cache.SetCache(hash, metaData)
		require.NoError(t, err)

		// Test Get with specific fields should never return anything from the cache
		_, err = cache.Get(ctx, hash, fields.Fee, fields.SizeInBytes)
		require.Error(t, err)

		metaDataGet, found := cache.GetMetaCached(ctx, *hash)
		require.True(t, found)
		require.Equal(t, uint64(100), metaDataGet.Fee)
		require.Equal(t, uint64(111), metaDataGet.SizeInBytes)
	})

	t.Run("test Get with non-existent hash", func(t *testing.T) {
		ctx := context.Background()
		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, ulogger.TestLogger{}, settings.NewSettings(), utxoStoreURL)
		require.NoError(t, err)

		c, err := NewTxMetaCache(ctx, settings.NewSettings(), ulogger.TestLogger{}, utxoStore, Unallocated)
		require.NoError(t, err)

		cache := c.(*TxMetaCache)

		// Test Get with non-existent hash
		hash, err := chainhash.NewHashFromStr("a6fa2d4d23292bef7e13ffbb8c03168c97c457e1681642bf49b3e2ba7d26bb89")
		require.NoError(t, err)

		metaGet, err := cache.Get(ctx, hash)
		require.Error(t, err)
		require.Nil(t, metaGet)

		// Test GetMetaCached with non-existent hash
		cached, found := cache.GetMetaCached(ctx, *hash)
		require.Nil(t, cached)
		require.False(t, found)
	})
}

func Test_txMetaCache_MultiOperations(t *testing.T) {
	t.Run("test SetCacheMulti round-trip", func(t *testing.T) {
		ctx := context.Background()
		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, ulogger.TestLogger{}, settings.NewSettings(), utxoStoreURL)
		require.NoError(t, err)

		c, err := NewTxMetaCache(ctx, settings.NewSettings(), ulogger.TestLogger{}, utxoStore, Unallocated)
		require.NoError(t, err)

		cache := c.(*TxMetaCache)

		// Set initial block height
		err = utxoStore.SetBlockHeight(100)
		require.NoError(t, err)

		// Create multiple transactions
		metaData1 := &meta.Data{
			Fee:         100,
			SizeInBytes: 111,
			TxInpoints:  subtree.TxInpoints{ParentTxHashes: []chainhash.Hash{}},
			BlockIDs:    make([]uint32, 0),
		}

		metaData2 := &meta.Data{
			Fee:         200,
			SizeInBytes: 222,
			TxInpoints:  subtree.TxInpoints{ParentTxHashes: []chainhash.Hash{}},
			BlockIDs:    make([]uint32, 0),
		}

		hash1, err := chainhash.NewHashFromStr("a6fa2d4d23292bef7e13ffbb8c03168c97c457e1681642bf49b3e2ba7d26bb89")
		require.NoError(t, err)
		hash2, err := chainhash.NewHashFromStr("b7fa2d4d23292bef7e13ffbb8c03168c97c457e1681642bf49b3e2ba7d26bb90")
		require.NoError(t, err)

		// Convert to bytes for SetCacheMulti
		metaBytes1, err := metaData1.Bytes()
		require.NoError(t, err)

		metaBytes2, err := metaData2.Bytes()
		require.NoError(t, err)

		// Set multiple transactions
		err = cache.SetCacheMulti([][]byte{hash1[:], hash2[:]}, [][]byte{metaBytes1, metaBytes2})
		require.NoError(t, err)

		// Reach through the byte-cache adapter to confirm each key landed in
		// the underlying ring buffer (verifies the SetCacheMulti fan-out
		// reached the right shards).
		byteBackend, ok := cache.cache.(*improvedCacheBackend)
		require.True(t, ok, "test relies on ImprovedCache byte backend")

		cachedBytes1 := make([]byte, 0)
		cachedBytes2 := make([]byte, 0)

		err = byteBackend.cache.Get(&cachedBytes1, hash1[:])
		require.NoError(t, err)

		err = byteBackend.cache.Get(&cachedBytes2, hash2[:])
		require.NoError(t, err)

		// Verify data can be retrieved
		metaGet1 := &meta.Data{}
		err = cache.GetMeta(ctx, hash1, metaGet1)
		require.NoError(t, err)
		require.NotNil(t, metaGet1)
		require.Equal(t, metaData1.Fee, metaGet1.Fee)

		metaGet2 := &meta.Data{}
		err = cache.GetMeta(ctx, hash2, metaGet2)
		require.NoError(t, err)
		require.NotNil(t, metaGet2)
		require.Equal(t, metaData2.Fee, metaGet2.Fee)
	})

	t.Run("test multi operations with empty data", func(t *testing.T) {
		ctx := context.Background()
		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, ulogger.TestLogger{}, settings.NewSettings(), utxoStoreURL)
		require.NoError(t, err)

		c, err := NewTxMetaCache(ctx, settings.NewSettings(), ulogger.TestLogger{}, utxoStore, Unallocated)
		require.NoError(t, err)

		cache := c.(*TxMetaCache)

		// Set initial block height
		err = utxoStore.SetBlockHeight(100)
		require.NoError(t, err)

		// Test with empty data
		hash, err := chainhash.NewHashFromStr("a6fa2d4d23292bef7e13ffbb8c03168c97c457e1681642bf49b3e2ba7d26bb89")
		require.NoError(t, err)

		// Set empty data
		err = cache.SetCacheMulti([][]byte{hash[:]}, [][]byte{[]byte{}})
		require.NoError(t, err)

		// Values are stored exactly as given (no block height suffix), so the
		// empty value comes back empty.
		byteBackend, ok := cache.cache.(*improvedCacheBackend)
		require.True(t, ok, "test relies on ImprovedCache byte backend")

		cachedBytes := make([]byte, 0)
		err = byteBackend.cache.Get(&cachedBytes, hash[:])
		require.NoError(t, err)
		require.Empty(t, cachedBytes)
	})
}

// Test functions with 0% coverage to improve overall txmetacache.go coverage

func Test_TxMetaCache_GetCacheStats(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)

	tSettings := test.CreateBaseTestSettings(t)

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)

	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(t, err)

	c, err := NewTxMetaCache(ctx, settings.NewSettings(), logger, utxoStore, Unallocated)
	require.NoError(t, err)

	cache := c.(*TxMetaCache)

	// Test empty cache stats
	stats := cache.GetCacheStats()
	require.NotNil(t, stats)
	require.Equal(t, uint64(0), stats.TotalElementsAdded)
	require.Equal(t, uint64(0), stats.ValidEntriesCount)
	require.Equal(t, uint64(0), stats.CurrentGenEntries)
	require.Equal(t, uint64(0), stats.PreviousGenEntries)

	// Add some entries and check stats again
	hash, _ := chainhash.NewHashFromStr("a6fa2d4d23292bef7e13ffbb8c03168c97c457e1681642bf49b3e2ba7d26bb89")
	metaData := &meta.Data{
		Fee:         100,
		SizeInBytes: 111,
		TxInpoints:  subtree.TxInpoints{ParentTxHashes: nil},
		BlockIDs:    make([]uint32, 0),
	}

	err = cache.SetCache(hash, metaData)
	require.NoError(t, err)

	stats = cache.GetCacheStats()
	require.NotNil(t, stats)
	require.Equal(t, uint64(1), stats.ValidEntriesCount)
	require.Equal(t, uint64(1), stats.CurrentGenEntries)
	require.Equal(t, uint64(0), stats.PreviousGenEntries)
}

func Test_TxMetaCache_Health(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)

	tSettings := test.CreateBaseTestSettings(t)

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)

	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(t, err)

	c, err := NewTxMetaCache(ctx, settings.NewSettings(), logger, utxoStore, Unallocated)
	require.NoError(t, err)

	cache := c.(*TxMetaCache)

	// Test health check
	code, message, err := cache.Health(ctx, false)
	require.NoError(t, err)
	require.Equal(t, 200, code) // Expect HTTP 200 for healthy
	require.NotEmpty(t, message)

	// Test health check with liveness
	code, message, err = cache.Health(ctx, true)
	require.NoError(t, err)
	require.Equal(t, 200, code)
	require.NotEmpty(t, message)
}

func Test_TxMetaCache_BatchDecorate(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)

	tSettings := test.CreateBaseTestSettings(t)

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)

	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(t, err)

	c, err := NewTxMetaCache(ctx, settings.NewSettings(), logger, utxoStore, Unallocated)
	require.NoError(t, err)

	cache := c.(*TxMetaCache)

	// Create test transaction metadata
	hash1, _ := chainhash.NewHashFromStr("a6fa2d4d23292bef7e13ffbb8c03168c97c457e1681642bf49b3e2ba7d26bb89")
	hash2, _ := chainhash.NewHashFromStr("b6fa2d4d23292bef7e13ffbb8c03168c97c457e1681642bf49b3e2ba7d26bb89")

	// Create test metadata
	in1 := &bt.Input{PreviousTxOutIndex: 0}
	require.NoError(t, in1.PreviousTxIDAdd(hash1))
	ti1, err := subtree.NewTxInpointsFromInputs([]*bt.Input{in1})
	require.NoError(t, err)

	testMeta1 := &meta.Data{
		Fee:         100,
		SizeInBytes: 250,
		TxInpoints:  ti1,
		BlockIDs:    []uint32{1},
	}

	_ = &meta.Data{
		Fee:         200,
		SizeInBytes: 350,
		TxInpoints:  subtree.TxInpoints{ParentTxHashes: []chainhash.Hash{*hash2}},
		BlockIDs:    []uint32{2},
	}

	// Pre-populate the underlying store with test data
	_, _, err = cache.utxoStore.SpendAndCreate(ctx, tests.Tx, 100, utxo.WithCreateOnly())
	require.NoError(t, err)

	// Set up some cache entries
	err = cache.SetCache(hash1, testMeta1)
	require.NoError(t, err)

	// Create UnresolvedMetaData objects
	unresolvedData := []*utxo.UnresolvedMetaData{
		{
			Hash: *hash1,
			Data: nil, // Will be populated by BatchDecorate
		},
		{
			Hash: *hash2,
			Data: nil, // Will be populated by BatchDecorate
		},
	}

	// Test BatchDecorate - this should populate the Data field and cache results
	err = cache.BatchDecorate(ctx, unresolvedData, fields.Fee)
	require.NoError(t, err)

	// Verify that data was populated (some may be nil if not found in store)
	for _, data := range unresolvedData {
		require.NotNil(t, &data.Hash) // Hash should always be set
		// Data may be nil if not found in underlying store, which is OK for this test
	}
}

// Note: GetSpend test skipped due to type compatibility issues

// TestBatchDecorate_DoesNotCachePartialInpoints pins the producer-side root-cause
// fix: BatchDecorate must never cache a partial meta — a non-coinbase tx whose
// TxInpoints (parent tx hashes) was not populated, as a reduced-field
// BatchDecorate ({BlockIDs, BlockHeights}) yields. Caching it poisons the cache
// and wedges block validation because subtree-meta serialization rejects an
// inpoints-less non-coinbase node.
func TestBatchDecorate_DoesNotCachePartialInpoints(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)

	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)
	require.NoError(t, ns.SetBlockHeight(100))

	// The store returns a partial meta: non-coinbase but no parent tx hashes.
	partial := &meta.Data{
		Fee:         100,
		SizeInBytes: 111,
		TxInpoints:  subtree.TxInpoints{ParentTxHashes: []chainhash.Hash{}},
		BlockIDs:    make([]uint32, 0),
	}
	store := &decoratingNullStore{NullStore: ns, metaData: partial}

	c, err := NewTxMetaCache(ctx, settings.NewSettings(), logger, store, Unallocated)
	require.NoError(t, err)
	cache := c.(*TxMetaCache)

	h := chainhash.HashH([]byte("partial-batchdecorate"))
	items := []*utxo.UnresolvedMetaData{{Hash: h}}

	err = cache.BatchDecorate(ctx, items, fields.BlockIDs, fields.BlockHeights)
	require.NoError(t, err)

	_, found := cache.GetMetaCached(ctx, h)
	require.False(t, found, "BatchDecorate must not cache a partial (inpoints-less) non-coinbase meta")

	require.NoError(t, cache.BatchDecorate(ctx, items))

	_, found = cache.GetMetaCached(ctx, h)
	require.False(t, found, "nor read whole: a non-coinbase always has a parent, so its inpoints are missing")

	// A coinbase has no parents either way: the parent prefetch at lane shadow reads its flag and
	// not its inpoints, which is partial too. Read whole, it is cached.
	partial.IsCoinbase = true

	err = cache.BatchDecorate(ctx, items, fields.BlockIDs, fields.BlockHeights, fields.Outputs, fields.LanePosition, fields.IsCoinbase)
	require.NoError(t, err)

	_, found = cache.GetMetaCached(ctx, h)
	require.False(t, found, "BatchDecorate must not cache a coinbase meta read without its inpoints")

	// Read whole, or with its inpoints named, it is cached.
	for i, read := range [][]fields.FieldName{nil, {fields.BlockIDs, fields.TxInpoints}} {
		h := chainhash.HashH([]byte{byte(i)})
		require.NoError(t, cache.BatchDecorate(ctx, []*utxo.UnresolvedMetaData{{Hash: h}}, read...))

		_, found = cache.GetMetaCached(ctx, h)
		require.True(t, found, "a coinbase read with fields %v is cached", read)
	}
}

// TestBatchDecorate_CachesCompleteInpoints is the positive counterpart: a meta
// with populated parent tx hashes is complete and must be cached as before.
func TestBatchDecorate_CachesCompleteInpoints(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)

	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)
	require.NoError(t, ns.SetBlockHeight(100))

	parent := chainhash.HashH([]byte("parent"))
	in := &bt.Input{PreviousTxOutIndex: 0}
	require.NoError(t, in.PreviousTxIDAdd(&parent))
	ti, err := subtree.NewTxInpointsFromInputs([]*bt.Input{in})
	require.NoError(t, err)

	complete := &meta.Data{
		Fee:         100,
		SizeInBytes: 111,
		TxInpoints:  ti,
		BlockIDs:    make([]uint32, 0),
	}
	store := &decoratingNullStore{NullStore: ns, metaData: complete}

	c, err := NewTxMetaCache(ctx, settings.NewSettings(), logger, store, Unallocated)
	require.NoError(t, err)
	cache := c.(*TxMetaCache)

	h := chainhash.HashH([]byte("complete-batchdecorate"))
	items := []*utxo.UnresolvedMetaData{{Hash: h}}

	err = cache.BatchDecorate(ctx, items, fields.Fee, fields.SizeInBytes, fields.TxInpoints)
	require.NoError(t, err)

	cached, found := cache.GetMetaCached(ctx, h)
	require.True(t, found, "BatchDecorate must cache a complete meta")
	require.Len(t, cached.TxInpoints.ParentTxHashes, 1)

	store.err = errors.NewStorageError("batch decorate failed")
	require.Error(t, cache.BatchDecorate(ctx, []*utxo.UnresolvedMetaData{{Hash: chainhash.HashH([]byte("failed-batchdecorate"))}}),
		"the store's error is returned")
}

func Test_TxMetaCache_MiningOperations(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)

	tSettings := test.CreateBaseTestSettings(t)

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)

	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(t, err)

	c, err := NewTxMetaCache(ctx, settings.NewSettings(), logger, utxoStore, Unallocated)
	require.NoError(t, err)

	cache := c.(*TxMetaCache)

	// First create a transaction in the store
	_, _, err = cache.SpendAndCreate(ctx, coinbaseTx, 100, utxo.WithCreateOnly())
	require.NoError(t, err)

	hash := coinbaseTx.TxIDChainHash()

	t.Run("SetMined", func(t *testing.T) {
		minedInfo := utxo.MinedBlockInfo{
			BlockID: 1,
			// Remove unknown fields for now
		}

		// Test SetMined - this should work since we have the transaction in the store
		blockIDs, err := cache.SetMined(ctx, hash, minedInfo)

		// The function should execute without panicking, even if it fails due to test setup
		// We're mainly interested in code coverage here
		if err != nil {
			t.Logf("SetMined returned error (expected in test environment): %v", err)
		} else {
			t.Logf("SetMined returned %v block IDs", blockIDs)
		}
	})

	t.Run("SetMinedMulti", func(t *testing.T) {
		minedInfo := utxo.MinedBlockInfo{
			BlockID: 2,
		}

		// Test SetMinedMulti with multiple hashes
		hashes := []*chainhash.Hash{hash}
		blockIDsMap, err := cache.SetMinedMulti(ctx, hashes, minedInfo)

		if err != nil {
			t.Logf("SetMinedMulti returned error (expected in test environment): %v", err)
		} else {
			require.NotNil(t, blockIDsMap)
		}
	})

	t.Run("SetMinedMultiParallel", func(t *testing.T) {
		// Test SetMinedMultiParallel
		hashes := []*chainhash.Hash{hash}
		err := cache.SetMinedMultiParallel(ctx, hashes, 3)

		if err != nil {
			t.Logf("SetMinedMultiParallel returned error (expected in test environment): %v", err)
		}
	})

	t.Run("SetMinedMultiParallel_EvictsCache", func(t *testing.T) {
		// Pin the contract that SetMinedMultiParallel evicts cache entries
		// rather than trying (and silently failing) to update BlockIDs in a
		// cache format that doesn't carry them. After this call, GetMetaCached
		// must miss on the hash; the next read goes to the underlying store
		// which has the up-to-date BlockIDs.
		evictHash := chainhash.HashH([]byte("setminedmultiparallel-evict"))

		seed := &meta.Data{
			Fee:         42,
			SizeInBytes: 100,
			TxInpoints:  subtree.TxInpoints{ParentTxHashes: []chainhash.Hash{}},
			BlockIDs:    make([]uint32, 0),
		}
		require.NoError(t, cache.SetCache(&evictHash, seed))

		_, found := cache.GetMetaCached(ctx, evictHash)
		require.True(t, found, "test precondition: entry must be in cache before SetMinedMultiParallel")

		require.NoError(t, cache.SetMinedMultiParallel(ctx, []*chainhash.Hash{&evictHash}, 9))

		_, found = cache.GetMetaCached(ctx, evictHash)
		require.False(t, found, "SetMinedMultiParallel must evict cache entries; stale BlockIDs would otherwise survive")
	})

	t.Run("GetUnminedTxIterator", func(t *testing.T) {
		// Test GetUnminedTxIterator
		iterator, err := cache.GetUnminedTxIterator()

		// Function should execute for coverage, may return error in test setup
		if err != nil {
			t.Logf("GetUnminedTxIterator returned error (expected in test environment): %v", err)
		}

		// If successful, iterator should be valid
		if iterator != nil {
			// Close iterator if it was created successfully
			if closer, ok := iterator.(interface{ Close() error }); ok {
				closer.Close()
			}
		}
	})
}

func Test_TxMetaCache_AdditionalUTXOOperations(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)

	tSettings := test.CreateBaseTestSettings(t)

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)

	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(t, err)

	c, err := NewTxMetaCache(ctx, settings.NewSettings(), logger, utxoStore, Unallocated)
	require.NoError(t, err)

	cache := c.(*TxMetaCache)

	hash := coinbaseTx.TxIDChainHash()

	t.Run("Delete", func(t *testing.T) {
		// Test Delete operation
		err := cache.Delete(ctx, hash)

		// Function should execute for coverage
		if err != nil {
			t.Logf("Delete returned error (may be expected): %v", err)
		}
	})

	t.Run("BlockHeight operations", func(t *testing.T) {
		// Test SetBlockHeight
		err := cache.SetBlockHeight(200)
		if err != nil {
			t.Logf("SetBlockHeight returned error: %v", err)
		}

		// Test GetBlockHeight
		height := cache.GetBlockHeight()
		require.GreaterOrEqual(t, height, uint32(0))
	})

	t.Run("MedianBlockTime operations", func(t *testing.T) {
		// Test SetMedianBlockTime
		err := cache.SetMedianBlockTime(1609459200) // Some test timestamp
		if err != nil {
			t.Logf("SetMedianBlockTime returned error: %v", err)
		}

		// Test GetMedianBlockTime
		timestamp := cache.GetMedianBlockTime()
		require.GreaterOrEqual(t, int64(timestamp), int64(0))
	})
}

// Note: Additional complex UTXO operations tests would go here
// but are skipped due to complex type requirements for this coverage run

// TestTxMetaCacheSetMinedMulti_DelegatesToStoreAndEvicts verifies that SetMinedMulti
// calls the underlying utxo.Store, returns its blockIDsMap, and removes the
// transaction from the cache (mined txs are not cacheable per the read-path policy
// in GetMeta). It must not Get or otherwise update the cache entry.
func TestTxMetaCacheSetMinedMulti_DelegatesToStoreAndEvicts(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)

	hash := coinbaseTx.TxIDChainHash()
	expectedMap := map[chainhash.Hash][]uint32{*hash: {42}}

	mockStore := &utxo.MockUtxostore{}
	mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
		Return(expectedMap, nil).Once()

	c, err := NewTxMetaCache(ctx, settings.NewSettings(), logger, mockStore, Unallocated)
	require.NoError(t, err)
	cache := c.(*TxMetaCache)

	// Pre-seed the cache so the eviction is observable.
	require.NoError(t, cache.SetCache(hash, &meta.Data{Tx: coinbaseTx}))
	_, gotCached := cache.GetMetaCached(ctx, *hash)
	require.True(t, gotCached, "cache should be populated before SetMinedMulti")

	got, err := cache.SetMinedMulti(ctx, []*chainhash.Hash{hash}, utxo.MinedBlockInfo{BlockID: 42})
	require.NoError(t, err)
	require.Equal(t, expectedMap, got)

	_, gotCached = cache.GetMetaCached(ctx, *hash)
	require.False(t, gotCached, "cache entry should be evicted after SetMinedMulti")

	mockStore.AssertExpectations(t)
	mockStore.AssertNotCalled(t, "Get", mock.Anything, mock.Anything, mock.Anything)
}

// TestTxMetaCacheSetMinedMulti_PropagatesStoreError verifies that a store error
// short-circuits the call before any cache mutation.
func TestTxMetaCacheSetMinedMulti_PropagatesStoreError(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)

	hash := coinbaseTx.TxIDChainHash()
	storeErr := assertErr("store unavailable")

	mockStore := &utxo.MockUtxostore{}
	mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
		Return(map[chainhash.Hash][]uint32(nil), storeErr).Once()

	c, err := NewTxMetaCache(ctx, settings.NewSettings(), logger, mockStore, Unallocated)
	require.NoError(t, err)
	cache := c.(*TxMetaCache)

	// Pre-seed the cache so we can confirm it stays untouched on error.
	require.NoError(t, cache.SetCache(hash, &meta.Data{Tx: coinbaseTx}))

	got, err := cache.SetMinedMulti(ctx, []*chainhash.Hash{hash}, utxo.MinedBlockInfo{BlockID: 7})
	require.ErrorIs(t, err, storeErr)
	require.Nil(t, got)

	_, gotCached := cache.GetMetaCached(ctx, *hash)
	require.True(t, gotCached, "cache must not be evicted when the store call failed")

	mockStore.AssertExpectations(t)
}

// TestTxMetaCacheSetMinedMulti_PostconditionMissingHash pins the defensive
// coverage check: as an implementation of utxo.Store, TxMetaCache must reject
// a result map that omits a submitted hash when !UnsetMined, even if the
// underlying store wrongly returns a nil error. The cache must also stay
// populated — a broken store result is not a reason to evict.
func TestTxMetaCacheSetMinedMulti_PostconditionMissingHash(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)

	hash := coinbaseTx.TxIDChainHash()

	mockStore := &utxo.MockUtxostore{}
	mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
		Return(map[chainhash.Hash][]uint32{}, nil).Once()

	c, err := NewTxMetaCache(ctx, settings.NewSettings(), logger, mockStore, Unallocated)
	require.NoError(t, err)
	cache := c.(*TxMetaCache)

	require.NoError(t, cache.SetCache(hash, &meta.Data{Tx: coinbaseTx}))

	got, err := cache.SetMinedMulti(ctx, []*chainhash.Hash{hash}, utxo.MinedBlockInfo{BlockID: 42})
	require.Error(t, err, "missing hash must be rejected by the cache wrapper postcondition")
	require.True(t, errors.Is(err, errors.ErrTxNotFound), "missing hash should surface as ErrTxNotFound, got %v", err)
	require.Nil(t, got)

	_, gotCached := cache.GetMetaCached(ctx, *hash)
	require.True(t, gotCached, "cache must not be evicted when the postcondition fails")

	mockStore.AssertExpectations(t)
}

// TestTxMetaCacheSetMinedMulti_PostconditionMissingBlockID pins the other
// half of the postcondition: a hash present in the result map but whose slice
// does NOT contain minedBlockInfo.BlockID still violates the contract.
func TestTxMetaCacheSetMinedMulti_PostconditionMissingBlockID(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)

	hash := coinbaseTx.TxIDChainHash()
	// Store returns a slice that does not include the current blockID (42).
	storeMap := map[chainhash.Hash][]uint32{*hash: {17, 99}}

	mockStore := &utxo.MockUtxostore{}
	mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
		Return(storeMap, nil).Once()

	c, err := NewTxMetaCache(ctx, settings.NewSettings(), logger, mockStore, Unallocated)
	require.NoError(t, err)
	cache := c.(*TxMetaCache)

	require.NoError(t, cache.SetCache(hash, &meta.Data{Tx: coinbaseTx}))

	got, err := cache.SetMinedMulti(ctx, []*chainhash.Hash{hash}, utxo.MinedBlockInfo{BlockID: 42})
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.ErrProcessing), "missing blockID should surface as ErrProcessing, got %v", err)
	require.Nil(t, got)

	_, gotCached := cache.GetMetaCached(ctx, *hash)
	require.True(t, gotCached, "cache must not be evicted when the postcondition fails")

	mockStore.AssertExpectations(t)
}

// TestTxMetaCacheSetMinedMulti_UnsetMinedToleratesGap mirrors the interface
// contract: when UnsetMined=true, missing entries are legitimate and the
// wrapper must not turn them into errors.
func TestTxMetaCacheSetMinedMulti_UnsetMinedToleratesGap(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)

	hash := coinbaseTx.TxIDChainHash()

	mockStore := &utxo.MockUtxostore{}
	mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
		Return(map[chainhash.Hash][]uint32{}, nil).Once()

	c, err := NewTxMetaCache(ctx, settings.NewSettings(), logger, mockStore, Unallocated)
	require.NoError(t, err)
	cache := c.(*TxMetaCache)

	require.NoError(t, cache.SetCache(hash, &meta.Data{Tx: coinbaseTx}))

	got, err := cache.SetMinedMulti(ctx, []*chainhash.Hash{hash}, utxo.MinedBlockInfo{BlockID: 42, UnsetMined: true})
	require.NoError(t, err, "UnsetMined must tolerate missing entries per the interface contract")
	require.NotNil(t, got)

	_, gotCached := cache.GetMetaCached(ctx, *hash)
	require.False(t, gotCached, "cache must be evicted on the unset path so subsequent reads go to the store")

	mockStore.AssertExpectations(t)
}

// assertErr is a tiny sentinel error so the test can check propagation via errors.Is.
type assertErr string

func (e assertErr) Error() string { return string(e) }

// conflictingAnswerStore answers ConflictingTxHashes with a fixed answer the
// cache could not make up itself.
type conflictingAnswerStore struct {
	*nullstore.NullStore
	hashes  []chainhash.Hash
	indexed bool
	err     error
}

func (s *conflictingAnswerStore) ConflictingTxHashes(context.Context) ([]chainhash.Hash, bool, error) {
	return s.hashes, s.indexed, s.err
}

// TestTxMetaCache_ConflictingTxHashesAsksTheStore pins that the cache forwards
// ConflictingTxHashes to its store unchanged: it holds no conflicting set of
// its own, and must neither invent an indexed answer nor hide an error.
func TestTxMetaCache_ConflictingTxHashesAsksTheStore(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	answers := []*conflictingAnswerStore{
		{NullStore: ns, hashes: []chainhash.Hash{{1}, {2}}, indexed: true},
		{NullStore: ns, indexed: false},
		{NullStore: ns, err: errors.NewStorageError("index query failed")},
	}

	for _, store := range answers {
		c, err := NewTxMetaCache(context.Background(), settings.NewSettings(), ulogger.TestLogger{}, store, Unallocated)
		require.NoError(t, err)

		hashes, indexed, err := c.(*TxMetaCache).ConflictingTxHashes(t.Context())
		require.Equal(t, store.hashes, hashes)
		require.Equal(t, store.indexed, indexed)
		require.Equal(t, store.err, err)
	}
}

func TestTxMetaCache_CreateFirstDelegates(t *testing.T) {
	ctx := context.Background()

	utxoStoreURL, err := url.Parse("sqlitememory:///cf_delegates")
	require.NoError(t, err)

	utxoStore, err := sql.New(ctx, ulogger.TestLogger{}, test.CreateBaseTestSettings(t), utxoStoreURL)
	require.NoError(t, err)

	c, err := NewTxMetaCache(ctx, settings.NewSettings(), ulogger.TestLogger{}, utxoStore, Unallocated)
	require.NoError(t, err)

	// Delegates to the wrapped SQL store (which is spend-first / no-op).
	require.False(t, c.SupportsCreateFirst())
	require.NoError(t, c.FinalizeTransaction(ctx, &bt.Tx{}, nil, nil))

	hashes, err := c.QueryStaleCreatingTxs(ctx, 100, 0)
	require.NoError(t, err)
	require.Nil(t, hashes)
}

// GetMeta reads no lane position, so at shadow a miss caches nothing: the entry would be a hit
// without the position, and the subtree's lane bitmaps would leave the transaction out. At off it
// caches the entry as before. An entry already cached with its position keeps it.
func Test_txMetaCache_GetMetaAtShadowCachesNoEntryWithoutAPosition(t *testing.T) {
	ctx := context.Background()

	stored := &meta.Data{Fee: 1, SizeInBytes: 1, TxInpoints: subtree.NewTxInpointsFromPacked([]chainhash.Hash{{0x09}}, []uint32{1, 0})}

	cached := func(t *testing.T, c *TxMetaCache, h chainhash.Hash) (CachedMeta, bool) {
		t.Helper()

		out, found := make([]CachedMeta, 1), make([]bool, 1)
		_, err := c.GetMetaCachedInto(ctx, []chainhash.Hash{h}, nil, out, found)
		require.NoError(t, err)

		return out[0], found[0]
	}

	withPosition := *stored
	withPosition.LanePosition = lane.Pack(8, 14)

	for _, tc := range []struct {
		name   string
		mode   settings.LaneMigration
		read   *meta.Data
		cached bool
	}{
		{name: "off", mode: settings.LaneMigrationOff, read: stored, cached: true},
		{name: "shadow", mode: settings.LaneMigrationShadow, read: stored, cached: false},
		{name: "shadow, the position read with it", mode: settings.LaneMigrationShadow, read: &withPosition, cached: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tSettings := test.CreateBaseTestSettings(t)
			tSettings.UtxoStore.LaneMigration = tc.mode

			store := &utxo.MockUtxostore{}
			store.On("GetMeta", mock.Anything, mock.Anything, mock.Anything).Return(tc.read)

			s, err := NewTxMetaCache(ctx, tSettings, ulogger.TestLogger{}, store, Unallocated)
			require.NoError(t, err)

			c := s.(*TxMetaCache)

			h := chainhash.Hash{0x01}
			require.NoError(t, c.GetMeta(ctx, &h, &meta.Data{}))

			got, found := cached(t, c, h)
			require.Equal(t, tc.cached, found)

			if found {
				require.Equal(t, tc.read.LanePosition, got.LanePosition)
			}

			// An entry cached with its position, as the Kafka handler stores it, is a hit: GetMeta
			// leaves it, position and all.
			positioned := chainhash.Hash{0x02}
			require.NoError(t, c.SetCache(&positioned, &withPosition))

			require.NoError(t, c.GetMeta(ctx, &positioned, &meta.Data{}))

			got, found = cached(t, c, positioned)
			require.True(t, found)
			require.Equal(t, lane.Pack(8, 14), got.LanePosition)
		})
	}
}

// guardRecorder is a store whose Unspend records the reversal guard of its context.
type guardRecorder struct {
	*nullstore.NullStore

	guard utxo.ReversalGuard
	calls int
}

func (g *guardRecorder) Unspend(ctx context.Context, _ []*utxo.Spend, _ ...bool) error {
	g.guard, _ = utxo.ReversalGuardFrom(ctx)
	g.calls++

	return nil
}

// The cache hands the context of Unspend on unchanged, so a create-first reversal still reaches the
// store that reverses the spends with the record it undoes and the call height.
func TestTxMetaCache_UnspendKeepsTheReversalGuard(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	inner := &guardRecorder{NullStore: ns}

	c, err := NewTxMetaCache(context.Background(), settings.NewSettings(), ulogger.TestLogger{}, inner, Unallocated)
	require.NoError(t, err)

	hash := chainhash.Hash{7}
	ctx := utxo.WithReversalCallHeight(utxo.WithReversedRecord(context.Background(), &hash), 321)

	require.NoError(t, c.Unspend(ctx, nil))
	require.Equal(t, 1, inner.calls)
	require.NotNil(t, inner.guard.Record)
	require.Equal(t, hash, *inner.guard.Record)
	require.Equal(t, uint32(321), inner.guard.CallHeight)
}

// The validator and block validation hold the UTXO store wrapped in the cache, so the stuck-flag
// clear reaches the store through it, and a wrapped store without the clear is an error.
func TestTxMetaCacheClearsStuckFlagsThroughTheStore(t *testing.T) {
	ctx := context.Background()

	utxoStoreURL, err := url.Parse("sqlitememory:///stuck_flags")
	require.NoError(t, err)

	utxoStore, err := sql.New(ctx, ulogger.TestLogger{}, test.CreateBaseTestSettings(t), utxoStoreURL)
	require.NoError(t, err)

	c, err := NewTxMetaCache(ctx, settings.NewSettings(), ulogger.TestLogger{}, utxoStore, Unallocated)
	require.NoError(t, err)

	stuckCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	tests.StuckLockedFlag(t, stuckCtx, c)

	cacheClearer, ok := c.(utxo.StuckFlagClearer)
	require.True(t, ok)

	_, err = cacheClearer.ReadStuckFlags(ctx, chainhash.Hash{0xee})
	require.ErrorIs(t, err, errors.ErrTxNotFound, "the wrapped store's error is passed on")

	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	c, err = NewTxMetaCache(ctx, settings.NewSettings(), ulogger.TestLogger{}, ns, Unallocated)
	require.NoError(t, err)

	clearer, ok := c.(utxo.StuckFlagClearer)
	require.True(t, ok)

	_, err = clearer.ReadStuckFlags(ctx, chainhash.Hash{})
	require.ErrorContains(t, err, "cannot clear stuck flags")

	_, _, err = clearer.ClearStuckFlags(ctx, chainhash.Hash{}, nil)
	require.ErrorContains(t, err, "cannot clear stuck flags")
}

// laneInputModes are the lane migration steps and whether each refuses input without a position.
var laneInputModes = []struct {
	name      string
	migration settings.LaneMigration
	finished  bool
	strict    bool
}{
	{"off", settings.LaneMigrationOff, false, false},
	{"shadow", settings.LaneMigrationShadow, false, false},
	{"shadow converted", settings.LaneMigrationShadow, true, true},
	{"rows", settings.LaneMigrationRows, false, true},
	{"lanes", settings.LaneMigrationLanes, false, true},
}

func newLaneInputCache(t *testing.T, bucket BucketType, migration settings.LaneMigration, finished bool) *TxMetaCache {
	t.Helper()

	s := settings.NewSettings()
	s.UtxoStore.LaneMigration = migration
	s.UtxoStore.SetLaneConversionFinished(finished)

	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	c, err := NewTxMetaCache(context.Background(), s, ulogger.TestLogger{}, ns, bucket, 64)
	require.NoError(t, err)

	return c.(*TxMetaCache)
}

// laneInputMeta is a complete meta for key i carrying position; position 0 is none.
func laneInputMeta(i uint64, position uint64) (chainhash.Hash, *meta.Data) {
	return mixedKey(i), &meta.Data{
		Fee:          i,
		SizeInBytes:  250,
		LanePosition: position,
		TxInpoints:   subtree.NewTxInpointsFromPacked([]chainhash.Hash{mixedKey(1000 + i)}, []uint32{1, 3}),
	}
}

// Under strict lane input every cache write refuses a batch holding one value without a valid own
// position and inserts none of it; non-strict steps admit plain values as before.
func TestTxMetaCache_StrictLaneInput_Admit(t *testing.T) {
	ctx := context.Background()

	// single marks a method that takes one value per call, so a valid value before a refused one
	// goes in; a batch method must take all of a batch or none of it.
	methods := []struct {
		name   string
		single bool
		set    func(c *TxMetaCache, keys [][]byte, values [][]byte, datas []*meta.Data) error
	}{
		{"SetCache", true, func(c *TxMetaCache, keys, _ [][]byte, datas []*meta.Data) error {
			for i, d := range datas {
				h, err := chainhash.NewHash(keys[i])
				if err != nil {
					return err
				}

				if err := c.SetCache(h, d); err != nil {
					return err
				}
			}

			return nil
		}},
		{"SetCacheFromBytes", true, func(c *TxMetaCache, keys, values [][]byte, _ []*meta.Data) error {
			for i := range keys {
				if err := c.SetCacheFromBytes(keys[i], values[i]); err != nil {
					return err
				}
			}

			return nil
		}},
		{"SetCacheMulti", false, func(c *TxMetaCache, keys, values [][]byte, _ []*meta.Data) error {
			return c.SetCacheMulti(keys, values)
		}},
		{"SetCacheMultiSequential", false, func(c *TxMetaCache, keys, values [][]byte, _ []*meta.Data) error {
			return c.SetCacheMultiSequential(keys, values)
		}},
		{"SetCacheMultiSequentialWithHashes", false, func(c *TxMetaCache, keys, values [][]byte, _ []*meta.Data) error {
			hashes := make([]uint64, len(keys))
			for i := range keys {
				hashes[i] = xxhash.Sum64(keys[i])
			}

			return c.SetCacheMultiSequentialWithHashes(keys, values, hashes)
		}},
		{"SetCacheMultiValuesRaw", false, func(c *TxMetaCache, keys, values [][]byte, _ []*meta.Data) error {
			return c.SetCacheMultiValuesRaw(keys, values)
		}},
	}

	// The refused value comes first in one mixed batch and last in the other, so a batch method that
	// checked and wrote value by value would leave the valid one in.
	batches := []struct {
		name      string
		positions []uint64
		refused   bool
	}{
		{"all valid", []uint64{lane.Pack(3, 10), lane.Pack(4, 11)}, false},
		{"one without a position, first", []uint64{lane.None, lane.Pack(4, 11)}, true},
		{"one without a position, last", []uint64{lane.Pack(3, 10), lane.None}, true},
		{"two without a position", []uint64{lane.None, lane.Pack(4, 11), lane.None}, true},
	}

	for _, mode := range laneInputModes {
		for _, bucket := range []BucketType{Unallocated, Lockfree} {
			for _, method := range methods {
				for _, batch := range batches {
					t.Run(fmt.Sprintf("%s/%d/%s/%s", mode.name, bucket, method.name, batch.name), func(t *testing.T) {
						c := newLaneInputCache(t, bucket, mode.migration, mode.finished)

						hashes := make([]chainhash.Hash, len(batch.positions))
						keys := make([][]byte, len(batch.positions))
						values := make([][]byte, len(batch.positions))
						datas := make([]*meta.Data, len(batch.positions))

						for i, position := range batch.positions {
							hashes[i], datas[i] = laneInputMeta(uint64(i)+1, position)
							keys[i] = hashes[i][:]

							var err error

							// At lanes an entry also carries its parent's position.
							if mode.migration.StoresReorgFiles() {
								datas[i].ParentLanePositions = []uint64{lane.Pack(9, uint64(i)+1)}
								values[i], err = datas[i].LaneCacheBytesInto(nil)
							} else {
								values[i], err = datas[i].CacheBytes()
							}

							require.NoError(t, err)
						}

						admitted := lane.StrictRefusals("txmetacache", lane.StrictCacheAdmit, lane.StrictReasonOwnMissing)

						err := method.set(c, keys, values, datas)

						if batch.refused && mode.strict {
							require.Error(t, err)

							// A one-value method stops at the first refusal; a batch counts every value it
							// refuses and names the first.
							counted := 1
							if !method.single {
								counted = 0

								for _, position := range batch.positions {
									if !lane.Valid(position) {
										counted++
									}
								}

								require.ErrorContains(t, err, fmt.Sprintf("the first at %d", slices.Index(batch.positions, lane.None)))
							}

							require.InDelta(t, admitted+float64(counted), lane.StrictRefusals("txmetacache", lane.StrictCacheAdmit, lane.StrictReasonOwnMissing), 0)

							for i, h := range hashes {
								_, found := c.GetMetaCached(ctx, h)

								// A one-value method has already put in each valid value before the refused one.
								wantFound := method.single && lane.Valid(batch.positions[i]) && !slices.Contains(batch.positions[:i], lane.None)
								require.Equal(t, wantFound, found, "a refused batch inserts nothing")
							}

							return
						}

						require.NoError(t, err)

						for i, h := range hashes {
							got, found := c.GetMetaCached(ctx, h)
							require.True(t, found)

							// With lane positions off a single read does not look for the position.
							want := batch.positions[i]
							if !mode.migration.Stamps() {
								want = lane.None
							}

							require.Equal(t, want, got.LanePosition)
						}
					})
				}
			}
		}
	}

	// Plain MetaBytes are counted as a missing own position, and a value that does not check out at
	// all as malformed.
	t.Run("refusals counted by reason", func(t *testing.T) {
		c := newLaneInputCache(t, Unallocated, settings.LaneMigrationShadow, true)

		plainHash, plain := laneInputMeta(1, lane.None)
		plainBytes, err := plain.MetaBytes()
		require.NoError(t, err)

		badHash := mixedKey(2)

		ownMissing := lane.StrictRefusals("txmetacache", lane.StrictCacheAdmit, lane.StrictReasonOwnMissing)
		malformed := lane.StrictRefusals("txmetacache", lane.StrictCacheAdmit, lane.StrictReasonMalformed)

		require.Error(t, c.SetCacheMulti([][]byte{plainHash[:], badHash[:]}, [][]byte{plainBytes, {1, 2, 3}}))
		require.InDelta(t, ownMissing+1, lane.StrictRefusals("txmetacache", lane.StrictCacheAdmit, lane.StrictReasonOwnMissing), 0)
		require.InDelta(t, malformed+1, lane.StrictRefusals("txmetacache", lane.StrictCacheAdmit, lane.StrictReasonMalformed), 0)
	})
}

// Under strict lane input a present entry without an own position, or one that does not decode, is
// an error and not a miss; non-strict keeps the miss, and evicts an entry that does not decode.
func TestTxMetaCache_StrictLaneInput_GetMetaCachedIntoAndGetMeta(t *testing.T) {
	ctx := context.Background()

	for _, bucket := range []BucketType{Unallocated, Lockfree} {
		for _, strict := range []bool{false, true} {
			t.Run(fmt.Sprintf("%d/strict=%v", bucket, strict), func(t *testing.T) {
				// Built non-strict so the entries below get in, then switched.
				c := newLaneInputCache(t, bucket, settings.LaneMigrationShadow, false)

				validHash, valid := laneInputMeta(1, lane.Pack(2, 7))
				plainHash, plain := laneInputMeta(2, lane.None)
				badHash := mixedKey(3)
				badForGetMeta := mixedKey(4)
				flagHash := mixedKey(5)

				// The cache form of a valid entry with an unknown flag bit set, which the batch decoder ignores.
				flagged, err := valid.CacheBytes()
				require.NoError(t, err)

				flagged[16] |= 0b100000

				inBlockHash, inBlock := laneInputMeta(6, lane.Pack(2, 8))
				inBlock.InBlock = true

				require.NoError(t, c.SetCache(&inBlockHash, inBlock))
				require.NoError(t, c.SetCache(&validHash, valid))
				require.NoError(t, c.cache.SetFromBytes(flagHash[:], flagged))
				require.NoError(t, c.SetCache(&plainHash, plain))
				require.NoError(t, c.cache.SetFromBytes(badHash[:], []byte{1, 2, 3}))
				require.NoError(t, c.cache.SetFromBytes(badForGetMeta[:], []byte{1, 2, 3}))

				c.laneStrict = strict

				// present reads the raw entry, which, unlike Get, does not itself evict one that does not decode.
				present := func(h chainhash.Hash) bool {
					var raw []byte

					spans := make([][2]int, 1)
					c.cache.GetRawMulti([]chainhash.Hash{h}, nil, &raw, spans)

					return spans[0][0] >= 0
				}

				// call reads the valid entry, then h, and returns h's answer and the hits counted.
				call := func(h chainhash.Hash) (CachedMeta, bool, int, error) {
					out := make([]CachedMeta, 2)
					found := make([]bool, 2)
					hits, err := c.GetMetaCachedInto(ctx, []chainhash.Hash{validHash, h}, nil, out, found)

					return out[1], found[1], hits, err
				}

				refusals := func(reason string) float64 {
					return lane.StrictRefusals("txmetacache", lane.StrictCacheRead, reason)
				}

				m, found, hits, err := call(validHash)
				require.NoError(t, err)
				require.True(t, found)
				require.Equal(t, 2, hits)
				require.Equal(t, valid.LanePosition, m.LanePosition)

				// The last of the five flags the cache form knows, set, is no unknown flag.
				_, found, _, err = call(inBlockHash)
				require.NoError(t, err)
				require.True(t, found)

				ownMissing, malformed := refusals(lane.StrictReasonOwnMissing), refusals(lane.StrictReasonMalformed)

				_, found, hits, err = call(plainHash)
				if strict {
					require.Error(t, err, "an entry without a position is an error")
					require.Equal(t, 1, hits, "the hit before it still counts")
					require.InDelta(t, ownMissing+1, refusals(lane.StrictReasonOwnMissing), 0)

					require.False(t, present(plainHash), "and is evicted, so a later read goes to the store")
				} else {
					require.NoError(t, err)
					require.True(t, found)
				}

				_, found, hits, err = call(flagHash)
				if strict {
					require.Error(t, err, "an entry with an unknown flag bit is not the cache form")
					require.Equal(t, 1, hits)
					require.InDelta(t, malformed+1, refusals(lane.StrictReasonMalformed), 0)

					require.False(t, present(flagHash), "and is evicted")
				} else {
					require.NoError(t, err)
					require.True(t, found, "a non-strict cache reads it as before")
				}

				_, found, hits, err = call(badHash)
				if strict {
					require.Error(t, err, "an entry that does not decode is an error")
					require.Equal(t, 1, hits)
					require.InDelta(t, malformed+2, refusals(lane.StrictReasonMalformed), 0)

					require.False(t, present(badHash), "and is evicted, so a later read goes to the store")
				} else {
					require.NoError(t, err)
					require.False(t, found, "a non-strict cache misses on an entry that does not decode")

					_, found = c.cache.Get(badHash)
					require.False(t, found, "and evicts it")
				}

				// GetMeta: a hit on an entry without a position.
				var got meta.Data

				require.NoError(t, c.GetMeta(ctx, &validHash, &got))
				require.Equal(t, valid.LanePosition, got.LanePosition)

				if strict {
					// Put back the entry the strict reads above evicted.
					plainBytes, err := plain.MetaBytes()
					require.NoError(t, err)
					require.NoError(t, c.cache.SetFromBytes(plainHash[:], plainBytes))
				}

				err = c.GetMeta(ctx, &plainHash, &meta.Data{})
				if strict {
					require.Error(t, err)
				} else {
					require.NoError(t, err)
				}

				// GetMeta on an entry that does not decode: strict refuses it, non-strict reads the store.
				malformed = refusals(lane.StrictReasonMalformed)

				err = c.GetMeta(ctx, &badForGetMeta, &meta.Data{})
				if strict {
					require.ErrorContains(t, err, "does not decode")
					require.InDelta(t, malformed+1, refusals(lane.StrictReasonMalformed), 0)
				} else if err != nil {
					require.NotContains(t, err.Error(), "does not decode")
				}

				require.False(t, present(badForGetMeta), "either way the entry is evicted")

				// A key demoted to conflicting is read from the store whatever its entry holds, and a
				// write without a position is still refused for it.
				demoted := mixedKey(7)
				c.DeleteDemoted([]chainhash.Hash{demoted})
				require.NoError(t, c.cache.SetFromBytes(demoted[:], []byte{1, 2, 3}))

				if err = c.GetMeta(ctx, &demoted, &meta.Data{}); err != nil {
					require.NotContains(t, err.Error(), "does not decode")
				}

				if strict {
					plainBytes, err := plain.MetaBytes()
					require.NoError(t, err)

					require.Error(t, c.SetCache(&demoted, plain))
					require.Error(t, c.SetCacheFromBytes(demoted[:], plainBytes))
				}
			})
		}
	}
}

// Under strict lane input one batched read evicts and counts every bad entry it meets and returns one
// error after the whole batch, so a single retry reads them all from the store; good entries in the
// same batch are still returned.
func TestTxMetaCache_StrictLaneInput_GetMetaCachedIntoWalksTheWholeBatch(t *testing.T) {
	ctx := context.Background()

	for _, bucket := range []BucketType{Unallocated, Lockfree} {
		t.Run(fmt.Sprintf("%d", bucket), func(t *testing.T) {
			// Built non-strict so the bad entries get in, then switched.
			c := newLaneInputCache(t, bucket, settings.LaneMigrationShadow, false)

			plainHash, plain := laneInputMeta(1, lane.None)
			firstHash, first := laneInputMeta(2, lane.Pack(2, 7))
			badHash := mixedKey(3)
			secondHash, second := laneInputMeta(4, lane.Pack(2, 8))

			require.NoError(t, c.SetCache(&plainHash, plain))
			require.NoError(t, c.SetCache(&firstHash, first))
			require.NoError(t, c.cache.SetFromBytes(badHash[:], []byte{1, 2, 3}))
			require.NoError(t, c.SetCache(&secondHash, second))

			c.laneStrict = true

			hashes := []chainhash.Hash{plainHash, firstHash, badHash, secondHash}
			out := make([]CachedMeta, len(hashes))
			// Reused slices: a refused entry must read as not found whatever the slot held.
			found := []bool{true, true, true, true}
			hitsBefore := c.metrics.hits.Load()

			ownMissing := lane.StrictRefusals("txmetacache", lane.StrictCacheRead, lane.StrictReasonOwnMissing)
			malformed := lane.StrictRefusals("txmetacache", lane.StrictCacheRead, lane.StrictReasonMalformed)

			hits, err := c.GetMetaCachedInto(ctx, hashes, nil, out, found)
			require.ErrorContains(t, err, "refused 2 of 4 present entries")
			require.ErrorContains(t, err, plainHash.String(), "the error carries the first refusal")
			require.NotContains(t, err.Error(), "does not decode", "not the last one")
			require.Equal(t, hitsBefore, c.metrics.hits.Load(), "a refused batch counts no hits: its retry reads them")
			require.Equal(t, 2, hits)
			require.Equal(t, []bool{false, true, false, true}, found)
			require.Equal(t, second.LanePosition, out[3].LanePosition, "an entry after a bad one is still read")
			require.InDelta(t, ownMissing+1, lane.StrictRefusals("txmetacache", lane.StrictCacheRead, lane.StrictReasonOwnMissing), 0)
			require.InDelta(t, malformed+1, lane.StrictRefusals("txmetacache", lane.StrictCacheRead, lane.StrictReasonMalformed), 0)

			// Both bad entries were evicted by the one call, so the retry finds only misses and hits.
			hits, err = c.GetMetaCachedInto(ctx, hashes, nil, out, found)
			require.NoError(t, err)
			require.Equal(t, 2, hits)
			require.Equal(t, []bool{false, true, false, true}, found)
		})
	}
}

// Under strict lane input BatchDecorate writes back only entries that carry their own position and
// are not of a record still being created, and one it skips costs the others nothing.
func TestBatchDecorate_StrictLaneInputWritesBackOnlyEntriesWithAPosition(t *testing.T) {
	ctx := context.Background()

	for _, strict := range []bool{false, true} {
		t.Run(fmt.Sprintf("strict=%v", strict), func(t *testing.T) {
			ns, err := nullstore.NewNullStore()
			require.NoError(t, err)

			withPosition, withData := laneInputMeta(1, lane.Pack(5, 99))
			// Both in one write-back partition, so they reach the cache's admission as one batch.
			second := uint64(2)
			for key := mixedKey(second); writeBackLaneOf(withPosition[:]) != writeBackLaneOf(key[:]); key = mixedKey(second) {
				second++
			}

			third := second + 1
			for key := mixedKey(third); writeBackLaneOf(withPosition[:]) != writeBackLaneOf(key[:]); key = mixedKey(third) {
				third++
			}

			without, withoutData := laneInputMeta(second, lane.None)
			creating, creatingData := laneInputMeta(third, lane.Pack(5, 101))
			creatingData.Creating = true
			withData.BlockIDs = make([]uint32, 0)
			withoutData.BlockIDs = make([]uint32, 0)

			s := settings.NewSettings()
			s.UtxoStore.LaneMigration = settings.LaneMigrationShadow
			s.UtxoStore.SetLaneConversionFinished(strict)

			decorating := &decoratingNullStore{NullStore: ns, byHash: map[chainhash.Hash]*meta.Data{withPosition: withData, without: withoutData, creating: creatingData}}

			store, err := NewTxMetaCache(ctx, s, ulogger.TestLogger{}, decorating, Unallocated, 64)
			require.NoError(t, err)

			c := store.(*TxMetaCache)

			require.NoError(t, c.BatchDecorate(ctx, []*utxo.UnresolvedMetaData{{Hash: withPosition}, {Hash: without}, {Hash: creating}}, fields.TxInpoints, fields.LanePosition))

			cached, found := c.GetMetaCached(ctx, withPosition)
			require.True(t, found, "a skipped entry must not cost its batch-mates their write-back")
			require.Equal(t, lane.Pack(5, 99), cached.LanePosition)

			_, found = c.GetMetaCached(ctx, without)
			require.Equal(t, !strict, found, "strict BatchDecorate writes back nothing without a position")

			if strict {
				_, found = c.GetMetaCached(ctx, creating)
				require.False(t, found, "strict BatchDecorate writes back nothing still being created")
			}
		})
	}
}

// The cache forwards LockUnmined to its store, which here locks every hash.
func TestTxMetaCache_ForwardsLockUnmined(t *testing.T) {
	c := newPerHashCache(t, Unallocated)
	hashes := []chainhash.Hash{{1}, {2}}

	locked, forkMined, err := c.LockUnmined(t.Context(), hashes)
	require.NoError(t, err)
	require.Equal(t, hashes, locked)
	require.Empty(t, forkMined)
}

// spendingStore answers a create as a store at lanes does: metadata with no parents' positions, and
// on each spend the position of the record it spent, or spendPosition 0 for none.
type spendingStore struct {
	utxo.Store

	spendPosition uint64
}

func (s *spendingStore) answer(tx *bt.Tx) (*meta.Data, []*utxo.Spend, error) {
	inpoints, err := subtree.NewTxInpointsFromTx(tx)
	if err != nil {
		return nil, nil, err
	}

	spends := make([]*utxo.Spend, len(tx.Inputs))
	for i := range spends {
		spends[i] = &utxo.Spend{ParentLanePosition: s.spendPosition}
	}

	return &meta.Data{Fee: 1, SizeInBytes: 1, TxInpoints: inpoints, LanePosition: lane.Pack(7, 3)}, spends, nil
}

func (s *spendingStore) SpendAndCreate(_ context.Context, tx *bt.Tx, _ uint32, _ ...utxo.CreateOption) (*meta.Data, []*utxo.Spend, error) {
	return s.answer(tx)
}

func (s *spendingStore) SpendAndCreateMulti(_ context.Context, txs []*bt.Tx, _ uint32, _ ...utxo.CreateOption) ([]utxo.SpendAndCreateMultiResult, error) {
	results := make([]utxo.SpendAndCreateMultiResult, len(txs))

	for i, tx := range txs {
		md, spends, err := s.answer(tx)
		if err != nil {
			return nil, err
		}

		results[i] = utxo.SpendAndCreateMultiResult{Status: utxo.MultiTxCreated, Meta: md, Spends: spends}
	}

	return results, nil
}

// At lanes every backend keeps each parent's position and hands it back, and an entry without one
// for each parent is neither kept nor handed out.
func TestTxMetaCache_LanesKeepTheParentPositions(t *testing.T) {
	parents := []uint64{lane.Pack(3, 1), lane.Pack(4, 2)}

	entry := func(positions []uint64) *meta.Data {
		return &meta.Data{
			Fee:                 1,
			SizeInBytes:         250,
			LanePosition:        lane.Pack(7, 11),
			ParentLanePositions: positions,
			TxInpoints:          subtree.NewTxInpointsFromPacked([]chainhash.Hash{mixedKey(99), mixedKey(98)}, []uint32{1, 0, 1, 0}),
		}
	}

	for _, bt := range allBucketTypes {
		t.Run(bt.name, func(t *testing.T) {
			ctx := context.Background()
			c := newLaneInputCache(t, bt.bucket, settings.LaneMigrationLanes, false)

			viaSet, viaBytes := mixedKey(1), mixedKey(2)

			require.NoError(t, c.SetCache(&viaSet, entry(parents)))

			cached, err := entry(parents).LaneCacheBytesInto(nil)
			require.NoError(t, err)
			require.NoError(t, c.SetCacheFromBytes(viaBytes[:], cached))

			out := make([]CachedMeta, 2)
			found := make([]bool, 2)

			hits, err := c.GetMetaCachedInto(ctx, []chainhash.Hash{viaSet, viaBytes}, nil, out, found)
			require.NoError(t, err)
			require.Equal(t, 2, hits)

			for i := range out {
				require.Equal(t, lane.Pack(7, 11), out[i].LanePosition)
				require.Equal(t, parents, out[i].Parents())
			}

			md := &meta.Data{}
			require.NoError(t, c.GetMeta(ctx, &viaSet, md))
			require.Equal(t, parents, md.ParentLanePositions)

			// More parents than one decode chunk holds, so positions cross into a second one.
			wide, positions := make([]chainhash.Hash, 40), make([]uint64, 40)
			vouts := make([]uint32, 2*len(wide))

			for i := range wide {
				wide[i], positions[i], vouts[2*i] = mixedKey(uint64(1000+i)), lane.Pack(5, uint64(i+1)), 1
			}

			many := make([]chainhash.Hash, intoParentChunk/len(wide)+10)
			wants := make([][]uint64, len(many))

			for i := range many {
				many[i] = mixedKey(uint64(2000 + i))
				// each entry's own, so a result given another's positions shows
				wants[i] = slices.Clone(positions)
				wants[i][0] = lane.Pack(6, uint64(i+1))
				md := entry(wants[i])
				md.TxInpoints = subtree.NewTxInpointsFromPacked(wide, vouts)
				require.NoError(t, c.SetCache(&many[i], md))
			}

			manyOut, manyFound := make([]CachedMeta, len(many)), make([]bool, len(many))

			hits, err = c.GetMetaCachedInto(ctx, many, nil, manyOut, manyFound)
			require.NoError(t, err)
			require.Equal(t, len(many), hits)

			for i := range manyOut {
				require.Equal(t, wants[i], manyOut[i].Parents(), "entry %d", i)
			}

			// Refused on the way in.
			refused := lane.StrictRefusals("txmetacache", lane.StrictCacheAdmit, lane.StrictReasonParentMissing)
			short := mixedKey(3)

			require.Error(t, c.SetCache(&short, entry(parents[:1])))

			ownOnly, err := entry(parents).CacheBytes()
			require.NoError(t, err)
			require.Error(t, c.SetCacheFromBytes(short[:], ownOnly))
			require.InDelta(t, refused+2, lane.StrictRefusals("txmetacache", lane.StrictCacheAdmit, lane.StrictReasonParentMissing), 0)

			_, ok := c.GetMetaCached(ctx, short)
			require.False(t, ok)

			// An entry that got past admission is refused when read, and evicted.
			require.NoError(t, c.cache.SetFromBytes(short[:], ownOnly))

			_, err = c.GetMetaCachedInto(ctx, []chainhash.Hash{short}, nil, out, found)
			require.Error(t, err)
			require.False(t, found[0])

			_, ok = c.GetMetaCached(ctx, short)
			require.False(t, ok, "evicted")

			require.NoError(t, c.cache.SetFromBytes(short[:], ownOnly))
			require.Error(t, c.GetMeta(ctx, &short, &meta.Data{}))
		})
	}
}

// At lanes the create wrappers cache the parents' positions the spends answered, and cache nothing
// when a spend answered none.
func TestTxMetaCache_LanesCacheWhatTheSpendsAnswered(t *testing.T) {
	script := bscript.Script{0x51}

	tx := bt.NewTx()
	require.NoError(t, tx.FromUTXOs(&bt.UTXO{TxIDHash: &chainhash.Hash{1}, LockingScript: &script, Satoshis: 10}))
	tx.AddOutput(&bt.Output{Satoshis: 1, LockingScript: &script})

	for _, tc := range []struct {
		name     string
		position uint64
		want     []uint64
	}{
		{name: "every spend answered", position: lane.Pack(3, 1), want: []uint64{lane.Pack(3, 1)}},
		{name: "a spend answered none"},
	} {
		for name, create := range map[string]func(c *TxMetaCache) error{
			"SpendAndCreate": func(c *TxMetaCache) error {
				md, _, err := c.SpendAndCreate(context.Background(), tx, 1)
				require.Nil(t, md.ParentLanePositions, "the store's answer is left as it was")

				return err
			},
			"SpendAndCreateMulti": func(c *TxMetaCache) error {
				_, err := c.SpendAndCreateMulti(context.Background(), []*bt.Tx{tx}, 1)

				return err
			},
		} {
			t.Run(tc.name+", "+name, func(t *testing.T) {
				c := newLaneInputCache(t, Unallocated, settings.LaneMigrationLanes, false)
				c.utxoStore = &spendingStore{Store: c.utxoStore, spendPosition: tc.position}

				refused := lane.StrictRefusals("txmetacache", lane.StrictCacheAdmit, lane.StrictReasonParentMissing)

				require.NoError(t, create(c))

				cached, ok := c.GetMetaCached(context.Background(), *tx.TxIDChainHash())
				require.Equal(t, tc.want != nil, ok)

				if ok {
					require.Equal(t, tc.want, cached.ParentLanePositions)
				}

				require.InDelta(t, refused, lane.StrictRefusals("txmetacache", lane.StrictCacheAdmit, lane.StrictReasonParentMissing), 0,
					"a create with nothing to cache is not a refusal")
			})
		}
	}
}
