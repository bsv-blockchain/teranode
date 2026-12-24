package txmetacache

import (
	"context"
	"encoding/binary"
	"slices"
	"sync"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtree "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/nullstore"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/stretchr/testify/require"
)

// perHashDecoratingStore decorates each item with metadata DERIVED FROM ITS HASH
// (fee and size are functions of the hash). This makes the pooled MetaBytes
// buffers in BatchDecorate observable: if a recycled buffer ever leaked one tx's
// bytes into another's cache entry, the round-tripped fee/size would not match
// the hash and the test would fail.
type perHashDecoratingStore struct {
	*nullstore.NullStore

	// A valid, non-empty TxInpoints so the decorated meta is eligible for
	// caching: TxMetaCache.BatchDecorate refuses to cache a non-coinbase tx with
	// empty ParentTxHashes (that would poison the cache for subtree validation).
	inpoints subtree.TxInpoints
}

func feeFor(h chainhash.Hash) uint64  { return binary.LittleEndian.Uint64(h[0:8]) }
func sizeFor(h chainhash.Hash) uint64 { return binary.LittleEndian.Uint64(h[8:16]) }

func (s *perHashDecoratingStore) BatchDecorate(_ context.Context, items []*utxo.UnresolvedMetaData, _ ...fields.FieldName) error {
	for _, it := range items {
		if it == nil {
			continue
		}

		it.Data = &meta.Data{
			Fee:         feeFor(it.Hash),
			SizeInBytes: sizeFor(it.Hash),
			TxInpoints:  s.inpoints,
			BlockIDs:    make([]uint32, 0), // empty => not yet mined => eligible for caching
		}
		it.Err = nil
	}

	return nil
}

func newPerHashCache(t testing.TB, bucketType BucketType) *TxMetaCache {
	t.Helper()

	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)
	require.NoError(t, ns.SetBlockHeight(100))

	// A single-parent tx yields a valid, cacheable TxInpoints.
	tx := bt.NewTx()
	require.NoError(t, tx.From("0000000000000000000000000000000000000000000000000000000000000001", 0,
		"76a914000000000000000000000000000000000000000088ac", 1000))

	inpoints, err := subtree.NewTxInpointsFromTx(tx)
	require.NoError(t, err)

	c, err := NewTxMetaCache(context.Background(), settings.NewSettings(), ulogger.TestLogger{},
		&perHashDecoratingStore{NullStore: ns, inpoints: inpoints}, bucketType)
	require.NoError(t, err)

	return c.(*TxMetaCache)
}

func hashFor(g, i int) chainhash.Hash {
	var h chainhash.Hash
	binary.LittleEndian.PutUint32(h[0:4], uint32(g))
	binary.LittleEndian.PutUint32(h[8:12], uint32(i)) // distinct in both fee and size words
	return h
}

// Test_TxMetaCache_BatchDecorate_PooledBuffers_Correct verifies that, with the
// pooled serialization buffers, every decorated transaction lands in the cache
// with its own correct metadata (no buffer cross-contamination within a call).
func Test_TxMetaCache_BatchDecorate_PooledBuffers_Correct(t *testing.T) {
	for _, bt := range []BucketType{Unallocated, Native, Pointer} {
		cache := newPerHashCache(t, bt)
		ctx := context.Background()

		const n = 500
		items := make([]*utxo.UnresolvedMetaData, n)
		for i := range items {
			items[i] = &utxo.UnresolvedMetaData{Hash: hashFor(0, i)}
		}

		require.NoError(t, cache.BatchDecorate(ctx, items, fields.Fee, fields.SizeInBytes, fields.TxInpoints))

		for i := 0; i < n; i++ {
			h := hashFor(0, i)
			got, found := cache.GetMetaCached(ctx, h)
			require.True(t, found, "bucket %v: tx %d missing from cache", bt, i)
			require.Equal(t, feeFor(h), got.Fee, "bucket %v: tx %d fee", bt, i)
			require.Equal(t, sizeFor(h), got.SizeInBytes, "bucket %v: tx %d size", bt, i)
		}
	}
}

// Test_putMetaBytesBuf_maxRetainGuard mirrors the guard on putTxMetaCacheReadBuffer:
// an oversized buffer must be shrunk back to the initial capacity before it is
// returned to the pool, so an occasional large-parent tx cannot permanently bloat
// the pooled write buffers and ratchet up process RSS. A normally-sized buffer is
// retained as-is (only its length reset).
func Test_putMetaBytesBuf_maxRetainGuard(t *testing.T) {
	oversized := make([]byte, metaBytesBufMaxRetain+1)
	op := &oversized
	putMetaBytesBuf(op)
	require.LessOrEqual(t, cap(*op), metaBytesBufInitialCapacity, "oversized buffer must be shrunk before returning to pool")
	require.Len(t, *op, 0)

	normal := make([]byte, 100, metaBytesBufInitialCapacity)
	np := &normal
	putMetaBytesBuf(np)
	require.Equal(t, metaBytesBufInitialCapacity, cap(*np), "normally-sized buffer must be retained")
	require.Len(t, *np, 0)
}

// Test_TxMetaCache_BatchDecorate_PooledBuffers_Concurrent stresses the buffer
// pool: many goroutines run BatchDecorate over disjoint hash sets at once. Each
// entry must still round-trip to its own hash-derived metadata. Run under -race
// to catch any cross-goroutine reuse of a pooled buffer. Pointer is included
// because it deserializes each value into a fresh *meta.Data — the path most
// sensitive to a recycled buffer aliasing another tx's bytes.
func Test_TxMetaCache_BatchDecorate_PooledBuffers_Concurrent(t *testing.T) {
	for _, bt := range []BucketType{Unallocated, Native, Pointer} {
		testBatchDecoratePooledBuffersConcurrent(t, bt)
	}
}

func testBatchDecoratePooledBuffersConcurrent(t *testing.T, bt BucketType) {
	cache := newPerHashCache(t, bt)
	ctx := context.Background()

	const (
		goroutines = 8
		perG       = 300
	)

	var wg sync.WaitGroup

	// require/FailNow must run on the test goroutine (testify contract), so child
	// goroutines report BatchDecorate errors over a channel and we assert after Wait.
	errCh := make(chan error, goroutines)

	for g := 0; g < goroutines; g++ {
		wg.Add(1)

		go func(g int) {
			defer wg.Done()

			items := make([]*utxo.UnresolvedMetaData, perG)
			for i := range items {
				items[i] = &utxo.UnresolvedMetaData{Hash: hashFor(g, i)}
			}

			if err := cache.BatchDecorate(ctx, items, fields.Fee, fields.SizeInBytes, fields.TxInpoints); err != nil {
				errCh <- err
			}
		}(g)
	}

	wg.Wait()
	close(errCh)

	for err := range errCh {
		require.NoError(t, err)
	}

	for g := 0; g < goroutines; g++ {
		for i := 0; i < perG; i++ {
			h := hashFor(g, i)
			got, found := cache.GetMetaCached(ctx, h)
			require.True(t, found, "bucket %v: g=%d tx %d missing", bt, g, i)
			require.Equal(t, feeFor(h), got.Fee, "bucket %v: g=%d tx %d fee", bt, g, i)
			require.Equal(t, sizeFor(h), got.SizeInBytes, "bucket %v: g=%d tx %d size", bt, g, i)
		}
	}
}

// lanePositionStore decorates like perHashDecoratingStore and gives each record a lane position
// when the read asks for fields.LanePosition, as utxoset does.
type lanePositionStore struct {
	perHashDecoratingStore
}

func (s *lanePositionStore) BatchDecorate(ctx context.Context, items []*utxo.UnresolvedMetaData, f ...fields.FieldName) error {
	if err := s.perHashDecoratingStore.BatchDecorate(ctx, items, f...); err != nil {
		return err
	}

	if slices.Contains(f, fields.LanePosition) {
		for i, it := range items {
			it.Data.LanePosition = lane.Pack(5, uint64(i)+1) //nolint:gosec // i is small
		}
	}

	if slices.Contains(f, fields.ParentLanePositions) {
		for _, it := range items {
			it.Data.ParentLanePositions = []uint64{lane.Pack(6, 1)}
		}
	}

	return nil
}

func (s *lanePositionStore) Get(ctx context.Context, hash *chainhash.Hash, f ...fields.FieldName) (*meta.Data, error) {
	items := []*utxo.UnresolvedMetaData{{Hash: *hash}}
	if err := s.BatchDecorate(ctx, items, f...); err != nil {
		return nil, err
	}

	return items[0].Data, nil
}

// A read that asks for the lane position writes it back into the cache with the record.
func Test_TxMetaCache_BatchDecorate_WritesBackTheLanePosition(t *testing.T) {
	for _, bucket := range []BucketType{Unallocated, Native, Pointer, Lockfree} {
		base := newPerHashCache(t, bucket)
		ns := base.utxoStore.(*perHashDecoratingStore)

		c, err := NewTxMetaCache(context.Background(), settings.NewSettings(), ulogger.TestLogger{}, &lanePositionStore{*ns}, bucket)
		require.NoError(t, err)

		cache := c.(*TxMetaCache)
		ctx := context.Background()

		items := []*utxo.UnresolvedMetaData{{Hash: hashFor(1, 0)}, {Hash: hashFor(1, 1)}}
		require.NoError(t, cache.BatchDecorate(ctx, items, fields.Fee, fields.SizeInBytes, fields.TxInpoints, fields.LanePosition))

		hashes := []chainhash.Hash{items[0].Hash, items[1].Hash}
		out := make([]CachedMeta, 2)
		found := make([]bool, 2)

		_, err = cache.GetMetaCachedInto(ctx, hashes, nil, out, found)
		require.NoError(t, err)
		require.True(t, found[0] && found[1], "bucket %v", bucket)
		require.Equal(t, lane.Pack(5, 1), out[0].LanePosition, "bucket %v", bucket)
		require.Equal(t, lane.Pack(5, 2), out[1].LanePosition, "bucket %v", bucket)

		// The cache holds no parent positions, so a read naming them is answered by the store even
		// for a record the cache has.
		want := []uint64{lane.Pack(6, 1)}

		again := []*utxo.UnresolvedMetaData{{Hash: hashes[0]}}
		require.NoError(t, cache.BatchDecorate(ctx, again, fields.TxInpoints, fields.ParentLanePositions))
		require.Equal(t, want, again[0].Data.ParentLanePositions, "bucket %v", bucket)

		got, err := cache.Get(ctx, &hashes[0], fields.ParentLanePositions)
		require.NoError(t, err)
		require.Equal(t, want, got.ParentLanePositions, "bucket %v", bucket)
	}
}
