package blockassembly

import (
	"context"
	"encoding/binary"
	"math/rand"
	"net/url"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	txmap "github.com/bsv-blockchain/go-tx-map"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockassembly/subtreeprocessor"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// legacyMetaBytes is what storeSubtreeData built before the serialized path
// existed: decode every node's inpoints, put them in a subtreepkg.Meta, serialize it.
func legacyMetaBytes(subtree *subtreepkg.Subtree, m subtreeprocessor.TxInpointsMap, deleted *txmap.SyncedMap[chainhash.Hash, subtreeprocessor.DeletedTx]) ([]byte, bool) {
	meta := subtreepkg.NewSubtreeMeta(subtree)

	for idx, node := range subtree.Nodes {
		if node.Hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) {
			continue
		}

		inpoints, found := m.Get(node.Hash)

		if !found && deleted != nil {
			var d subtreeprocessor.DeletedTx

			if d, found = deleted.Get(node.Hash); found {
				inpoints = &d.Inpoints
			}
		}

		if !found {
			return nil, false
		}

		if err := meta.SetTxInpoints(idx, *inpoints); err != nil {
			return nil, false
		}
	}

	b, err := meta.Serialize()
	if err != nil {
		return nil, false
	}

	return b, true
}

func metaTestHash(i int) chainhash.Hash {
	return chainhash.HashH([]byte{byte(i), byte(i >> 8), 'm'})
}

func packedInpoints(r *rand.Rand, seed int) *subtreepkg.TxInpoints {
	parents := make([]chainhash.Hash, 1+r.Intn(4))
	packed := make([]uint32, 0, 2*len(parents))

	for k := range parents {
		parents[k] = chainhash.HashH([]byte{byte(seed), byte(seed >> 8), byte(k), 'p'})

		vouts := r.Intn(4) // a parent may have 0 vouts
		packed = append(packed, uint32(vouts))

		for v := 0; v < vouts; v++ {
			packed = append(packed, r.Uint32())
		}
	}

	p := subtreepkg.NewTxInpointsFromPacked(parents, packed)
	p.SubtreeIndex = int16(r.Intn(1 << 16)) //nolint:gosec // any int16

	return &p
}

// metaParentPositions is the parents' lane positions of node i with n parents.
func metaParentPositions(i, n int) []uint64 {
	positions := make([]uint64, n)
	for k := range positions {
		positions[k] = lane.Pack(2, uint64(i*8+k+1)) //nolint:gosec // small test index
	}

	return positions
}

// TestBuildSubtreeMetaBytes_MatchesSubtreeMeta pins that the meta built from the serialized records
// is byte-identical to the Meta.Serialize output, and fails exactly when that fails, on both pool
// maps, with each node's own and parents' lane positions in node order on both build paths.
func TestBuildSubtreeMetaBytes_MatchesSubtreeMeta(t *testing.T) {
	type tc struct {
		name         string
		placeholder  bool // first node is the coinbase placeholder
		nodes        int
		size         int
		mutate       func(i int, p *subtreepkg.TxInpoints) *subtreepkg.TxInpoints // nil result: leave the node out of the map
		deletedExtra func(i int) bool                                             // nodes served from DeletedTxs only
		unpositioned func(i int) bool                                             // nodes kept without a lane position
		badParents   func(i int, parents []uint64) []uint64                       // nil: each node's parents as they are
		diskSkip     string                                                       // why a disk map cannot hold the row
	}

	keep := func(_ int, p *subtreepkg.TxInpoints) *subtreepkg.TxInpoints { return p }

	for _, c := range []tc{
		{name: "full subtree with placeholder", placeholder: true, nodes: 15, size: 16, mutate: keep},
		{name: "full subtree without placeholder", nodes: 16, size: 16, mutate: keep},
		{name: "partly filled subtree", placeholder: true, nodes: 5, size: 16, mutate: keep},
		{name: "single node", nodes: 1, size: 4, mutate: keep},
		{name: "only the placeholder", placeholder: true, nodes: 0, size: 4, mutate: keep},
		{name: "empty non-nil parents are fine", placeholder: true, nodes: 8, size: 16, diskSkip: "a disk map reads inpoints without parents back as never set", mutate: func(i int, p *subtreepkg.TxInpoints) *subtreepkg.TxInpoints {
			if i == 3 {
				e := subtreepkg.NewTxInpoints()
				return &e
			}

			return p
		}},
		{name: "nil parents on the first node are fine", nodes: 8, size: 16, mutate: func(i int, p *subtreepkg.TxInpoints) *subtreepkg.TxInpoints {
			if i == 0 {
				return &subtreepkg.TxInpoints{}
			}

			return p
		}},
		{name: "nil parents on a later node fail", placeholder: true, nodes: 8, size: 16, mutate: func(i int, p *subtreepkg.TxInpoints) *subtreepkg.TxInpoints {
			if i == 3 {
				return &subtreepkg.TxInpoints{}
			}

			return p
		}},
		{name: "inpoints that cannot serialize fail", placeholder: true, nodes: 8, size: 16, mutate: func(i int, p *subtreepkg.TxInpoints) *subtreepkg.TxInpoints {
			if i == 4 {
				return &subtreepkg.TxInpoints{ParentTxHashes: []chainhash.Hash{{1}}}
			}

			return p
		}},
		{name: "a node missing from the map fails", placeholder: true, nodes: 8, size: 16, mutate: func(i int, p *subtreepkg.TxInpoints) *subtreepkg.TxInpoints {
			if i == 5 {
				return nil
			}

			return p
		}},
		{name: "a node missing from the map is served by DeletedTxs", placeholder: true, nodes: 8, size: 16, mutate: func(i int, p *subtreepkg.TxInpoints) *subtreepkg.TxInpoints {
			if i == 5 || i == 6 {
				return nil
			}

			return p
		}, deletedExtra: func(i int) bool { return i == 5 || i == 6 }},
		// the in-memory map holds the record and cannot write it; the disk map cannot read it back
		{name: "a record that cannot be read, also in DeletedTxs", placeholder: true, nodes: 8, size: 16, mutate: func(i int, p *subtreepkg.TxInpoints) *subtreepkg.TxInpoints {
			if i == 4 {
				return &subtreepkg.TxInpoints{ParentTxHashes: []chainhash.Hash{{1}}}
			}

			return p
		}, deletedExtra: func(i int) bool { return i == 4 }},
		{name: "a node without a lane position fails when positions are wanted", placeholder: true, nodes: 8, size: 16, mutate: keep,
			unpositioned: func(i int) bool { return i == 3 }},
		{name: "a first node without a lane position fails when positions are wanted", nodes: 8, size: 16, mutate: keep,
			unpositioned: func(i int) bool { return i == 0 }},
		{name: "a node with a parent position short fails when positions are wanted", placeholder: true, nodes: 8, size: 16, mutate: keep,
			badParents: func(i int, parents []uint64) []uint64 {
				if i == 3 {
					return parents[1:]
				}

				return parents
			}},
		{name: "a node with an invalid parent position fails when positions are wanted", placeholder: true, nodes: 8, size: 16, mutate: keep,
			badParents: func(i int, parents []uint64) []uint64 {
				if i == 3 {
					parents[0] = lane.None
				}

				return parents
			}},
		{name: "a node served by DeletedTxs without parent positions fails", placeholder: true, nodes: 8, size: 16, mutate: func(i int, p *subtreepkg.TxInpoints) *subtreepkg.TxInpoints {
			if i == 5 {
				return nil
			}

			return p
		}, deletedExtra: func(i int) bool { return i == 5 }, badParents: func(i int, parents []uint64) []uint64 {
			if i == 5 {
				return nil
			}

			return parents
		}},
	} {
		for _, kind := range []string{"memory", "disk flushed", "disk unflushed"} {
			t.Run(c.name+"/"+kind, func(t *testing.T) {
				if kind != "memory" && c.diskSkip != "" {
					t.Skip(c.diskSkip)
				}

				r := rand.New(rand.NewSource(1))

				subtree, err := subtreepkg.NewTreeByLeafCount(c.size)
				require.NoError(t, err)

				if c.placeholder {
					require.NoError(t, subtree.AddCoinbaseNode())
				}

				var (
					m    subtreeprocessor.TxInpointsMap = subtreeprocessor.NewSplitTxInpointsMap(16)
					disk *subtreeprocessor.DiskTxMap
				)

				if kind != "memory" {
					disk, err = subtreeprocessor.NewDiskTxMap(subtreeprocessor.DiskTxMapOptions{BasePaths: []string{t.TempDir()}})
					require.NoError(t, err)
					t.Cleanup(func() { require.NoError(t, disk.Close()) })

					m = disk
				}

				wantPositions := make([]uint64, 0, c.size)
				if c.placeholder {
					wantPositions = append(wantPositions, lane.None)
				}

				positioned := true

				parentsOf := func(i int, p *subtreepkg.TxInpoints) []uint64 {
					positions := metaParentPositions(i, len(p.ParentTxHashes))
					if c.badParents != nil {
						bad := c.badParents(i, slices.Clone(positions))
						if !slices.Equal(bad, positions) {
							positioned = false
						}

						positions = bad
					}

					return positions
				}

				deleted := txmap.NewSyncedMap[chainhash.Hash, subtreeprocessor.DeletedTx]()

				for i := 0; i < c.nodes; i++ {
					h := metaTestHash(i)
					require.NoError(t, subtree.AddNode(h, uint64(i), uint64(i)))

					position := lane.Pack(1, uint64(i+1)) //nolint:gosec // small test index
					if c.unpositioned != nil && c.unpositioned(i) {
						position, positioned = lane.None, false
					}

					wantPositions = append(wantPositions, position)

					p := c.mutate(i, packedInpoints(r, i))
					if p == nil {
						continue
					}

					m.SetAt(h, p, lane.TxPositions{Own: position, Parents: parentsOf(i, p)})
				}

				// the deleted-tx backup holds what the processor saved when it removed the tx
				for i := 0; i < c.nodes; i++ {
					if c.deletedExtra != nil && c.deletedExtra(i) {
						inpoints := packedInpoints(rand.New(rand.NewSource(int64(i))), i)
						deleted.Set(metaTestHash(i), subtreeprocessor.DeletedTx{
							Inpoints:  *inpoints,
							Positions: lane.TxPositions{Own: lane.Pack(1, uint64(i+1)), Parents: parentsOf(i, inpoints)}, //nolint:gosec // small test index
						})
					}
				}

				if kind == "disk flushed" {
					require.NoError(t, disk.Flush())
				}

				serialized, ok := m.(serializedInpointsMap)
				require.True(t, ok)

				want, wantOK := legacyMetaBytes(subtree, m, deleted)
				got, err := buildSubtreeMetaBytes(subtree, serialized, deleted, nil, nil)

				lanes := &subtreeLanes{}
				withPositions, positionsErr := buildSubtreeMetaBytes(subtree, serialized, deleted, lanes, nil)

				// the same build over a map that does not keep the inpoints serialized
				ba := &BlockAssembly{logger: ulogger.TestLogger{}}
				slow := &subtreeLanes{}
				slowBytes, slowOK := ba.buildSubtreeMetaReportingReadError(subtreeprocessor.NewSubtreeRequest{
					Subtree: subtree, ParentTxMap: struct{ subtreeprocessor.TxInpointsMap }{m}, DeletedTxs: deleted,
				}, slow, nil)

				if !wantOK {
					require.Error(t, err)
					require.Error(t, positionsErr)
					require.False(t, slowOK)
					return
				}

				if positioned {
					require.NoError(t, positionsErr)
					require.Equal(t, want, withPositions)
					require.Equal(t, wantPositions, lanes.own)
					require.True(t, slowOK)
					require.Equal(t, want, slowBytes)
					require.Equal(t, lanes, slow)

					meta, err := subtreepkg.NewSubtreeMetaFromBytes(subtree, withPositions)
					require.NoError(t, err)

					var wantParents []uint64

					for i, node := range subtree.Nodes {
						n := len(meta.TxInpoints[i].ParentTxHashes)
						if node.Hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) {
							n = 0
						}

						require.Equal(t, n, lanes.parentCount(i), "node %d", i)

						// the fixture numbers its txs without the placeholder
						tx := i
						if c.placeholder {
							tx--
						}

						wantParents = append(wantParents, metaParentPositions(tx, n)...)
					}

					require.Equal(t, wantParents, lanes.parents)
				} else {
					require.Error(t, positionsErr)
					require.False(t, slowOK)
				}

				require.NoError(t, err)
				require.Equal(t, want, got)

				// and the result reads back as a Meta
				meta, err := subtreepkg.NewSubtreeMetaFromBytes(subtree, got)
				require.NoError(t, err)
				require.NotNil(t, meta)
			})
		}
	}
}

// TestStoreSubtreeData_SerializedMetaMatchesDecodedPath stores the same subtree
// through the in-memory map (serialized path) and through a wrapper that hides
// that path (the decode path every other map takes) and requires the same
// bytes in the store.
func TestStoreSubtreeData_SerializedMetaMatchesDecodedPath(t *testing.T) {
	store := func(t *testing.T, wrap bool) []byte {
		server, subtreeStore, subtree, txMap := setup(t)

		var parent subtreeprocessor.TxInpointsMap = txMap
		if wrap {
			parent = struct{ subtreeprocessor.TxInpointsMap }{txMap}
		}

		done, allDone, err := server.storeSubtreeData(t.Context(), subtreeprocessor.NewSubtreeRequest{Subtree: subtree, ParentTxMap: parent}, make(chan *subtreeRetrySend, 8))
		require.NoError(t, err)
		require.True(t, <-done)
		<-allDone

		b, err := subtreeStore.Get(t.Context(), subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta)
		require.NoError(t, err)

		return b
	}

	require.Equal(t, store(t, true), store(t, false))
}

const (
	diskBenchTxs       = 8 << 20  // transactions held before any row runs
	diskBenchLeaves    = 1 << 20  // nodes of a measured subtree
	diskBenchIntakeCap = 20 << 20 // most the intake row adds, which keeps the logs under 2 GB
)

// diskBenchHash hashes all 8 bytes of i, so every i gives its own hash.
func diskBenchHash(i int) chainhash.Hash {
	var buf [8]byte

	binary.LittleEndian.PutUint64(buf[:], uint64(i))

	return chainhash.HashH(buf[:])
}

// diskBenchParent is a distinct parent for hash that costs no second hashing.
func diskBenchParent(hash chainhash.Hash) chainhash.Hash {
	hash[chainhash.HashSize-1] ^= 0xff
	return hash
}

// diskBenchInpoints returns transaction i's inpoints: one parent with one vout.
func diskBenchInpoints(i int) subtreepkg.TxInpoints {
	return subtreepkg.NewTxInpointsFromPacked([]chainhash.Hash{diskBenchParent(diskBenchHash(i))}, []uint32{1, 0})
}

func diskBenchPosition(i int) uint64 {
	return lane.Pack(1, uint64(i)+1)
}

// diskBenchInsert adds transaction i, reusing inpoints, which the map does not keep.
func diskBenchInsert(diskMap *subtreeprocessor.DiskTxMap, inpoints *subtreepkg.TxInpoints, i int) bool {
	hash := diskBenchHash(i)
	inpoints.ParentTxHashes[0] = diskBenchParent(hash)

	_, wasSet := diskMap.SetIfNotExistsAt(hash, inpoints, lane.TxPositions{Own: diskBenchPosition(i)})

	return wasSet
}

// diskBenchSubtree holds transactions first to first+leaves-1, with its root hash already computed.
func diskBenchSubtree(tb testing.TB, first, leaves int) *subtreepkg.Subtree {
	subtree, err := subtreepkg.NewTreeByLeafCount(leaves)
	require.NoError(tb, err)

	for i := first; i < first+leaves; i++ {
		require.NoError(tb, subtree.AddNode(diskBenchHash(i), 1, 100))
	}

	require.NotNil(tb, subtree.RootHash())

	return subtree
}

// diskPositionsAndInpoints reads each node once and returns every tx's serialized
// inpoints in one slice and its lane position, 8 bytes per tx, in another.
func diskPositionsAndInpoints(diskMap *subtreeprocessor.DiskTxMap, subtree *subtreepkg.Subtree) ([]byte, []byte, bool) {
	inpointsBytes := make([]byte, 0, len(subtree.Nodes)*(4+chainhash.HashSize+8))
	positions := make([]byte, 0, len(subtree.Nodes)*8)

	for _, node := range subtree.Nodes {
		var (
			position uint64
			found    bool
			err      error
		)

		inpointsBytes, position, found, err = diskMap.AppendMetaInpoints(inpointsBytes, node.Hash, nil)
		if err != nil || !found || !lane.Valid(position) {
			return nil, nil, false
		}

		positions = binary.LittleEndian.AppendUint64(positions, position)
	}

	return inpointsBytes, positions, true
}

// newDiskBenchMap returns an on-disk tx map of diskBenchTxs transactions, flushed to its log files.
func newDiskBenchMap(b *testing.B) *subtreeprocessor.DiskTxMap {
	diskMap, err := subtreeprocessor.NewDiskTxMap(subtreeprocessor.DiskTxMapOptions{BasePaths: []string{b.TempDir()}})
	require.NoError(b, err)
	b.Cleanup(func() { require.NoError(b, diskMap.Close()) })

	inpoints := diskBenchInpoints(0)

	for i := 0; i < diskBenchTxs; i++ {
		if !diskBenchInsert(diskMap, &inpoints, i) {
			b.Fatal("insert refused")
		}
	}

	require.NoError(b, diskMap.Flush())
	require.NoError(b, diskMap.TakeErr())

	return diskMap
}

// benchmarkDiskSubtreeMeta measures building a subtree's meta from the on-disk
// tx map, reading the oldest records, which Flush has written to the log files.
func benchmarkDiskSubtreeMeta(b *testing.B) {
	diskMap := newDiskBenchMap(b)

	ba := &BlockAssembly{logger: ulogger.TestLogger{}}
	build := func(subtree *subtreepkg.Subtree) bool {
		_, ok := ba.buildSubtreeMeta(subtreeprocessor.NewSubtreeRequest{Subtree: subtree, ParentTxMap: diskMap})
		return ok
	}

	// check on a small subtree that both shapes read back what was inserted, so no row times a failure
	const checkLeaves = 1 << 10

	small := diskBenchSubtree(b, 0, checkLeaves)
	held := subtreeprocessor.NewSplitTxInpointsMap(16)

	var wantInpoints, wantPositions []byte

	for i := 0; i < checkLeaves; i++ {
		parents := diskBenchInpoints(i)
		held.Set(diskBenchHash(i), &parents)

		serialized, err := parents.Serialize()
		require.NoError(b, err)

		wantInpoints = append(wantInpoints, serialized...)
		wantPositions = binary.LittleEndian.AppendUint64(wantPositions, diskBenchPosition(i))
	}

	wantMeta, ok := legacyMetaBytes(small, held, nil)
	require.True(b, ok)

	gotMeta, ok := ba.buildSubtreeMeta(subtreeprocessor.NewSubtreeRequest{Subtree: small, ParentTxMap: diskMap})
	require.True(b, ok)
	require.Equal(b, wantMeta, gotMeta)

	gotInpoints, gotPositions, ok := diskPositionsAndInpoints(diskMap, small)
	require.True(b, ok)
	require.Equal(b, wantInpoints, gotInpoints)
	require.Equal(b, wantPositions, gotPositions)

	subtrees := make([]*subtreepkg.Subtree, 4)
	for k := range subtrees {
		subtrees[k] = diskBenchSubtree(b, k*diskBenchLeaves, diskBenchLeaves)
	}

	reportRate := func(b *testing.B, txs int) {
		b.ReportMetric(float64(txs)/b.Elapsed().Seconds()/1e6, "Mtx/s")
	}

	b.Run("meta", func(b *testing.B) {
		b.ReportAllocs()

		for i := 0; i < b.N; i++ {
			if !build(subtrees[0]) {
				b.Fatal("failed")
			}
		}

		reportRate(b, b.N*diskBenchLeaves)
	})

	b.Run("meta_parallel", func(b *testing.B) {
		var failed atomic.Bool

		b.ReportAllocs()

		for i := 0; i < b.N; i++ {
			var wg sync.WaitGroup

			for _, subtree := range subtrees {
				wg.Go(func() {
					if !build(subtree) {
						failed.Store(true)
					}
				})
			}

			wg.Wait()
		}

		if failed.Load() {
			b.Fatal("failed")
		}

		reportRate(b, b.N*len(subtrees)*diskBenchLeaves)
	})

	b.Run("position_and_inpoints", func(b *testing.B) {
		b.ReportAllocs()

		for i := 0; i < b.N; i++ {
			if _, _, ok := diskPositionsAndInpoints(diskMap, subtrees[0]); !ok {
				b.Fatal("failed")
			}
		}

		reportRate(b, b.N*diskBenchLeaves)
	})

	// last, as it grows the map the other rows read. The cap is shared by every run, and a run that
	// is not wholly under intake is skipped: -benchtime=2x leaves room for -count=6.
	intakeNext := diskBenchTxs
	intakeLimit := diskBenchTxs + diskBenchIntakeCap

	b.Run("meta_under_intake", func(b *testing.B) {
		var (
			inserted        atomic.Int64
			stopped, failed atomic.Bool
			wg              sync.WaitGroup
		)

		if intakeNext >= intakeLimit {
			b.Skip("the intake cap is used up")
		}

		running := make(chan struct{})
		signalRunning := sync.OnceFunc(func() { close(running) })

		wg.Go(func() {
			defer signalRunning()

			intake := diskBenchInpoints(0)

			for !stopped.Load() && intakeNext < intakeLimit {
				if !diskBenchInsert(diskMap, &intake, intakeNext) {
					failed.Store(true)
					return
				}

				intakeNext++

				if intakeNext%1024 == 0 {
					inserted.Add(1024)
					signalRunning()
				}
			}
		})

		stopIntake := func() {
			stopped.Store(true)
			wg.Wait()
		}
		defer stopIntake()

		<-running
		b.ReportAllocs()
		b.ResetTimer()

		before := inserted.Load()

		for i := 0; i < b.N; i++ {
			if !build(subtrees[0]) {
				b.Fatal("failed")
			}
		}

		during := inserted.Load() - before

		b.StopTimer()
		stopIntake()

		if failed.Load() {
			b.Fatal("intake insert refused")
		}

		if intakeNext >= intakeLimit {
			b.Skip("intake reached its cap, so this run was not wholly under intake")
		}

		require.NoError(b, diskMap.TakeErr())
		reportRate(b, b.N*diskBenchLeaves)
		b.ReportMetric(float64(during)/b.Elapsed().Seconds()/1e6, "intake_Mtx/s")
	})

	require.NoError(b, diskMap.Flush())
	require.NoError(b, diskMap.TakeErr())

	stats := diskMap.Stats()
	b.Logf("disk tx map: %d entries, %d payload bytes written", stats.Entries, stats.DiskBytesWritten)
}

// BenchmarkBuildSubtreeMeta compares building the meta of a full subtree from the
// serialized records with decoding every tx's inpoints and serializing a Meta;
// the disk rows time it from the on-disk tx map.
func BenchmarkBuildSubtreeMeta(b *testing.B) {
	const leaves = 1 << 16

	subtree, err := subtreepkg.NewTreeByLeafCount(leaves)
	require.NoError(b, err)

	r := rand.New(rand.NewSource(1))
	m := subtreeprocessor.NewSplitTxInpointsMap(16384)

	for i := 0; i < leaves; i++ {
		h := metaTestHash(i)
		require.NoError(b, subtree.AddNode(h, uint64(i), uint64(i)))

		p := subtreepkg.NewTxInpointsFromPacked([]chainhash.Hash{metaTestHash(i + leaves)}, []uint32{1, r.Uint32() % 4})
		m.Set(h, &p)
	}

	b.Run("serialized", func(b *testing.B) {
		b.ReportAllocs()

		for i := 0; i < b.N; i++ {
			if _, err := buildSubtreeMetaBytes(subtree, m, nil, nil, nil); err != nil {
				b.Fatal(err)
			}
		}

		b.ReportMetric(float64(b.N*leaves)/b.Elapsed().Seconds()/1e6, "Mtx/s")
	})

	b.Run("decoded", func(b *testing.B) {
		b.ReportAllocs()

		for i := 0; i < b.N; i++ {
			if _, ok := legacyMetaBytes(subtree, m, nil); !ok {
				b.Fatal("failed")
			}
		}

		b.ReportMetric(float64(b.N*leaves)/b.Elapsed().Seconds()/1e6, "Mtx/s")
	})

	b.Run("disk", func(b *testing.B) {
		if testing.Short() {
			b.Skip("8M transactions on disk and 1M-node subtrees; skipped in -short")
		}

		benchmarkDiskSubtreeMeta(b)
	})
}

type storeStepTotals struct {
	count uint64
	sum   float64
}

// storeStepTimes reads teranode_blockassembly_subtree_store_step_seconds by step.
func storeStepTimes(tb testing.TB) map[string]storeStepTotals {
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(tb, err)

	steps := make(map[string]storeStepTotals)

	for _, family := range families {
		if family.GetName() != "teranode_blockassembly_subtree_store_step_seconds" {
			continue
		}

		for _, m := range family.GetMetric() {
			for _, label := range m.GetLabel() {
				if label.GetName() == "step" {
					steps[label.GetValue()] = storeStepTotals{m.GetHistogram().GetSampleCount(), m.GetHistogram().GetSampleSum()}
				}
			}
		}
	}

	return steps
}

// BenchmarkStoreSubtree times storeSubtreeData, from the call until the subtree file is stored, with
// the on-disk tx map and a file blob store. ns/op and stored_max_ms end at a row's last subtree,
// stored_mean_ms is per subtree, all_done_ms includes the meta, <step>_ms is from the step histogram.
func BenchmarkStoreSubtree(b *testing.B) {
	if testing.Short() {
		b.Skip("8M transactions on disk and 1M-node subtrees; skipped in -short")
	}

	diskMap := newDiskBenchMap(b)

	subtrees := make([]*subtreepkg.Subtree, 4)
	bitmaps := make([]lane.SubtreeBitmaps, len(subtrees))

	for k := range subtrees {
		first := k * diskBenchLeaves
		subtrees[k] = diskBenchSubtree(b, first, diskBenchLeaves)

		builder := lane.NewBitmapsBuilder()
		for i := first; i < first+diskBenchLeaves; i++ {
			builder.Add(diskBenchPosition(i))
		}

		bitmaps[k] = builder.Subtree(*subtrees[k].RootHash())
	}

	const (
		off   = settings.LaneMigrationOff
		lanes = settings.LaneMigrationLanes
	)

	subtreeOnly := []fileformat.FileType{fileformat.FileTypeSubtree}
	withMeta := []fileformat.FileType{fileformat.FileTypeSubtreeMeta, fileformat.FileTypeSubtree}
	laneFiles := []fileformat.FileType{fileformat.FileTypeSubtreeLanePositions, fileformat.FileTypeSubtreeMeta, fileformat.FileTypeSubtreeLaneBitmaps, fileformat.FileTypeSubtree}

	for _, c := range []struct {
		name        string
		migration   settings.LaneMigration
		metaSetting bool // blockassembly_storeTxInpointsForSubtreeMeta
		atOnce      int
		files       []fileformat.FileType
	}{
		{"off_meta_off", off, false, 1, subtreeOnly},
		{"lanes", lanes, false, 1, laneFiles},
		{"off_meta_on", off, true, 1, withMeta},
		{"lanes_four_at_once", lanes, false, 4, laneFiles},
	} {
		b.Run(c.name, func(b *testing.B) {
			ctx, cancel := context.WithCancel(context.Background())

			// setupServerWithContext wants a *testing.T, whose cleanups never run here, as in
			// BenchmarkReorgStoreStage
			server, _ := setupServerWithContext(&testing.T{}, ctx, func(s *settings.Settings) {
				s.UtxoStore.LaneMigration = c.migration
				s.BlockAssembly.StoreTxInpointsForSubtreeMeta = c.metaSetting
			})

			defer func() {
				cancel()
				_ = server.Stop(context.Background())
				server.blockAssembler.Wait()
			}()

			// checksum=false as in settings.conf's subtreestore
			storeURL, err := url.Parse("file://" + b.TempDir() + "?checksum=false")
			require.NoError(b, err)

			store, err := blob.NewStore(server.logger, storeURL, options.WithBlobDeletionScheduler(noDeletionScheduler{}))
			require.NoError(b, err)

			server.subtreeStore = store

			// as the subtree processor does when it seals a subtree
			if c.migration == lanes {
				for k := range c.atOnce {
					server.ownLaneBitmaps.KeepLaneBitmaps(bitmaps[k], 0)
				}
			}

			var (
				retries                  = make(chan *subtreeRetrySend, len(subtrees))
				stored                   = make([]time.Duration, c.atOnce)
				storedOK                 = make([]bool, c.atOnce)
				storeErrs                = make([]error, c.atOnce)
				allDone                  = make([]<-chan struct{}, c.atOnce)
				storedSum, slowest, done time.Duration
				before                   = storeStepTimes(b)
			)

			b.ReportAllocs()
			b.ResetTimer()
			b.StopTimer()

			for i := 0; i < b.N; i++ {
				var wg sync.WaitGroup

				b.StartTimer()

				start := time.Now()

				for k := range c.atOnce {
					wg.Go(func() {
						subtreeDone, all, err := server.storeSubtreeData(ctx, subtreeprocessor.NewSubtreeRequest{Subtree: subtrees[k], ParentTxMap: diskMap}, retries)
						if storeErrs[k], allDone[k] = err, all; err != nil {
							return
						}

						storedOK[k] = <-subtreeDone
						stored[k] = time.Since(start)
					})
				}

				wg.Wait()
				b.StopTimer()

				for k := range c.atOnce {
					require.NoError(b, storeErrs[k])
					require.True(b, storedOK[k])
					<-allDone[k]

					storedSum += stored[k]
				}

				done += time.Since(start)
				slowest += slices.Max(stored)

				require.Empty(b, retries)

				for _, subtree := range subtrees[:c.atOnce] {
					root := subtree.RootHash()[:]

					for _, fileType := range laneFiles {
						exists, err := store.Exists(ctx, root, fileType)
						require.NoError(b, err)
						require.Equal(b, slices.Contains(c.files, fileType), exists, "file %s", fileType)
					}

					for _, fileType := range c.files {
						require.NoError(b, store.Del(ctx, root, fileType))
					}
				}
			}

			require.NoError(b, diskMap.TakeErr())

			perOp := func(total time.Duration, ops int) float64 {
				return total.Seconds() * 1e3 / float64(ops)
			}

			b.ReportMetric(perOp(storedSum, b.N*c.atOnce), "stored_mean_ms")
			b.ReportMetric(perOp(slowest, b.N), "stored_max_ms")
			b.ReportMetric(perOp(done, b.N), "all_done_ms")

			for step, after := range storeStepTimes(b) {
				if count := after.count - before[step].count; count > 0 {
					b.ReportMetric((after.sum-before[step].sum)*1e3/float64(count), step+"_ms")
				}
			}
		})
	}
}
