package subtreevalidation

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net/url"
	"os"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	blobfile "github.com/bsv-blockchain/teranode/stores/blob/file"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	teranodeaerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// countingLatencyStore embeds MockUtxostore and intercepts BatchDecorate to
// (a) count the number of records read and (b) inject a per-record latency that
// models an Aerospike batch read (server-side cost scales with record count).
// It lets the benchmark compare the OLD per-tx read pattern against the NEW
// per-level deduped read in both records-read and wall-clock terms.
type countingLatencyStore struct {
	*utxostore.MockUtxostore

	recordsRead    atomic.Int64
	perRecordDelay time.Duration
	resolve        map[chainhash.Hash]*meta.Data
}

func (s *countingLatencyStore) BatchDecorate(_ context.Context, items []*utxostore.UnresolvedMetaData, _ ...fields.FieldName) error {
	s.recordsRead.Add(int64(len(items)))

	if s.perRecordDelay > 0 {
		time.Sleep(s.perRecordDelay * time.Duration(len(items)))
	}

	for _, it := range items {
		if d, ok := s.resolve[it.Hash]; ok {
			it.Data = d
		}
	}

	return nil
}

// ParentOutputsForValidation counts one record per distinct parent in the call, as the
// Aerospike outpoint batch reads each parent's record once, with the same per-record latency.
func (s *countingLatencyStore) ParentOutputsForValidation(_ context.Context, outpoints []utxostore.Outpoint, _ ...utxostore.ParentOutputOption) ([]utxostore.ParentOutput, error) {
	parents := make(map[chainhash.Hash]struct{}, len(outpoints))
	for _, op := range outpoints {
		parents[op.TxID] = struct{}{}
	}

	s.recordsRead.Add(int64(len(parents)))

	if s.perRecordDelay > 0 {
		time.Sleep(s.perRecordDelay * time.Duration(len(parents)))
	}

	answers := make([]utxostore.ParentOutput, len(outpoints))
	for i, op := range outpoints {
		if d, ok := s.resolve[op.TxID]; ok {
			answers[i] = utxostore.ParentOutput{Status: utxostore.ParentOutputMined, Height: d.BlockHeights[0]}
		}
	}

	return answers, nil
}

// buildLevel constructs a level of single-input transactions arranged as
// `parents` distinct parents, each spent by `childrenPerParent` children, and
// returns the level plus a resolve map seeding every parent in the store.
//
//	FanOut    : parents=1,    childrenPerParent=N  (the tx-blaster shape)
//	Distinct  : parents=N,    childrenPerParent=1  (no sharing — dedup no-op)
//	Mixed     : parents=M,    childrenPerParent=K
func buildLevel(b *testing.B, parents, childrenPerParent int) ([]missingTx, map[chainhash.Hash]*meta.Data) {
	b.Helper()

	const lockingScript = "76a914000000000000000000000000000000000000000088ac"

	levelTxs := make([]missingTx, 0, parents*childrenPerParent)
	resolve := make(map[chainhash.Hash]*meta.Data, parents)

	idx := 0

	for p := 0; p < parents; p++ {
		parentHex := fmt.Sprintf("%064x", p+1)

		for c := 0; c < childrenPerParent; c++ {
			tx := bt.NewTx()
			if err := tx.From(parentHex, uint32(c), lockingScript, 1000); err != nil {
				b.Fatalf("build tx: %v", err)
			}

			parentHash := *tx.Inputs[0].PreviousTxIDChainHash()
			resolve[parentHash] = &meta.Data{BlockHeights: []uint32{uint32(p + 1)}}

			levelTxs = append(levelTxs, missingTx{tx: tx, idx: idx})
			idx++
		}
	}

	return levelTxs, resolve
}

// readOldPattern reproduces the pre-change read pattern: the validator resolves
// each transaction's parents independently (one read per distinct parent per
// tx), with NO dedup across transactions in the level — sendGetBatch coalesces
// round-trips but reads the same shared parent record once per child. The
// validator-package parity tests confirm the new path eliminates these reads in
// favour of the prefetch.
func readOldPattern(ctx context.Context, store *countingLatencyStore, levelTxs []missingTx) {
	for _, mTx := range levelTxs {
		seen := make(map[chainhash.Hash]struct{}, len(mTx.tx.Inputs))
		items := make([]*utxostore.UnresolvedMetaData, 0, len(mTx.tx.Inputs))

		for _, in := range mTx.tx.Inputs {
			ph := *in.PreviousTxIDChainHash()
			if _, dup := seen[ph]; dup {
				continue
			}

			seen[ph] = struct{}{}
			items = append(items, &utxostore.UnresolvedMetaData{Hash: ph})
		}

		_ = store.BatchDecorate(ctx, items)
	}
}

// BenchmarkCatchupParentReads compares the OLD per-tx read pattern with the NEW
// per-level deduped bulk read (the real prefetchLevelParents), reporting both
// records-read/op and ns/op. Records-read is the hard, deterministic metric (it
// is what loads Aerospike during catchup); the ns/op numbers under non-zero
// perRecordDelay are illustrative — they show the wall-clock win scaling with
// store latency, but the absolute latency is a modelling choice.
func BenchmarkCatchupParentReads(b *testing.B) {
	ctx := context.Background()

	shapes := []struct {
		name              string
		parents           int
		childrenPerParent int
	}{
		{"FanOut_1x1000", 1, 1000},
		{"FanOut_10x100", 10, 100},
		{"Mixed_100x10", 100, 10},
		{"Distinct_1000x1", 1000, 1},
	}

	// Per-record latency models an Aerospike batch read's server-side cost.
	// 0 isolates record-count + Go overhead; the rest show the wall-clock win.
	delays := []time.Duration{0, time.Microsecond, 50 * time.Microsecond}

	server := &Server{
		settings: settings.NewSettings(),
		logger:   ulogger.TestLogger{},
	}

	for _, shape := range shapes {
		levelTxs, resolve := buildLevel(b, shape.parents, shape.childrenPerParent)

		for _, delay := range delays {
			store := &countingLatencyStore{
				MockUtxostore:  &utxostore.MockUtxostore{},
				perRecordDelay: delay,
				resolve:        resolve,
			}
			server.utxoStore = store

			b.Run(fmt.Sprintf("%s/delay=%s/old", shape.name, delay), func(b *testing.B) {
				store.recordsRead.Store(0)
				b.ResetTimer()

				for i := 0; i < b.N; i++ {
					readOldPattern(ctx, store, levelTxs)
				}

				b.StopTimer()
				b.ReportMetric(float64(store.recordsRead.Load())/float64(b.N), "reads/op")
			})

			b.Run(fmt.Sprintf("%s/delay=%s/new", shape.name, delay), func(b *testing.B) {
				store.recordsRead.Store(0)
				b.ResetTimer()

				for i := 0; i < b.N; i++ {
					if _, err := server.prefetchLevelParents(ctx, levelTxs); err != nil {
						b.Fatalf("prefetchLevelParents: %v", err)
					}
				}

				b.StopTimer()
				b.ReportMetric(float64(store.recordsRead.Load())/float64(b.N), "reads/op")
			})
		}
	}
}

// BenchmarkPrefetchExternalParents times one level's prefetch and extension of external parents
// on Aerospike with a file blob store, caches emptied each iteration; retained-MB is the heap the
// level still holds, caches included. It starts a container, so it needs TERANODE_BLOCK_BENCH=1.
func BenchmarkPrefetchExternalParents(b *testing.B) {
	if os.Getenv("TERANODE_BLOCK_BENCH") == "" {
		b.Skip("set TERANODE_BLOCK_BENCH=1 to run; it starts an Aerospike container")
	}

	shapes := []struct {
		name string
		// parents external parents of outputs P2PKH outputs and one data output of
		// dataBytes, each spent by children children, child c spending output c*stride.
		parents, outputs, dataBytes, children, stride int
		// cacheBytes is utxostore_externalOutputsCacheMaxBytes; 0 keeps the default.
		cacheBytes int64
		// concurrency is how many chunks of the level are read at once, and batches how many of the
		// store's outpoint batches run at once; 0 keeps the default.
		concurrency, batches int
	}{
		{name: "metanet_200x437KB", parents: 200, outputs: 2, dataBytes: 437 << 10, children: 1, stride: 1},
		{name: "fanout_1x180k_spent20k", parents: 1, outputs: 180_000, children: 20_000, stride: 9},
		{name: "fanout_1x180k_spent20k_cache1MiB", parents: 1, outputs: 180_000, children: 20_000, stride: 9, cacheBytes: 1 << 20},
		{name: "fanout_1x180k_spent20k_cache1MiB_serial", parents: 1, outputs: 180_000, children: 20_000, stride: 9, cacheBytes: 1 << 20, concurrency: 1},
		{name: "fanout_1x180k_spent20k_cache1MiB_serial_batches", parents: 1, outputs: 180_000, children: 20_000, stride: 9, cacheBytes: 1 << 20, concurrency: 1, batches: 1},
	}

	storeURL := benchStoreURL(b, "aerospike")

	if benchBlobDir == "" {
		dir, err := os.MkdirTemp("", "prefetch-bench-blobs")
		require.NoError(b, err)

		benchBlobDir = dir
	}

	for _, shape := range shapes {
		b.Run(shape.name, func(b *testing.B) {
			ctx := newCancelCtx(b)
			logger := ulogger.TestLogger{}

			tSettings := test.CreateBaseTestSettings(b)
			tSettings.UtxoStore.UseExternalTxCache = true

			if shape.cacheBytes != 0 {
				tSettings.UtxoStore.ExternalOutputsCacheMaxBytes = shape.cacheBytes
			}

			if shape.concurrency != 0 {
				tSettings.BlockValidation.ProcessTxMetaUsingStoreConcurrency = shape.concurrency
			}

			if shape.batches != 0 {
				tSettings.UtxoStore.OutpointBatcherMaxConcurrent = shape.batches
			}

			blobURL, err := url.Parse("file://" + benchBlobDir + "/" + shape.name)
			require.NoError(b, err)

			fileStore, err := blobfile.New(logger, blobURL)
			require.NoError(b, err)

			blobStore := &countingBlobStore{Store: fileStore}

			openStore := func() *teranodeaerospike.Store {
				s, err := teranodeaerospike.New(ctx, logger, tSettings, storeURL)
				require.NoError(b, err)

				s.SetExternalStore(blobStore)

				return s
			}

			store := openStore()
			b.Cleanup(func() { _ = store.Close(context.Background()) })

			levelTxs, seeded := seededLevels[shape.name]
			if !seeded {
				levelTxs = seedExternalParents(b, ctx, store, shape.parents, shape.outputs, shape.dataBytes, shape.children, shape.stride)
				seededLevels[shape.name] = levelTxs
			}

			server := &Server{settings: tSettings, logger: logger, utxoStore: store}

			var retained, read uint64

			seededReads := blobStore.reads.Load()

			b.ReportAllocs()
			b.ResetTimer()

			for i := 0; i < b.N; i++ {
				b.StopTimer()

				store.ResetExternalCaches()

				// Drop the previous iteration's extension, so the baseline holds no parent script.
				for _, mTx := range levelTxs {
					for _, in := range mTx.tx.Inputs {
						in.PreviousTxSatoshis, in.PreviousTxScript = 0, nil
					}
				}

				runtime.GC()

				var before runtime.MemStats
				runtime.ReadMemStats(&before)

				b.StartTimer()

				prefetched, entries := prefetchAndExtend(b, ctx, server, levelTxs)

				b.StopTimer()

				runtime.GC()

				var after runtime.MemStats
				runtime.ReadMemStats(&after)

				if after.HeapAlloc > before.HeapAlloc {
					retained += after.HeapAlloc - before.HeapAlloc
				}

				read += uint64(entries)
				runtime.KeepAlive(prefetched)

				b.StartTimer()
			}

			b.ReportMetric(float64(retained)/float64(b.N)/(1<<20), "retained-MB")
			b.ReportMetric(float64(read)/float64(b.N), "entries")
			b.ReportMetric(float64(blobStore.reads.Load()-seededReads)/float64(b.N), "blob-reads")
		})
	}
}

// seededLevels and benchBlobDir keep one seeding per process, so -count reruns read the same
// parents instead of writing them again.
var (
	seededLevels = map[string][]missingTx{}
	benchBlobDir string
)

// seedExternalParents creates parents external parents mined at height 100, each
// with outputs P2PKH outputs and, when dataBytes is set, one OP_FALSE OP_RETURN
// output of dataBytes, and returns a level of children spending them.
func seedExternalParents(b *testing.B, ctx context.Context, store *teranodeaerospike.Store, parents, outputs, dataBytes, children, stride int) []missingTx {
	b.Helper()

	p2pkh, err := bscript.NewFromHexString("76a914000000000000000000000000000000000000000088ac")
	require.NoError(b, err)

	levelTxs := make([]missingTx, 0, parents*children)

	for p := 0; p < parents; p++ {
		parent := bt.NewTx()
		require.NoError(b, parent.From(fmt.Sprintf("%064x", p+1+int(time.Now().UnixNano()%1_000_000_000)), 0, p2pkh.String(), 1_000_000_000))

		for o := 0; o < outputs; o++ {
			parent.AddOutput(&bt.Output{Satoshis: 1, LockingScript: p2pkh})
		}

		if dataBytes > 0 {
			data := make([]byte, 0, 7+dataBytes)
			data = append(data, bscript.OpFALSE, bscript.OpRETURN, bscript.OpPUSHDATA4)
			data = binary.LittleEndian.AppendUint32(data, uint32(dataBytes)) //nolint:gosec // bench sizes
			data = append(data, make([]byte, dataBytes)...)
			script := bscript.Script(data)
			parent.AddOutput(&bt.Output{Satoshis: 0, LockingScript: &script})
		}

		_, err := store.Create(ctx, parent, 100, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 1, BlockHeight: 100}))
		require.NoError(b, err)

		for c := 0; c < children; c++ {
			child := bt.NewTx()
			require.NoError(b, child.From(parent.TxID(), uint32(c*stride), p2pkh.String(), 1)) //nolint:gosec // bench sizes
			child.AddOutput(&bt.Output{Satoshis: 1, LockingScript: p2pkh})

			levelTxs = append(levelTxs, missingTx{tx: child, idx: len(levelTxs)})
		}
	}

	return levelTxs
}

// prefetchAndExtend runs the level prefetch and extends every child input from it,
// as the validator does, and returns what the level holds and how many entries.
func prefetchAndExtend(b *testing.B, ctx context.Context, server *Server, levelTxs []missingTx) (any, int) {
	prefetched, err := server.prefetchLevelParents(ctx, levelTxs)
	if err != nil {
		b.Fatalf("prefetchLevelParents: %v", err)
	}

	for _, mTx := range levelTxs {
		for _, in := range mTx.tx.Inputs {
			answer, ok := prefetched[utxostore.Outpoint{TxID: *in.PreviousTxIDChainHash(), Vout: in.PreviousTxOutIndex}]
			if !ok || answer.Status != utxostore.ParentOutputMined {
				b.Fatalf("parent %s output %d not prefetched", in.PreviousTxIDStr(), in.PreviousTxOutIndex)
			}

			in.PreviousTxSatoshis = answer.Satoshis
			in.PreviousTxScript = answer.LockingScript
		}
	}

	return prefetched, len(prefetched)
}

// countingBlobStore counts the readers opened on a blob store, so the benchmark shows how often a
// parent's blob is read.
type countingBlobStore struct {
	blob.Store

	reads atomic.Int64
}

func (s *countingBlobStore) GetIoReader(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (io.ReadCloser, error) {
	s.reads.Add(1)

	return s.Store.GetIoReader(ctx, key, fileType, opts...)
}
