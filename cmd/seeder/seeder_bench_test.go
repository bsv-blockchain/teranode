package seeder

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/utxopersister"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	utxofactory "github.com/bsv-blockchain/teranode/stores/utxo/factory"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	testAerospike "github.com/bsv-blockchain/teranode/test/utils/aerospike"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/klauspost/compress/zstd"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

// BenchmarkSeederUTXOImport measures UTXO-set import throughput into a real
// Aerospike container through the same reader + worker pool the seeder uses.
//
// Run with:
//
//	go test -bench=BenchmarkSeederUTXOImport -benchtime=1x -run '^$' -timeout=60m ./cmd/seeder/
//
// SEEDER_BENCH_TXS overrides the number of transactions per iteration, and
// SEEDER_BENCH_LARGE_EVERY how often a 200-output tx appears (0 disables them).
// SEEDER_BENCH_EXT_CONCURRENCY and SEEDER_BENCH_FSYNC tune the external-store
// path (utxostore_externalStoreConcurrency, file blob store fsyncMode).
func BenchmarkSeederUTXOImport(b *testing.B) {
	if testing.Short() {
		b.Skip("Skipping benchmark in short mode")
	}

	txCount := 200_000
	if v := os.Getenv("SEEDER_BENCH_TXS"); v != "" {
		n, err := strconv.Atoi(v)
		require.NoError(b, err)

		txCount = n
	}

	largeEvery := 500
	if v := os.Getenv("SEEDER_BENCH_LARGE_EVERY"); v != "" {
		n, err := strconv.Atoi(v)
		require.NoError(b, err)

		largeEvery = n
	}

	store, externalStoreConcurrency := newBenchAerospikeStore(b)

	cases := []struct {
		name          string
		workers       int
		utxoBatchSize int // 0 = one shared pass
	}{
		{"onepass/workers=500", 500, 0},
		{"onepass/workers=16384", 16384, 0},
		{"twopass/workers=16384", 16384, 128},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				b.StopTimer()

				// Unique txids per run so every import is a real create, not ErrTxExists.
				seed := fmt.Sprintf("%s-i%d-%d", tc.name, i, time.Now().UnixNano())
				path := writeCompleteSnapshotFile(b, benchWrappers(seed, txCount, largeEvery))

				b.StartTimer()

				start := time.Now()
				require.NoError(b, importUTXOSet(context.Background(), ulogger.TestLogger{}, store, path, importOptions{
					workerCount:            tc.workers,
					multiRecordWorkerCount: externalStoreConcurrency,
					channelSize:            1000,
					utxoBatchSize:          tc.utxoBatchSize,
				}))

				b.ReportMetric(float64(txCount)/time.Since(start).Seconds(), "tx/s")
			}
		})
	}
}

func newBenchAerospikeStore(b *testing.B) (utxo.Store, int) {
	b.Helper()

	aerospikeURL, teardown, err := testAerospike.InitAerospikeContainer()
	test.SkipIfContainerUnavailable(b, err)

	b.Cleanup(func() { _ = teardown() })

	storeURL, err := url.Parse(aerospikeURL)
	require.NoError(b, err)

	q := storeURL.Query()
	// The seeder default; SEEDER_BENCH_FSYNC=full measures the old behaviour.
	externalStoreURL := "file://" + b.TempDir() + "?fsyncMode=data"
	if v := os.Getenv("SEEDER_BENCH_FSYNC"); v != "" {
		externalStoreURL = "file://" + b.TempDir() + "?fsyncMode=" + v
	}

	q.Set("externalStore", externalStoreURL)
	storeURL.RawQuery = q.Encode()

	tSettings := test.CreateBaseTestSettings(b)
	tSettings.UtxoStore.UtxoStore = storeURL
	tSettings.UtxoStore.ExternalStoreConcurrency = 256 // the seeder default

	if v := os.Getenv("SEEDER_BENCH_EXT_CONCURRENCY"); v != "" {
		n, err := strconv.Atoi(v)
		require.NoError(b, err)

		tSettings.UtxoStore.ExternalStoreConcurrency = n
	}

	b.Logf("storeBatcherSize=%d storeBatcherDurationMillis=%d batcherMaxConcurrent=%d utxoBatchSize=%d",
		tSettings.UtxoStore.StoreBatcherSize, tSettings.UtxoStore.StoreBatcherDurationMillis,
		tSettings.UtxoStore.BatcherMaxConcurrent, tSettings.UtxoStore.UtxoBatchSize)

	store, err := utxofactory.NewStore(context.Background(), ulogger.TestLogger{}, tSettings, "seeder-bench", false)
	require.NoError(b, err)

	return store, tSettings.UtxoStore.ExternalStoreConcurrency
}

// benchWrappers builds a deterministic, mainnet-shaped mix: mostly 1-3 unspent
// P2PKH outputs, with one tx in largeEvery carrying 200 outputs so the
// multi-record external-store path is exercised too.
func benchWrappers(seed string, n int, largeEvery int) []*utxopersister.UTXOWrapper {
	script := make([]byte, 25)
	script[0], script[1], script[2], script[23], script[24] = 0x76, 0xa9, 0x14, 0x88, 0xac

	wrappers := make([]*utxopersister.UTXOWrapper, n)

	for i := 0; i < n; i++ {
		var idx [8]byte
		binary.LittleEndian.PutUint64(idx[:], uint64(i)) //nolint:gosec // non-negative loop index

		outputs := 1 + i%3
		if largeEvery > 0 && i%largeEvery == 0 {
			outputs = 200
		}

		utxos := make([]*utxopersister.UTXO, outputs)
		for j := range utxos {
			utxos[j] = &utxopersister.UTXO{Index: uint32(j), Value: 1000, Script: script} //nolint:gosec // small index
		}

		wrappers[i] = &utxopersister.UTXOWrapper{
			TxID:   chainhash.HashH(append([]byte(seed), idx[:]...)),
			Height: 100,
			UTXOs:  utxos,
		}
	}

	return wrappers
}

// noopCreateStore accepts every create without doing any work, isolating the
// seeder's own reader + worker overhead from the store.
type noopCreateStore struct {
	utxo.Store
}

func (noopCreateStore) SpendAndCreate(_ context.Context, _ *bt.Tx, _ uint32, _ ...utxo.CreateOption) (*meta.Data, []*utxo.Spend, error) {
	return nil, nil, nil
}

// BenchmarkSeederUTXOImportNoopStore measures the seeder-side ceiling (file
// reading, record decoding, tx building, worker dispatch) with a store that
// does nothing. No containers required.
func BenchmarkSeederUTXOImportNoopStore(b *testing.B) {
	const txCount = 500_000

	for _, workerCount := range []int{500, 16384} {
		b.Run(fmt.Sprintf("workers=%d", workerCount), func(b *testing.B) {
			path := writeCompleteSnapshotFile(b, benchWrappers("noop", txCount, 500))

			b.ReportAllocs()
			b.ResetTimer() // exclude building the snapshot from time and allocations

			for i := 0; i < b.N; i++ {
				start := time.Now()
				require.NoError(b, importUTXOSet(context.Background(), ulogger.TestLogger{}, noopCreateStore{}, path, importOptions{
					workerCount:            workerCount,
					multiRecordWorkerCount: 256,
					channelSize:            1000,
					utxoBatchSize:          128,
				}))

				b.ReportMetric(float64(txCount)/time.Since(start).Seconds(), "tx/s")
			}
		})
	}
}

// BenchmarkSeederUTXOSetRead measures how fast the seeder reads a real UTXO set,
// plain or compressed: decoding alone, decoding with the checksum, and the whole
// import into a store that does nothing. SEEDER_BENCH_UTXOSET names the set (a
// .utxo-set, or a .utxo-set.zst file or piece directory); without it the
// benchmark skips. MB/s is of uncompressed bytes.
//
// For a compressed set, the stage/ sub-benchmarks also time each stage of the read on
// the records at the start of the set, in us/tx: decompressing alone, the SHA-256
// of bytes already in memory, cutting out the records and handing them on from
// memory, and the whole pipeline. SEEDER_BENCH_STAGE_MIB sets how many MiB of
// records that is (256 by default; it is held in memory).
//
//	SEEDER_BENCH_UTXOSET=<path> go test -bench=BenchmarkSeederUTXOSetRead -benchtime=3x -run '^$' ./cmd/seeder/
func BenchmarkSeederUTXOSetRead(b *testing.B) {
	path := os.Getenv("SEEDER_BENCH_UTXOSET")
	if path == "" {
		b.Skip("SEEDER_BENCH_UTXOSET not set")
	}

	defer func(c int) { zstdDecoderConcurrency = c }(zstdDecoderConcurrency)

	readAll := func(b *testing.B, hashIt bool) int64 {
		s, err := openUTXOSetStream(path, hashIt)
		require.NoError(b, err)

		n, err := io.Copy(io.Discard, s.reader)
		require.NoError(b, err)
		require.NoError(b, s.Close())

		return n
	}

	size := readAll(b, false)

	zstdDecoderConcurrency = 1

	for _, workers := range []int{1, 8} {
		b.Run(fmt.Sprintf("count/workers=%d", workers), func(b *testing.B) {
			b.SetBytes(size)
			benchSeedCount(b, path, workers)
		})
	}

	benchUTXOSetStages(b, path)

	for _, decoders := range []int{1, 4} {
		zstdDecoderConcurrency = decoders

		for _, hashIt := range []bool{false, true} {
			b.Run(fmt.Sprintf("decode/sha256=%t/decoders=%d", hashIt, decoders), func(b *testing.B) {
				b.SetBytes(size)

				for i := 0; i < b.N; i++ {
					readAll(b, hashIt)
				}
			})
		}

		b.Run(fmt.Sprintf("import-noop-store/decoders=%d", decoders), func(b *testing.B) {
			b.SetBytes(size)

			for i := 0; i < b.N; i++ {
				require.NoError(b, importUTXOSet(context.Background(), ulogger.TestLogger{}, noopCreateStore{}, path, importOptions{
					workerCount:            16384,
					multiRecordWorkerCount: 256,
					channelSize:            1000,
				}))
			}
		})
	}
}

// benchSeedCount times counting the records of the set at path by height: with one worker in one pass
// (countSeedLayoutSerial), with more side by side over the set's pieces (countSeedPieces). A slice cut
// from the middle of a set has no footer, so both accept the records ending without one, which
// countSeedLayout does not.
func benchSeedCount(b *testing.B, path string, workers int) {
	ctx := context.Background()

	if workers == 1 {
		for i := 0; i < b.N; i++ {
			if _, err := countSeedLayoutSerial(ctx, path, ""); err != nil {
				require.ErrorContains(b, err, "the records ended without a footer")
			}
		}

		return
	}

	defer func(c int) { countWorkers = c }(countWorkers)

	countWorkers = workers

	pieces := piecesForParallelCount(path)
	if pieces == nil {
		b.Skip("counting side by side needs a directory of two or more pieces")
	}

	tipHeight, err := readPieceTip(pieces[0])
	require.NoError(b, err)

	for i := 0; i < b.N; i++ {
		_, _, _, err = countSeedPieces(ctx, pieces, tipHeight, min(workers, len(pieces)))
		require.NoError(b, err)
	}
}

// benchUTXOSetStages times each stage of reading the compressed set at path, on the
// whole records at its start, and reports each in microseconds per transaction.
func benchUTXOSetStages(b *testing.B, path string) {
	if !isCompressedUTXOSet(path) {
		return
	}

	mib := 256

	if v := os.Getenv("SEEDER_BENCH_STAGE_MIB"); v != "" {
		n, err := strconv.Atoi(v)
		require.NoError(b, err)
		require.Positive(b, n)

		mib = n
	}

	// The records, trimmed to whole ones, and a footer that matches them, so that
	// readUTXOFrames accepts the end of what it reads.
	s, _, _, err := openUTXOSetFile(path, false)
	require.NoError(b, err)

	prefix := make([]byte, mib<<20)
	n, err := io.ReadFull(s.reader, prefix)

	if err != nil {
		require.ErrorIs(b, err, io.ErrUnexpectedEOF, "reading the records")
	}

	require.NoError(b, s.Close())

	var (
		txs, utxos uint64
		whole      int
		frame      []byte
	)

	records := bytes.NewReader(prefix[:n])

	for {
		var readErr error

		if frame, _, readErr = utxopersister.ReadUTXOWrapperFrame(records, frame); readErr != nil {
			break
		}

		txs++
		utxos += uint64(utxopersister.FrameUTXOCount(frame))
		whole = n - records.Len()
	}

	require.NotZero(b, txs)

	recs := prefix[:whole]
	footer := make([]byte, utxopersister.FooterSize)
	binary.LittleEndian.PutUint64(footer[0:8], txs)
	binary.LittleEndian.PutUint64(footer[8:16], utxos)

	headerLen := len(fileformat.NewHeader(fileformat.FileTypeUtxoSet).Bytes()) + 68 // block hash, height, previous block hash

	report := func(b *testing.B) {
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/1e3/float64(b.N)/float64(txs), "us/tx")
	}

	// cutAndHandOn is what the import's reader does with a stream of records:
	// cut them out, copy each and send it to 16,384 workers that decode it and drop it.
	cutAndHandOn := func(b *testing.B, stream io.Reader) {
		frameCh := make(chan seedFrame, 1000)

		var workers sync.WaitGroup

		for i := 0; i < 16384; i++ {
			workers.Add(1)

			go func() {
				defer workers.Done()

				for item := range frameCh {
					if _, decodeErr := utxopersister.DecodeUTXOWrapperFrame(item.frame); decodeErr != nil {
						b.Error(decodeErr)
					}
				}
			}()
		}

		require.NoError(b, readUTXOFrames(context.Background(), ulogger.TestLogger{}, nil, bufio.NewReader(stream), frameCh, "bench", nil, nil))
		workers.Wait()
	}

	b.Run("stage/decompress-only", func(b *testing.B) {
		b.SetBytes(int64(headerLen + len(recs)))

		for i := 0; i < b.N; i++ {
			pieces, piecesErr := utxoSetPieces(path)
			require.NoError(b, piecesErr)

			pr := &pieceReader{pieces: pieces}
			dec, decErr := zstd.NewReader(pr, zstd.WithDecoderConcurrency(zstdDecoderConcurrency))
			require.NoError(b, decErr)

			_, copyErr := io.CopyN(io.Discard, dec, int64(headerLen+len(recs)))
			require.NoError(b, copyErr)

			dec.Close()
			require.NoError(b, pr.Close())
		}

		report(b)
	})

	b.Run("stage/checksum-only", func(b *testing.B) {
		b.SetBytes(int64(len(recs)))

		for i := 0; i < b.N; i++ {
			sha256.Sum256(recs)
		}

		report(b)
	})

	b.Run("stage/cut-and-hand-on-only", func(b *testing.B) {
		b.SetBytes(int64(len(recs)))

		for i := 0; i < b.N; i++ {
			cutAndHandOn(b, io.MultiReader(bytes.NewReader(recs), bytes.NewReader(footer)))
		}

		report(b)
	})

	b.Run("stage/whole-pipeline", func(b *testing.B) {
		b.SetBytes(int64(headerLen + len(recs)))

		for i := 0; i < b.N; i++ {
			stream, _, _, openErr := openUTXOSetFile(path, true)
			require.NoError(b, openErr)

			cutAndHandOn(b, io.MultiReader(io.LimitReader(stream.reader, int64(len(recs))), bytes.NewReader(footer)))
			require.NoError(b, stream.Close())
		}

		report(b)
	})
}

// BenchmarkSeederHeadersAndRows times the header pass, the block ID read and the lane rows of a seed
// (processHeaders, readSeededBlockIDs, writeSeededRows) on a real mainnet utxo-headers file, against
// a fresh database on a PostgreSQL server you started. SEEDER_BENCH_MAX_HEADERS keeps only the first
// n headers, SEEDER_BENCH_HEADERS_BATCH sets how many headers go in one transaction (seedHeadersBatch),
// and SEEDER_BENCH_ROWS_BATCH sets how many blocks one row write takes (seededRowsBatch), or a
// comma-separated list of sizes, each timed on empty lane tables; the metrics are the last one's.
//
//	SEEDER_BENCH_HEADERS=<file> SEEDER_BENCH_PG=postgres://user:pass@host:port/postgres go test -bench=BenchmarkSeederHeadersAndRows -benchtime=1x -run '^$' -timeout=60m ./cmd/seeder/
func BenchmarkSeederHeadersAndRows(b *testing.B) {
	headersPath := os.Getenv("SEEDER_BENCH_HEADERS")
	if headersPath == "" {
		b.Skip("SEEDER_BENCH_HEADERS not set")
	}

	pgURL := os.Getenv("SEEDER_BENCH_PG")
	if pgURL == "" {
		b.Skip("SEEDER_BENCH_PG not set")
	}

	maxHeaders := 0

	if v := os.Getenv("SEEDER_BENCH_MAX_HEADERS"); v != "" {
		n, err := strconv.Atoi(v)
		require.NoError(b, err)
		require.Positive(b, n)

		maxHeaders = n
	}

	if v := os.Getenv("SEEDER_BENCH_HEADERS_BATCH"); v != "" {
		size, err := strconv.Atoi(v)
		require.NoError(b, err)

		defer func(old int) { seedHeadersBatch = old }(seedHeadersBatch)
		seedHeadersBatch = size
	}

	rowsBatches := []int{seededRowsBatch}

	if v := os.Getenv("SEEDER_BENCH_ROWS_BATCH"); v != "" {
		sizes := strings.Split(v, ",")
		rowsBatches = make([]int, len(sizes))

		for i, size := range sizes {
			n, err := strconv.Atoi(size)
			require.NoError(b, err)
			require.Positive(b, n)

			rowsBatches[i] = n
		}

		defer func(old int) { seededRowsBatch = old }(seededRowsBatch)
	}

	headersPath, tip := benchHeadersFile(b, headersPath, maxHeaders)
	layout := benchSeedLayout(int(tip.height) + 1)

	// One row for each height with records, and one coinbase row for each height above genesis.
	var wantLaneRows int

	for _, n := range layout.counts {
		if n > 0 {
			wantLaneRows++
		}
	}

	wantLaneRows += int(tip.height)

	ctx := context.Background()

	for i := 0; i < b.N; i++ {
		b.StopTimer()

		tSettings := test.CreateBaseTestSettings(b)
		params := chaincfg.MainNetParams
		tSettings.ChainCfgParams = &params

		storeURL, dropDatabase := newBenchDatabase(b, pgURL)
		tSettings.BlockChain.StoreURL = storeURL

		store, err := newBlockchainStore(ulogger.TestLogger{}, tSettings)
		require.NoError(b, err)

		b.StartTimer()

		start := time.Now()
		require.NoError(b, processHeaders(ctx, ulogger.TestLogger{}, store, headersPath))

		headersSeconds := time.Since(start).Seconds()
		b.ReportMetric(headersSeconds, "headers-s")
		b.ReportMetric(float64(tip.height)/headersSeconds, "headers/s")
		b.Logf("processHeaders: %d headers in %.2fs", tip.height, headersSeconds)

		start = time.Now()
		blockIDs, err := readSeededBlockIDs(ctx, store, tip.hash, tip.height)
		require.NoError(b, err)

		b.ReportMetric(time.Since(start).Seconds(), "blockids-s")
		b.Logf("readSeededBlockIDs: %d heights in %.2fs", len(blockIDs), time.Since(start).Seconds())

		lanes := &seededLanes{
			layout:   layout,
			grant:    lane.Grant{Lane: 0, First: 1, Last: layout.grantRecords()},
			blockIDs: blockIDs,
		}

		for _, size := range rowsBatches {
			_, err = store.GetDB().ExecContext(ctx, `TRUNCATE lane_map, lane_floor`)
			require.NoError(b, err)

			seededRowsBatch = size
			start = time.Now()
			require.NoError(b, writeSeededRows(ctx, benchLogger{b: b}, store, lanes, &tip, 288))

			rowsSeconds := time.Since(start).Seconds()
			b.ReportMetric(rowsSeconds, "rows-s")
			b.ReportMetric(float64(len(blockIDs))/rowsSeconds, "rowblocks/s")
			b.Logf("writeSeededRows: %d blocks in %.2fs, %d to a batch (floors included)", len(blockIDs), rowsSeconds, size)
		}

		b.StopTimer()

		var blocks, laneRows, coinbaseRows, floors int

		db := store.GetDB()
		require.NoError(b, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM blocks`).Scan(&blocks))
		require.NoError(b, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM lane_map`).Scan(&laneRows))
		require.NoError(b, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM lane_map WHERE lane = $1`, int(lane.CoinbaseLane)).Scan(&coinbaseRows))
		require.NoError(b, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM lane_floor`).Scan(&floors))
		b.Logf("blocks=%d lane_map rows=%d (coinbase lane %d) lane_floor rows=%d", blocks, laneRows, coinbaseRows, floors)

		require.Equal(b, int(tip.height)+1, blocks)
		require.Equal(b, wantLaneRows, laneRows)
		require.Equal(b, int(tip.height), coinbaseRows)

		require.NoError(b, store.Close(ctx))
		dropDatabase()
	}
}

// benchLogger passes the seeder's lane messages on to the benchmark log, so a floors step that only
// warns shows up in the run.
type benchLogger struct {
	ulogger.TestLogger
	b *testing.B
}

func (l benchLogger) Infof(format string, args ...interface{}) { l.b.Logf("info: "+format, args...) }
func (l benchLogger) Warnf(format string, args ...interface{}) { l.b.Logf("WARN: "+format, args...) }

// benchHeadersFile returns the headers file to seed from and its tip. With maxHeaders above 0 and
// below the file's record count it writes a copy of the first maxHeaders records into a temp dir,
// with a preamble naming the last of them, and returns that.
func benchHeadersFile(b *testing.B, path string, maxHeaders int) (string, utxoSetTip) {
	b.Helper()

	in, err := os.Open(path)
	require.NoError(b, err)

	defer func() { _ = in.Close() }()

	var out *os.File

	// The bufio reader sits under the tee, so only the bytes read are copied.
	reader := bufio.NewReader(in)

	var src io.Reader = reader

	if maxHeaders > 0 {
		out, err = os.Create(filepath.Join(b.TempDir(), filepath.Base(path)))
		require.NoError(b, err)

		defer func() { _ = out.Close() }()

		src = io.TeeReader(reader, out)
	}

	header, err := fileformat.ReadHeader(src)
	require.NoError(b, err)
	require.Equal(b, fileformat.FileTypeUtxoHeaders, header.FileType())

	var preamble [chainhash.HashSize + 4]byte

	_, err = io.ReadFull(reader, preamble[:])
	require.NoError(b, err)

	tip := utxoSetTip{height: binary.LittleEndian.Uint32(preamble[chainhash.HashSize:])}
	copy(tip.hash[:], preamble[:chainhash.HashSize])

	if out == nil || uint64(maxHeaders) > uint64(tip.height) {
		return path, tip
	}

	// The preamble is not copied: a placeholder holds its place until the last record is known.
	preambleAt, err := out.Seek(0, io.SeekCurrent)
	require.NoError(b, err)

	_, err = out.Write(make([]byte, len(preamble)))
	require.NoError(b, err)

	var last *utxopersister.BlockIndex

	for height := 0; height < maxHeaders; height++ {
		last, err = utxopersister.NewUTXOHeaderFromReader(src, header.IsUtxoHeadersV1())
		require.NoError(b, err)
		require.Equal(b, uint32(height), last.Height) //nolint:gosec // below maxHeaders, which Atoi read
	}

	tip = utxoSetTip{hash: *last.Hash, height: last.Height}

	copy(preamble[:chainhash.HashSize], tip.hash[:])
	binary.LittleEndian.PutUint32(preamble[chainhash.HashSize:], tip.height)

	_, err = out.WriteAt(preamble[:], preambleAt)
	require.NoError(b, err)
	require.NoError(b, out.Close())

	return out.Name(), tip
}

// benchSeedLayout is a layout of heights heights with no records at height 0 and every 50th height,
// 1 + h%700 records at each other height, and a coinbase at each height above 0.
func benchSeedLayout(heights int) *seedLayout {
	l := &seedLayout{counts: make([]uint32, heights), base: make([]uint64, heights), coinbaseAt: make([]bool, heights)}

	var next uint64

	for h := range l.counts {
		l.base[h] = next

		if h == 0 {
			continue
		}

		l.coinbaseAt[h] = true
		l.coinbase++

		if h%50 == 0 {
			continue
		}

		n := uint32(1 + h%700) //nolint:gosec // at most 700
		l.counts[h] = n
		l.nonCoinbase += uint64(n)
		next += uint64(n)
	}

	return l
}

// newBenchDatabase creates a database with a unique name on the server at baseURL and returns its
// URL and a function that drops it. The drop also runs when the benchmark ends, in case it fails first.
func newBenchDatabase(b *testing.B, baseURL string) (*url.URL, func()) {
	b.Helper()

	u, err := url.Parse(baseURL)
	require.NoError(b, err)

	// A throwaway server has no TLS.
	if q := u.Query(); q.Get("sslmode") == "" {
		q.Set("sslmode", "disable")
		u.RawQuery = q.Encode()
	}

	admin, err := sql.Open("postgres", u.String())
	require.NoError(b, err)

	name := fmt.Sprintf("seedbench_%d", time.Now().UnixNano())
	_, err = admin.ExecContext(context.Background(), "CREATE DATABASE "+pq.QuoteIdentifier(name))
	require.NoError(b, err)

	var once sync.Once

	drop := func() {
		once.Do(func() {
			_, dropErr := admin.ExecContext(context.Background(), "DROP DATABASE IF EXISTS "+pq.QuoteIdentifier(name)+" WITH (FORCE)")
			if dropErr != nil {
				b.Logf("could not drop database %s: %v", name, dropErr)
			}

			_ = admin.Close()
		})
	}

	b.Cleanup(drop)

	storeURL := *u
	storeURL.Path = "/" + name

	return &storeURL, drop
}
