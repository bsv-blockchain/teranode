package seeder

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	"github.com/bsv-blockchain/teranode/services/utxopersister"
	"github.com/bsv-blockchain/teranode/settings"
	bloboptions "github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/blockchain"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	utxosql "github.com/bsv-blockchain/teranode/stores/utxo/sql"
	tpostgres "github.com/bsv-blockchain/teranode/test/utils/postgres"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/klauspost/compress/zstd"
	"github.com/ordishs/gocore"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSeederRefusesALaneStepThisBuildDoesNotRun(t *testing.T) {
	dir := t.TempDir()
	writeEmptyUTXOSetFile(t, filepath.Join(dir, "snapshot.utxo-set"))
	s := test.CreateBaseTestSettings(t)
	s.ProfilerAddr = ""
	s.UtxoStore.LaneMigration = settings.LaneMigrationRows
	s.UtxoStore.UtxoStore = &url.URL{Scheme: "sqlitememory"}
	s.BlockChain.StoreURL = &url.URL{Scheme: "sqlitememory"}
	blockPath := filepath.Join(dir, "blockstore")
	s.Block.BlockStore = &url.URL{Scheme: "file", Path: blockPath}
	err := Seeder(ulogger.TestLogger{}, s, dir, "snapshot", true, false, false, false, true)
	require.ErrorIs(t, err, errors.ErrConfiguration)
	require.NoDirExists(t, blockPath, "refuse before importing headers or changing checkpoint files")
}

// TestFormatNumber tests the formatNumber function
func TestFormatNumber(t *testing.T) {
	tests := []struct {
		input    uint64
		expected string
	}{
		{0, "0"},
		{123, "123"},
		{1234, "1,234"},
		{1234567, "1,234,567"},
		{1234567890, "1,234,567,890"},
	}

	for _, test := range tests {
		result := formatNumber(test.input)
		assert.Equal(t, test.expected, result, "formatNumber(%d) = %s; want %s", test.input, result, test.expected)
	}
}

// Every input form, in one pass or two and with either decoder mode, must land every
// output intact and unspent in a real UTXO store, multi-record txs included, and pass
// its checksum. Pieces are cut by bytes, so records straddle pieces.
func TestImportUTXOSet_CompressedInputs(t *testing.T) {
	const n = 600

	wrappers := withDistinctOutputs(benchWrappers("zst", n, 50))
	plain := writeCompleteSnapshotFile(t, wrappers)
	plainData, err := os.ReadFile(plain)
	require.NoError(t, err)

	plainSum := sha256.Sum256(plainData)

	zstFile, zstSum := compressedSnapshot(t, plain, 0)
	pieceDir, pieceSum := compressedSnapshot(t, plain, 1021)

	inputs := []struct {
		name, path, sum string
	}{
		{"plain file", plain, hex.EncodeToString(plainSum[:])},
		{"zst file", zstFile, zstSum},
		{"piece directory", pieceDir, pieceSum},
	}

	defer func(c int) { zstdDecoderConcurrency = c }(zstdDecoderConcurrency)

	for _, in := range inputs {
		for _, batch := range []int{0, 128} {
			for _, concurrency := range []int{1, 4} {
				t.Run(fmt.Sprintf("%s/batch=%d/decoders=%d", in.name, batch, concurrency), func(t *testing.T) {
					zstdDecoderConcurrency = concurrency

					opts := testImportOptions()
					opts.utxoBatchSize = batch
					opts.expectedSHA256 = in.sum

					ctx := context.Background()
					store := newTestUtxoStore(ctx, t)
					require.NoError(t, importUTXOSet(ctx, ulogger.TestLogger{}, store, in.path, opts))
					requireStoredOutputs(ctx, t, store, wrappers)
				})
			}
		}
	}
}

// A compressed import that fails after sending a record to the store says to wipe it: the
// record may come from a damaged piece, and a re-run keeps it. One that sent nothing
// does not. A plain set, verified up front, says so only when reading the set failed.
func TestImportUTXOSet_FailuresSayWhetherToWipe(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	cases := []struct {
		name       string
		plain      bool
		truncate   bool // cut the plain set short of its footer
		ctx        context.Context
		store      utxo.Store
		largeEvery int // failingMultiRecordStore fails only on a multi-record tx
		staleSum   bool
		want       string
		wipe       bool
		mutate     func(*importOptions)
	}{
		{"compressed/checksum mismatch", false, false, context.Background(), noopCreateStore{}, 50, true, "checksum mismatch", true, nil},
		{"compressed/cancelled before any record", false, false, cancelled, noopCreateStore{}, 0, false, "cancel", false, nil},
		{"compressed/store error", false, false, context.Background(), failingMultiRecordStore{}, 50, false, "error in worker", true, nil},
		{"compressed/tip changed", false, false, context.Background(), noopCreateStore{}, 0, false, "changed while the seed was reading it", false, func(o *importOptions) { o.tip = &utxoSetTip{height: 1} }},
		{"compressed/worker count out of range", false, false, context.Background(), noopCreateStore{}, 0, false, "workerCount", false, func(o *importOptions) { o.workerCount = 0 }},
		{"plain/read failed part-way", true, true, context.Background(), noopCreateStore{}, 0, false, "failed part-way", true, nil},
		{"plain/store error", true, false, context.Background(), failingMultiRecordStore{}, 50, false, "error in worker", false, nil},
		{"plain/cancelled", true, false, cancelled, noopCreateStore{}, 0, false, "cancel", false, nil},
	}

	for _, tc := range cases {
		plain := writeCompleteSnapshotFile(t, benchWrappers("failures", 500, tc.largeEvery))
		path, sum := plain, ""

		if tc.truncate {
			data, err := os.ReadFile(plain)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(plain, data[:len(data)-100], 0o600))
		}

		if !tc.plain {
			path, sum = compressedSnapshot(t, plain, 1000)
		}

		if tc.staleSum {
			sum = hex.EncodeToString(make([]byte, sha256.Size))
		}

		for _, batch := range []int{0, 128} {
			t.Run(fmt.Sprintf("%s/batch=%d", tc.name, batch), func(t *testing.T) {
				opts := testImportOptions()
				opts.utxoBatchSize = batch
				opts.expectedSHA256 = sum
				opts.recordsSent = new(atomic.Bool)

				if tc.mutate != nil {
					tc.mutate(&opts)
				}

				err := importUTXOSet(tc.ctx, ulogger.TestLogger{}, tc.store, path, opts)
				require.ErrorContains(t, err, tc.want)

				if !tc.plain {
					require.Equal(t, tc.wipe, opts.recordsSent.Load(), "a compressed import asks for a wipe exactly when it sent a record to the store")
				}

				if tc.wipe {
					require.Equal(t, 1, strings.Count(err.Error(), "wipe the UTXO store"), "the advice once: %v", err)
				} else {
					require.NotContains(t, err.Error(), "wipe the UTXO store")
				}
			})
		}
	}
}

// passGateStore holds every create of one kind (multi-record or not) until release
// is closed, and closes otherDone once every create of the other kind has arrived.
type passGateStore struct {
	utxo.Store
	gateMulti bool
	release   chan struct{}
	otherLeft atomic.Int64
	otherDone chan struct{}
}

func (s *passGateStore) SpendAndCreate(ctx context.Context, tx *bt.Tx, _ uint32, _ ...utxo.CreateOption) (*meta.Data, []*utxo.Spend, error) {
	if (len(tx.Outputs) > 128) == s.gateMulti {
		select {
		case <-s.release:
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}

		return nil, nil, nil
	}

	if s.otherLeft.Add(-1) == 0 {
		close(s.otherDone)
	}

	return nil, nil, nil
}

// Each pass opens the pieces itself, so each must check its own bytes: a pass held while the
// other reads the set to its end must fail its checksum when the last piece changes with every
// count kept. The set is larger than the read-ahead blocks hold, so the held pass has not opened that piece.
func TestImportUTXOSet_EveryPassChecksItsOwnBytes(t *testing.T) {
	for _, gateMulti := range []bool{false, true} {
		t.Run(fmt.Sprintf("held multi-record pass=%t", gateMulti), func(t *testing.T) {
			// The pass that runs free must read the last piece, so the last record is its kind.
			n := 100_001 // index 100,000 is a 200-output tx
			if gateMulti {
				n = 100_000
			}

			wrappers := withDistinctOutputs(benchWrappers("per-pass", n, 50))
			data, err := os.ReadFile(writeCompleteSnapshotFile(t, wrappers))
			require.NoError(t, err)

			sum := sha256.Sum256(data)

			enc, err := zstd.NewWriter(nil)
			require.NoError(t, err)

			defer func() { _ = enc.Close() }()

			// 64 KiB pieces, then the last 500 bytes as the last piece.
			const pieceSize = 64 << 10

			require.Greater(t, len(data), 2*readAheadBlocks*readAheadBlockSize+(2<<20), "the set must hold more than both stages' blocks")

			dir := filepath.Join(t.TempDir(), compressedTestHash+".utxo-set.zst")
			require.NoError(t, os.Mkdir(dir, 0o700))

			tailAt := len(data) - 500
			i := 0

			for off := 0; off < tailAt; off, i = off+pieceSize, i+1 {
				require.NoError(t, os.WriteFile(piecePath(dir, i), enc.EncodeAll(data[off:min(off+pieceSize, tailAt)], nil), 0o600))
			}

			last := piecePath(dir, i)
			require.NoError(t, os.WriteFile(last, enc.EncodeAll(data[tailAt:], nil), 0o600))

			// Change one byte inside the last output script: every length and count stays.
			changed := bytes.Clone(data[tailAt:])
			at := bytes.LastIndex(changed, []byte{0x76, 0xa9, 0x14})
			require.Positive(t, at)
			changed[at+3] ^= 0xff

			store := &passGateStore{gateMulti: gateMulti, release: make(chan struct{}), otherDone: make(chan struct{})}

			for _, w := range wrappers {
				if (len(w.UTXOs) > 128) != gateMulti {
					store.otherLeft.Add(1)
				}
			}

			opts := testImportOptions()
			opts.workerCount, opts.multiRecordWorkerCount, opts.channelSize = 1, 1, 1
			opts.expectedSHA256 = hex.EncodeToString(sum[:])

			done := make(chan error, 1)

			go func() {
				done <- importUTXOSet(context.Background(), ulogger.TestLogger{}, store, dir, opts)
			}()

			select {
			case <-store.otherDone:
			case err := <-done:
				t.Fatalf("import ended before the free pass finished: %v", err)
			case <-time.After(30 * time.Second):
				t.Fatal("the free pass did not finish")
			}

			// The free pass has the last piece open already; the held pass opens it later.
			tmp := last + ".tmp"
			require.NoError(t, os.WriteFile(tmp, enc.EncodeAll(changed, nil), 0o600))
			require.NoError(t, os.Rename(tmp, last))
			close(store.release)

			select {
			case err := <-done:
				require.ErrorContains(t, err, "checksum mismatch")
			case <-time.After(30 * time.Second):
				t.Fatal("the held pass did not finish")
			}
		})
	}
}

// runImportWithin runs the import and fails the test when it has not returned in a minute,
// so a hang names its case. during, when set, runs on the test goroutine while the import runs.
func runImportWithin(t *testing.T, ctx context.Context, store utxo.Store, path string, opts importOptions, during func()) error {
	t.Helper()

	done := make(chan error, 1)

	go func() {
		done <- importUTXOSet(ctx, ulogger.TestLogger{}, store, path, opts)
	}()

	if during != nil {
		during()
	}

	select {
	case err := <-done:
		return err
	case <-time.After(time.Minute):
		t.Fatal("the import did not return")

		return nil
	}
}

// readAheadStages is how many read-ahead goroutines a hashed import runs: two for each pass.
func readAheadStages(batch int) int {
	if batch > 0 {
		return 4
	}

	return 2
}

// With or without a sidecar, these damaged or incomplete piece directories of a set larger
// than the read-ahead blocks still fail the import, and leave no goroutine behind: the zstd
// decoder or the footer counts catch each of them.
func TestImportUTXOSet_DamagedPieces(t *testing.T) {
	set := buildLargeSet(t)

	cases := []struct {
		name    string
		damage  func(t *testing.T, dir string, pieces int)
		wantErr string
	}{
		{"piece cut mid-frame", func(t *testing.T, dir string, pieces int) {
			b, err := os.ReadFile(piecePath(dir, pieces-3))
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(piecePath(dir, pieces-3), b[:len(b)/2], 0o600))
		}, "corrupt stream, did not find end of stream"},
		{"truncated next-frame header", func(t *testing.T, dir string, pieces int) {
			require.NoError(t, os.WriteFile(piecePath(dir, pieces), []byte{0x28, 0xb5, 0x2f, 0xfd}, 0o600))
		}, "compressed UTXO set did not reach a clean decoder EOF"},
		{"last piece missing", func(t *testing.T, dir string, pieces int) {
			require.NoError(t, os.Remove(piecePath(dir, pieces-1)))
		}, "the records ended without a footer after"},
		{"last piece truncated", func(t *testing.T, dir string, pieces int) {
			b, err := os.ReadFile(piecePath(dir, pieces-1))
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(piecePath(dir, pieces-1), b[:len(b)/2], 0o600))
		}, "the records ended without a footer after"},
		{"middle piece missing", func(t *testing.T, dir string, pieces int) {
			require.NoError(t, os.Remove(piecePath(dir, pieces/2)))
		}, "failed to read utxo script"},
		{"byte flipped in a later piece", func(t *testing.T, dir string, pieces int) {
			b, err := os.ReadFile(piecePath(dir, pieces-3))
			require.NoError(t, err)
			b[len(b)/2] ^= 0xff
			require.NoError(t, os.WriteFile(piecePath(dir, pieces-3), b, 0o600))
		}, "bigger than current history"},
		{"checksum of the last frame flipped", func(t *testing.T, dir string, pieces int) {
			b, err := os.ReadFile(piecePath(dir, pieces-1))
			require.NoError(t, err)
			b[len(b)-1] ^= 0xff
			require.NoError(t, os.WriteFile(piecePath(dir, pieces-1), b, 0o600))
		}, "CRC check failed"},
	}

	for _, tc := range cases {
		for _, run := range []struct {
			name   string
			batch  int
			hashed bool
		}{{"one pass with sidecar", 0, true}, {"two passes with sidecar", 128, true}, {"one pass without sidecar", 0, false}} {
			t.Run(tc.name+"/"+run.name, func(t *testing.T) {
				dir := set.write(t)
				tc.damage(t, dir, len(set.pieces))

				opts := testImportOptions()
				opts.utxoBatchSize = run.batch

				if run.hashed {
					opts.expectedSHA256 = set.sum
				}

				err := runImportWithin(t, context.Background(), noopCreateStore{}, dir, opts, nil)
				require.ErrorContains(t, err, "wipe the UTXO store")
				require.ErrorContains(t, err, tc.wantErr)

				// A compressed set has no file offset to seek a footer at.
				require.NotContains(t, err.Error(), "seeking")
				requireNoReadAheadGoroutines(t)
			})
		}
	}
}

// blockUntilCancelStore blocks every create until its context ends.
type blockUntilCancelStore struct {
	utxo.Store
}

func (blockUntilCancelStore) SpendAndCreate(ctx context.Context, _ *bt.Tx, _ uint32, _ ...utxo.CreateOption) (*meta.Data, []*utxo.Spend, error) {
	<-ctx.Done()

	return nil, nil, ctx.Err()
}

// atCreateStore accepts every create, and on the n-th one calls act, whose error it returns.
type atCreateStore struct {
	utxo.Store
	n     int64
	act   func() error
	calls atomic.Int64
}

func (s *atCreateStore) SpendAndCreate(_ context.Context, _ *bt.Tx, _ uint32, _ ...utxo.CreateOption) (*meta.Data, []*utxo.Spend, error) {
	if s.calls.Add(1) == s.n {
		return nil, nil, s.act()
	}

	return nil, nil, nil
}

// Every way an import of a set larger than the read-ahead blocks can stop, in one pass and
// in two: each stops with its own error and leaves no read-ahead goroutine, even when the
// workers are blocked so that every block is full, or the reader is part-way through.
func TestImportUTXOSet_StopsLeaveNoGoroutine(t *testing.T) {
	set := buildLargeSet(t)

	cases := []struct {
		name     string
		wrongSum bool
		wantErr  string
		wantIs   error
	}{
		{name: "wrong checksum in the sidecar", wrongSum: true, wantErr: "the uncompressed stream hashes to " + set.sum},
		{name: "cancel while the workers are blocked and every block is full", wantErr: "error in worker", wantIs: context.Canceled},
		{name: "cancel while reading", wantErr: "error in worker", wantIs: context.Canceled},
		{name: "store error in a worker", wantErr: "simulated store failure"},
	}

	for _, tc := range cases {
		for _, batch := range []int{0, 128} {
			t.Run(fmt.Sprintf("%s/batch=%d", tc.name, batch), func(t *testing.T) {
				requireNoReadAheadGoroutines(t)

				dir := set.write(t)
				ctx, cancel := context.WithCancel(context.Background())

				defer cancel()

				opts := testImportOptions()
				opts.utxoBatchSize = batch
				opts.expectedSHA256 = set.sum

				if tc.wrongSum {
					opts.expectedSHA256 = hex.EncodeToString(make([]byte, sha256.Size))
				}

				var (
					store  utxo.Store = noopCreateStore{}
					during func()
				)

				switch tc.name {
				case "cancel while the workers are blocked and every block is full":
					// One worker and one slot a pass: the reader stops at its third record to send.
					opts.workerCount, opts.multiRecordWorkerCount, opts.channelSize = 1, 1, 1
					store = blockUntilCancelStore{}
					during = func() {
						requireReadAheadsFull(t, readAheadStages(batch))
						cancel()
					}
				case "cancel while reading":
					store = &atCreateStore{n: 5000, act: func() error { cancel(); return nil }}
				case "store error in a worker":
					store = &atCreateStore{n: 50_000, act: func() error { return errors.NewStorageError("simulated store failure") }}
				}

				err := runImportWithin(t, ctx, store, dir, opts, during)
				require.ErrorContains(t, err, "wipe the UTXO store")
				require.ErrorContains(t, err, tc.wantErr)

				if tc.wantIs != nil {
					require.ErrorIs(t, err, tc.wantIs)
				}

				requireNoReadAheadGoroutines(t)
			})
		}
	}
}

// A seed stopped by a missing piece or truncated trailing frame is not marked complete. A
// plain re-run refuses until the store is wiped and -force is used; that run stores
// every output intact. Runs that do not import still check the checksum.
func TestProcessUTXOs_CompressedInput_InterruptedSeedReRuns(t *testing.T) {
	for _, tc := range []struct {
		name      string
		pieceSize int
		tail      []byte
		wantErr   string
	}{
		{"missing last piece", 2048, nil, "truncated"},
		{"file with truncated next-frame magic", 0, []byte{0x28}, "unexpected EOF"},
		{"pieces with truncated next-frame header", 2048, []byte{0x28, 0xb5, 0x2f, 0xfd}, "unexpected EOF"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			tSettings := forceSeederSettings(t)
			pointUtxoStoreAt(t, tSettings, "compressed_rerun")
			blockStore := openTestBlockStore(t, tSettings)
			blockchainStore := newTestBlockchainStore(t)

			// Multi-record txs give both passes records to send before the damage, so the
			// failure always comes after records reached the store.
			wrappers := withDistinctOutputs(benchWrappers("rerun", 300, 50))

			dir, sum := compressedSnapshot(t, writeCompleteSnapshotFile(t, wrappers), tc.pieceSize)

			pieces, err := utxoSetPieces(dir)
			require.NoError(t, err)

			last := pieces[len(pieces)-1]
			lastBytes, err := os.ReadFile(last)
			require.NoError(t, err)
			if tc.tail == nil {
				require.NoError(t, os.Remove(last))
			} else {
				require.NoError(t, os.WriteFile(last, append(bytes.Clone(lastBytes), tc.tail...), 0o600))
			}

			_, err = processUTXOs(ctx, ulogger.TestLogger{}, tSettings, blockchainStore, dir, "", false, false, sum)
			require.ErrorContains(t, err, tc.wantErr)
			if tc.tail != nil {
				require.ErrorIs(t, err, io.ErrUnexpectedEOF)
			}
			require.ErrorContains(t, err, "wipe the UTXO store")

			datExists := func(name string) bool {
				exists, err := blockStore.Exists(ctx, nil, fileformat.FileTypeDat, bloboptions.WithFilename(name), bloboptions.WithNoHashPrefix())
				require.NoError(t, err)

				return exists
			}

			require.False(t, datExists("lastProcessed"), "an interrupted seed must not be marked complete")
			require.True(t, datExists(incompleteImportFilename))

			require.NoError(t, os.WriteFile(last, lastBytes, 0o600))

			_, err = processUTXOs(ctx, ulogger.TestLogger{}, tSettings, blockchainStore, dir, "", false, false, sum)
			require.ErrorContains(t, err, "wipe the UTXO store, then re-run with -force")

			pointUtxoStoreAt(t, tSettings, "compressed_rerun_wiped")

			tip, err := processUTXOs(ctx, ulogger.TestLogger{}, tSettings, blockchainStore, dir, "", true, false, sum)
			require.NoError(t, err)
			require.Equal(t, uint32(200), tip.height)
			require.Equal(t, "200", readMarker(t, ctx, blockStore))
			require.False(t, datExists(incompleteImportFilename), "a finished import clears the record")

			requireStoredOutputs(ctx, t, openNamedUtxoStore(ctx, t, tSettings, "compressed_rerun_wiped"), wrappers)

			stale := hex.EncodeToString(make([]byte, sha256.Size))

			// -recover-checkpoint takes the tip from the set, so it checks the set first.
			_, err = processUTXOs(ctx, ulogger.TestLogger{}, tSettings, blockchainStore, dir, "", false, true, stale)
			require.ErrorContains(t, err, "checksum mismatch")

			tip, err = processUTXOs(ctx, ulogger.TestLogger{}, tSettings, blockchainStore, dir, "", false, true, sum)
			require.NoError(t, err)
			require.Equal(t, uint32(200), tip.height)

			// With the checkpoint written, a plain re-run skips the import but still checks the set.
			require.NoError(t, blockchainStore.SetState(ctx, blockassembly.StateKey, []byte("checkpoint")))

			_, err = processUTXOs(ctx, ulogger.TestLogger{}, tSettings, blockchainStore, dir, "", false, false, stale)
			require.ErrorContains(t, err, "checksum mismatch")

			tip, err = processUTXOs(ctx, ulogger.TestLogger{}, tSettings, blockchainStore, dir, "", false, false, sum)
			require.NoError(t, err)
			require.Nil(t, tip, "a skipped import writes no checkpoint")
		})
	}
}

// Each pass checks that the set still has the tip the seed will record, so a set
// replaced after the tip was read fails rather than seeding one tip under another.
func TestImportUTXOSet_TipChangedUnderTheSeed(t *testing.T) {
	path, sum := compressedSnapshot(t, writeCompleteSnapshotFile(t, benchWrappers("tip-changed", 50, 0)), 1000)

	for _, batch := range []int{0, 128} {
		opts := testImportOptions()
		opts.utxoBatchSize = batch
		opts.expectedSHA256 = sum
		opts.tip = &utxoSetTip{height: 200} // the set's real tip hash starts with 0xcc

		err := importUTXOSet(context.Background(), ulogger.TestLogger{}, noopCreateStore{}, path, opts)
		require.ErrorContains(t, err, "changed while the seed was reading it")

		opts.tip.hash[0] = 0xcc
		opts.tip.height = 201

		err = importUTXOSet(context.Background(), ulogger.TestLogger{}, noopCreateStore{}, path, opts)
		require.ErrorContains(t, err, "changed while the seed was reading it", "the same hash at another height")

		opts.tip.height = 200
		require.NoError(t, importUTXOSet(context.Background(), ulogger.TestLogger{}, noopCreateStore{}, path, opts))
	}
}

// A failure after a verified compressed import, here the final filesystem sync, must not
// leave the incomplete-import record, which would make a plain re-run demand a wipe.
func TestProcessUTXOs_CompressedInput_SyncFailureLeavesNoRecord(t *testing.T) {
	ctx := context.Background()
	tSettings := forceSeederSettings(t)

	u, err := url.Parse("sqlite:///compressed_sync?externalStore=file://" + t.TempDir())
	require.NoError(t, err)

	tSettings.UtxoStore.UtxoStore = u
	blockStore := openTestBlockStore(t, tSettings)

	dir, sum := compressedSnapshot(t, writeCompleteSnapshotFile(t, benchWrappers("sync", 50, 0)), 1024)

	defer func(f func(string) error) { syncExternalStore = f }(syncExternalStore)

	calls := 0
	syncExternalStore = func(string) error {
		calls++
		if calls == 2 { // the probe passes, the final sync fails
			return errors.NewStorageError("injected sync failure")
		}

		return nil
	}

	_, err = processUTXOs(ctx, ulogger.TestLogger{}, tSettings, newTestBlockchainStore(t), dir, "", false, false, sum)
	require.ErrorContains(t, err, "injected sync failure")
	require.Equal(t, 2, calls)

	exists, err := blockStore.Exists(ctx, nil, fileformat.FileTypeDat, bloboptions.WithFilename(incompleteImportFilename), bloboptions.WithNoHashPrefix())
	require.NoError(t, err)
	require.False(t, exists)

	tip, err := processUTXOs(ctx, ulogger.TestLogger{}, tSettings, newTestBlockchainStore(t), dir, "", false, false, sum)
	require.NoError(t, err, "a plain re-run imports the verified set again")
	require.Equal(t, uint32(200), tip.height)

	// Over an existing checkpoint, the same failure in a forced re-seed leaves a plain
	// re-run refused and pointing at -force, as before compressed input existed.
	chain := newTestBlockchainStore(t)
	require.NoError(t, chain.SetState(ctx, blockassembly.StateKey, []byte("checkpoint")))

	calls = 0
	_, err = processUTXOs(ctx, ulogger.TestLogger{}, tSettings, chain, dir, "", true, false, sum)
	require.ErrorContains(t, err, "injected sync failure")

	_, err = processUTXOs(ctx, ulogger.TestLogger{}, tSettings, chain, dir, "", false, false, sum)
	require.ErrorContains(t, err, "-force")
	require.NotContains(t, err.Error(), "wipe the UTXO store, then re-run with -force", "a verified set needs no wipe")
}

// The incomplete-import record goes when the failed import sent nothing to the store, so a
// plain re-run need not wipe a store that was never written. It stays when a record was
// sent, or when an earlier failed import had already left it.
func TestProcessUTXOs_CompressedInput_FailureBeforeAnyRecordClearsTheRecord(t *testing.T) {
	ctx := context.Background()
	tSettings := forceSeederSettings(t)
	pointUtxoStoreAt(t, tSettings, "compressed_early_failure")
	blockStore := openTestBlockStore(t, tSettings)
	chain := newTestBlockchainStore(t)

	dir, sum := compressedSnapshot(t, writeCompleteSnapshotFile(t, benchWrappers("early", 50, 0)), 1024)

	recordExists := func() bool {
		exists, err := blockStore.Exists(ctx, nil, fileformat.FileTypeDat, bloboptions.WithFilename(incompleteImportFilename), bloboptions.WithNoHashPrefix())
		require.NoError(t, err)

		return exists
	}

	defer func(f func(context.Context, ulogger.Logger, utxo.Store, string, importOptions) error) {
		runUTXOImport = f
	}(runUTXOImport)

	var cancelRun context.CancelFunc

	failImport := func(stored bool) {
		runUTXOImport = func(_ context.Context, _ ulogger.Logger, _ utxo.Store, _ string, opts importOptions) error {
			require.True(t, recordExists(), "the record is written before the import starts")

			if stored {
				opts.recordsSent.Store(true)
			}

			if cancelRun != nil {
				cancelRun()
			}

			return errors.NewProcessingError("injected import failure")
		}
	}

	failImport(false)
	_, err := processUTXOs(ctx, ulogger.TestLogger{}, tSettings, chain, dir, "", false, false, sum)
	require.ErrorContains(t, err, "injected import failure")
	require.False(t, recordExists(), "nothing was stored, so nothing needs a wipe")

	// The same when the operator cancels the seed before any record was sent.
	runCtx, cancel := context.WithCancel(ctx)
	cancelRun = cancel
	_, err = processUTXOs(runCtx, ulogger.TestLogger{}, tSettings, chain, dir, "", false, false, sum)
	require.ErrorContains(t, err, "injected import failure")
	require.False(t, recordExists(), "a cancelled seed that sent nothing needs no wipe")

	cancelRun = nil

	failImport(true)
	_, err = processUTXOs(ctx, ulogger.TestLogger{}, tSettings, chain, dir, "", false, false, sum)
	require.ErrorContains(t, err, "injected import failure")
	require.True(t, recordExists(), "a stored record may come from a damaged piece")

	// A forced re-run that stores nothing keeps the earlier import's record.
	failImport(false)
	_, err = processUTXOs(ctx, ulogger.TestLogger{}, tSettings, chain, dir, "", true, false, sum)
	require.ErrorContains(t, err, "injected import failure")
	require.True(t, recordExists(), "the earlier import's records are still in the store")

	runUTXOImport = importUTXOSet
	_, err = processUTXOs(ctx, ulogger.TestLogger{}, tSettings, chain, dir, "", false, false, sum)
	require.ErrorContains(t, err, "wipe the UTXO store, then re-run with -force")
}

// A headers-only run imports the headers and never reads the UTXO set, so having
// both forms of the set in the directory is no reason to refuse.
func TestSeeder_SkipUTXOs_DoesNotLookForTheUTXOSet(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	tSettings := forceSeederSettings(t)
	chainURL, err := url.Parse("sqlite:///headers_only")
	require.NoError(t, err)

	tSettings.BlockChain.StoreURL = chainURL

	// The blockchain store's Close does not wait for its startup rebuild, which can still
	// write a SQLite file, so this folder is removed without failing on a late file.
	tSettings.DataFolder, err = os.MkdirTemp("", "seeder-headers-only-")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(tSettings.DataFolder) })

	genesis, err := newTestBlockchainStore(t).GetBlockByID(ctx, 0)
	require.NoError(t, err)

	genesisRecord, err := blockToIndexBytes(t, genesis, genesis.Header.Hash())
	require.NoError(t, err)

	coinbase := makeCoinbaseTx(t, 1, 1)
	block1 := &model.Block{
		Header: &model.BlockHeader{
			Version:        1,
			Timestamp:      1700000001,
			Nonce:          1,
			HashPrevBlock:  genesis.Header.Hash(),
			HashMerkleRoot: coinbase.TxIDChainHash(),
			Bits:           genesis.Header.Bits,
		},
		CoinbaseTx:       coinbase,
		TransactionCount: 1,
		Height:           1,
	}

	block1Record, err := blockToIndexBytes(t, block1, block1.Header.Hash())
	require.NoError(t, err)

	headers, err := os.ReadFile(writeUtxoHeadersFile(t, 1, genesisRecord, block1Record))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, compressedTestHash+".utxo-headers"), headers, 0o600))

	for _, name := range []string{compressedTestHash + ".utxo-set", compressedTestHash + ".utxo-set.zst"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), nil, 0o600))
	}

	require.NoError(t, Seeder(ulogger.TestLogger{}, tSettings, dir, compressedTestHash, false /* skipHeaders */, true /* skipUTXOs */, false /* force */, false /* recoverCheckpoint */, false /* skipChecksum */))

	chain, err := blockchain.NewStore(ulogger.TestLogger{}, chainURL, tSettings)
	require.NoError(t, err)

	t.Cleanup(func() { _ = chain.Close(ctx) })

	stored, err := chain.GetBlockByID(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, block1.Header.Hash().String(), stored.Header.Hash().String())
}

// Through Seeder: a compressed set's sidecar is checked in the import pass, so
// a stale one fails the seed without marking it complete, and a malformed one
// fails before the import starts.
func TestSeeder_CompressedInput_Checksum(t *testing.T) {
	cases := []struct {
		name    string
		sidecar func(plainPath string) string
		wantErr []string
	}{
		{"stale sidecar", func(p string) string {
			sum := sha256.Sum256([]byte("another snapshot"))
			return hex.EncodeToString(sum[:]) + "  " + filepath.Base(p) + "\n"
		}, []string{"checksum mismatch", "wipe the UTXO store"}},
		{"malformed sidecar", func(string) string { return "not-a-digest\n" }, []string{"malformed"}},
		{"sidecar for another file", func(string) string {
			return hex.EncodeToString(make([]byte, sha256.Size)) + "  other.utxo-set\n"
		}, []string{"belongs to"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tSettings := forceSeederSettings(t)
			blockStore := openTestBlockStore(t, tSettings)

			dir, _ := compressedSnapshot(t, writeCompleteSnapshotFile(t, benchWrappers("seeder", 50, 25)), 1024)
			plainPath := filepath.Join(filepath.Dir(dir), compressedTestHash+".utxo-set")
			require.NoError(t, os.WriteFile(plainPath+checksumSidecarExtension, []byte(tc.sidecar(plainPath)), 0o600))

			err := Seeder(ulogger.TestLogger{}, tSettings, filepath.Dir(dir), compressedTestHash, true /* skipHeaders */, false /* skipUTXOs */, false /* force */, false /* recoverCheckpoint */, false /* skipChecksum */)
			for _, want := range tc.wantErr {
				require.ErrorContains(t, err, want)
			}

			exists, err := blockStore.Exists(context.Background(), nil, fileformat.FileTypeDat, bloboptions.WithFilename("lastProcessed"), bloboptions.WithNoHashPrefix())
			require.NoError(t, err)
			require.False(t, exists)
		})
	}

	t.Run("shadow retry after changed coinbase flag", func(t *testing.T) {
		f := newSeedFixture(t, settings.LaneMigrationShadow, 8, fixtureHeights)
		f.records = f.records[:2]
		f.records[0].Coinbase = false
		f.records[1].Coinbase = true
		f.writeSet()

		plain := f.utxoFile()
		good, err := os.ReadFile(plain)
		require.NoError(t, err)
		sum := sha256.Sum256(good)
		require.NoError(t, os.WriteFile(plain+checksumSidecarExtension, []byte(hex.EncodeToString(sum[:])+"  "+filepath.Base(plain)+"\n"), 0o600))

		f.records[1].Coinbase = false
		f.writeSet()
		f.compress(128)
		require.Greater(t, len(mustPieces(t, f.utxoFile())), 1)

		// The refusal is the side-by-side count's own, whose hash reads the set beside it.
		_, taken, parErr := countSeedLayoutParallel(context.Background(), ulogger.TestLogger{}, f.utxoFile(), hex.EncodeToString(sum[:]))
		require.True(t, taken, "%v", parErr)
		require.ErrorContains(t, parErr, "checksum mismatch")

		seed := func(force bool) error {
			return Seeder(ulogger.TestLogger{}, f.settings, f.dir, f.name, false, false, force, false, false)
		}
		require.ErrorContains(t, seed(false), "checksum mismatch")
		_, granted, err := readSeederGrant(context.Background(), f.blockchainStore(), f.tip)
		require.NoError(t, err)
		require.False(t, granted, "a damaged set must not save a grant")

		f.records[1].Coinbase = true
		require.NoError(t, os.RemoveAll(f.utxoFile()))
		f.compressed = false
		require.NoError(t, os.WriteFile(plain, good, 0o600))
		f.compress(128)
		require.NoError(t, seed(true), "the corrected set reuses the blockchain database")
	})

	// With no sidecar only the decoder's end shows this damage, so the count refuses it before the
	// seed takes a grant.
	t.Run("shadow set with a truncated next-frame header", func(t *testing.T) {
		f := newSeedFixture(t, settings.LaneMigrationShadow, 8, fixtureHeights)
		f.compress(1024)

		pieces, err := utxoSetPieces(f.utxoFile())
		require.NoError(t, err)
		last := pieces[len(pieces)-1]
		data, err := os.ReadFile(last)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(last, append(data, 0x28, 0xb5, 0x2f, 0xfd), 0o600))

		require.ErrorContains(t, f.seed(false), "clean decoder EOF")
		_, granted, err := readSeederGrant(context.Background(), f.blockchainStore(), f.tip)
		require.NoError(t, err)
		require.False(t, granted, "a damaged set must not save a grant")
	})
}

// withDistinctOutputs gives every output its own value and script, so a misread
// byte changes what the store receives.
func withDistinctOutputs(wrappers []*utxopersister.UTXOWrapper) []*utxopersister.UTXOWrapper {
	for i, w := range wrappers {
		for j, u := range w.UTXOs {
			u.Value = uint64(1000 + i*1000 + j) //nolint:gosec // small test values
			u.Script = append(bytes.Clone(u.Script), byte(i), byte(i>>8), byte(j))
		}
	}

	return wrappers
}

// openNamedUtxoStore opens the named sqlite UTXO store (see pointUtxoStoreAt).
func openNamedUtxoStore(ctx context.Context, t *testing.T, tSettings *settings.Settings, name string) utxo.Store {
	t.Helper()

	u, err := url.Parse("sqlite:///" + name)
	require.NoError(t, err)

	store, err := utxosql.New(ctx, ulogger.TestLogger{}, tSettings, u)
	require.NoError(t, err)

	return store
}

// requireStoredOutputs checks every wrapper's outputs in store, each with its value
// and script, and unspent.
func requireStoredOutputs(ctx context.Context, t *testing.T, store utxo.Store, wrappers []*utxopersister.UTXOWrapper) {
	t.Helper()

	for _, w := range wrappers {
		got, err := store.Get(ctx, &w.TxID)
		require.NoError(t, err)
		require.NotNil(t, got.Tx)

		for _, want := range w.UTXOs {
			out := got.Tx.Outputs[want.Index]
			require.NotNil(t, out, "tx %s output %d", w.TxID, want.Index)
			require.Equal(t, want.Value, out.Satoshis, "tx %s output %d", w.TxID, want.Index)
			require.Equal(t, want.Script, []byte(*out.LockingScript), "tx %s output %d", w.TxID, want.Index)

			spend, err := store.GetSpend(ctx, &utxo.Spend{TxID: &w.TxID, Vout: want.Index})
			require.NoError(t, err)
			require.Equal(t, int(utxo.Status_OK), spend.Status, "tx %s output %d must be unspent", w.TxID, want.Index)
			require.Nil(t, spend.SpendingData, "tx %s output %d", w.TxID, want.Index)
		}
	}
}

// Reading the tip must decompress only the start of the set: pieces after
// the first are garbage here and must never be reached.
func TestReadUTXOSetTip_CompressedReadsOnlyTheStart(t *testing.T) {
	plain := writeCompleteSnapshotFile(t, benchWrappers("tip", 3000, 0))

	for _, pieceSize := range []int{0, 64 << 10} {
		path, _ := compressedSnapshot(t, plain, pieceSize)

		if pieceSize > 0 {
			pieces, err := utxoSetPieces(path)
			require.NoError(t, err)
			require.Greater(t, len(pieces), 1)

			for _, p := range pieces[1:] {
				require.NoError(t, os.WriteFile(p, []byte("not zstd"), 0o600))
			}
		}

		tip, err := readUTXOSetTip(path)
		require.NoError(t, err)
		require.Equal(t, uint32(200), tip.height)
		require.Equal(t, byte(0xcc), tip.hash[0])
	}
}

// The decoder takes a frame whose window is at most 512 MiB and refuses a larger one,
// so a set compressed with a bigger window fails rather than using that memory.
func TestReadUTXOSetTip_ZstdWindowLimit(t *testing.T) {
	data, err := os.ReadFile(writeCompleteSnapshotFile(t, benchWrappers("window", 10, 0)))
	require.NoError(t, err)

	// One zstd frame, no checksum, declaring the window, then data as one raw last block.
	frameWithWindow := func(descriptor byte) []byte {
		frame := []byte{0x28, 0xb5, 0x2f, 0xfd, 0x00, descriptor}
		block := uint32(len(data))<<3 | 1 //nolint:gosec // a few KiB
		frame = append(frame, byte(block), byte(block>>8), byte(block>>16))

		return append(frame, data...)
	}

	dir := t.TempDir()

	for _, tc := range []struct {
		name       string
		descriptor byte // window log 10 + descriptor>>3
		accepted   bool
	}{
		{"512 MiB window", 0x98, true},
		{"1 GiB window", 0xa0, false},
	} {
		path := filepath.Join(dir, fmt.Sprintf("%x.utxo-set.zst", tc.descriptor))
		require.NoError(t, os.WriteFile(path, frameWithWindow(tc.descriptor), 0o600))

		tip, err := readUTXOSetTip(path)
		if !tc.accepted {
			require.ErrorContains(t, err, "window", tc.name)
			continue
		}

		require.NoError(t, err, tc.name)
		require.Equal(t, uint32(200), tip.height, tc.name)
	}
}

// At shadow the header pass finishes first, on any engine, so a header file that fails stops the seed
// before it takes a grant or imports.
func TestSeederStopsOnAHeaderFailureBeforeItsLanes(t *testing.T) {
	for _, engine := range []string{"sqlite", "postgres"} {
		t.Run(engine, func(t *testing.T) {
			f := newSeedFixture(t, settings.LaneMigrationShadow, 8, fixtureHeights)

			if engine == "postgres" {
				dsn, teardown, err := tpostgres.SetupTestPostgresContainer()
				test.SkipIfContainerUnavailable(t, err)
				require.NoError(t, err)
				t.Cleanup(func() { _ = teardown() })

				f.settings.BlockChain.StoreURL = mustURL(t, dsn)
			}

			headers := filepath.Join(f.dir, f.name+".utxo-headers")
			data, err := os.ReadFile(headers)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(headers, data[:len(data)-10], 0o600))

			require.ErrorContains(t, f.seed(false), "failed to process headers")

			_, ok, err := readSeederGrant(context.Background(), f.blockchainStore(), f.tip)
			require.NoError(t, err)
			require.False(t, ok)

			for _, w := range f.records {
				require.False(t, utxoStoreHasRecord(t, f, &w.TxID), "no record is imported")
			}
		})
	}
}

// At shadow on Postgres the header pass also finishes before the UTXO pass starts: the UTXO pass
// reads the block IDs the header pass stores. The first block's store waits for the UTXO pass to
// clear a done record, which never comes when the header pass runs alone.
func TestSeederStoresHeadersBeforeTheUTXOPassOnPostgres(t *testing.T) {
	f := newSeedFixture(t, settings.LaneMigrationShadow, 8, fixtureHeights)

	dsn, teardown, err := tpostgres.SetupTestPostgresContainer()
	test.SkipIfContainerUnavailable(t, err)
	require.NoError(t, err)
	t.Cleanup(func() { _ = teardown() })

	f.settings.BlockChain.StoreURL = mustURL(t, dsn)

	var order *headerOrderStore

	openBlockchainStore = func(logger ulogger.Logger, s *settings.Settings) (blockchain.Store, error) {
		store, err := newBlockchainStore(logger, s)
		order = &headerOrderStore{Store: store, tip: f.tip, cleared: make(chan struct{})}

		return order, err
	}
	t.Cleanup(func() { openBlockchainStore = newBlockchainStore })

	require.NoError(t, f.seed(false))
	openBlockchainStore = newBlockchainStore
	require.False(t, order.overlap.Load(), "the UTXO pass cleared its records while the header pass stored blocks")
	f.requireStamped(f.recordedGrant())
}

// A seed whose rows cannot be written leaves no BlockAssembler checkpoint, so a plain re-run does
// not take the seed as done. Here block 2 already holds a different row.
func TestSeederWritesNoCheckpointWhenItsRowsFail(t *testing.T) {
	f := newSeedFixture(t, settings.LaneMigrationShadow, 8, fixtureHeights)
	ctx := context.Background()

	bc, err := blockchain.NewStore(ulogger.TestLogger{}, f.settings.BlockChain.StoreURL, f.settings)
	require.NoError(t, err)
	require.NoError(t, processHeaders(ctx, ulogger.TestLogger{}, bc, filepath.Join(f.dir, f.name+".utxo-headers")))

	_, metas, err := bc.GetBlockHeadersByHeight(ctx, 2, 2)
	require.NoError(t, err)
	// The store's startup work on SQLite can hold the database for a moment.
	require.Eventually(t, func() bool {
		return bc.InsertLaneMapRows(ctx, metas[0].ID, []lane.MapRow{{Lane: 200, First: 1, Last: 1, Tag: lane.RowTagRange}}) == nil
	}, 10*time.Second, 50*time.Millisecond)
	require.NoError(t, bc.Close(ctx))

	require.ErrorContains(t, f.seed(false), "seeded lane rows")

	exists, err := blockAssemblerStateExists(ctx, f.blockchainStore())
	require.NoError(t, err)
	require.False(t, exists, "no checkpoint without the rows")

	// The import record alone, with no rows-done record, is a seed an import at off must clear.
	held, err := holdsSeedRecords(ctx, f.blockchainStore(), f.utxoFile())
	require.NoError(t, err)
	require.True(t, held)
}

// requireNoHeaderStored checks that a refused run stored no block above genesis.
func requireNoHeaderStored(t *testing.T, f *seedFixture) {
	t.Helper()

	_, metas, err := f.blockchainStore().GetBlockHeadersByHeight(context.Background(), 0, f.tipH)
	require.NoError(t, err)
	require.Len(t, metas, 1, "no header was stored above genesis")
}

// requireNothingSeeded checks that a refused run stored no block above genesis and none of the
// snapshot's records.
func requireNothingSeeded(t *testing.T, f *seedFixture) {
	t.Helper()

	requireNoHeaderStored(t, f)

	for _, w := range f.records {
		require.False(t, utxoStoreHasRecord(t, f, &w.TxID), "no record of the snapshot was imported")
	}
}

// setBlockStoreRecord writes a record into the block store as the import does.
func setBlockStoreRecord(t *testing.T, f *seedFixture, name, content string) {
	t.Helper()

	err := openTestBlockStore(t, f.settings).Set(context.Background(), nil, fileformat.FileTypeDat, []byte(content), bloboptions.WithFilename(name), bloboptions.WithNoHashPrefix())
	require.NoError(t, err)
}

// wipeSeedStores gives the fixture an empty UTXO store and an empty blockchain database, and an
// empty block store too when blockStore is set.
func wipeSeedStores(t *testing.T, f *seedFixture, blockStore bool) {
	t.Helper()

	dbs := t.TempDir()
	f.settings.BlockChain.StoreURL = mustURL(t, "sqlite:///"+filepath.Join(dbs, "blockchain"))
	f.settings.UtxoStore.UtxoStore = mustURL(t, "sqlite:///"+filepath.Join(dbs, "utxo"))

	if blockStore {
		f.settings.Block.BlockStore = mustURL(t, "file://"+t.TempDir())
	}
}

// A plain run over a store that shows an earlier import, or with a block store setting it cannot
// read, is refused before the header pass starts, so the operator does not wait for the headers.
func TestSeederRefusesAnEarlierImportBeforeTheHeaderPass(t *testing.T) {
	cases := []struct {
		name  string
		setup func(t *testing.T, f *seedFixture)
		want  string
	}{
		{
			name: "lastProcessed.dat without a checkpoint",
			setup: func(t *testing.T, f *seedFixture) {
				setBlockStoreRecord(t, f, "lastProcessed", "8")
			},
			want: "lastProcessed.dat exists but no BlockAssembler checkpoint",
		},
		{
			name: "incomplete import record",
			setup: func(t *testing.T, f *seedFixture) {
				setBlockStoreRecord(t, f, incompleteImportFilename, f.utxoFile()+"\n")
			},
			want: "stopped before the whole set was read and checked",
		},
		{
			name: "checkpoint without lastProcessed.dat",
			setup: func(t *testing.T, f *seedFixture) {
				bc := f.blockchainStore()

				genesis, err := bc.GetBlockByID(context.Background(), 0)
				require.NoError(t, err)
				require.NoError(t, bc.SetState(context.Background(), blockassembly.StateKey, blockassembly.EncodeState(genesis.Header, 0)))
			},
			want: "BlockAssembler state already exists",
		},
		{
			name: "hashPrefix that is not a number",
			setup: func(t *testing.T, f *seedFixture) {
				f.settings.Block.BlockStore = mustURL(t, f.settings.Block.BlockStore.String()+"?hashPrefix=notANumberAbc")
			},
			want: "hashPrefix is not a number",
		},
	}

	for _, migration := range []settings.LaneMigration{settings.LaneMigrationOff, settings.LaneMigrationShadow} {
		for _, c := range cases {
			t.Run(string(migration)+"/"+c.name, func(t *testing.T) {
				f := newSeedFixture(t, migration, 8, fixtureHeights)
				c.setup(t, f)

				err := f.seed(false)
				require.ErrorContains(t, err, c.want)
				require.NotContains(t, err.Error(), "notANumberAbc", "no part of the block store URL is quoted")
				requireNothingSeeded(t, f)
			})
		}
	}
}

// setSeederConfig sets a seeder setting for one test and puts back what it replaced.
func setSeederConfig(t *testing.T, key, value string) {
	t.Helper()

	old := gocore.Config().Set(key, value)

	t.Cleanup(func() {
		if old == "" {
			gocore.Config().Unset(key)
		} else {
			gocore.Config().Set(key, old)
		}
	})
}

// blockStoreSeedRecords reads the block-store records a seed writes and clears, by name, "" for one
// that is absent.
func blockStoreSeedRecords(t *testing.T, f *seedFixture) map[string]string {
	t.Helper()

	blockStore := openTestBlockStore(t, f.settings)
	records := map[string]string{}

	for _, name := range []string{"lastProcessed", importedTipFilename, incompleteImportFilename} {
		content, err := blockStore.Get(context.Background(), nil, fileformat.FileTypeDat, bloboptions.WithFilename(name), bloboptions.WithNoHashPrefix())
		if err != nil {
			require.ErrorIs(t, err, errors.ErrNotFound)
		}

		records[name] = string(content)
	}

	return records
}

// seedWorkerCounts takes the multi-record default from the external store's concurrency, 1,024 when
// that is not positive, and either count from its setting.
func TestSeedWorkerCounts(t *testing.T) {
	workers, multi := seedWorkerCounts(256)
	require.Equal(t, []int{16384, 256}, []int{workers, multi})

	workers, multi = seedWorkerCounts(0)
	require.Equal(t, []int{16384, 1024}, []int{workers, multi})

	setSeederConfig(t, "workerCount", "7")
	setSeederConfig(t, "multiRecordWorkerCount", "9")

	workers, multi = seedWorkerCounts(256)
	require.Equal(t, []int{7, 9}, []int{workers, multi})
}

// runBounded reports timedOut when the call returns an error and its context's Err is
// context.DeadlineExceeded, whatever the error says, and not otherwise.
func TestRunBounded(t *testing.T) {
	saved := seederDBTimeout
	seederDBTimeout = 50 * time.Millisecond

	t.Cleanup(func() { seederDBTimeout = saved })

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	cases := []struct {
		name         string
		ctx          context.Context
		fn           func(ctx context.Context) error
		wantTimedOut bool
		wantErr      bool
	}{
		{"a call that finishes", context.Background(), func(context.Context) error { return nil }, false, false},
		{"a call that fails", context.Background(), func(context.Context) error { return errors.NewStorageError("failed") }, false, true},
		{"a call that runs out of time", context.Background(), func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }, true, true},
		{"a call that fails on its own after the time limit", context.Background(), func(ctx context.Context) error { <-ctx.Done(); return errors.NewStorageError("failed") }, true, true},
		{"a call that finishes after the time limit", context.Background(), func(ctx context.Context) error { <-ctx.Done(); return nil }, false, false},
		{"a call its caller cancelled", cancelled, func(ctx context.Context) error { return ctx.Err() }, false, true},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			timedOut, err := runBounded(c.ctx, c.fn)
			require.Equal(t, c.wantTimedOut, timedOut)
			require.Equal(t, c.wantErr, err != nil)
		})
	}
}

// At a step that stamps lane positions, a setting the UTXO pass would refuse is refused before the
// header pass, on fresh stores and over an earlier seed (-force, new blockchain database): no header
// is stored, and the block store's and the UTXO store's records are as they were.
func TestSeederRefusesAnUnusableSeedBeforeTheHeaderPass(t *testing.T) {
	const canary = "canary-store-name"

	cases := []struct {
		name  string
		setup func(t *testing.T, f *seedFixture)
		want  string
	}{
		{
			name: "a store lanes does not run on",
			setup: func(t *testing.T, f *seedFixture) {
				f.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
			},
			want: "utxostore_laneMigration=lanes runs on the Aerospike",
		},
		{
			name: "create-first order at lanes",
			setup: func(t *testing.T, f *seedFixture) {
				f.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
				f.settings.UtxoStore.UseCreateFirstOrder = true
				f.settings.UtxoStore.UtxoStore = mustURL(t, "aerospike://"+canary+":3000/test/utxo")
			},
			want: "utxostore_useCreateFirstOrder",
		},
		{
			name: "a store that cannot be reached",
			setup: func(t *testing.T, f *seedFixture) {
				// Nothing listens on port 1.
				f.settings.UtxoStore.UtxoStore = mustURL(t, "postgres://user:"+canary+"@127.0.0.1:1/utxo?sslmode=disable")
			},
			want: "failed to create utxostore",
		},
		{
			name: "skipStore",
			setup: func(t *testing.T, f *seedFixture) {
				setSeederConfig(t, "skipStore", "true")
			},
			want: "skipStore cannot be used",
		},
		{
			name: "an external store fsync mode that is not one",
			setup: func(t *testing.T, f *seedFixture) {
				setSeederConfig(t, "seeder_externalStoreFsyncMode", "sometimes")
			},
			want: "invalid seeder_externalStoreFsyncMode",
		},
		{
			name: "an external store directory that cannot be synced",
			setup: func(t *testing.T, f *seedFixture) {
				f.settings.UtxoStore.UtxoStore = mustURL(t, f.settings.UtxoStore.UtxoStore.String()+"?externalStore=file://"+t.TempDir())

				syncExternalStore = func(string) error { return errors.NewStorageError("injected sync failure") }
				t.Cleanup(func() { syncExternalStore = syncFilesystem })
			},
			want: "cannot sync the external store filesystem",
		},
		{
			name: "worker counts out of range",
			setup: func(t *testing.T, f *seedFixture) {
				setSeederConfig(t, "workerCount", "0")
			},
			want: "must both be between 1 and",
		},
	}

	for _, earlier := range []bool{false, true} {
		for _, c := range cases {
			name := c.name
			if earlier {
				name += ", over an earlier seed"
			}

			t.Run(name, func(t *testing.T) {
				f := newSeedFixture(t, settings.LaneMigrationShadow, 8, fixtureHeights)

				if earlier {
					require.NoError(t, f.seed(false))

					f.settings.BlockChain.StoreURL = mustURL(t, "sqlite:///"+filepath.Join(t.TempDir(), "blockchain"))
				}

				// The handles are opened before the setting changes, so they read the stores as they were.
				utxoStore := f.utxoStore()
				recordsBefore := blockStoreSeedRecords(t, f)
				positionsBefore := map[chainhash.Hash]uint64{}

				for _, w := range f.records {
					md, err := utxoStore.Get(context.Background(), &w.TxID, fields.LanePosition)
					if earlier {
						require.NoError(t, err)

						positionsBefore[w.TxID] = md.LanePosition
					} else {
						require.ErrorIs(t, err, errors.ErrTxNotFound)
					}
				}

				c.setup(t, f)

				err := f.seed(earlier)
				require.Error(t, err)

				requireNoHeaderStored(t, f)
				require.Equal(t, recordsBefore, blockStoreSeedRecords(t, f), "the block store's records are as they were")

				for _, w := range f.records {
					md, err := utxoStore.Get(context.Background(), &w.TxID, fields.LanePosition)
					if earlier {
						require.NoError(t, err)
						require.Equal(t, positionsBefore[w.TxID], md.LanePosition, "the earlier seed's record is as it was")
					} else {
						require.ErrorIs(t, err, errors.ErrTxNotFound, "no record was imported")
					}
				}

				require.ErrorContains(t, err, c.want)
				require.NotContains(t, err.Error(), canary, "no part of the store URL is quoted")
			})
		}
	}

	// Runs that never import make none of these refusals.
	t.Run("-skipUTXOs", func(t *testing.T) {
		f := newSeedFixture(t, settings.LaneMigrationShadow, 8, fixtureHeights)
		setSeederConfig(t, "workerCount", "0")

		require.NoError(t, Seeder(ulogger.TestLogger{}, f.settings, f.dir, f.name, false, true, false, false, true))

		best, _, err := f.blockchainStore().GetBestBlockHeader(context.Background())
		require.NoError(t, err)
		require.Equal(t, f.tip, *best.Hash())
	})

	t.Run("-recover-checkpoint", func(t *testing.T) {
		f := newSeedFixture(t, settings.LaneMigrationShadow, 8, fixtureHeights)
		ctx := context.Background()

		bc := f.blockchainStore()
		require.NoError(t, processHeaders(ctx, ulogger.TestLogger{}, bc, filepath.Join(f.dir, f.name+".utxo-headers")))
		_, err := processUTXOs(ctx, ulogger.TestLogger{}, f.settings, bc, f.utxoFile(), "", false, false, "")
		require.NoError(t, err)

		setSeederConfig(t, "workerCount", "0")
		require.NoError(t, Seeder(ulogger.TestLogger{}, f.settings, f.dir, f.name, false, false, false, true, true))
	})

	// A re-run that skips the import because the seed completed has no use for those settings.
	t.Run("a completed seed run again", func(t *testing.T) {
		f := newSeedFixture(t, settings.LaneMigrationShadow, 8, fixtureHeights)
		require.NoError(t, f.seed(false))

		setSeederConfig(t, "skipStore", "true")
		require.NoError(t, f.seed(false))
	})

	// At off nothing moves: the header pass and the UTXO pass start together, so the refusal comes
	// with the headers stored.
	t.Run("at off the header pass still runs", func(t *testing.T) {
		f := newSeedFixture(t, settings.LaneMigrationOff, 8, fixtureHeights)
		setSeederConfig(t, "seeder_externalStoreFsyncMode", "sometimes")

		require.ErrorContains(t, f.seed(false), "invalid seeder_externalStoreFsyncMode")

		best, _, err := f.blockchainStore().GetBestBlockHeader(context.Background())
		require.NoError(t, err)
		require.Equal(t, f.tip, *best.Hash(), "the header pass ran to its end")
	})
}

// The preflight tunes a copy of the settings, so the UTXO pass still tunes the real ones and
// probes the final sync, then syncs before it marks the seed complete.
func TestSeederSyncsTheExternalStoreAfterThePreflight(t *testing.T) {
	f := newSeedFixture(t, settings.LaneMigrationShadow, 8, fixtureHeights)
	externalDir := t.TempDir()
	f.settings.UtxoStore.UtxoStore = mustURL(t, f.settings.UtxoStore.UtxoStore.String()+"?externalStore=file://"+externalDir)

	var syncs []string

	syncExternalStore = func(path string) error {
		syncs = append(syncs, path)

		return nil
	}

	t.Cleanup(func() { syncExternalStore = syncFilesystem })

	require.NoError(t, f.seed(false))
	require.Equal(t, []string{externalDir, externalDir, externalDir}, syncs, "the preflight's probe, the UTXO pass's probe and the final sync")
	f.requireStamped(f.recordedGrant())
}

// After a completed seed, wiping the UTXO store and the blockchain database leaves the block
// store's record of the import: a plain run is refused before any header is stored and -force
// completes, while a wipe of the block store too lets a plain run complete.
func TestSeederReseedAfterAWipe(t *testing.T) {
	seeded := func(t *testing.T) *seedFixture {
		f := newSeedFixture(t, settings.LaneMigrationShadow, 8, fixtureHeights)
		require.NoError(t, f.seed(false))
		f.requireStamped(f.recordedGrant())

		return f
	}

	t.Run("block store kept", func(t *testing.T) {
		f := seeded(t)
		wipeSeedStores(t, f, false)

		require.ErrorContains(t, f.seed(false), "lastProcessed.dat exists but no BlockAssembler checkpoint")
		requireNothingSeeded(t, f)

		// A run that imports nothing is not refused for a missing checkpoint.
		require.NoError(t, Seeder(ulogger.TestLogger{}, f.settings, f.dir, f.name, false, true, false, false, true))

		require.NoError(t, f.seed(true))
		f.requireStamped(f.recordedGrant())
	})

	t.Run("block store wiped too", func(t *testing.T) {
		f := seeded(t)
		wipeSeedStores(t, f, true)

		require.NoError(t, f.seed(false))
		f.requireStamped(f.recordedGrant())
	})
}
