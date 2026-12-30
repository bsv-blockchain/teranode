package aerospike

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"math/rand/v2"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-batcher/v2/completion"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/txparse"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// newIndexedStore is a store over a file blob store, whose readers can seek, as the external
// store on a node is.
func newIndexedStore(t testing.TB) (*Store, string) {
	t.Helper()

	dir := t.TempDir()

	u, err := url.Parse("file://" + dir)
	require.NoError(t, err)

	store, err := blob.NewStore(ulogger.TestLogger{}, u, options.WithDisableDAH(true))
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close(context.Background()) })

	cache := util.NewExpiringConcurrentCacheWithMaxWeight[externalIndexKey, *outputIndex](externalIndexCacheTTL,
		externalIndexCacheMaxBytes, (*outputIndex).heldBytes)
	t.Cleanup(cache.Stop)

	indexed := externalOutputsTestStore(store)
	indexed.externalIndexCache = cache

	return indexed, dir
}

// warningRecorder keeps every warning it passes on, for a test to look for one.
type warningRecorder struct {
	ulogger.Logger
	mu       sync.Mutex
	warnings []string
	debugs   []string
}

func (w *warningRecorder) Warnf(format string, args ...interface{}) {
	w.mu.Lock()
	w.warnings = append(w.warnings, fmt.Sprintf(format, args...))
	w.mu.Unlock()

	w.Logger.Warnf(format, args...)
}

func (w *warningRecorder) saw(part string) bool {
	return w.count(part) > 0
}

// count is how many warnings hold part.
func (w *warningRecorder) count(part string) int {
	w.mu.Lock()
	defer w.mu.Unlock()

	return linesHolding(w.warnings, part)
}

func (w *warningRecorder) Debugf(format string, args ...interface{}) {
	w.mu.Lock()
	w.debugs = append(w.debugs, fmt.Sprintf(format, args...))
	w.mu.Unlock()

	w.Logger.Debugf(format, args...)
}

func (w *warningRecorder) sawDebug(part string) bool {
	return w.countDebug(part) > 0
}

// countDebug is how many debug lines hold part.
func (w *warningRecorder) countDebug(part string) int {
	w.mu.Lock()
	defer w.mu.Unlock()

	return linesHolding(w.debugs, part)
}

func linesHolding(lines []string, part string) int {
	held := 0

	for _, line := range lines {
		if strings.Contains(line, part) {
			held++
		}
	}

	return held
}

type changingPageLogger struct {
	ulogger.TestLogger
	outputs  indexedOutputs
	warnings int
	debugs   int
}

func (l *changingPageLogger) Warnf(_ string, _ ...interface{}) {
	l.warnings++
	if l.warnings == 1 {
		for vout := range l.outputs {
			l.outputs[vout] = nil
		}
	}
}

func (l *changingPageLogger) Debugf(_ string, _ ...interface{}) {
	l.debugs++
}

// fileMagic returns the first eight bytes of a file in dir whose name ends in suffix.
func fileMagic(t *testing.T, dir, suffix string) string {
	t.Helper()

	var found []byte

	require.NoError(t, filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, suffix) {
			return err
		}

		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}

		found = data[:8]

		return nil
	}))
	require.NotNil(t, found, "no %s file in %s", suffix, dir)

	return string(found)
}

// variedParent has outputs whose scripts run from empty to a few hundred bytes, so the runs
// between index entries differ in length.
func variedParent(t testing.TB, outputs int) *bt.Tx {
	t.Helper()

	tx := fanOutParent(t, 0)

	for i := 0; i < outputs; i++ {
		script := bscript.Script(bytes.Repeat([]byte{byte(i)}, (i*37)%300))
		tx.AddOutput(&bt.Output{Satoshis: uint64(i) * 3, LockingScript: &script})
	}

	return tx
}

func TestOutputIndex_ReadsEachOutputAsTheWholeFileHasIt(t *testing.T) {
	last := func(n int) uint32 { return uint32(n - 1) } //nolint:gosec // test sizes

	cases := []struct {
		name     string
		tx       *bt.Tx
		fileType fileformat.FileType
		skip     map[int]bool
	}{
		{name: "tx of 200 outputs", tx: variedParent(t, 200), fileType: fileformat.FileTypeTx},
		{name: "tx of exactly one stride", tx: variedParent(t, outputIndexStride), fileType: fileformat.FileTypeTx},
		{name: "tx of one output past a stride", tx: variedParent(t, outputIndexStride+1), fileType: fileformat.FileTypeTx},
		{name: "tx of one output", tx: fanOutParent(t, 1), fileType: fileformat.FileTypeTx},
		{name: "outputs file", tx: variedParent(t, 200), fileType: fileformat.FileTypeOutputs},
		{
			name: "outputs file missing whole runs", tx: variedParent(t, 200), fileType: fileformat.FileTypeOutputs,
			skip: skipRange(2, 150),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, dir := newIndexedStore(t)
			ctx := context.Background()
			txid := *tc.tx.TxIDChainHash()

			body := tc.tx.ExtendedBytes()
			if tc.fileType == fileformat.FileTypeOutputs {
				body = outputsBlob(tc.tx, tc.skip)
			}

			require.NoError(t, s.writeExternalFile(ctx, &txid, tc.fileType, body))
			require.Equal(t, map[fileformat.FileType]string{fileformat.FileTypeTx: "T-2.0   ", fileformat.FileTypeOutputs: "O-2.0   "}[tc.fileType],
				fileMagic(t, dir, "."+tc.fileType.String()))

			n := len(tc.tx.Outputs)
			vouts := []uint32{0, outputIndexStride - 1, outputIndexStride, outputIndexStride + 1, last(n), last(n) + 1, 1 << 20}

			outputs, handled, _, err := s.readIndexedOutputs(ctx, txid, vouts)
			require.NoError(t, err)
			require.True(t, handled)

			for _, vout := range vouts {
				got, asked := outputs[vout]
				require.True(t, asked, "output %d", vout)

				if int(vout) >= n || tc.skip[int(vout)] {
					require.Nil(t, got, "output %d", vout)
					continue
				}

				require.NotNil(t, got, "output %d", vout)
				require.Equal(t, tc.tx.Outputs[vout].Satoshis, got.Satoshis, "output %d", vout)
				require.Equal(t, []byte(*tc.tx.Outputs[vout].LockingScript), []byte(*got.LockingScript), "output %d", vout)
			}

			// The whole-file readers still read a 2.0 file: its outputs, and a tx file's inputs.
			whole, _, err := s.readExternalOutputs(ctx, txid, postGenesisHeight)
			require.NoError(t, err)

			decoded, _, err := s.readExternalTransaction(ctx, txid, true)
			require.NoError(t, err)

			if tc.fileType == fileformat.FileTypeTx {
				_, err = s.GetTxInpointsFromExternalStore(ctx, txid)
				require.NoError(t, err)
			}

			for i := 0; i < n; i++ {
				if tc.skip[i] {
					continue
				}

				require.Equal(t, tc.tx.Outputs[i].Satoshis, whole.output(uint32(i)).Satoshis, "output %d", i) //nolint:gosec // test sizes
				require.Equal(t, tc.tx.Outputs[i].Satoshis, decoded.Outputs[i].Satoshis, "output %d", i)
			}

			if tc.fileType == fileformat.FileTypeTx {
				require.Equal(t, txid, *decoded.TxIDChainHash())

				inpoints, err := s.GetTxInpointsFromExternalStore(ctx, txid)
				require.NoError(t, err)
				require.Len(t, inpoints.ParentTxHashes, 1)
				require.Equal(t, *tc.tx.Inputs[0].PreviousTxIDChainHash(), inpoints.ParentTxHashes[0])

				vouts, err := inpoints.GetParentVoutsAtIndex(0)
				require.NoError(t, err)
				require.Equal(t, []uint32{tc.tx.Inputs[0].PreviousTxOutIndex}, vouts)

				// The pruner's input parser, which reads the same file.
				reader, err := s.externalStore.GetIoReader(ctx, txid[:], fileformat.FileTypeTx)
				require.NoError(t, err)

				inputs, err := txparse.ParseInputReferencesFromExtendedTx(reader)
				require.NoError(t, reader.Close())
				require.NoError(t, err)
				require.Len(t, inputs, 1)
				require.Equal(t, *tc.tx.Inputs[0].PreviousTxIDChainHash(), *inputs[0].PreviousTxIDChainHash())
			}
		})
	}
}

func skipRange(from, to int) map[int]bool {
	skip := make(map[int]bool, to-from)
	for i := from; i < to; i++ {
		skip[i] = true
	}

	return skip
}

// A 1.0 file, and a store whose reader cannot seek, are read whole as before, from the reader the
// lookup already opened.
func TestReadIndexedOutputs_LeavesWhatItCannotReadByPosition(t *testing.T) {
	ctx := context.Background()
	tx := variedParent(t, 100)
	txid := *tx.TxIDChainHash()

	v1, _ := newIndexedStore(t)
	require.NoError(t, v1.externalStore.Set(ctx, txid[:], fileformat.FileTypeTx, tx.ExtendedBytes()))

	unseekable := newExternalOutputsStore(t)
	require.NoError(t, unseekable.writeExternalFile(ctx, &txid, fileformat.FileTypeTx, tx.ExtendedBytes()))

	// A blob server older than 2.0 writes a 1.0 header in front of the indexed body.
	index, ok := outputIndexFor(fileformat.FileTypeTx, tx.ExtendedBytes())
	require.True(t, ok)

	oldServer, _ := newIndexedStore(t)
	require.NoError(t, oldServer.externalStore.Set(ctx, txid[:], fileformat.FileTypeTx, slices.Concat(tx.ExtendedBytes(), index)))

	for name, s := range map[string]*Store{"1.0 file": v1, "reader with no header in front of it": unseekable, "1.0 header in front of an indexed body": oldServer} {
		t.Run(name, func(t *testing.T) {
			_, handled, opened, err := s.readIndexedOutputs(ctx, txid, []uint32{0})
			require.NoError(t, err)
			require.False(t, handled)
			require.NotNil(t, opened)

			whole, _, err := s.readExternalOutputsFrom(ctx, txid, postGenesisHeight, opened)
			require.NoError(t, err)
			require.Equal(t, tx.Outputs[99].Satoshis, whole.output(99).Satoshis)

			decoded, _, err := s.readExternalTransaction(ctx, txid, true)
			require.NoError(t, err)
			require.Equal(t, txid, *decoded.TxIDChainHash())

			_, err = s.GetTxInpointsFromExternalStore(ctx, txid)
			require.NoError(t, err)
		})
	}

	_, handled, opened, err := v1.readIndexedOutputs(ctx, chainhash.Hash{1}, []uint32{0})
	require.NoError(t, err)
	require.False(t, handled)
	require.Nil(t, opened, "no file: the whole read opens it and reports it")
}

// rewriteIndex rewrites the index after body with change applied to its footer, and the crc put
// right again unless keepCRC.
func rewriteIndex(t *testing.T, body []byte, fileType fileformat.FileType, change func(footer []byte), keepCRC bool) []byte {
	t.Helper()

	index, ok := outputIndexFor(fileType, body)
	require.True(t, ok)

	footer := index[:len(index)-outputIndexTrailerBytes]
	change(footer)

	if !keepCRC {
		crc := crc32.Checksum(footer[:len(footer)-4], outputIndexCRCTable)
		binary.LittleEndian.PutUint32(footer[len(footer)-4:], crc)
	}

	return index
}

// stridedIndex is the index of a tx file body of 200 outputs rewritten to stride 128 with a count of
// 500, so its four entries agree with the footer while the body still holds 200 outputs.
func stridedIndex(t *testing.T, body []byte) []byte {
	t.Helper()

	return rewriteIndex(t, body, fileformat.FileTypeTx, func(f []byte) {
		binary.LittleEndian.PutUint32(f[0:], 500)
		binary.LittleEndian.PutUint32(f[4:], 128)
	}, false)
}

// A footer that does not describe its body is a storage error, never a wrong or missing output.
func TestReadIndexedOutputs_RefusesACorruptIndex(t *testing.T) {
	tx := variedParent(t, 200)
	body := tx.ExtendedBytes()

	// An outputs file without output 63, whose second entry skips output 64: the run for 0 to 63
	// then reaches a record that belongs to the next run.
	sparse := outputsBlob(tx, map[int]bool{63: true})

	cases := []struct {
		name     string
		index    func(t *testing.T) []byte
		fileType fileformat.FileType
		body     []byte
		vouts    []uint32
	}{
		{name: "record from the next run", fileType: fileformat.FileTypeOutputs, body: sparse, vouts: []uint32{63}, index: func(t *testing.T) []byte {
			record64 := uint32(16 + len(*tx.Outputs[64].LockingScript)) //nolint:gosec // test sizes
			return rewriteIndex(t, sparse, fileformat.FileTypeOutputs, func(f []byte) {
				binary.LittleEndian.PutUint32(f[16:], binary.LittleEndian.Uint32(f[16:])+record64) // the second entry
			}, false)
		}},
		{name: "checksum", index: func(t *testing.T) []byte {
			return rewriteIndex(t, body, fileformat.FileTypeTx, func(f []byte) { f[12]++ }, true)
		}},
		{name: "stride zero", index: func(t *testing.T) []byte {
			return rewriteIndex(t, body, fileformat.FileTypeTx, func(f []byte) { binary.LittleEndian.PutUint32(f[4:], 0) }, false)
		}},
		{name: "stride other than the writer's, entries consistent", index: func(t *testing.T) []byte { return stridedIndex(t, body) }},
		{name: "entries out of order", index: func(t *testing.T) []byte {
			return rewriteIndex(t, body, fileformat.FileTypeTx, func(f []byte) {
				first, second := binary.LittleEndian.Uint32(f[20:]), binary.LittleEndian.Uint32(f[24:])
				binary.LittleEndian.PutUint32(f[20:], second)
				binary.LittleEndian.PutUint32(f[24:], first)
			}, false)
		}},
		{name: "more outputs than entries", index: func(t *testing.T) []byte {
			return rewriteIndex(t, body, fileformat.FileTypeTx, func(f []byte) { binary.LittleEndian.PutUint32(f[0:], 1000) }, false)
		}},
		{name: "outputs end past the body", index: func(t *testing.T) []byte {
			return rewriteIndex(t, body, fileformat.FileTypeTx, func(f []byte) { binary.LittleEndian.PutUint32(f[8:], uint32(len(body)+1)) }, false) //nolint:gosec // test sizes
		}},
		{name: "entry inside an output", index: func(t *testing.T) []byte {
			return rewriteIndex(t, body, fileformat.FileTypeTx, func(f []byte) {
				binary.LittleEndian.PutUint32(f[16:], binary.LittleEndian.Uint32(f[16:])+3)
			}, false)
		}},
		{name: "trailer", index: func(t *testing.T) []byte {
			index, _ := outputIndexFor(fileformat.FileTypeTx, body)
			index[len(index)-1]++

			return index
		}},
		{name: "bytes between footer and trailer", index: func(t *testing.T) []byte {
			index, _ := outputIndexFor(fileformat.FileTypeTx, body)
			trailer := index[len(index)-outputIndexTrailerBytes:]

			return slices.Concat(index[:len(index)-outputIndexTrailerBytes], []byte{0, 0, 0, 0}, trailer)
		}},
		{name: "no index at all", index: func(t *testing.T) []byte { return nil }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, _ := newIndexedStore(t)
			ctx := context.Background()
			txid := *tx.TxIDChainHash()

			fileType, fileBody, vouts := fileformat.FileTypeTx, body, []uint32{1, 70, 199}
			if tc.fileType != "" {
				fileType, fileBody, vouts = tc.fileType, tc.body, tc.vouts
			}

			file := io.NopCloser(io.MultiReader(bytes.NewReader(fileBody), bytes.NewReader(tc.index(t))))
			require.NoError(t, s.externalStore.SetFromReader(ctx, txid[:], fileType, file, options.WithFormatVersion(fileformat.FormatVersion2)))

			outputs, handled, _, err := s.readIndexedOutputs(ctx, txid, vouts)
			require.True(t, handled)

			if tc.name == "entry inside an output" {
				// The run is misaligned, so what it parses is not output 70; the hash check
				// against the record is what refuses it (TestCheckIndexedOutputs).
				if err == nil {
					require.NotEqual(t, tx.Outputs[70].Satoshis, outputs[70].Satoshis)
				}

				return
			}

			require.Error(t, err)
			require.True(t, errors.Is(err, errors.ErrStorageError), "got %v", err)
			require.Nil(t, outputs)
		})
	}
}

// The whole re-read after an unsettled indexed read stops once every caller waiting for the parent
// has cancelled, as the first read does.
func TestRereadWhole_StopsWithItsCallers(t *testing.T) {
	s, _ := newIndexedStore(t)
	tx := variedParent(t, 200)
	txid := *tx.TxIDChainHash()
	require.NoError(t, s.writeExternalFile(context.Background(), &txid, fileformat.FileTypeTx, tx.ExtendedBytes()))

	// The open waits for its context to end, as a remote store's does, until release lets it through.
	release := make(chan struct{})
	s.externalStore = &openHookStore{Store: s.externalStore, open: func(ctx context.Context) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-release:
			return nil
		case <-time.After(10 * time.Second):
			return errors.NewProcessingError("the open's context was never cancelled")
		}
	}}

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	parent := &indexedParent{txid: txid, items: []*batchOutpoint{{parent: &utxo.Outpoint{TxID: txid, Vout: 1}, ctx: cancelled}}}

	_, err := s.rereadWhole(parent)
	require.ErrorIs(t, err, context.Canceled)

	close(release)

	parent.items[0].ctx = context.Background()

	source, err := s.rereadWhole(parent)
	require.NoError(t, err)
	require.Equal(t, tx.Outputs[1].Satoshis, source.oncePerIndex()(1).Satoshis)
}

// openHookStore runs open with the open's context before it opens a file, and fails the open with
// open's error. The file itself opens under a context that is never cancelled, as a local file does.
type openHookStore struct {
	blob.Store
	open func(ctx context.Context) error
}

func (o *openHookStore) GetIoReader(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (io.ReadCloser, error) {
	if err := o.open(ctx); err != nil {
		return nil, err
	}

	return o.Store.GetIoReader(context.Background(), key, fileType, opts...)
}

// The index parser refuses a count above maxCount (maxExternalOutputCount in the store), or a stride
// other than outputIndexStride.
func TestParseOutputIndex_RefusesMoreOutputsThanItReads(t *testing.T) {
	body := variedParent(t, 200).ExtendedBytes()
	index, ok := outputIndexFor(fileformat.FileTypeTx, body)
	require.True(t, ok)

	strided := stridedIndex(t, body)

	for _, tc := range []struct {
		index    []byte
		maxCount uint64
		want     string
	}{
		{index: index, maxCount: 200},
		{index: index, maxCount: 199, want: "more than the 199"},
		{index: index, maxCount: 100, want: "longer than an index of 100"},
		{index: strided, maxCount: 1000, want: "stride is 128"},
	} {
		payload := slices.Concat(body, tc.index)
		readAt := func(pos int64, n int) ([]byte, error) { return payload[pos : pos+int64(n)], nil }

		ix, err := parseOutputIndex(readAt, int64(len(payload)), tc.maxCount)
		if tc.want == "" {
			require.NoError(t, err)
			require.Equal(t, uint32(200), ix.count)

			continue
		}

		require.ErrorContains(t, err, tc.want)
	}
}

// A file rewritten at another size, as a trim rewrites an outputs file, is indexed again rather
// than read through the footer cached for the old file.
func TestReadIndexedOutputs_ReindexesARewrittenFile(t *testing.T) {
	s, _ := newIndexedStore(t)
	ctx := context.Background()

	// A longer first script moves every later output, so the old footer's offsets are wrong.
	before, after := variedParent(t, 200), variedParent(t, 150)
	longer := bscript.Script(bytes.Repeat([]byte{0x51}, 40))
	after.Outputs[0].LockingScript = &longer
	after.Outputs[120].Satoshis++
	txid := *before.TxIDChainHash()

	require.NoError(t, s.writeExternalFile(ctx, &txid, fileformat.FileTypeTx, before.ExtendedBytes()))

	outputs, handled, _, err := s.readIndexedOutputs(ctx, txid, []uint32{120})
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, before.Outputs[120].Satoshis, outputs[120].Satoshis)

	require.NoError(t, s.writeExternalFile(ctx, &txid, fileformat.FileTypeTx, after.ExtendedBytes(), options.WithAllowOverwrite(true)))

	outputs, handled, _, err = s.readIndexedOutputs(ctx, txid, []uint32{120, 160})
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, after.Outputs[120].Satoshis, outputs[120].Satoshis)
	require.Nil(t, outputs[160], "past the end of the rewritten file")
}

// A run holding a script longer than maxOutputIndexSpanRead is read output by output.
func TestReadIndexedOutputs_ReadsAroundALargeScript(t *testing.T) {
	tx := fanOutParent(t, 10)
	large := bscript.Script(bytes.Repeat([]byte{0x6a}, maxOutputIndexSpanRead+1))
	tx.Outputs[4].LockingScript = &large

	s, _ := newIndexedStore(t)
	ctx := context.Background()
	txid := *tx.TxIDChainHash()

	require.NoError(t, s.writeExternalFile(ctx, &txid, fileformat.FileTypeTx, tx.ExtendedBytes()))

	outputs, handled, _, err := s.readIndexedOutputs(ctx, txid, []uint32{3, 4, 9})
	require.NoError(t, err)
	require.True(t, handled)

	for _, vout := range []uint32{3, 4, 9} {
		require.Equal(t, tx.Outputs[vout].Satoshis, outputs[vout].Satoshis)
		require.Equal(t, []byte(*tx.Outputs[vout].LockingScript), []byte(*outputs[vout].LockingScript))
	}
}

// A body the writer cannot index is written as a 1.0 file, which every reader reads whole.
func TestOutputIndexFor_RefusesBodiesItCannotIndex(t *testing.T) {
	tx := variedParent(t, 70)
	txid := *tx.TxIDChainHash()

	descending := outputsBlob(tx, nil)
	// Swap the first two records' indexes: 1 then 0.
	binary.LittleEndian.PutUint32(descending[40:], 1)
	second := 40 + outputsRecordBytes + len(*tx.Outputs[0].LockingScript)
	binary.LittleEndian.PutUint32(descending[second:], 0)

	cases := []struct {
		name     string
		fileType fileformat.FileType
		body     []byte
	}{
		{name: "tx with a byte after its locktime", fileType: fileformat.FileTypeTx, body: append(tx.ExtendedBytes(), 0)},
		{name: "truncated tx", fileType: fileformat.FileTypeTx, body: tx.ExtendedBytes()[:100]},
		{name: "outputs file whose indexes fall", fileType: fileformat.FileTypeOutputs, body: descending},
		{name: "outputs file with a byte past its records", fileType: fileformat.FileTypeOutputs, body: append(outputsBlob(tx, nil), 0)},
		{name: "another file type", fileType: fileformat.FileTypeBlock, body: tx.ExtendedBytes()},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, ok := outputIndexFor(tc.fileType, tc.body)
			require.False(t, ok)

			if tc.fileType == fileformat.FileTypeBlock {
				return
			}

			s, dir := newIndexedStore(t)
			require.NoError(t, s.writeExternalFile(context.Background(), &txid, tc.fileType, tc.body))
			require.Equal(t, map[fileformat.FileType]string{fileformat.FileTypeTx: "T-1.0   ", fileformat.FileTypeOutputs: "O-1.0   "}[tc.fileType],
				fileMagic(t, dir, "."+tc.fileType.String()))
		})
	}
}

// Every missing page is classified before logging, so logging cannot cause later pages to
// rescan the requested outputs.
func TestStore_LogMissingPages(t *testing.T) {
	outputs := indexedOutputs{
		10: &bt.Output{},
		11: nil,
		20: &bt.Output{},
		30: &bt.Output{},
		40: nil,
	}
	logger := &changingPageLogger{outputs: outputs}
	store := &Store{logger: logger}
	parent := &indexedParent{outputs: outputs}
	pages := map[utxoPage]*utxoPageRead{
		{txid: parent.txid, page: 1}: {missing: true},
		{txid: parent.txid, page: 2}: {missing: true},
		{txid: parent.txid, page: 3}: {missing: true},
		{txid: parent.txid, page: 4}: {missing: true},
	}

	store.logMissingPages(parent, pages, 10)

	require.Equal(t, 3, logger.warnings)
	require.Equal(t, 1, logger.debugs)
}

// The record decides which outputs exist and the file supplies their bytes.
func TestCheckIndexedOutputs(t *testing.T) {
	tx := mixedParent(t)
	txid := *tx.TxIDChainHash()
	const preGenesis = preGenesisHeight

	hashOf := func(vout uint32) []byte {
		h, err := util.UTXOHashFromOutput(&txid, tx.Outputs[vout], vout)
		require.NoError(t, err)

		return h[:]
	}

	spent := func(vout uint32) []byte { return append(hashOf(vout), make([]byte, 36)...) }

	type slot struct {
		value   interface{}
		missing bool
	}

	cases := []struct {
		name        string
		height      uint32
		outputs     indexedOutputs
		slots       map[uint32]slot
		wantOutputs map[uint32]bool
		wantWhole   bool
		wantLog     string // what checkIndexedParent logs when the parent is read whole
		wantDebug   bool   // wantLog is a debug line, not a warning
	}{
		{name: "kept output with its hash", height: postGenesisHeight, outputs: indexedOutputs{0: tx.Outputs[0]},
			slots: map[uint32]slot{0: {value: hashOf(0)}}, wantOutputs: map[uint32]bool{0: true}},
		{name: "spent slot carries the hash first", height: postGenesisHeight, outputs: indexedOutputs{1: tx.Outputs[1]},
			slots: map[uint32]slot{1: {value: spent(1)}}, wantOutputs: map[uint32]bool{1: true}},
		{name: "past the end, no slot", height: postGenesisHeight, outputs: indexedOutputs{99: nil},
			slots: map[uint32]slot{99: {}}, wantOutputs: map[uint32]bool{99: false}},
		{name: "dropped by the era, no slot", height: preGenesis, outputs: indexedOutputs{3: tx.Outputs[3]},
			slots: map[uint32]slot{3: {}}, wantOutputs: map[uint32]bool{3: false}},
		{name: "slot hash differs from the output", height: postGenesisHeight, outputs: indexedOutputs{0: tx.Outputs[1]},
			slots: map[uint32]slot{0: {value: hashOf(0)}}, wantWhole: true, wantLog: "disagree"},
		{name: "malformed slot", height: postGenesisHeight, outputs: indexedOutputs{0: tx.Outputs[0]},
			slots: map[uint32]slot{0: {value: []byte{1, 2}}}, wantWhole: true, wantLog: "is malformed"},
		{name: "slot that is not bytes", height: postGenesisHeight, outputs: indexedOutputs{0: tx.Outputs[0]},
			slots: map[uint32]slot{0: {value: 7}}, wantWhole: true, wantLog: "is malformed"},
		{name: "kept output with no slot", height: postGenesisHeight, outputs: indexedOutputs{0: tx.Outputs[0]},
			slots: map[uint32]slot{0: {}}, wantWhole: true, wantLog: "disagree"},
		{name: "no output where the record has a hash", height: postGenesisHeight, outputs: indexedOutputs{0: nil},
			slots: map[uint32]slot{0: {value: hashOf(0)}}, wantWhole: true, wantLog: "disagree"},
		{name: "era drops an output the record holds", height: preGenesis, outputs: indexedOutputs{3: tx.Outputs[3]},
			slots: map[uint32]slot{3: {value: hashOf(3)}}, wantWhole: true, wantLog: "disagree"},
		{name: "page record missing", height: postGenesisHeight, outputs: indexedOutputs{0: tx.Outputs[0]},
			slots: map[uint32]slot{0: {missing: true}}, wantWhole: true, wantLog: "page record 0 or its utxos bin is missing"},
		{name: "page record missing where the file has no output", height: postGenesisHeight, outputs: indexedOutputs{99: nil},
			slots: map[uint32]slot{99: {missing: true}}, wantWhole: true, wantLog: "page record 0 or its utxos bin is missing", wantDebug: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			slotOf := func(vout uint32) (interface{}, bool) {
				s := tc.slots[vout]
				return s.value, s.missing
			}

			verified, whole, unsettled := checkIndexedOutputs(txid, tc.outputs, slotOf, tc.height, chaincfg.RegressionNetParams.GenesisActivationHeight)
			require.Equal(t, tc.wantWhole, whole)

			if whole {
				require.Nil(t, verified)

				for vout := range tc.outputs {
					require.Equal(t, vout, unsettled, "the output the check stopped at")
				}

				// The same slots as page records, for the log of why the parent is read whole.
				const batchSize = 128

				pages := make(map[utxoPage]*utxoPageRead)
				for vout, s := range tc.slots {
					pages[utxoPage{txid: txid, page: vout / batchSize}] = &utxoPageRead{first: vout % batchSize, last: vout % batchSize,
						slots: []interface{}{s.value}, missing: s.missing}
				}

				logs := &warningRecorder{Logger: ulogger.TestLogger{}}
				_, whole := (&Store{logger: logs}).checkIndexedParent(&indexedParent{txid: txid, outputs: tc.outputs, creationHeight: tc.height},
					pages, batchSize, chaincfg.RegressionNetParams.GenesisActivationHeight)
				require.True(t, whole)
				require.Equal(t, [2]bool{!tc.wantDebug, tc.wantDebug}, [2]bool{logs.saw(tc.wantLog), logs.sawDebug(tc.wantLog)},
					"warning and debug: got %v and %v", logs.warnings, logs.debugs)

				return
			}

			for vout, present := range tc.wantOutputs {
				require.Equal(t, present, verified.output(vout) != nil, "output %d", vout)
			}
		})
	}
}

// A parent with more outputs than one Aerospike record holds is external. Its 2.0 file is read
// by position and every output checked against the utxo hash in its page record, on a real server.
func TestParentOutputsForValidation_ReadsA20FileByPosition(t *testing.T) {
	ctx := context.Background()
	tSettings := test.CreateBaseTestSettings(t)
	dir := t.TempDir()

	warnings := &warningRecorder{Logger: ulogger.NewErrorTestLogger(t)}
	store, client := newSharedTestStore(t, warnings, tSettings, "&externalStore=file://"+dir)
	batchSize := uint32(tSettings.UtxoStore.UtxoBatchSize) //nolint:gosec // a positive setting
	outputs := 2*int(batchSize) + 44
	last := uint32(outputs - 1) //nolint:gosec // test sizes
	vouts := []uint32{0, 1, outputIndexStride - 1, outputIndexStride, batchSize - 1, batchSize, last, last + 1}

	// Each case has a parent of its own, since a parent read whole stays in the cache.
	createParent := func(t *testing.T) (*bt.Tx, chainhash.Hash) {
		t.Helper()

		parent := fanOutParent(t, outputs)
		parent.LockTime = NextUniqueLockTime()
		parent.Inputs[0].PreviousTxSatoshis = 1e9 // covers the outputs, for the fee check at create
		parentHash := *parent.TxIDChainHash()

		_, err := store.Create(ctx, parent, 100)
		require.NoError(t, err)
		require.Equal(t, "T-2.0   ", fileMagic(t, dir, parentHash.String()+".tx"))

		// A spent output's slot carries the spender after the utxo hash.
		child := bt.NewTx()
		require.NoError(t, child.From(parentHash.String(), 1, parent.Outputs[1].LockingScript.String(), parent.Outputs[1].Satoshis))
		child.AddOutput(&bt.Output{Satoshis: 1, LockingScript: parent.Outputs[1].LockingScript})
		_, err = store.Spend(ctx, child, 101)
		require.NoError(t, err)

		return parent, parentHash
	}

	reads := func(path string) float64 {
		return testutil.ToFloat64(prometheusExternalOutputReads.WithLabelValues(path))
	}

	lookup := func(t *testing.T, parentHash chainhash.Hash, vouts ...uint32) []utxo.ParentOutput {
		t.Helper()

		outpoints := make([]utxo.Outpoint, len(vouts))
		for i, vout := range vouts {
			outpoints[i] = utxo.Outpoint{TxID: parentHash, Vout: vout}
		}

		answers, err := store.ParentOutputsForValidation(ctx, outpoints)
		require.NoError(t, err)

		return answers
	}

	requireAnswers := func(t *testing.T, parent *bt.Tx, answers []utxo.ParentOutput, vouts []uint32) {
		t.Helper()

		for i, vout := range vouts {
			require.NoError(t, answers[i].Err, "output %d", vout)

			if vout > last {
				require.Equal(t, utxo.ParentOutputNoSuchIndex, answers[i].Status, "output %d", vout)
				continue
			}

			require.Equal(t, parent.Outputs[vout].Satoshis, answers[i].Satoshis, "output %d", vout)
			require.Equal(t, []byte(*parent.Outputs[vout].LockingScript), []byte(*answers[i].LockingScript), "output %d", vout)
			require.Positive(t, answers[i].CreatedAt, "output %d carries the parent's createdAt", vout)
		}
	}

	t.Run("by position", func(t *testing.T) {
		parent, parentHash := createParent(t)
		indexed, whole := reads("indexed"), reads("whole")

		requireAnswers(t, parent, lookup(t, parentHash, vouts...), vouts)
		require.Greater(t, reads("indexed"), indexed)
		require.Equal(t, whole, reads("whole"), "no parent was read whole")
	})

	// A coinbase parent is read by position too, and with lane positions on the answers carry the
	// parent's coinbase flag and lane position, as a whole read's do.
	t.Run("a coinbase parent by position", func(t *testing.T) {
		laneSettings := test.CreateBaseTestSettings(t)
		laneSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
		laneStore, _ := newSharedTestStore(t, warnings, laneSettings, "&externalStore=file://"+dir)

		parent := fanOutParent(t, outputs)
		parent.LockTime = NextUniqueLockTime()
		parent.Inputs[0].PreviousTxSatoshis = 1e9
		parentHash := *parent.TxIDChainHash()
		position := lane.Pack(7, 99)

		_, err := laneStore.Create(ctx, parent, 100, utxo.WithSetCoinbase(true), utxo.WithLanePosition(position))
		require.NoError(t, err)

		indexed, whole := reads("indexed"), reads("whole")

		outpoints := make([]utxo.Outpoint, len(vouts))
		for i, vout := range vouts {
			outpoints[i] = utxo.Outpoint{TxID: parentHash, Vout: vout}
		}

		answers, err := laneStore.ParentOutputsForValidation(ctx, outpoints)
		require.NoError(t, err)
		requireAnswers(t, parent, answers, vouts)
		require.Greater(t, reads("indexed"), indexed)
		require.Equal(t, whole, reads("whole"), "no parent was read whole")

		for i, vout := range vouts {
			if vout <= last {
				require.True(t, answers[i].IsCoinbase, "output %d", vout)
				require.Equal(t, position, answers[i].LanePosition, "output %d", vout)
				require.True(t, answers[i].Unmined, "output %d", vout)
			}
		}
	})

	// The whole read re-hashes the file against the txid, and this file is no longer that transaction.
	t.Run("wrong bytes are a storage error", func(t *testing.T) {
		parent, parentHash := createParent(t)

		// The footer cached here stays in use for the rewrite below, which keeps the file's size.
		requireAnswers(t, parent, lookup(t, parentHash, 6), []uint32{6})

		changed := parent.Clone()
		changed.Outputs[5].Satoshis++
		require.NoError(t, store.writeExternalFile(ctx, &parentHash, fileformat.FileTypeTx, changed.ExtendedBytes(), options.WithAllowOverwrite(true)))

		answers := lookup(t, parentHash, 5)
		require.Error(t, answers[0].Err)
		require.True(t, errors.Is(answers[0].Err, errors.ErrStorageError), "got %v", answers[0].Err)

		requireAnswers(t, parent, lookup(t, parentHash, 6), []uint32{6})
	})

	// A page read the server refuses, or a page record that gives an error or no record at all, leaves
	// nothing to check the file against, so that parent is read whole; a parent read in another batch
	// stays indexed.
	t.Run("a page that cannot be read reads its parent whole", func(t *testing.T) {
		refused, refusedHash := createParent(t)
		failed, failedHash := createParent(t)
		healthy, healthyHash := createParent(t)
		both, bothHash := createParent(t) // one page missing, another failing
		unanswered, unansweredHash := createParent(t)

		pageKey := func(txid chainhash.Hash, page uint32) *aerospike.Key {
			key, err := aerospike.NewKey(store.namespace, store.setName, uaerospike.CalculateKeySourceInternal(&txid, page))
			require.NoError(t, err)

			return key
		}

		_, deleteErr := client.Delete(nil, pageKey(bothHash, last/batchSize))
		require.NoError(t, deleteErr)

		refusedKey := string(pageKey(refusedHash, last/batchSize).Digest())
		failedKeys := map[string]bool{string(pageKey(failedHash, last/batchSize).Digest()): true, string(pageKey(bothHash, 1).Digest()): true}
		unansweredKey := string(pageKey(unansweredHash, last/batchSize).Digest())

		chunk := utxoSlotReadChunk
		utxoSlotReadChunk = 1
		store.batchOperateFn = func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			for _, record := range records {
				if string(record.BatchRec().Key.Digest()) == refusedKey {
					return &aerospike.AerospikeError{ResultCode: types.BATCH_MAX_REQUESTS_EXCEEDED}
				}
			}

			if err := store.client.BatchOperate(policy, records); err != nil {
				return err
			}

			for _, record := range records {
				if result := record.BatchRec(); failedKeys[string(result.Key.Digest())] {
					result.Err, result.ResultCode = &aerospike.AerospikeError{ResultCode: types.TIMEOUT}, types.TIMEOUT
				} else if string(result.Key.Digest()) == unansweredKey {
					result.Record = nil
				}
			}

			return nil
		}

		t.Cleanup(func() { utxoSlotReadChunk, store.batchOperateFn = chunk, nil })

		reread := reads("indexed_reread_whole")
		outpoints := []utxo.Outpoint{{TxID: refusedHash, Vout: last}, {TxID: failedHash, Vout: last}, {TxID: unansweredHash, Vout: last},
			{TxID: healthyHash, Vout: last}, {TxID: bothHash, Vout: batchSize}, {TxID: bothHash, Vout: last}}

		answers, err := store.ParentOutputsForValidation(ctx, outpoints)
		require.NoError(t, err)

		for i, parent := range []*bt.Tx{refused, failed, unanswered, healthy} {
			requireAnswers(t, parent, answers[i:i+1], []uint32{last})
		}

		requireAnswers(t, both, answers[4:], []uint32{batchSize, last})
		require.Equal(t, reread+4, reads("indexed_reread_whole"), "every parent with a page it could not read, not the healthy one")
		require.True(t, warnings.saw(fmt.Sprintf("[%s] page record %d or its utxos bin is missing", bothHash, last/batchSize)),
			"a missing page is logged beside a page that failed")
		require.True(t, warnings.saw(fmt.Sprintf("[%s] a utxo page could not be read", refusedHash)))
		require.True(t, warnings.saw(fmt.Sprintf("[%s] a utxo page could not be read", failedHash)))
		require.True(t, warnings.saw(fmt.Sprintf("[%s] a utxo page could not be read", unansweredHash)))
		require.True(t, warnings.saw(fmt.Sprintf("utxo page %d of %s gave neither a record nor an error", last/batchSize, unansweredHash)))
	})

	// A 2.0 file whose index is corrupt is read whole: the whole read does not use the index. A
	// caller that cancels while the file opens is not: nobody is left to answer.
	t.Run("a corrupt index reads the parent whole", func(t *testing.T) {
		corruptParent := func(t *testing.T) (*bt.Tx, chainhash.Hash) {
			parent, parentHash := createParent(t)

			body := parent.ExtendedBytes()
			index, ok := outputIndexFor(fileformat.FileTypeTx, body)
			require.True(t, ok)

			index[0]++ // the footer's first byte, so its checksum no longer matches
			file := io.NopCloser(io.MultiReader(bytes.NewReader(body), bytes.NewReader(index)))
			require.NoError(t, store.externalStore.SetFromReader(ctx, parentHash[:], fileformat.FileTypeTx, file,
				options.WithFormatVersion(fileformat.FormatVersion2), options.WithAllowOverwrite(true)))

			return parent, parentHash
		}

		parent, parentHash := corruptParent(t)
		fault := reads("indexed_fault_whole")

		requireAnswers(t, parent, lookup(t, parentHash, 5, last), []uint32{5, last})
		require.Greater(t, reads("indexed_fault_whole"), fault)
		require.True(t, warnings.saw(fmt.Sprintf("[%s] the 2.0 file could not be read by position", parentHash)))

		_, cancelledHash := corruptParent(t)
		callerCtx, cancel := context.WithCancel(ctx)

		files := store.externalStore
		store.externalStore = &openHookStore{Store: files, open: func(readCtx context.Context) error {
			cancel()

			select {
			case <-readCtx.Done():
			case <-time.After(10 * time.Second):
			}

			return nil
		}}

		t.Cleanup(func() { store.externalStore = files })

		fault, whole := reads("indexed_fault_whole"), reads("whole")
		item := &batchOutpoint{parent: &utxo.Outpoint{TxID: cancelledHash, Vout: 5}, ctx: callerCtx, group: completion.NewGroup(1)}
		store.sendOutpointBatch([]*batchOutpoint{item})

		require.True(t, errors.Is(item.answer.Err, errors.ErrStorageError), "the index fault stands, got %v", item.answer.Err)
		require.Equal(t, fault, reads("indexed_fault_whole"), "a cancelled caller's parent is not read whole")
		require.Equal(t, whole, reads("whole"))
		require.False(t, warnings.saw(fmt.Sprintf("[%s] the 2.0 file could not be read by position", cancelledHash)))
	})

	// A reassigned output's slot holds its new hash, which the file cannot match. The parent is read
	// whole, and a sibling looked up in the same batch is still answered.
	t.Run("a reassigned output is read whole beside its sibling", func(t *testing.T) {
		parent, parentHash := createParent(t)

		hash, err := util.UTXOHashFromOutput(&parentHash, parent.Outputs[5], 5)
		require.NoError(t, err)

		reassigned := &utxo.Spend{TxID: &parentHash, Vout: 5, UTXOHash: hash}
		newHash := chainhash.HashH([]byte("new owner"))

		require.NoError(t, store.FreezeUTXOs(ctx, []*utxo.Spend{reassigned}, tSettings))

		// A frozen slot still carries the utxo hash first, so it is read by position.
		frozenReread := reads("indexed_reread_whole")
		requireAnswers(t, parent, lookup(t, parentHash, 5), []uint32{5})
		require.Equal(t, frozenReread, reads("indexed_reread_whole"), "a frozen output is not reread")

		require.NoError(t, store.ReAssignUTXO(ctx, reassigned, &utxo.Spend{TxID: &parentHash, Vout: 5, UTXOHash: &newHash}, tSettings))

		reread := reads("indexed_reread_whole")

		requireAnswers(t, parent, lookup(t, parentHash, 5, 6), []uint32{5, 6})
		require.Greater(t, reads("indexed_reread_whole"), reread)
	})

	// An index past the file's last output is not warned about: it is usually a bad outpoint, not lost data.
	t.Run("a missing page record is read whole", func(t *testing.T) {
		for _, vouts := range [][]uint32{{last}, {last + 1}, {last + 1, last}, {3 * batchSize, last}} {
			parent, parentHash := createParent(t)

			key, err := aerospike.NewKey(store.namespace, store.setName, uaerospike.CalculateKeySource(&parentHash, last, int(batchSize)))
			require.NoError(t, err)

			_, err = client.Delete(nil, key)
			require.NoError(t, err)

			reread := reads("indexed_reread_whole")

			requireAnswers(t, parent, lookup(t, parentHash, vouts...), vouts)
			require.Greater(t, reads("indexed_reread_whole"), reread)
			// One line for the parent's missing page, however many outputs were asked on it.
			missingPage := fmt.Sprintf("[%s] page record %d or its utxos bin is missing", parentHash, last/batchSize)
			wantWarnings := 0
			if slices.Contains(vouts, last) {
				wantWarnings = 1
			}

			require.Equal(t, wantWarnings, warnings.count(missingPage),
				"outputs %v: the missing page is warned about once, and only where the file has an output on it", vouts)
			require.Equal(t, 1-wantWarnings, warnings.countDebug(missingPage),
				"outputs %v: a missing page with no output asked on it is logged once at debug", vouts)

			// The whole read left the parent in the whole-parent cache, which answers the next lookup.
			indexed := reads("indexed")
			requireAnswers(t, parent, lookup(t, parentHash, vouts...), vouts)
			require.Equal(t, indexed, reads("indexed"), "outputs %v: a cached parent is not read by position", vouts)
		}
	})

	t.Run("an output its record has no slot for is logged", func(t *testing.T) {
		parent, parentHash := createParent(t)

		extended := parent.Clone()
		extended.AddOutput(&bt.Output{Satoshis: 1, LockingScript: parent.Outputs[0].LockingScript})
		require.NoError(t, store.writeExternalFile(ctx, &parentHash, fileformat.FileTypeTx, extended.ExtendedBytes(), options.WithAllowOverwrite(true)))

		reread := reads("indexed_reread_whole")

		// The whole read re-hashes the file against its key, and this file is no longer that transaction.
		answers := lookup(t, parentHash, last+1)
		require.True(t, errors.Is(answers[0].Err, errors.ErrStorageError), "got %v", answers[0].Err)
		require.Greater(t, reads("indexed_reread_whole"), reread)
		require.True(t, warnings.saw(fmt.Sprintf("[%s] output %d of the 2.0 file and its utxo slot disagree", parentHash, last+1)), "the output is named")
	})

	// A parent with no inputs is stored as an outputs file: by the batch writer when it fits one
	// record, and by StorePartialTransactionExternally when it does not.
	t.Run("outputs files", func(t *testing.T) {
		for name, shape := range map[string]struct{ outputs, scriptBytes int }{
			"one record":   {outputs: 100, scriptBytes: 1000},
			"paged record": {outputs: outputs, scriptBytes: 8},
		} {
			t.Run(name, func(t *testing.T) {
				parent := bt.NewTx()
				parent.LockTime = NextUniqueLockTime()

				for i := 0; i < shape.outputs; i++ {
					script := bscript.Script(bytes.Repeat([]byte{byte(i)}, shape.scriptBytes))
					parent.AddOutput(&bt.Output{Satoshis: uint64(1000 + i), LockingScript: &script}) //nolint:gosec // test sizes
				}

				parentHash := *parent.TxIDChainHash()

				_, err := store.Create(ctx, parent, 100)
				require.NoError(t, err)
				require.Equal(t, "O-2.0   ", fileMagic(t, dir, parentHash.String()+".outputs"))

				last := uint32(shape.outputs - 1) //nolint:gosec // test sizes
				answers := lookup(t, parentHash, 0, outputIndexStride, last)

				for i, vout := range []uint32{0, outputIndexStride, last} {
					require.NoError(t, answers[i].Err, "output %d", vout)
					require.Equal(t, parent.Outputs[vout].Satoshis, answers[i].Satoshis, "output %d", vout)
				}
			})
		}
	})

	t.Run("a 1.0 file is read whole", func(t *testing.T) {
		parent, parentHash := createParent(t)

		require.NoError(t, store.externalStore.Set(ctx, parentHash[:], fileformat.FileTypeTx, parent.ExtendedBytes(), options.WithAllowOverwrite(true)))
		require.Equal(t, "T-1.0   ", fileMagic(t, dir, parentHash.String()+".tx"))

		whole := reads("whole")

		requireAnswers(t, parent, lookup(t, parentHash, vouts...), vouts)
		require.Greater(t, reads("whole"), whole)
	})
}

// countingStore counts the files a benchmark opens and the bytes it reads from them.
type countingStore struct {
	blob.Store

	opens, read atomic.Int64
}

func (c *countingStore) GetIoReader(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (io.ReadCloser, error) {
	reader, err := c.Store.GetIoReader(ctx, key, fileType, opts...)
	if err != nil {
		return nil, err
	}

	c.opens.Add(1)

	return &countingReader{ReadCloser: reader, read: &c.read}, nil
}

func (c *countingStore) reset() {
	c.opens.Store(0)
	c.read.Store(0)
}

// countingReader counts what is read through it and passes Seek on, as the file store's reader does.
type countingReader struct {
	io.ReadCloser

	read *atomic.Int64
}

func (r *countingReader) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	r.read.Add(int64(n))

	return n, err
}

func (r *countingReader) Seek(offset int64, whence int) (int64, error) {
	seeker, ok := r.ReadCloser.(io.Seeker)
	if !ok {
		return 0, errors.NewProcessingError("reader cannot seek")
	}

	return seeker.Seek(offset, whence)
}

// p2pkhFanOut is a parent of outputs 25-byte P2PKH outputs, the shape of the 6.2 MB parents
// mainnet-aero read at 894,462.
func p2pkhFanOut(tb testing.TB, outputs int) *bt.Tx {
	tb.Helper()

	tx := fanOutParent(tb, 0)
	tx.Inputs[0].PreviousTxSatoshis = 1e12

	for i := 0; i < outputs; i++ {
		script := bscript.Script{0x76, 0xa9, 0x14, byte(i), byte(i >> 8), byte(i >> 16), 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 0x88, 0xac}
		tx.AddOutput(&bt.Output{Satoshis: uint64(546 + i), LockingScript: &script}) //nolint:gosec // test sizes
	}

	return tx
}

const benchParentOutputs = 182_701

// hashIndexedOutputs hashes each output read by position, the CPU work checkIndexedOutputs adds to
// an indexed lookup. The Aerospike read of the page records it checks against is not measured.
func hashIndexedOutputs(txid chainhash.Hash, outputs indexedOutputs) error {
	var scratch []byte

	for vout, output := range outputs {
		if output == nil {
			continue
		}

		var err error
		if _, scratch, err = util.UTXOHashInto(scratch, &txid, vout, output.LockingScript, output.Satoshis); err != nil {
			return err
		}
	}

	return nil
}

// One output of a 182,701-output parent: read whole, as today, against one lookup by position.
// BenchmarkWriteExternalFile_LargeParent prices the index on the write path: serializing the
// transaction, building its index alone, and writing it as a 1.0 and as a 2.0 file.
func BenchmarkWriteExternalFile_LargeParent(b *testing.B) {
	ctx := context.Background()
	s, _ := newIndexedStore(b)

	parent := p2pkhFanOut(b, benchParentOutputs)
	txid := *parent.TxIDChainHash()
	body := parent.ExtendedBytes()

	b.Run("serialize", func(b *testing.B) {
		b.ReportAllocs()

		for i := 0; i < b.N; i++ {
			_ = parent.ExtendedBytes()
		}
	})

	b.Run("index", func(b *testing.B) {
		b.ReportAllocs()

		for i := 0; i < b.N; i++ {
			_, ok := outputIndexFor(fileformat.FileTypeTx, body)
			require.True(b, ok)
		}
	})

	b.Run("write 1.0", func(b *testing.B) {
		b.ReportAllocs()

		for i := 0; i < b.N; i++ {
			require.NoError(b, s.externalStore.Set(ctx, txid[:], fileformat.FileTypeTx, body, options.WithAllowOverwrite(true)))
		}
	})

	b.Run("write 2.0", func(b *testing.B) {
		b.ReportAllocs()

		for i := 0; i < b.N; i++ {
			require.NoError(b, s.writeExternalFile(ctx, &txid, fileformat.FileTypeTx, body, options.WithAllowOverwrite(true)))
		}
	})
}

func BenchmarkExternalOutputLookup_LargeParent(b *testing.B) {
	ctx := context.Background()

	s, _ := newIndexedStore(b)
	counts := &countingStore{Store: s.externalStore}
	s.externalStore = counts

	parent := p2pkhFanOut(b, benchParentOutputs)
	txid := *parent.TxIDChainHash()
	require.NoError(b, s.writeExternalFile(ctx, &txid, fileformat.FileTypeTx, parent.ExtendedBytes()))

	vout := uint32(benchParentOutputs/2 + 17)
	want := parent.Outputs[vout].Satoshis

	report := func(b *testing.B) {
		b.ReportMetric(float64(counts.read.Load())/float64(b.N), "read-B/op")
		b.ReportMetric(float64(counts.opens.Load())/float64(b.N), "opens/op")
	}

	b.Run("whole", func(b *testing.B) {
		b.ReportAllocs()
		counts.reset()

		for i := 0; i < b.N; i++ {
			outputs, _, err := s.readExternalOutputs(ctx, txid, postGenesisHeight)
			require.NoError(b, err)
			require.Equal(b, want, outputs.output(vout).Satoshis)
		}

		report(b)
	})

	indexed := func(b *testing.B, coldFooter bool) {
		b.ReportAllocs()
		counts.reset()

		for i := 0; i < b.N; i++ {
			if coldFooter {
				b.StopTimer()
				s.externalIndexCache.Stop()
				s.externalIndexCache = util.NewExpiringConcurrentCacheWithMaxWeight[externalIndexKey, *outputIndex](externalIndexCacheTTL,
					externalIndexCacheMaxBytes, (*outputIndex).heldBytes)
				b.StartTimer()
			}

			outputs, handled, _, err := s.readIndexedOutputs(ctx, txid, []uint32{vout})
			require.NoError(b, err)
			require.True(b, handled)
			require.NoError(b, hashIndexedOutputs(txid, outputs))
			require.Equal(b, want, outputs.output(vout).Satoshis)
		}

		report(b)
	}

	b.Run("indexed, footer cached", func(b *testing.B) { indexed(b, false) })
	b.Run("indexed, footer not cached", func(b *testing.B) { indexed(b, true) })
}

// The shape of the 894,462 thrash: 200 parents of 182,701 outputs, their lookups interleaved at
// random, against the whole read with the default 256 MiB cache, which holds about 28 of them.
// The indexed side hashes what it reads but makes no Aerospike read of the page records.
func BenchmarkExternalOutputLookup_Replay894462(b *testing.B) {
	const (
		parents        = 200
		lookups        = 2_000
		voutsPerLookup = 4
	)

	ctx := context.Background()

	s, _ := newIndexedStore(b)
	counts := &countingStore{Store: s.externalStore}
	s.externalStore = counts

	parent := p2pkhFanOut(b, benchParentOutputs)
	txids := make([]chainhash.Hash, parents)

	for i := range txids {
		parent.Inputs[0].PreviousTxOutIndex = uint32(i) //nolint:gosec // test sizes
		txids[i] = *parent.TxIDChainHash()
		require.NoError(b, s.writeExternalFile(ctx, &txids[i], fileformat.FileTypeTx, parent.ExtendedBytes()))
	}

	type step struct {
		txid  chainhash.Hash
		vouts []uint32
	}

	random := rand.New(rand.NewPCG(894_462, 1)) //nolint:gosec // a fixed replay, not a secret
	plan := make([]step, lookups)

	for i := range plan {
		vouts := make([]uint32, voutsPerLookup)
		for v := range vouts {
			vouts[v] = uint32(random.IntN(benchParentOutputs)) //nolint:gosec // test sizes
		}

		plan[i] = step{txid: txids[i%parents], vouts: vouts}
	}

	random.Shuffle(len(plan), func(i, j int) { plan[i], plan[j] = plan[j], plan[i] })

	replay := func(b *testing.B, lookup func(step) error) {
		b.ReportAllocs()
		counts.reset()

		var (
			peak  uint64
			stats runtime.MemStats
		)

		runtime.GC()
		b.ResetTimer()

		for i := 0; i < b.N; i++ {
			for n, next := range plan {
				require.NoError(b, lookup(next))

				if n%50 == 0 {
					runtime.ReadMemStats(&stats)
					peak = max(peak, stats.HeapInuse)
				}
			}
		}

		b.ReportMetric(float64(counts.opens.Load())/float64(b.N), "opens/op")
		b.ReportMetric(float64(counts.read.Load())/float64(b.N)/(1<<20), "read-MiB/op")
		b.ReportMetric(float64(peak)/(1<<20), "peak-heap-MiB")
	}

	b.Run("whole, 256 MiB cache", func(b *testing.B) {
		s.externalOutputsCache = util.NewExpiringConcurrentCacheWithMaxWeight[outpointsCacheKey, *externalOutputs](10*time.Second, 256<<20, (*externalOutputs).heldBytes)
		defer func() {
			s.externalOutputsCache.Stop()
			s.externalOutputsCache = nil
		}()

		replay(b, func(next step) error {
			outputs, err := s.externalParentOutputs(ctx, next.txid, postGenesisHeight)
			if err != nil {
				return err
			}

			for _, vout := range next.vouts {
				if outputs.output(vout) == nil {
					return errors.NewProcessingError("output %d missing", vout)
				}
			}

			return nil
		})
	})

	b.Run("indexed", func(b *testing.B) {
		replay(b, func(next step) error {
			outputs, handled, _, err := s.readIndexedOutputs(ctx, next.txid, next.vouts)
			if err != nil {
				return err
			}

			if !handled || len(outputs) != len(slices.Compact(slices.Sorted(slices.Values(next.vouts)))) {
				return errors.NewProcessingError("lookup not answered by position")
			}

			return hashIndexedOutputs(next.txid, outputs)
		})
	})
}
