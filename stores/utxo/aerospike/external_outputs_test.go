package aerospike

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"reflect"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/utxopersister"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
)

// Regtest activates Genesis at 10,000.
const (
	preGenesisHeight  = 1
	postGenesisHeight = 20000
)

// newExternalOutputsStore is a Store with only what the external reads need: regtest
// settings and an in-memory blob store whose readers report their size. Neither cache is set unless a test sets one.
func newExternalOutputsStore(t testing.TB) *Store {
	t.Helper()

	mem := memory.New()
	t.Cleanup(func() { require.NoError(t, mem.Close(context.Background())) })

	return externalOutputsTestStore(sizedReads{Store: mem})
}

// externalOutputsTestStore is a store on the regression network with only externalStore set up.
func externalOutputsTestStore(externalStore blob.Store) *Store {
	chainParams := chaincfg.RegressionNetParams
	tSettings := &settings.Settings{}
	tSettings.ChainCfgParams = &chainParams

	return &Store{ctx: context.Background(), logger: ulogger.TestLogger{}, settings: tSettings, externalStore: externalStore}
}

// sizedReads hands out readers that can say how much is left, as the file blob store's can; the
// memory store's cannot.
type sizedReads struct{ blob.Store }

func (s sizedReads) GetIoReader(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (io.ReadCloser, error) {
	data, err := s.Store.Get(ctx, key, fileType, opts...)
	if err != nil {
		return nil, err
	}

	return sizedReader{bytes.NewReader(data)}, nil
}

type sizedReader struct{ *bytes.Reader }

func (sizedReader) Close() error { return nil }

type cancelledLeaderReads struct {
	blob.Store
	reads   atomic.Int32
	started chan struct{}
}

func (s *cancelledLeaderReads) GetIoReader(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (io.ReadCloser, error) {
	if s.reads.Add(1) == 1 {
		close(s.started)
		<-ctx.Done()
		return nil, ctx.Err()
	}

	return s.Store.GetIoReader(ctx, key, fileType, opts...)
}

// heldTimeoutReads holds its first read until release closes, then fails it with a wrapped
// context.DeadlineExceeded, as an HTTP blob store's client timeout does with the caller live.
type heldTimeoutReads struct {
	blob.Store
	reads   atomic.Int32
	started chan struct{}
	release chan struct{}
}

func (s *heldTimeoutReads) GetIoReader(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (io.ReadCloser, error) {
	if s.reads.Add(1) == 1 {
		close(s.started)
		<-s.release

		return nil, errors.NewServiceError("client timeout", context.DeadlineExceeded)
	}

	return s.Store.GetIoReader(ctx, key, fileType, opts...)
}

// waitForCacheWaiter waits until a goroutine is blocked in the outputs cache on another
// caller's read.
func waitForCacheWaiter(t *testing.T) {
	t.Helper()

	require.Eventually(t, func() bool {
		buf := make([]byte, 1<<20)
		buf = buf[:runtime.Stack(buf, true)]

		for _, goroutine := range bytes.Split(buf, []byte("\n\n")) {
			if bytes.Contains(goroutine, []byte("sync.(*WaitGroup).Wait")) && bytes.Contains(goroutine, []byte("ExpiringConcurrentCache")) {
				return true
			}
		}

		return false
	}, 2*time.Second, time.Millisecond, "no caller joined the cache leader's read")
}

// timedOutReads fails its first timeouts reads with a wrapped context.DeadlineExceeded, as an HTTP
// blob store's client timeout does, whatever the caller's context.
type timedOutReads struct {
	blob.Store
	reads    atomic.Int32
	timeouts int32
}

func (s *timedOutReads) GetIoReader(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (io.ReadCloser, error) {
	if s.reads.Add(1) <= s.timeouts {
		return nil, errors.NewServiceError("client timeout", context.DeadlineExceeded)
	}

	return s.Store.GetIoReader(ctx, key, fileType, opts...)
}

// fanOutParent is a parent with outputs P2PKH-like outputs, each script and value distinct.
// Every spendable output is cheap to build, so a test can make one as large as a mainnet
// fan-out transaction.
func fanOutParent(t testing.TB, outputs int) *bt.Tx {
	t.Helper()

	tx := bt.NewTx()
	require.NoError(t, tx.From("0000000000000000000000000000000000000000000000000000000000000001", 7,
		"76a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac", 5000))

	for i := 0; i < outputs; i++ {
		script := bscript.Script([]byte{0x76, 0xa9, 0x14, byte(i), byte(i >> 8), byte(i >> 16), 0x88, 0xac})
		tx.AddOutput(&bt.Output{Satoshis: uint64(1000 + i), LockingScript: &script})
	}

	return tx
}

// mixedParent has one output of each shape the era rule treats differently.
func mixedParent(t testing.TB) *bt.Tx {
	t.Helper()

	tx := fanOutParent(t, 2)

	for _, script := range [][]byte{
		{bscript.OpFALSE, bscript.OpRETURN, 0xbe, 0xef}, // unspendable in every era
		{bscript.OpRETURN, 0x01},                        // unspendable before Genesis only
		bytes.Repeat([]byte{0x51}, 10001),               // oversized: unspendable before Genesis only
		{},                                              // empty script: always kept
	} {
		s := bscript.Script(script)
		tx.AddOutput(&bt.Output{Satoshis: 7, LockingScript: &s})
	}

	return tx
}

// outputsBlob is tx's outputs-only blob, with every output in it except those in skip.
func outputsBlob(tx *bt.Tx, skip map[int]bool) []byte {
	wrapper := utxopersister.UTXOWrapper{TxID: *tx.TxIDChainHash(), Height: 5}

	for i, out := range tx.Outputs {
		if skip[i] {
			continue
		}

		wrapper.UTXOs = append(wrapper.UTXOs, &utxopersister.UTXO{Index: uint32(i), Value: out.Satoshis, Script: *out.LockingScript})
	}

	return wrapper.Bytes()
}

// repeatedIndexBlob is parent's outputs-only blob with a second record for output 0, which the
// era rule drops before Genesis only, so a read must count output 0 once and take the later record.
func repeatedIndexBlob(parent *bt.Tx) []byte {
	wrapper := utxopersister.UTXOWrapper{TxID: *parent.TxIDChainHash(), Height: 5}

	for i, out := range parent.Outputs {
		wrapper.UTXOs = append(wrapper.UTXOs, &utxopersister.UTXO{Index: uint32(i), Value: out.Satoshis, Script: *out.LockingScript})
	}

	wrapper.UTXOs = append(wrapper.UTXOs, &utxopersister.UTXO{Index: 0, Value: 9, Script: []byte{bscript.OpRETURN, 0x01}})

	return wrapper.Bytes()
}

// TestReadExternalOutputs_MatchesDecodingReader pins that the outputs-only read gives, for every
// index, exactly the output go-bt's decoding reader (decodedExternalOutputs) gives, in both eras,
// for each blob the store writes and whichever way the read takes.
func TestReadExternalOutputs_MatchesDecodingReader(t *testing.T) {
	ctx := context.Background()
	parent := mixedParent(t)
	parentHash := *parent.TxIDChainHash()

	blobs := []struct {
		name     string
		fileType fileformat.FileType
		blob     []byte
	}{
		{"extended transaction", fileformat.FileTypeTx, parent.ExtendedBytes()},
		{"standard transaction", fileformat.FileTypeTx, parent.Bytes()},
		{"outputs only, with a pruned output", fileformat.FileTypeOutputs, outputsBlob(parent, map[int]bool{1: true})},
		{"outputs only, with a repeated index", fileformat.FileTypeOutputs, repeatedIndexBlob(parent)},
	}

	readers := []struct {
		name  string
		cap   int
		sized bool
	}{
		{"read whole", maxExternalBlobRead, true},
		{"past the read cap", 1, true},
		{"unsized reader", maxExternalBlobRead, false},
	}

	for _, b := range blobs {
		for _, height := range []uint32{preGenesisHeight, postGenesisHeight} {
			for _, reader := range readers {
				t.Run(fmt.Sprintf("%s at height %d, %s", b.name, height, reader.name), func(t *testing.T) {
					defaultCap := maxExternalBlobRead
					maxExternalBlobRead = reader.cap
					t.Cleanup(func() { maxExternalBlobRead = defaultCap })

					s := newExternalOutputsStore(t)
					if !reader.sized {
						s.externalStore = s.externalStore.(sizedReads).Store
					}
					require.NoError(t, s.externalStore.Set(ctx, parentHash[:], b.fileType, b.blob))

					decoded, decodedLive, err := s.decodedExternalOutputs(ctx, parentHash, height)
					require.NoError(t, err)

					outputs, live, err := s.readExternalOutputs(ctx, parentHash, height)
					require.NoError(t, err)

					wantLive := 0

					for vout := 0; vout < len(parent.Outputs)+2; vout++ {
						want := decoded.output(uint32(vout))
						got := outputs.output(uint32(vout))
						if want == nil {
							require.Nil(t, got, "output %d", vout)
							continue
						}

						wantLive++

						require.NotNil(t, got, "output %d", vout)
						require.Equal(t, want.Satoshis, got.Satoshis, "output %d", vout)
						require.Equal(t, []byte(*want.LockingScript), []byte(*got.LockingScript), "output %d", vout)
					}

					require.Equal(t, wantLive, live)
					require.Equal(t, wantLive, decodedLive)
				})
			}
		}
	}
}

// readBlob reads a blob whole only when the reader says how much is left and that fits the
// limit; otherwise it reads nothing, so neither a corrupt size nor an unsized stream makes a huge buffer.
func TestReadBlob_ReadsWholeOnlyWhenSizedAndWithinTheLimit(t *testing.T) {
	data := []byte("an external transaction blob")

	tests := []struct {
		name       string
		reader     *bytes.Reader
		sized      bool
		limit      int
		wantDecode bool
	}{
		{"sized, within the limit", bytes.NewReader(data), true, len(data), false},
		{"sized, past the limit", bytes.NewReader(data), true, len(data) - 1, true},
		{"unsized", bytes.NewReader(data), false, len(data), true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var r io.Reader = tt.reader
			if !tt.sized {
				r = struct{ io.Reader }{tt.reader}
			}

			blob, decode, err := readBlob(r, tt.limit)
			require.NoError(t, err)
			require.Equal(t, tt.wantDecode, decode)

			if tt.wantDecode {
				require.Nil(t, blob)
				require.Equal(t, len(data), tt.reader.Len(), "nothing is read before the decoding reader takes over")

				return
			}

			require.Equal(t, data, blob)
		})
	}
}

// Many inputs claiming one large output must share its script rather than each copy it; a
// small script is copied so a child does not hold the whole slab, and only one of onceScriptBytes
// or more goes through oncePerIndex's map.
func TestExternalOutputs_SharesOnlyLargeScripts(t *testing.T) {
	sources := [][]byte{make([]byte, sharedScriptBytes+1, 1<<20), {0x51}, {0x52}, make([]byte, sharedScriptBytes), make([]byte, onceScriptBytes)}
	slots := []externalOutputSlot{
		{satoshis: 1, length: sharedScriptBytes + 1}, {satoshis: 2, length: 1}, {satoshis: 3, length: 1}, {satoshis: 4, length: sharedScriptBytes},
		{satoshis: 5, length: onceScriptBytes},
	}
	parent := packSlots(slots, func(i int) []byte { return sources[i] }, false)
	require.NotSame(t, &sources[0][0], &parent.large[0][0], "a large script read from a blob is copied out of it")

	owned := packSlots(slots, func(i int) []byte { return sources[i] }, true)
	require.Same(t, &sources[0][0], &owned.large[0][0], "an owned large script is kept, not copied")
	require.Equal(t, len(sources[0]), cap(*owned.output(0).LockingScript), "an append to an output cannot write past its script")
	cache := util.NewExpiringConcurrentCacheWithMaxWeight[int, *externalOutputs](time.Minute, 1<<20, (*externalOutputs).heldBytes)
	t.Cleanup(cache.Stop)
	_, err := cache.GetOrSet(1, func() (*externalOutputs, bool, error) { return owned, true, nil })
	require.NoError(t, err)
	_, cached := cache.Get(1)
	require.False(t, cached, "the cache charges the owned script's backing capacity")

	require.Len(t, parent.scripts, 2+onceScriptBytes, "only the small scripts are in the slab")

	for vout, wantMap := range []bool{false, false, false, false, true, false} {
		require.Equal(t, wantMap, parent.copiesScript(uint32(vout)), "output %d", vout)
	}
	require.Len(t, parent.large, 2, "a script of exactly sharedScriptBytes is large")
	require.Equal(t, sources[3], []byte(*parent.output(3).LockingScript))

	first, second := *parent.output(0).LockingScript, *parent.output(0).LockingScript
	require.Same(t, &first[0], &second[0], "every lookup of a large script shares one copy")
	require.NotSame(t, &sources[0][0], &first[0], "that copy is the parent's own, not the blob's")
	require.Equal(t, len(first), cap(first), "an append must not write into it")

	small := *parent.output(2).LockingScript
	require.Equal(t, []byte{0x52}, []byte(small))
	require.NotSame(t, &parent.scripts[1], &small[0], "a small script is copied out of the slab")
}

// txReadFault fails every full-transaction read with a fault that is not absence.
type txReadFault struct{ blob.Store }

func (f txReadFault) GetIoReader(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (io.ReadCloser, error) {
	if fileType == fileformat.FileTypeTx {
		return nil, errors.NewStorageError("disk fault")
	}

	return f.Store.GetIoReader(ctx, key, fileType, opts...)
}

// TestReadExternalOutputs_RefusesBadBlobs pins that every blob the decoded reconstruction
// refuses is refused here too, as a storage fault and never as a transaction fault: the bytes
// are this node's own, so a bad blob says nothing about the block or the peer.
func TestReadExternalOutputs_RefusesBadBlobs(t *testing.T) {
	ctx := context.Background()
	parent := fanOutParent(t, 3)
	parentHash := *parent.TxIDChainHash()
	other := fanOutParent(t, 4)

	good := parent.ExtendedBytes()
	script := *parent.Outputs[1].LockingScript
	flipped := bytes.Clone(good)
	flipped[bytes.Index(good, script)+3] ^= 0xff

	// An output count no blob could hold must be refused before the table is allocated.
	countBytes := bt.VarInt(uint64(len(parent.Outputs))).Bytes()
	outputBytes := 0
	for _, out := range parent.Outputs {
		outputBytes += len(out.Bytes())
	}
	countAt := len(good) - 4 - outputBytes - len(countBytes)
	hugeCount := append(append(bytes.Clone(good[:countAt]), 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff), good[countAt+len(countBytes):]...)

	// One more output than the blob holds, a count small enough to pass the nine-bytes-per-output
	// check, must be refused before the table is allocated.
	oneMore := bytes.Clone(good)
	oneMore[countAt] = byte(len(parent.Outputs) + 1)

	// Each varint in the blob, written wider than its value needs. go-bt refuses every one.
	standard := parent.Bytes()
	lastScript := *parent.Outputs[len(parent.Outputs)-1].LockingScript
	standardCountAt := len(standard) - 4 - outputBytes - len(countBytes)
	extendedPreviousScriptAt := 10 + 1 + 36 + 1 + 4 + 8

	farIndex := utxopersister.UTXOWrapper{TxID: parentHash, UTXOs: []*utxopersister.UTXO{{Index: 1 << 30, Value: 1, Script: []byte{0x51}}}}
	outputs := outputsBlob(parent, nil)

	tests := []struct {
		name     string
		fileType fileformat.FileType
		blob     []byte
		message  string
		txFault  bool
	}{
		{"another transaction under the key", fileformat.FileTypeTx, other.ExtendedBytes(), "does not hash to the key it was stored under", false},
		{"a flipped byte in a locking script", fileformat.FileTypeTx, flipped, "does not hash to the key it was stored under", false},
		{"a truncated transaction", fileformat.FileTypeTx, good[:len(good)/2], "could not read tx from stream", false},
		{"a transaction cut before its locktime", fileformat.FileTypeTx, good[:len(good)-2], "could not read tx from stream", false},
		{"an output count larger than the blob", fileformat.FileTypeTx, hugeCount, "blob ends before its outputs", false},
		{"an output count one more than the blob holds", fileformat.FileTypeTx, oneMore, "blob ends before its outputs", false},
		{"a wide input count", fileformat.FileTypeTx, widenVarInt(standard, 4, 3), "not minimally encoded", false},
		{"a wide unlocking script length", fileformat.FileTypeTx, widenVarInt(standard, 4+1+36, 3), "not minimally encoded", false},
		{"a wide output count", fileformat.FileTypeTx, widenVarInt(standard, standardCountAt, 3), "not minimally encoded", false},
		{"an output count in five bytes", fileformat.FileTypeTx, widenVarInt(standard, standardCountAt, 5), "not minimally encoded", false},
		{"an output count in nine bytes", fileformat.FileTypeTx, widenVarInt(standard, standardCountAt, 9), "not minimally encoded", false},
		{"a wide locking script length", fileformat.FileTypeTx, widenVarInt(standard, len(standard)-4-len(lastScript)-1, 3), "not minimally encoded", false},
		{"a wide input count in an extended blob", fileformat.FileTypeTx, widenVarInt(good, 10, 3), "not minimally encoded", false},
		{"a wide previous script length in an extended blob", fileformat.FileTypeTx, widenVarInt(good, extendedPreviousScriptAt, 3), "not minimally encoded", false},
		{"a wide output count in an extended blob", fileformat.FileTypeTx, widenVarInt(good, countAt, 3), "not minimally encoded", false},
		{"an outputs blob declaring another txid", fileformat.FileTypeOutputs, outputsBlob(other, nil), "declares a different txid", false},
		{"a truncated outputs blob", fileformat.FileTypeOutputs, outputs[:len(outputs)-3], "could not read outputs from reader", false},
		{"an outputs blob with a far output index", fileformat.FileTypeOutputs, farIndex.Bytes(), "reconstruction bound", false},
		{"a fault reading the transaction beside a good outputs blob", fileformat.FileTypeOutputs, outputs, "could not read tx from external store", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newExternalOutputsStore(t)
			require.NoError(t, s.externalStore.Set(ctx, parentHash[:], tt.fileType, tt.blob))

			if tt.txFault {
				s.externalStore = txReadFault{Store: s.externalStore}
			}

			// The decoding reader, which takes blobs too large or unsized for this parse, must
			// refuse each of these blobs too.
			_, _, err := s.decodedExternalOutputs(ctx, parentHash, postGenesisHeight)
			require.Error(t, err, "the decoding reader accepts this blob")

			_, _, err = s.readExternalOutputs(ctx, parentHash, postGenesisHeight)
			require.Error(t, err)
			require.Contains(t, err.Error(), tt.message)
			require.True(t, errors.Is(err, errors.ErrStorageError), "must be a storage fault")
			require.False(t, errors.Is(err, errors.ErrTxInvalid), "must never be a consensus violation")
		})
	}
}

// widenVarInt rewrites the one-byte varint at offset in blob in width bytes (3, 5 or 9), the
// same value written wider than it needs.
func widenVarInt(blob []byte, offset, width int) []byte {
	wide := make([]byte, width)
	wide[0] = map[int]byte{3: 0xfd, 5: 0xfe, 9: 0xff}[width]
	wide[1] = blob[offset]

	return append(append(bytes.Clone(blob[:offset]), wide...), blob[offset+1:]...)
}

// TestBlobCursor_VarIntRefusesWhatGoBtRefuses feeds each encoding to the in-place parse and to
// go-bt's reader: they must agree on the value, and on refusing a prefix wider than it needs.
func TestBlobCursor_VarIntRefusesWhatGoBtRefuses(t *testing.T) {
	tests := []struct {
		name     string
		encoding []byte
		want     uint64
		refused  bool
	}{
		{"largest one-byte value", []byte{0xfc}, 0xfc, false},
		{"one-byte value in three bytes", []byte{0xfd, 0xfc, 0x00}, 0, true},
		{"smallest three-byte value", []byte{0xfd, 0xfd, 0x00}, 0xfd, false},
		{"largest three-byte value", []byte{0xfd, 0xff, 0xff}, 0xffff, false},
		{"three-byte value in five bytes", []byte{0xfe, 0xff, 0xff, 0x00, 0x00}, 0, true},
		{"smallest five-byte value", []byte{0xfe, 0x00, 0x00, 0x01, 0x00}, 1 << 16, false},
		{"five-byte value in nine bytes", []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0x00, 0x00, 0x00, 0x00}, 0, true},
		{"smallest nine-byte value", []byte{0xff, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00}, 1 << 32, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var goBt bt.VarInt

			_, goBtErr := goBt.ReadFrom(bytes.NewReader(tt.encoding))
			require.Equal(t, tt.refused, goBtErr != nil, "go-bt: %v", goBtErr)

			c := &blobCursor{blob: tt.encoding}
			got := c.varInt()
			require.Equal(t, tt.refused, c.short)
			require.Equal(t, tt.refused, c.nonMinimal)

			if !tt.refused {
				require.Equal(t, tt.want, got)
				require.Equal(t, uint64(goBt), got)
			}
		})
	}
}

// TestExternalParentOutputs_AllocationsDoNotGrowWithOutputs pins the mainnet-aero stall: one
// lookup of a fan-out parent decoded every output into its own objects, so a block spending
// from many such parents kept the garbage collector running back to back.
func TestExternalParentOutputs_AllocationsDoNotGrowWithOutputs(t *testing.T) {
	ctx := context.Background()

	allocsFor := func(outputs int) float64 {
		s := newExternalOutputsStore(t)
		parent := fanOutParent(t, outputs)
		parentHash := *parent.TxIDChainHash()
		require.NoError(t, s.externalStore.Set(ctx, parentHash[:], fileformat.FileTypeTx, parent.ExtendedBytes()))

		return allocsInCall(t, 3, func() {
			parentOutputs, err := s.externalParentOutputs(ctx, parentHash, postGenesisHeight)
			require.NoError(t, err)
			require.NotNil(t, parentOutputs.output(uint32(outputs-1)))
		})
	}

	// The fixture's readers report their size, as the file store's do, so the blob is read
	// into one buffer; anything near one object per output is the defect.
	small, large := allocsFor(10), allocsFor(20000)
	require.Less(t, large-small, 200.0, "a lookup allocated %.0f objects for a 20,000-output parent and %.0f for a 10-output one", large, small)
}

// allocsInCall is testing.AllocsPerRun counting only allocations whose recorded stack, at most 32
// frames, still holds fn's caller. A goroutine fn starts is not counted, so fn must do its work on
// its own goroutine. AllocsPerRun reads the process-wide count, which other goroutines pushed past
// the tests' limits in CI.
func allocsInCall(t testing.TB, runs int, fn func()) float64 {
	t.Helper()

	fn() // warm up, as testing.AllocsPerRun does

	defer func(rate int) { runtime.MemProfileRate = rate }(runtime.MemProfileRate)
	runtime.MemProfileRate = 1 // record every allocation, with its stack

	before := allocsUnderMarker(t)

	for range runs {
		allocMarker(fn)
	}

	return float64(allocsUnderMarker(t)-before) / float64(runs)
}

// allocMarker is the frame allocsUnderMarker looks for in an allocation's stack.
//
//go:noinline
func allocMarker(fn func()) { fn() }

// allocsUnderMarker returns how many objects the memory profile has recorded with allocMarker on
// their stack.
func allocsUnderMarker(t testing.TB) int64 {
	t.Helper()

	// The profile publishes a garbage collection's allocations at the end of the next one.
	runtime.GC()
	runtime.GC()

	var records []runtime.MemProfileRecord

	for n, ok := runtime.MemProfile(nil, true); !ok; {
		records = make([]runtime.MemProfileRecord, n+64)
		n, ok = runtime.MemProfile(records, true)
		records = records[:n]
	}

	marker := runtime.FuncForPC(reflect.ValueOf(allocMarker).Pointer()).Name()

	var count int64

	for _, record := range records {
		frames := runtime.CallersFrames(record.Stack())

		for {
			frame, more := frames.Next()
			if frame.Function == marker {
				count += record.AllocObjects
				break
			}

			if !more {
				break
			}
		}
	}

	return count
}

// allocsInCall must count each object fn allocates on its own goroutine within the 32 recorded
// frames below allocMarker, and none that another goroutine allocates meanwhile.
func TestAllocsInCall_CountsOnlyTheCallersObjects(t *testing.T) {
	var stop atomic.Bool

	done := make(chan struct{})

	go func() {
		defer close(done)

		for !stop.Load() {
			noiseSink = &allocObject{}
		}
	}()

	allocs := allocsInCall(t, 3, func() {
		for range 100 {
			allocSink = &allocObject{}
			runtime.Gosched() // let the other goroutine allocate in between
		}
	})

	stop.Store(true)
	<-done

	require.Equal(t, 100.0, allocs)
}

// allocObject holds a pointer, so the tiny allocator, which packs small pointer-free objects into
// one block, does not take it.
type allocObject struct {
	next *allocObject
	pad  [2]uint64
}

// allocSink and noiseSink keep the objects on the heap; each has one writer.
var allocSink, noiseSink *allocObject

// A lookup that waits for another's read of the same parent closes the file it opened first, so
// its file permit is free for that read, which may reopen the file.
func TestExternalParentOutputs_AWaiterClosesItsFileFirst(t *testing.T) {
	s := newExternalOutputsStore(t)
	s.externalOutputsCache = util.NewExpiringConcurrentCache[outpointsCacheKey, *externalOutputs](time.Minute)
	t.Cleanup(s.externalOutputsCache.Stop)

	parentHash := *fanOutParent(t, 2).TxIDChainHash()
	key := outpointsCacheKey{txid: parentHash}
	started, release := make(chan struct{}), make(chan struct{})
	leader := make(chan error, 1)

	go func() {
		_, err := s.externalOutputsCache.GetOrSet(key, func() (*externalOutputs, bool, error) {
			close(started)
			<-release

			return &externalOutputs{}, false, nil
		})
		leader <- err
	}()

	<-started

	file := &closeSignal{closed: make(chan struct{})}
	waiter := make(chan error, 1)

	go func() {
		_, err := s.externalParentOutputsFrom(context.Background(), parentHash, postGenesisHeight,
			&openedExternal{reader: file, fileType: fileformat.FileTypeTx})
		waiter <- err
	}()

	select {
	case <-file.closed:
	case <-time.After(5 * time.Second):
		t.Fatal("the waiting lookup kept its file open while the other read was in flight")
	}

	close(release)
	require.NoError(t, <-leader)
	require.NoError(t, <-waiter)
}

// closeSignal is an open file that reports its Close.
type closeSignal struct {
	io.Reader
	closed chan struct{}
}

func (c *closeSignal) Close() error {
	close(c.closed)

	return nil
}

// TestExternalParentOutputs_Caches pins the cache rules: a parent with two or more live outputs is
// served from the cache and a refused blob never is, a parent larger than the byte budget is not
// kept, and a parent read through a reader that cannot report its size is kept like any other.
func TestExternalParentOutputs_Caches(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name        string
		outputs     int
		budget      int64
		unsized     bool
		largeScript bool
		wantCached  bool
	}{
		{"two live outputs are kept", 2, 1 << 20, false, false, true},
		{"one live output is not kept", 1, 1 << 20, false, false, false},
		{"a parent larger than the byte budget is not kept", 2, 64, false, false, false},
		{"a decoded parent with two live outputs is kept", 2, 1 << 20, true, false, true},
		{"a decoded parent larger than the byte budget is not kept", 2, 64, true, false, false},
		{"a decoded script fitting the byte budget is kept", 2, 205000, true, true, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newExternalOutputsStore(t)
			if tt.unsized {
				s.externalStore = s.externalStore.(sizedReads).Store
			}

			s.externalOutputsCache = util.NewExpiringConcurrentCacheWithMaxWeight[outpointsCacheKey, *externalOutputs](10*time.Second, tt.budget, (*externalOutputs).heldBytes)
			t.Cleanup(s.externalOutputsCache.Stop)

			parent := fanOutParent(t, tt.outputs)
			if tt.largeScript {
				script := bscript.Script(bytes.Repeat([]byte{0x51}, 200000))
				parent.Outputs[0].LockingScript = &script
			}
			parentHash := *parent.TxIDChainHash()

			// A refused read first: it must not be kept, or the repaired blob below is never read.
			require.NoError(t, s.externalStore.Set(ctx, parentHash[:], fileformat.FileTypeTx, fanOutParent(t, 5).ExtendedBytes()))
			_, err := s.externalParentOutputs(ctx, parentHash, postGenesisHeight)
			require.Error(t, err)

			require.NoError(t, s.externalStore.Set(ctx, parentHash[:], fileformat.FileTypeTx, parent.ExtendedBytes(), options.WithAllowOverwrite(true)))
			_, err = s.externalParentOutputs(ctx, parentHash, postGenesisHeight)
			require.NoError(t, err)

			// With the blob gone, only the cache can answer.
			require.NoError(t, s.externalStore.Del(ctx, parentHash[:], fileformat.FileTypeTx))

			parentOutputs, err := s.externalParentOutputs(ctx, parentHash, postGenesisHeight)
			if !tt.wantCached {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
			require.Equal(t, uint64(1000), parentOutputs.output(0).Satoshis)

			// Each era is its own entry, since the era rule decides which outputs are kept.
			_, err = s.externalParentOutputs(ctx, parentHash, preGenesisHeight)
			require.Error(t, err)
		})
	}

	t.Run("a caller's own context-shaped read failure comes back after one read", func(t *testing.T) {
		s := newExternalOutputsStore(t)
		reader := &timedOutReads{Store: s.externalStore, timeouts: 1}
		s.externalStore = reader
		s.externalOutputsCache = util.NewExpiringConcurrentCacheWithMaxWeight[outpointsCacheKey, *externalOutputs](10*time.Second, 1<<20, (*externalOutputs).heldBytes)
		t.Cleanup(s.externalOutputsCache.Stop)

		parent := fanOutParent(t, 2)
		parentHash := *parent.TxIDChainHash()
		require.NoError(t, s.externalStore.Set(ctx, parentHash[:], fileformat.FileTypeTx, parent.ExtendedBytes()))

		// As an HTTP client timeout reads, while this caller's own context is live.
		_, err := s.externalParentOutputs(ctx, parentHash, postGenesisHeight)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, int32(1), reader.reads.Load(), "a read this caller led is not retried")
	})

	t.Run("a caller waiting on a read that times out with its leader live gets the error without reading", func(t *testing.T) {
		s := newExternalOutputsStore(t)
		reader := &heldTimeoutReads{Store: s.externalStore, started: make(chan struct{}), release: make(chan struct{})}
		s.externalStore = reader
		s.externalOutputsCache = util.NewExpiringConcurrentCacheWithMaxWeight[outpointsCacheKey, *externalOutputs](10*time.Second, 1<<20, (*externalOutputs).heldBytes)
		t.Cleanup(s.externalOutputsCache.Stop)

		parent := fanOutParent(t, 2)
		parentHash := *parent.TxIDChainHash()
		require.NoError(t, s.externalStore.Set(ctx, parentHash[:], fileformat.FileTypeTx, parent.ExtendedBytes()))

		leaderDone := make(chan error, 1)
		go func() {
			_, err := s.externalParentOutputs(ctx, parentHash, postGenesisHeight)
			leaderDone <- err
		}()
		<-reader.started

		waiterDone := make(chan error, 1)
		go func() {
			_, err := s.externalParentOutputs(ctx, parentHash, postGenesisHeight)
			waiterDone <- err
		}()
		waitForCacheWaiter(t)
		close(reader.release)

		for name, done := range map[string]chan error{"leader": leaderDone, "waiter": waiterDone} {
			select {
			case err := <-done:
				require.ErrorIs(t, err, context.DeadlineExceeded, name)
			case <-time.After(2 * time.Second):
				t.Fatalf("%s did not return", name)
			}
		}

		require.Equal(t, int32(1), reader.reads.Load(), "a waiter does not read again after a blob store timeout")
	})

	t.Run("an active caller retries after the cache leader is cancelled", func(t *testing.T) {
		s := newExternalOutputsStore(t)
		reader := &cancelledLeaderReads{Store: s.externalStore, started: make(chan struct{})}
		s.externalStore = reader
		s.externalOutputsCache = util.NewExpiringConcurrentCacheWithMaxWeight[outpointsCacheKey, *externalOutputs](10*time.Second, 1<<20, (*externalOutputs).heldBytes)
		t.Cleanup(s.externalOutputsCache.Stop)

		parent := fanOutParent(t, 2)
		parentHash := *parent.TxIDChainHash()
		require.NoError(t, s.externalStore.Set(ctx, parentHash[:], fileformat.FileTypeTx, parent.ExtendedBytes()))

		leaderCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		leaderDone := make(chan error, 1)
		go func() {
			_, err := s.externalParentOutputs(leaderCtx, parentHash, postGenesisHeight)
			leaderDone <- err
		}()

		select {
		case <-reader.started:
		case <-time.After(2 * time.Second):
			t.Fatal("cache leader did not start reading")
		}

		waiterDone := make(chan error, 1)
		go func() {
			outputs, err := s.externalParentOutputs(ctx, parentHash, postGenesisHeight)
			if err == nil && outputs.output(0) == nil {
				err = errors.NewProcessingError("active caller lost the parent output")
			}
			waiterDone <- err
		}()
		waitForCacheWaiter(t)
		cancel()

		select {
		case err := <-leaderDone:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(2 * time.Second):
			t.Fatal("cancelled cache leader did not return")
		}
		select {
		case err := <-waiterDone:
			require.NoError(t, err)
		case <-time.After(2 * time.Second):
			t.Fatal("active cache waiter did not return")
		}
	})
}

// A hundred concurrent lookups of one parent open its blob as often as one lookup does: the
// first read is shared with the lookups waiting on it and kept for the ones after. An unsized
// reader is opened twice, once to find it cannot be sized and once to decode.
func TestExternalParentOutputs_ConcurrentLookupsReadOnce(t *testing.T) {
	for _, tt := range []struct {
		unsized   bool
		wantOpens int
	}{{false, 1}, {true, 2}} {
		t.Run(fmt.Sprintf("unsized=%v", tt.unsized), func(t *testing.T) {
			s := newExternalOutputsStore(t)
			mem := s.externalStore.(sizedReads).Store.(*memory.Memory)

			if tt.unsized {
				s.externalStore = mem
			}

			s.externalOutputsCache = util.NewExpiringConcurrentCache[outpointsCacheKey, *externalOutputs](10 * time.Second)
			t.Cleanup(s.externalOutputsCache.Stop)

			parentHash := storeTx(t, s, fanOutParent(t, 3))

			var g errgroup.Group
			for range 100 {
				g.Go(func() error {
					_, err := s.externalParentOutputs(context.Background(), parentHash, postGenesisHeight)
					return err
				})
			}

			require.NoError(t, g.Wait())
			require.Equal(t, tt.wantOpens, mem.Counters["get"])
		})
	}
}

// BenchmarkExternalParentLookup times the outputs-only read of one 180,000-output parent, for a
// hot parent every lookup finds in the cache and for one read again on every lookup.
func BenchmarkExternalParentLookup(b *testing.B) {
	ctx := context.Background()

	const outputs = 180000

	parent := fanOutParent(b, outputs)
	parentHash := *parent.TxIDChainHash()
	blob := parent.ExtendedBytes()

	lookups := map[string]func(s *Store, vout uint32) *bt.Output{
		"outputs only": func(s *Store, vout uint32) *bt.Output {
			parentOutputs, err := s.externalParentOutputs(ctx, parentHash, postGenesisHeight)
			require.NoError(b, err)

			return parentOutputs.output(vout)
		},
	}

	for _, cached := range []bool{true, false} {
		for name, lookup := range lookups {
			b.Run(fmt.Sprintf("%s cached=%v", name, cached), func(b *testing.B) {
				s := newExternalOutputsStore(b)
				require.NoError(b, s.externalStore.Set(ctx, parentHash[:], fileformat.FileTypeTx, blob))

				if cached {
					s.externalOutputsCache = util.NewExpiringConcurrentCache[outpointsCacheKey, *externalOutputs](time.Hour)
				}

				b.ReportAllocs()
				b.ResetTimer()

				for i := 0; i < b.N; i++ {
					if lookup(s, uint32(i%outputs)) == nil {
						b.Fatal("missing output")
					}
				}
			})
		}
	}
}
