package aerospike

import (
	"bytes"
	"context"
	"fmt"
	"io"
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
)

// Regtest activates Genesis at 10,000.
const (
	preGenesisHeight  = 1
	postGenesisHeight = 20000
)

// newExternalOutputsStore is a Store with only what the external reads need: regtest
// settings and an in-memory blob store. Neither cache is set unless a test sets one.
func newExternalOutputsStore(t testing.TB) *Store {
	t.Helper()

	chainParams := chaincfg.RegressionNetParams
	tSettings := &settings.Settings{}
	tSettings.ChainCfgParams = &chainParams

	mem := memory.New()
	t.Cleanup(func() { require.NoError(t, mem.Close(context.Background())) })

	return &Store{ctx: context.Background(), logger: ulogger.TestLogger{}, settings: tSettings, externalStore: mem}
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

// TestReadExternalOutputs_MatchesDecodedReconstruction pins that the outputs-only read gives,
// for every index, exactly the output the decoded reconstruction (GetOutpointsFromExternalStore)
// gives, in both eras and for each blob the store writes.
func TestReadExternalOutputs_MatchesDecodedReconstruction(t *testing.T) {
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
	}

	readCaps := []struct {
		name string
		cap  int
	}{
		{"read whole", maxExternalBlobRead},
		{"past the read cap", 1},
	}

	for _, b := range blobs {
		for _, height := range []uint32{preGenesisHeight, postGenesisHeight} {
			for _, readCap := range readCaps {
				t.Run(fmt.Sprintf("%s at height %d, %s", b.name, height, readCap.name), func(t *testing.T) {
					defaultCap := maxExternalBlobRead
					maxExternalBlobRead = readCap.cap
					t.Cleanup(func() { maxExternalBlobRead = defaultCap })

					s := newExternalOutputsStore(t)
					require.NoError(t, s.externalStore.Set(ctx, parentHash[:], b.fileType, b.blob))

					decoded, err := s.GetOutpointsFromExternalStore(ctx, parentHash, height)
					require.NoError(t, err)

					outputs, live, err := s.readExternalOutputs(ctx, parentHash, height)
					require.NoError(t, err)

					wantLive := 0

					for vout := 0; vout < len(decoded.Outputs)+2; vout++ {
						var want *bt.Output
						if vout < len(decoded.Outputs) {
							want = decoded.Outputs[vout]
						}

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
				})
			}
		}
	}
}

// readBlob must stop at its limit without allocating the blob, whether or not the reader can
// say how much is left, so a corrupt reported size cannot force one huge buffer.
func TestReadBlob_StopsPastTheLimit(t *testing.T) {
	data := []byte("an external transaction blob")

	readers := []struct {
		name string
		open func() io.Reader
	}{
		{"size known", func() io.Reader { return bytes.NewReader(data) }},
		{"size unknown", func() io.Reader { return struct{ io.Reader }{bytes.NewReader(data)} }},
	}

	for _, r := range readers {
		t.Run(r.name, func(t *testing.T) {
			blob, tooLarge, err := readBlob(r.open(), len(data))
			require.NoError(t, err)
			require.False(t, tooLarge)
			require.Equal(t, data, blob)

			blob, tooLarge, err = readBlob(r.open(), len(data)-1)
			require.NoError(t, err)
			require.True(t, tooLarge)
			require.Nil(t, blob)
		})
	}
}

// Many inputs claiming one large output must share its script rather than each copy it; a
// small script is copied so a child does not hold the whole slab.
func TestExternalOutputs_SharesOnlyLargeScripts(t *testing.T) {
	scripts := make([]byte, sharedScriptBytes+1)
	parent := &externalOutputs{
		slots: []externalOutputSlot{
			{satoshis: 1, start: 0, length: sharedScriptBytes},
			{satoshis: 2, start: sharedScriptBytes, length: 1},
		},
		scripts: scripts,
	}

	first, second := *parent.output(0).LockingScript, *parent.output(0).LockingScript
	require.Same(t, &scripts[0], &first[0], "a large script is shared with the slab")
	require.Same(t, &first[0], &second[0])
	require.Equal(t, len(first), cap(first), "an append must not write into the slab")

	small := *parent.output(1).LockingScript
	require.NotSame(t, &scripts[sharedScriptBytes], &small[0], "a small script is copied")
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

			_, _, err := s.readExternalOutputs(ctx, parentHash, postGenesisHeight)
			require.Error(t, err)
			require.Contains(t, err.Error(), tt.message)
			require.True(t, errors.Is(err, errors.ErrStorageError), "must be a storage fault")
			require.False(t, errors.Is(err, errors.ErrTxInvalid), "must never be a consensus violation")
		})
	}
}

// An extended blob carries each input's previous script, so an output can start past 4 GiB
// in a valid transaction; its slot must keep the whole offset.
func TestKeptSlot_KeepsOffsetsPastFourGiB(t *testing.T) {
	const start = 1<<32 + 7

	slot := keptSlot(1000, []byte{0x51}, start, postGenesisHeight, 10000)
	require.Equal(t, uint64(start), slot.start)
	require.Equal(t, uint64(1), slot.length)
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

		return testing.AllocsPerRun(3, func() {
			parentOutputs, err := s.externalParentOutputs(ctx, parentHash, postGenesisHeight)
			require.NoError(t, err)
			require.NotNil(t, parentOutputs.output(uint32(outputs-1)))
		})
	}

	// The in-memory blob store cannot say a blob's size, so reading it grows a buffer a
	// logarithmic number of times; anything near one object per output is the defect.
	small, large := allocsFor(10), allocsFor(20000)
	require.Less(t, large-small, 200.0, "a lookup allocated %.0f objects for a 20,000-output parent and %.0f for a 10-output one", large, small)
}

// TestExternalParentOutputs_CachesAsTheDecodedReconstructionDid pins the cache rules carried
// over from GetOutpointsFromExternalStore: a parent with two or more live outputs is served from
// the cache once read, one with fewer is not kept, and a refused blob is never kept.
func TestExternalParentOutputs_CachesAsTheDecodedReconstructionDid(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name       string
		outputs    int
		wantCached bool
	}{
		{"two live outputs are kept", 2, true},
		{"one live output is not kept", 1, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newExternalOutputsStore(t)
			s.externalOutputsCache = util.NewExpiringConcurrentCacheWithMaxSize[outpointsCacheKey, *externalOutputs](10*time.Second, 128)
			t.Cleanup(s.externalOutputsCache.Stop)

			parent := fanOutParent(t, tt.outputs)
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
		})
	}
}

// BenchmarkExternalParentLookup compares the decoded reconstruction with the outputs-only read,
// for one hot parent that every lookup hits in the cache and for parents read once each.
func BenchmarkExternalParentLookup(b *testing.B) {
	ctx := context.Background()

	const outputs = 180000

	parent := fanOutParent(b, outputs)
	parentHash := *parent.TxIDChainHash()
	blob := parent.ExtendedBytes()

	lookups := map[string]func(s *Store, vout uint32) *bt.Output{
		"decoded": func(s *Store, vout uint32) *bt.Output {
			tx, err := s.GetOutpointsFromExternalStore(ctx, parentHash, postGenesisHeight)
			require.NoError(b, err)

			return tx.Outputs[vout]
		},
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
					s.SetExternalOutpointsCache(time.Hour)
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
