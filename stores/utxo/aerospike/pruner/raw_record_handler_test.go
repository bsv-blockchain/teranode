package pruner

import (
	"context"
	"encoding/binary"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	particle_type "github.com/bsv-blockchain/aerospike-client-go/v8/types/particle_type"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
)

// wireInt, wireBlobList: bin values as the server sends them to a RawRecordHandler.
func wireInt(v int64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(v)) //nolint:gosec // test value

	return b
}

func wireBlobList(items ...[]byte) []byte {
	b := []byte{0x90 | byte(len(items))}
	for _, item := range items {
		b = append(b, 0xd9, byte(len(item)+1), particle_type.BLOB)
		b = append(b, item...)
	}

	return b
}

type rawTestRecord struct {
	digest byte
	bins   []rawTestBin
	end    bool
}

type rawTestBin struct {
	name  string
	ptype int
	value []byte
}

// feedRaw delivers the records to h as the client does, then scribbles over every buffer it passed,
// as the client reuses its connection buffer for the next record.
func feedRaw(t *testing.T, h aerospike.RawRecordHandler, records ...rawTestRecord) {
	t.Helper()

	for _, r := range records {
		digest := make([]byte, 20)
		digest[0] = r.digest

		require.NoError(t, h.BeginRecord(digest, 3, 7))

		for _, b := range r.bins {
			name := []byte(b.name)
			value := append([]byte(nil), b.value...)

			require.NoError(t, h.Bin(name, b.ptype, value))

			for i := range value {
				value[i] = 0xee
			}

			for i := range name {
				name[i] = 'x'
			}
		}

		if r.end {
			require.NoError(t, h.EndRecord())
		}

		for i := range digest {
			digest[i] = 0xee
		}
	}
}

func TestRawRecordHandler(t *testing.T) {
	binNames := []string{fields.TxID.String(), fields.TotalExtraRecs.String(), fields.External.String(), fields.Utxos.String()}

	newSetCtx := func(ctx context.Context, chunkSize int) (*rawRecordHandlerSet, *[][]*aerospike.Result) {
		var (
			mu     sync.Mutex
			chunks [][]*aerospike.Result
		)

		set := newRawRecordHandlerSet(ctx, "ns", "set", binNames, chunkSize, func(chunk []*aerospike.Result) {
			mu.Lock()
			chunks = append(chunks, chunk)
			mu.Unlock()
		})

		return set, &chunks
	}

	newSet := func(chunkSize int) (*rawRecordHandlerSet, *[][]*aerospike.Result) {
		return newSetCtx(context.Background(), chunkSize)
	}

	txID := make([]byte, 32)
	txID[0] = 0xab

	t.Run("decodes each bin to the type the BinMap query gave, owning every byte", func(t *testing.T) {
		set, chunks := newSet(1024)
		h := set.newHandler()

		feedRaw(t, h, rawTestRecord{digest: 1, end: true, bins: []rawTestBin{
			{fields.TxID.String(), particle_type.BLOB, txID},
			{fields.TotalExtraRecs.String(), particle_type.INTEGER, wireInt(2)},
			{fields.External.String(), particle_type.BOOL, []byte{1}},
			{fields.Utxos.String(), particle_type.LIST, wireBlobList([]byte{1, 2}, []byte{3})},
		}})

		require.NoError(t, set.flushAll())
		require.Len(t, *chunks, 1)
		require.Len(t, (*chunks)[0], 1)

		rec := (*chunks)[0][0]
		require.NoError(t, rec.Err)

		wantDigest := make([]byte, 20)
		wantDigest[0] = 1

		require.Equal(t, wantDigest, rec.Record.Key.Digest())
		require.Equal(t, "ns", rec.Record.Key.Namespace())
		require.Equal(t, "set", rec.Record.Key.SetName())
		require.Equal(t, uint32(3), rec.Record.Generation)
		require.Equal(t, uint32(7), rec.Record.Expiration)
		require.Equal(t, aerospike.BinMap{
			fields.TxID.String():           txID,
			fields.TotalExtraRecs.String(): 2, // an int, as processRecordChunk asserts
			fields.External.String():       true,
			fields.Utxos.String():          []interface{}{[]byte{1, 2}, []byte{3}},
		}, rec.Record.Bins)
	})

	t.Run("a record with no bins has nil Bins", func(t *testing.T) {
		set, chunks := newSet(1024)
		feedRaw(t, set.newHandler(), rawTestRecord{digest: 1, end: true})

		require.NoError(t, set.flushAll())
		require.Len(t, *chunks, 1)
		require.Nil(t, (*chunks)[0][0].Record.Bins)
	})

	t.Run("submits a chunk at chunkSize and flushAll sends each handler's remainder", func(t *testing.T) {
		set, chunks := newSet(2)
		h1, h2 := set.newHandler(), set.newHandler()

		for i := byte(1); i <= 5; i++ {
			feedRaw(t, h1, rawTestRecord{digest: i, end: true})
		}

		feedRaw(t, h2, rawTestRecord{digest: 9, end: true})
		require.Len(t, *chunks, 2, "two full chunks from the first handler")

		require.NoError(t, set.flushAll())
		require.Len(t, *chunks, 4)

		var digests []byte
		for _, chunk := range *chunks {
			for _, rec := range chunk {
				digests = append(digests, rec.Record.Key.Digest()[0])
			}
		}

		require.ElementsMatch(t, []byte{1, 2, 3, 4, 5, 9}, digests)
		require.Len(t, (*chunks)[0], 2)
		require.Len(t, (*chunks)[1], 2)

		require.NoError(t, set.flushAll())
		require.Len(t, *chunks, 4, "a second flushAll sends nothing")
	})

	t.Run("a record begun but not ended, or discarded, is not submitted", func(t *testing.T) {
		set, chunks := newSet(1024)
		h := set.newHandler()

		feedRaw(t, h,
			rawTestRecord{digest: 1, bins: []rawTestBin{{fields.TxID.String(), particle_type.BLOB, txID}}},
			rawTestRecord{digest: 2, end: true},
			rawTestRecord{digest: 3},
		)
		h.DiscardRecord()
		require.Nil(t, h.(*rawRecordHandler).cur, "DiscardRecord drops the record it was building")

		require.NoError(t, set.flushAll())
		require.Len(t, *chunks, 1)
		require.Len(t, (*chunks)[0], 1)
		require.Equal(t, byte(2), (*chunks)[0][0].Record.Key.Digest()[0])
	})

	t.Run("submits nothing once ctx is done, and aborts the query", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		set, chunks := newSetCtx(ctx, 2)
		h := set.newHandler()

		feedRaw(t, h, rawTestRecord{digest: 1, end: true})
		cancel()

		require.NoError(t, h.BeginRecord(make([]byte, 20), 0, 0))
		require.ErrorIs(t, h.EndRecord(), context.Canceled, "the full chunk is not submitted")

		require.ErrorIs(t, set.flushAll(), context.Canceled, "the unsubmitted chunk is dropped")
		require.Empty(t, *chunks)
	})

	t.Run("a flush stopped by ctx fails only after the chunks already started finish", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		release := make(chan struct{})

		var (
			group     errgroup.Group
			submitted atomic.Int32
			finished  atomic.Bool
		)

		set := newRawRecordHandlerSet(ctx, "ns", "set", binNames, 1024, func([]*aerospike.Result) {
			submitted.Add(1)
			group.Go(func() error {
				<-release
				finished.Store(true)

				return nil
			})
			cancel() // lands between the two handlers' flushes
		})

		feedRaw(t, set.newHandler(), rawTestRecord{digest: 1, end: true})
		feedRaw(t, set.newHandler(), rawTestRecord{digest: 2, end: true})

		done := make(chan error, 1)

		go func() { done <- set.finish(group.Wait) }()

		select {
		case err := <-done:
			t.Fatalf("finish returned %v while a started chunk was still running", err)
		case <-time.After(100 * time.Millisecond):
		}

		close(release)
		require.ErrorIs(t, <-done, context.Canceled)
		require.True(t, finished.Load())
		require.Equal(t, int32(1), submitted.Load(), "the second handler's chunk is not submitted")
	})

	t.Run("handlers of one set run concurrently", func(t *testing.T) {
		set, chunks := newSet(3)

		var wg sync.WaitGroup

		for g := byte(0); g < 8; g++ {
			wg.Add(1)

			go func() {
				defer wg.Done()

				h := set.newHandler()

				for i := byte(0); i < 10; i++ {
					feedRaw(t, h, rawTestRecord{digest: g*10 + i, end: true, bins: []rawTestBin{{fields.TxID.String(), particle_type.BLOB, txID}}})
				}
			}()
		}

		wg.Wait()
		require.NoError(t, set.flushAll())

		total := 0
		for _, chunk := range *chunks {
			total += len(chunk)
		}

		require.Equal(t, 80, total)
	})

	t.Run("a bin that does not decode fails the record", func(t *testing.T) {
		set, _ := newSet(1024)
		h := set.newHandler()

		require.NoError(t, h.BeginRecord(make([]byte, 20), 0, 0))
		// a one-item list whose item has a type byte msgpack never uses
		require.Error(t, h.Bin([]byte(fields.Utxos.String()), particle_type.LIST, []byte{0x91, 0xc1}))
	})
}
