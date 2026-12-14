package aerospike

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"testing"
	"time"

	as "github.com/bsv-blockchain/aerospike-client-go/v8"
	particle_type "github.com/bsv-blockchain/aerospike-client-go/v8/types/particle_type"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

var _ as.RawRecordHandler = (*rawUnminedHandler)(nil)

func encInt(v int64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(v))

	return b
}

func encBool(v bool) []byte {
	if v {
		return []byte{1}
	}

	return []byte{0}
}

type rawBin struct {
	name  string
	ptype int
	value []byte
}

// rawParentOf is the parent tx the fixture record's one input spends.
func rawParentOf(i int) chainhash.Hash {
	var parent chainhash.Hash
	binary.LittleEndian.PutUint64(parent[:], uint64(i)+1_000_000)

	return parent
}

// encInputs encodes extended inputs as the server sends a LIST bin: a
// msgpack array of byte strings, each prefixed with the BLOB particle type.
func encInputs(inputs ...[]byte) []byte {
	out := []byte{0x90 | byte(len(inputs))}

	for _, in := range inputs {
		n := len(in) + 1

		switch {
		case n < 32:
			out = append(out, 0xa0|byte(n))
		case n < 256:
			out = append(out, 0xd9, byte(n))
		default:
			out = append(out, 0xda, byte(n>>8), byte(n))
		}

		out = append(out, particle_type.BLOB)
		out = append(out, in...)
	}

	return out
}

func rawInputsBin(i int) rawBin {
	parent := rawParentOf(i)

	input := &bt.Input{PreviousTxOutIndex: 1, PreviousTxSatoshis: 100}
	_ = input.PreviousTxIDAdd(&parent)

	return rawBin{fields.Inputs.String(), particle_type.LIST, encInputs(input.ExtendedBytes(false))}
}

func rawMainRecordBins(i int) []rawBin {
	var txid chainhash.Hash
	binary.LittleEndian.PutUint64(txid[:], uint64(i)+1)

	return []rawBin{
		{fields.TxID.String(), particle_type.BLOB, txid[:]},
		{fields.Fee.String(), particle_type.INTEGER, encInt(int64(100 + i))},
		{fields.SizeInBytes.String(), particle_type.INTEGER, encInt(250)},
		{fields.CreatedAt.String(), particle_type.INTEGER, encInt(1_700_000_000_000 + int64(i))},
		{fields.UnminedSince.String(), particle_type.INTEGER, encInt(10)},
		rawInputsBin(i),
	}
}

// feed delivers one record to h the way QueryPartitionsRaw does. The value
// slices are overwritten after each Bin call to prove nothing retains them.
func feed(t *testing.T, h *rawUnminedHandler, bins []rawBin) error {
	t.Helper()

	if err := h.BeginRecord(make([]byte, 20), 1, 0); err != nil {
		return err
	}

	for _, b := range bins {
		name := []byte(b.name)
		value := append([]byte(nil), b.value...)

		if err := h.Bin(name, b.ptype, value); err != nil {
			return err
		}

		for i := range value {
			value[i] = 0xEE
		}

		for i := range name {
			name[i] = 'x'
		}
	}

	return h.EndRecord()
}

func newRawTestHandler(t *testing.T) (*unminedTxIterator, *rawUnminedHandler) {
	t.Helper()

	it := newHotpathTestIterator(64, time.Second)

	return it, it.newRawUnminedHandler(context.Background())
}

func TestRawUnminedHandler_DecodesMainRecord(t *testing.T) {
	it, h := newRawTestHandler(t)

	bins := append(rawMainRecordBins(7), rawBin{fields.Locked.String(), particle_type.BOOL, encBool(true)})
	require.NoError(t, feed(t, h, bins))
	require.NoError(t, h.flush())

	txs := collectResults(it)
	require.Len(t, txs, 1)

	tx := txs[0]
	var want chainhash.Hash
	binary.LittleEndian.PutUint64(want[:], 8)

	require.Equal(t, want, tx.Hash)
	require.Equal(t, uint64(107), tx.Fee)
	require.Equal(t, uint64(250), tx.SizeInBytes)
	require.Equal(t, 1_700_000_000_007, tx.CreatedAt)
	require.Equal(t, 10, tx.UnminedSince)
	require.True(t, tx.Locked)
	require.False(t, tx.Skip)
	require.NotNil(t, tx.TxInpoints)
	require.Equal(t, []chainhash.Hash{rawParentOf(7)}, tx.TxInpoints.GetParentTxHashes())
	require.Equal(t, uint32(1), tx.TxInpoints.GetTxInpoints()[0].Index)
	require.Empty(t, tx.BlockIDs)
}

// Paginated child records carry no createdAt and must not be yielded.
func TestRawUnminedHandler_SkipsSplitRecords(t *testing.T) {
	it, h := newRawTestHandler(t)

	var bins []rawBin
	for _, b := range rawMainRecordBins(1) {
		if b.name != fields.CreatedAt.String() {
			bins = append(bins, b)
		}
	}

	require.NoError(t, feed(t, h, bins))
	require.NoError(t, h.flush())
	require.Empty(t, collectResults(it))
}

func TestRawUnminedHandler_SkipsConflicting(t *testing.T) {
	it, h := newRawTestHandler(t)

	bins := append(rawMainRecordBins(1), rawBin{fields.Conflicting.String(), particle_type.BOOL, encBool(true)})
	require.NoError(t, feed(t, h, bins))
	require.NoError(t, h.flush())
	require.Empty(t, collectResults(it))
}

// A list's unfinished record answers a hashed Skip, so block assembly also leaves out the children
// whose claims it holds; any other record still holding the creating bin is left out with no answer.
func TestRawUnminedHandler_SkipsUnfinishedWithoutMissingFileOptIn(t *testing.T) {
	for _, tc := range []struct {
		name                string
		skipMissingExternal bool
		totalExtraRecs      int64
		external            bool
		createFirstBin      string
		leftOut             bool
	}{
		{name: "ordinary iterator"},
		{name: "missing-file iterator", skipMissingExternal: true},
		{name: "multi-record create still holding the bin", totalExtraRecs: 2, leftOut: true},
		{name: "external create still holding the bin", external: true, leftOut: true},
		{name: "create-first attempt's record", createFirstBin: fields.Attempt.String(), leftOut: true},
		{name: "rolling back create-first record", createFirstBin: fields.RollingBack.String(), leftOut: true},
		{name: "hold of a rolled back attempt", createFirstBin: fields.Hold.String(), leftOut: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			it, h := newRawTestHandler(t)
			it.skipMissingExternal = tc.skipMissingExternal

			base := rawMainRecordBins(1)
			if tc.external {
				// Its parents come from a bin of references, so no external store is read.
				parent := rawParentOf(1)
				reference := binary.LittleEndian.AppendUint32(parent.CloneBytes(), 0)
				base = append(rawExternalRecordBins(1), rawBin{fields.Inputs.String(), particle_type.LIST, encInputs(reference)})
			}

			bins := append(base, rawBin{fields.Creating.String(), particle_type.BOOL, encBool(true)})
			if tc.totalExtraRecs > 0 {
				bins = append(bins, rawBin{fields.TotalExtraRecs.String(), particle_type.INTEGER, encInt(tc.totalExtraRecs)})
			}

			if tc.createFirstBin != "" {
				bins = append(bins, rawBin{tc.createFirstBin, particle_type.BOOL, encBool(true)})
			}

			require.NoError(t, feed(t, h, bins))
			require.NoError(t, h.flush())

			txs := collectResults(it)
			if tc.leftOut {
				require.Empty(t, txs)

				return
			}

			require.Len(t, txs, 1)
			require.True(t, txs[0].Skip)
			require.NotNil(t, txs[0].Node)
			var want chainhash.Hash
			binary.LittleEndian.PutUint64(want[:], 2)
			require.Equal(t, want, txs[0].Hash)
		})
	}
}

func TestRawUnminedHandler_CoinbaseYieldsSkip(t *testing.T) {
	it, h := newRawTestHandler(t)

	bins := append(rawMainRecordBins(1), rawBin{fields.IsCoinbase.String(), particle_type.BOOL, encBool(true)})
	require.NoError(t, feed(t, h, bins))
	require.NoError(t, h.flush())

	txs := collectResults(it)
	require.Len(t, txs, 1)
	require.True(t, txs[0].Skip)
}

// Only the BOOL particle counts as true, exactly like the BinMap path's
// .(bool) assertion: an integer-encoded flag is ignored, not coerced.
func TestRawUnminedHandler_BoolParticleOnly(t *testing.T) {
	it, h := newRawTestHandler(t)

	bins := append(rawMainRecordBins(1),
		rawBin{fields.Locked.String(), particle_type.INTEGER, encInt(1)},
		rawBin{fields.Conflicting.String(), particle_type.INTEGER, encInt(1)},
	)
	require.NoError(t, feed(t, h, bins))
	require.NoError(t, h.flush())

	txs := collectResults(it)
	require.Len(t, txs, 1)
	require.False(t, txs[0].Locked)
}

func withBin(bins []rawBin, name string, ptype int, value []byte) []rawBin {
	out := make([]rawBin, 0, len(bins))
	for _, b := range bins {
		if b.name == name {
			b.ptype, b.value = ptype, value
		}

		out = append(out, b)
	}

	return out
}

// A createdAt bin of the wrong type marks a main record the old path rejected;
// it must not be mistaken for a split record and silently dropped.
func TestRawUnminedHandler_WrongTypeCreatedAtIsAnError(t *testing.T) {
	_, h := newRawTestHandler(t)

	bins := withBin(rawMainRecordBins(1), fields.CreatedAt.String(), particle_type.BLOB, []byte("x"))
	require.ErrorContains(t, feed(t, h, bins), "not int64")
}

func TestRawUnminedHandler_UnconvertibleFee(t *testing.T) {
	_, h := newRawTestHandler(t)

	bins := withBin(rawMainRecordBins(1), fields.Fee.String(), particle_type.BLOB, []byte("x"))
	require.ErrorContains(t, feed(t, h, bins), "Failed to convert fee")
}

// The old path ignored a size conversion failure and used 0.
func TestRawUnminedHandler_UnconvertibleSizeIsZero(t *testing.T) {
	it, h := newRawTestHandler(t)

	bins := withBin(rawMainRecordBins(1), fields.SizeInBytes.String(), particle_type.BLOB, []byte("x"))
	require.NoError(t, feed(t, h, bins))
	require.NoError(t, h.flush())

	txs := collectResults(it)
	require.Len(t, txs, 1)
	require.Zero(t, txs[0].SizeInBytes)
}

func TestRawUnminedHandler_MissingFeeIsAnError(t *testing.T) {
	_, h := newRawTestHandler(t)

	var bins []rawBin
	for _, b := range rawMainRecordBins(1) {
		if b.name != fields.Fee.String() {
			bins = append(bins, b)
		}
	}

	require.ErrorContains(t, feed(t, h, bins), "fee not found")
}

// A discarded record must not leak its fields into the next one.
func TestRawUnminedHandler_DiscardResetsState(t *testing.T) {
	it, h := newRawTestHandler(t)

	require.NoError(t, h.BeginRecord(make([]byte, 20), 1, 0))
	require.NoError(t, h.Bin([]byte(fields.Locked.String()), particle_type.BOOL, encBool(true)))
	require.NoError(t, h.Bin([]byte(fields.Conflicting.String()), particle_type.BOOL, encBool(true)))
	h.DiscardRecord()

	require.NoError(t, feed(t, h, rawMainRecordBins(2)))
	require.NoError(t, h.flush())

	txs := collectResults(it)
	require.Len(t, txs, 1)
	require.False(t, txs[0].Locked)
}

func TestRawUnminedHandler_FlushesFullBatches(t *testing.T) {
	it := newHotpathTestIterator(8, time.Second)
	h := it.newRawUnminedHandler(context.Background())

	n := rawBatchSize + 10
	for i := 0; i < n; i++ {
		require.NoError(t, feed(t, h, rawMainRecordBins(i)))
	}

	require.Len(t, it.resultChan, 1, "a full batch must be sent without waiting for the end")
	require.NoError(t, h.flush())
	require.Len(t, collectResults(it), n)
}

func TestRawUnminedHandler_StopsOnCancel(t *testing.T) {
	it := newHotpathTestIterator(8, time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	h := it.newRawUnminedHandler(ctx)

	var err error
	for i := 0; i < 2*rawContextCheckPeriod && err == nil; i++ {
		err = feed(t, h, rawMainRecordBins(i))
	}

	require.ErrorIs(t, err, context.Canceled)
}

// The raw path exists to take per-record allocation off the scan. A record
// costs the transaction+node pair, the inpoints struct, and its parent-hash and
// vout slices, whatever its input count: the inputs bin is read in place, with
// no scripts or bt.Input decoded. The full parse cost 20 for one input.
func TestRawUnminedHandler_FourAllocationsPerRecord(t *testing.T) {
	it := newHotpathTestIterator(1024, time.Second)
	h := it.newRawUnminedHandler(context.Background())

	bins := rawMainRecordBins(3)
	names := make([][]byte, len(bins))

	for i, b := range bins {
		names[i] = []byte(b.name)
	}

	digest := make([]byte, 20)

	allocs := testing.AllocsPerRun(1000, func() {
		_ = h.BeginRecord(digest, 1, 0)
		for i, b := range bins {
			_ = h.Bin(names[i], b.ptype, b.value)
		}

		_ = h.EndRecord()
		h.buf = h.buf[:0]
	})

	require.LessOrEqual(t, allocs, 4.0)
}

func newWatchdogSet(it *unminedTxIterator, n int) *rawHandlerSet {
	set := &rawHandlerSet{it: it, ctx: context.Background()}
	for i := 0; i < n; i++ {
		set.newHandler()
	}

	return set
}

// No record anywhere for the idle timeout, and nobody waiting on block
// assembly: the scan is stalled and must be cancelled with the stall error.
func TestRawWatchdog_CancelsWhenNothingProgresses(t *testing.T) {
	it := newHotpathTestIterator(8, 100*time.Millisecond)
	set := newWatchdogSet(it, 3)

	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)

	go set.watch(ctx, cancel, it.queryIdleTimeout)

	select {
	case <-ctx.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("watchdog did not cancel a stalled scan")
	}

	require.ErrorContains(t, context.Cause(ctx), "Aerospike partition query stalled")

	// The stall must reach Next right away: the query itself may stay blocked
	// in a socket read until SocketTimeout.
	select {
	case err := <-it.errorChan:
		require.ErrorContains(t, err, "Aerospike partition query stalled")
	default:
		t.Fatal("stall was not reported to the iterator")
	}

	require.True(t, set.stallReported.Load())
}

// When a handler already failed, that error is the one to report, not a stall
// caused by another node still blocked in a read.
func TestRawWatchdog_ReportsHandlerErrorOverStall(t *testing.T) {
	it := newHotpathTestIterator(8, 100*time.Millisecond)
	set := newWatchdogSet(it, 2)

	realErr := errors.NewProcessingError("invalid transaction data")
	set.recordErr(realErr)

	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)

	go set.watch(ctx, cancel, it.queryIdleTimeout)

	select {
	case <-ctx.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("watchdog did not fire")
	}

	select {
	case err := <-it.errorChan:
		require.ErrorIs(t, err, realErr)
	default:
		t.Fatal("nothing reported to the iterator")
	}
}

// stopWatch must make sure no stall is reported afterwards, e.g. while the
// final flush waits on the consumer.
func TestRawWatchdog_StopPreventsLateReports(t *testing.T) {
	it := newHotpathTestIterator(8, 50*time.Millisecond)
	set := newWatchdogSet(it, 1)

	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)

	stop := set.startWatch(ctx, cancel, it.queryIdleTimeout)
	stop()

	time.Sleep(200 * time.Millisecond)

	require.NoError(t, ctx.Err())
	require.Empty(t, it.errorChan)
}

// A handler blocked handing a batch to block assembly is backpressure, not a
// dead connection: the watchdog must not fire however long that takes.
func TestRawWatchdog_IgnoresTimeBlockedOnConsumer(t *testing.T) {
	it := newHotpathTestIterator(8, 100*time.Millisecond)
	set := newWatchdogSet(it, 2)
	set.handlers[0].busy.Store(true)

	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)

	go set.watch(ctx, cancel, it.queryIdleTimeout)

	select {
	case <-ctx.Done():
		t.Fatalf("watchdog fired while a handler was blocked on the consumer: %v", context.Cause(ctx))
	case <-time.After(500 * time.Millisecond):
	}
}

func TestRawWatchdog_IgnoresProgressingScan(t *testing.T) {
	it := newHotpathTestIterator(8, 100*time.Millisecond)
	set := newWatchdogSet(it, 2)

	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)

	go set.watch(ctx, cancel, it.queryIdleTimeout)

	deadline := time.After(500 * time.Millisecond)

	for {
		select {
		case <-ctx.Done():
			t.Fatalf("watchdog fired on a progressing scan: %v", context.Cause(ctx))
		case <-deadline:
			return
		case <-time.After(20 * time.Millisecond):
			set.handlers[1].progress.Add(1)
		}
	}
}

// A worker error must reach the consumer while other workers are still running
// (e.g. the last worker's query blocked in a socket read after its stall was
// reported), not only after every worker has finished.
func TestNext_ReturnsWorkerErrorWhileResultsStillOpen(t *testing.T) {
	it := newHotpathTestIterator(8, time.Second)

	go func() {
		time.Sleep(50 * time.Millisecond)
		it.errorChan <- errors.NewProcessingError("Aerospike partition query stalled: no records received in 1m0s")
	}()

	done := make(chan error, 1)
	go func() {
		_, err := it.Next(context.Background())
		done <- err
	}()

	select {
	case err := <-done:
		require.ErrorContains(t, err, "Aerospike partition query stalled")
	case <-time.After(2 * time.Second):
		t.Fatal("Next did not return the worker error while resultChan was open")
	}
}

// After every worker finished, both channels are closed: Next must end the
// iteration cleanly instead of spinning on the closed error channel.
func TestNext_EndsCleanlyWhenAllChannelsClosed(t *testing.T) {
	for i := 0; i < 100; i++ {
		it := newHotpathTestIterator(1, time.Second)
		close(it.errorChan)
		close(it.resultChan)

		batch, err := it.Next(context.Background())
		require.NoError(t, err)
		require.Nil(t, batch)
	}
}

// A handler error recorded during the scan must fail the scan even if the
// client returned nil for the query as a whole: otherwise the failed record's
// tx would be missing from the reload with no error raised.
func TestRawHandlerSet_ResultIncludesRecordedHandlerError(t *testing.T) {
	it := newHotpathTestIterator(8, time.Second)
	set := newWatchdogSet(it, 1)

	handlerErr := errors.NewProcessingError("invalid transaction data")
	set.recordErr(handlerErr)

	require.ErrorIs(t, set.result(nil), handlerErr)

	queryErr := errors.NewStorageError("query failed")
	require.ErrorIs(t, set.result(queryErr), queryErr, "a query error still takes precedence")

	clean := newWatchdogSet(newHotpathTestIterator(8, time.Second), 1)
	require.NoError(t, clean.result(nil))
}

// A handler blocked in flush on a slow consumer is busy, not stalled: with the
// consumer blocked well past the idle timeout the watchdog must not fire, and
// the scan proceeds once the consumer reads.
func TestRawWatchdog_RealBlockedFlushIsNotAStall(t *testing.T) {
	it := newHotpathTestIterator(0, 100*time.Millisecond) // unbuffered: flush blocks until read
	set := &rawHandlerSet{it: it, ctx: context.Background()}
	h := set.newHandler().(*rawUnminedHandler)

	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)

	stop := set.startWatch(ctx, cancel, it.queryIdleTimeout)
	defer stop()

	fed := make(chan error, 1)
	go func() {
		var err error
		for i := 0; i < rawBatchSize && err == nil; i++ {
			err = feed(t, h, rawMainRecordBins(i)) // the last record fills the batch and blocks in flush
		}
		fed <- err
	}()

	select {
	case <-ctx.Done():
		t.Fatalf("watchdog fired while the handler was blocked on the consumer: %v", context.Cause(ctx))
	case <-time.After(5 * it.queryIdleTimeout):
	}

	batch := <-it.resultChan
	require.Len(t, batch, rawBatchSize)
	require.NoError(t, <-fed)
	require.NoError(t, ctx.Err())
}

// A node retry mid-scan: the first command's handler commits some records and
// is cut off inside the next one; the retry's handler replays from the last
// committed record. Every record must come out exactly once.
func TestRawHandlerSet_ExactlyOnceAcrossRetry(t *testing.T) {
	it := newHotpathTestIterator(64, time.Second)
	set := &rawHandlerSet{it: it, ctx: context.Background()}

	const total, committed = 500, 200

	first := set.newHandler().(*rawUnminedHandler)
	for i := 0; i < committed; i++ {
		require.NoError(t, feed(t, first, rawMainRecordBins(i)))
	}

	// Cut off mid-record: BeginRecord and some bins, no EndRecord.
	require.NoError(t, first.BeginRecord(make([]byte, 20), 1, 0))
	partial := rawMainRecordBins(committed)
	require.NoError(t, first.Bin([]byte(partial[0].name), partial[0].ptype, partial[0].value))

	// The retry resumes after the last committed record.
	retry := set.newHandler().(*rawUnminedHandler)
	for i := committed; i < total; i++ {
		require.NoError(t, feed(t, retry, rawMainRecordBins(i)))
	}

	require.NoError(t, set.flushAll())

	seen := map[chainhash.Hash]int{}
	for _, tx := range collectResults(it) {
		seen[tx.Hash]++
	}

	require.Len(t, seen, total)

	for h, n := range seen {
		require.Equal(t, 1, n, "%s delivered %d times", h, n)
	}
}

func rawTestInput(t *testing.T, parent byte, vout uint32, unlockLen, lockLen int) []byte {
	t.Helper()

	var hash chainhash.Hash
	hash[0], hash[31] = parent, parent

	unlock := bscript.Script(bytes.Repeat([]byte{0x51}, unlockLen))
	lock := bscript.Script(bytes.Repeat([]byte{0x52}, lockLen))

	input := &bt.Input{
		PreviousTxOutIndex: vout,
		PreviousTxSatoshis: 1234,
		UnlockingScript:    &unlock,
		PreviousTxScript:   &lock,
		SequenceNumber:     0xfffffffe,
	}
	require.NoError(t, input.PreviousTxIDAdd(&hash))

	return input.ExtendedBytes(false)
}

// The fast read of the inputs bin must give exactly the parent links the full
// parse gives: same parents, same order, same deduplication, same vouts.
func TestRawUnminedHandler_FastInputsMatchTheFullParse(t *testing.T) {
	cases := map[string][][]byte{
		"no inputs":         {},
		"one input":         {rawTestInput(t, 1, 0, 107, 25)},
		"same parent twice": {rawTestInput(t, 1, 3, 107, 25), rawTestInput(t, 2, 0, 0, 0), rawTestInput(t, 1, 1, 72, 25)},
		// a 300-byte unlocking script takes a 3-byte varint and a 0xda string header
		"long script": {rawTestInput(t, 4, 7, 300, 25)},
	}

	for name, inputs := range cases {
		t.Run(name, func(t *testing.T) {
			wire := encInputs(inputs...)

			fast, ok := appendRawInpoints(nil, wire)
			require.True(t, ok)

			_, h := newRawTestHandler(t)
			h.inpoints = fast
			got, err := h.txInpointsFromBuffer()
			require.NoError(t, err)

			decoded, err := as.DecodeParticle(particle_type.LIST, wire)
			require.NoError(t, err)

			it, _ := newRawTestHandler(t)
			want, err := it.processInternalTransactionInpoints(as.BinMap{rawBinInputs: decoded})
			require.NoError(t, err)

			require.Equal(t, want.GetParentTxHashes(), got.GetParentTxHashes())
			require.Equal(t, want.GetTxInpoints(), got.GetTxInpoints())
		})
	}
}

// Any shape the fast read does not expect goes to the full parse, so a bad
// inputs bin still fails the record as it always did.
func TestRawUnminedHandler_FastInputsFallBackOnUnexpectedShape(t *testing.T) {
	whole := rawTestInput(t, 1, 0, 10, 25)

	notBlob := encInputs(whole)
	notBlob[2] = particle_type.STRING

	cases := map[string][]byte{
		"truncated input":    encInputs(whole[:len(whole)-1]),
		"only txid and vout": encInputs(whole[:36]),
		"not a blob":         notBlob,
		"ordered list":       append([]byte{0x92, 0xd4, 0xff, 0x01}, encInputs(whole)[1:]...),
		"trailing bytes":     append(encInputs(whole), 0x00),
	}

	for name, wire := range cases {
		t.Run(name, func(t *testing.T) {
			_, ok := appendRawInpoints(nil, wire)
			require.False(t, ok)
		})
	}

	t.Run("a truncated input still fails the record", func(t *testing.T) {
		_, h := newRawTestHandler(t)

		bins := withBin(rawMainRecordBins(1), fields.Inputs.String(), particle_type.LIST, encInputs(whole[:len(whole)-1]))
		require.ErrorContains(t, feed(t, h, bins), "failed to process transaction inpoints")
	})
}

// rawExternalRecordBins is record i stored externally: no inputs bin, so its
// inpoints can only come from the external store.
func rawExternalRecordBins(i int) []rawBin {
	var bins []rawBin

	for _, b := range rawMainRecordBins(i) {
		if b.name != fields.Inputs.String() {
			bins = append(bins, b)
		}
	}

	return append(bins, rawBin{fields.External.String(), particle_type.BOOL, encBool(true)})
}

// A record trimmed below the checkpoint is external with an inputs bin of 36-byte parent
// references; its parents come from that bin, since its .outputs file has no inputs.
func TestRawUnminedHandler_TrimmedExternalRecordReadsItsReferences(t *testing.T) {
	parent := rawParentOf(3)
	reference := binary.LittleEndian.AppendUint32(parent.CloneBytes(), 2)

	it, h := newRawTestHandler(t)
	require.NoError(t, feed(t, h, append(rawExternalRecordBins(3), rawBin{fields.Inputs.String(), particle_type.LIST, encInputs(reference)})))
	require.NoError(t, h.flush())

	txs := collectResults(it)
	require.Len(t, txs, 1)
	require.False(t, txs[0].Skip)
	require.Equal(t, []chainhash.Hash{parent}, txs[0].TxInpoints.GetParentTxHashes())
	require.Equal(t, uint32(2), txs[0].TxInpoints.GetTxInpoints()[0].Index)

	_, h = newRawTestHandler(t)
	bins := append(rawExternalRecordBins(3), rawBin{fields.Inputs.String(), particle_type.LIST, encInputs(reference[:35])})
	require.ErrorContains(t, feed(t, h, bins), "failed to process transaction inpoints")
}

// An external record whose file is gone can never be read, so block assembly's
// scan leaves it out, counts it and goes on: one such record must not stop
// block assembly loading every other unmined transaction.
func TestRawUnminedHandler_SkipsExternalRecordWithMissingFile(t *testing.T) {
	InitPrometheusMetrics()

	it, h := newRawTestHandler(t)
	it.store.externalStore = memory.New()
	it.skipMissingExternal = true

	skippedBefore := testutil.ToFloat64(prometheusUnminedMissingExternalSkipped)

	// block IDs as the server sends them: a msgpack array of one fixint
	missingBins := append(rawExternalRecordBins(1), rawBin{fields.BlockIDs.String(), particle_type.LIST, []byte{0x91, 7}})
	require.NoError(t, feed(t, h, missingBins))
	require.InDelta(t, skippedBefore+1, testutil.ToFloat64(prometheusUnminedMissingExternalSkipped), 0)

	// The skip must not leave the handler marked busy, or the idle watchdog
	// would take a later stall on Aerospike for time spent on the external store.
	require.False(t, h.busy.Load())

	require.NoError(t, feed(t, h, rawMainRecordBins(2)))
	require.NoError(t, h.flush())

	txs := collectResults(it)
	require.Len(t, txs, 2)
	require.True(t, txs[0].Skip)
	require.NotNil(t, txs[0].Node)
	var missing chainhash.Hash
	binary.LittleEndian.PutUint64(missing[:], 2)
	require.Equal(t, missing, txs[0].Hash, "block assembly needs the missing parent hash to filter queued children")
	require.Equal(t, []uint32{7}, txs[0].BlockIDs, "block assembly repairs a skipped record already mined on the best chain")
	require.Equal(t, 10, txs[0].UnminedSince)

	var want chainhash.Hash
	binary.LittleEndian.PutUint64(want[:], 3)
	require.Equal(t, want, txs[1].Hash)
	require.Equal(t, int64(1), it.missingExternalSkipped.Load())
}

// Without the opt-in, as for the rewind tool, a missing file still fails the
// scan, so no caller reports success over a record it could not read.
func TestRawUnminedHandler_MissingExternalFileFailsWithoutOptIn(t *testing.T) {
	InitPrometheusMetrics()

	it, h := newRawTestHandler(t)
	it.store.externalStore = memory.New()

	err := feed(t, h, rawExternalRecordBins(1))
	require.ErrorIs(t, err, errors.ErrNotFound)
	require.Zero(t, it.missingExternalSkipped.Load())
}

// A record with no inputs bin is left out of block assembly's load only with the body-skipped marker
// (utxostore_skipTxBodyBelowCheckpoint); without it the record is damaged and fails the scan.
func TestRawUnminedHandler_MissingInputsSkipsOnlyWithMarker(t *testing.T) {
	InitPrometheusMetrics()

	withoutInputs := rawMainRecordBins(1)[:5]
	require.NotContains(t, withoutInputs, rawInputsBin(1), "fixture: no inputs bin")

	for _, tc := range []struct {
		name    string
		bins    []rawBin
		skipped bool
	}{
		{"with the marker", append(append([]rawBin{}, withoutInputs...), rawBin{binBodySkipped, particle_type.BOOL, encBool(true)}), true},
		{"without the marker", withoutInputs, false},
		{"external, with the marker", append(rawExternalRecordBins(1), rawBin{binBodySkipped, particle_type.BOOL, encBool(true)}), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			it, h := newRawTestHandler(t)
			it.store.externalStore = memory.New()
			it.skipMissingExternal = true

			err := feed(t, h, tc.bins)
			if tc.skipped {
				require.NoError(t, err)
				require.Equal(t, int64(1), it.bodylessSkipped.Load())

				return
			}

			require.Error(t, err)
			require.Zero(t, it.bodylessSkipped.Load())
		})
	}

	// Outside block assembly's load an external record with the marker fails without reading a file.
	_, h := newRawTestHandler(t)
	err := feed(t, h, append(rawExternalRecordBins(1), rawBin{binBodySkipped, particle_type.BOOL, encBool(true)}))
	require.ErrorContains(t, err, "the record holds no inputs")
}

// Any other external store failure may pass, so it still fails the scan
// rather than dropping a transaction that could be read on the next attempt.
func TestRawUnminedHandler_ExternalStoreErrorStillFails(t *testing.T) {
	InitPrometheusMetrics()

	it, h := newRawTestHandler(t)

	externalStore := &blob.MockStore{}
	externalStore.On("GetIoReader", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(io.NopCloser(bytes.NewReader(nil)), errors.NewStorageError("disk unavailable"))
	it.store.externalStore = externalStore
	it.skipMissingExternal = true

	require.ErrorContains(t, feed(t, h, rawExternalRecordBins(1)), "failed to process transaction inpoints")
}
