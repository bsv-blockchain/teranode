package blockassembly

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockassembly/subtreeprocessor"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/stretchr/testify/require"
)

// recheckTipMedianTime is the median time past of the fixture's tip.
const recheckTipMedianTime = 1_700_000_000

// recheckFixture is a bare assembler whose tip is 199 under an era of [200, 299], with a
// TxRechecker that records each call, refuses the hashes in refuse, faults those in fault and
// answers RecheckLaterError for those in later, not before the height in notBefore.
type recheckFixture struct {
	b    *BlockAssembler
	stp  *subtreeprocessor.MockSubtreeProcessor
	mu   sync.Mutex
	call [][]chainhash.Hash
	// at is the block of every call.
	at        []TxRecheckAt
	beats     int
	refuse    map[chainhash.Hash]bool
	fault     map[chainhash.Hash]bool
	later     map[chainhash.Hash]bool
	notBefore map[chainhash.Hash]uint32
	failErr   error
	short     bool
}

func newRecheckFixture() *recheckFixture {
	initPrometheusMetrics()

	f := &recheckFixture{stp: &subtreeprocessor.MockSubtreeProcessor{}, refuse: map[chainhash.Hash]bool{}, fault: map[chainhash.Hash]bool{}, later: map[chainhash.Hash]bool{}, notBefore: map[chainhash.Hash]uint32{}}
	f.stp.Era.Store(&[2]uint32{200, 299})

	f.b = &BlockAssembler{
		logger:           ulogger.TestLogger{},
		subtreeProcessor: f.stp,
		resetCh:          make(chan resetRequest, 2),
	}
	f.b.txRechecker = f.recheck
	f.setTip(199)

	return f
}

// setTip makes height the tip, with recheckTipMedianTime as its median time past.
func (f *recheckFixture) setTip(height uint32) {
	header := &model.BlockHeader{Version: 1, Timestamp: height, Bits: model.NBit{}, HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}}
	f.b.bestBlock.Store(&BestBlockInfo{Header: header, Height: height})
	f.b.mtpFloorMemo[0].Store(&mtpFloorEntry{parent: *header.Hash(), minTime: recheckTipMedianTime + 1})
}

func (f *recheckFixture) recheck(_ context.Context, txs []TxToRecheck, at TxRecheckAt, beat func()) ([]error, error) {
	if beat != nil {
		beat()
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	hashes := make([]chainhash.Hash, len(txs))
	for i, tx := range txs {
		hashes[i] = tx.Hash
	}

	f.call = append(f.call, hashes)
	f.at = append(f.at, at)

	if beat != nil {
		f.beats++
	}

	if f.failErr != nil {
		return nil, f.failErr
	}

	verdicts := make([]error, len(hashes))
	for i, hash := range hashes {
		switch {
		case f.refuse[hash]:
			verdicts[i] = errors.NewTxInvalidError("refused")
		case f.fault[hash]:
			verdicts[i] = errors.NewProcessingError("blob missing")
		case f.later[hash]:
			verdicts[i] = NewRecheckLaterErrorFrom(errors.NewTxInvalidError("relative lock not met"), f.notBefore[hash])
		}
	}

	if f.short {
		verdicts = verdicts[1:]
	}

	return verdicts, nil
}

func (f *recheckFixture) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return len(f.call)
}

// run is one reload's recheck of txs, finished as a completed reload is.
func (f *recheckFixture) run(ctx context.Context, txs []*utxostore.UnminedTransaction, heights []uint32) (*txEraReload, map[chainhash.Hash]struct{}, error) {
	rl := newTxEraReload()

	passed, err := f.b.recheckOutOfEra(ctx, rl, txs, heights)
	if err == nil {
		f.b.finishTxEraReload(rl)
	}

	return rl, passed, err
}

func unminedTxs(names ...string) []*utxostore.UnminedTransaction {
	txs := make([]*utxostore.UnminedTransaction, len(names))
	for i, name := range names {
		txs[i] = &utxostore.UnminedTransaction{Node: &subtree.Node{Hash: chainhash.HashH([]byte(name)), SizeInBytes: 250}, TxInpoints: &subtree.TxInpoints{}}
	}

	return txs
}

// TestRecheckOutOfEra pins which reloaded transactions are rechecked (only those validated below
// the era), at which block, how a verdict moves the height, that one is checked once per era and
// forgotten once no reload meets it, and that a fault or a lock not met yet is not remembered.
func TestRecheckOutOfEra(t *testing.T) {
	t.Run("below the era: rechecked at the next height, moved there when it passes", func(t *testing.T) {
		f := newRecheckFixture()
		f.b.heartbeat.SetLastBeatForTest(time.Now().Add(-time.Hour))

		txs := unminedTxs("pass", "fail", "in-era", "above", "untagged")
		f.refuse[txs[1].Node.Hash] = true
		heights := []uint32{199, 150, 200, 300, 0}

		rl, passed, err := f.run(context.Background(), txs, heights)
		require.NoError(t, err)

		require.Equal(t, []uint32{200, 150, 200, 300, 0}, heights, "only the passing one moves; above the era and untagged are left alone")
		require.Equal(t, [][]chainhash.Hash{{txs[0].Node.Hash, txs[1].Node.Hash}}, f.call, "one call for the txs below the era")
		tip, _ := f.b.CurrentBlock()
		require.Equal(t, []TxRecheckAt{{Height: 200, ParentMedianTime: recheckTipMedianTime, TipHash: *tip.Hash()}}, f.at, "the next block, on the tip and its median time")
		require.Equal(t, 2, rl.below)
		require.Equal(t, 2, rl.checked)
		require.Equal(t, 1, rl.failed)
		require.Error(t, rl.sample)
		require.Len(t, passed, 1)
		require.Less(t, f.b.heartbeat.Age(), time.Minute, "a chunk beats the heartbeat")
		require.Equal(t, 1, f.beats, "and the checker is given the beat")
		require.Nil(t, f.b.txEraRetry.Load(), "nothing to check again")

		// A second reload in the same era takes the remembered verdicts.
		heights = []uint32{199, 150, 200, 300, 0}
		rl, passed, err = f.run(context.Background(), txs, heights)
		require.NoError(t, err)
		require.Equal(t, []uint32{200, 150, 200, 300, 0}, heights)
		require.Equal(t, 1, f.calls(), "a verdict is remembered for the era")
		require.Equal(t, 0, rl.checked)
		require.Equal(t, 1, rl.failed)
		require.Len(t, passed, 1)

		// A reload that no longer holds the refused one (mined since) forgets its verdict.
		_, _, err = f.run(context.Background(), txs[:1], []uint32{199})
		require.NoError(t, err)
		require.Equal(t, 1, f.stp.Verdicts.Len())

		// A reload with nothing below the era forgets them all.
		_, _, err = f.run(context.Background(), txs[2:3], []uint32{200})
		require.NoError(t, err)
		require.Zero(t, f.stp.Verdicts.Len())

		// A new era rechecks.
		f.stp.Era.Store(&[2]uint32{300, 399})
		f.setTip(299)
		_, _, err = f.run(context.Background(), txs, []uint32{199, 150, 200, 300, 0})
		require.NoError(t, err)
		require.Equal(t, 2, f.calls())
		require.Equal(t, uint32(300), f.at[1].Height)
	})

	// A fault, or a lock or maturity not reached yet, holds for this block only: the transaction
	// is kept out, held for the probe, and checked again by the next reload.
	notRemembered := []struct {
		name  string
		mark  func(f *recheckFixture, hash chainhash.Hash)
		check func(t *testing.T, rl *txEraReload, set *txEraRetrySet, tx TxToRecheck)
	}{
		{name: "a fault", mark: func(f *recheckFixture, hash chainhash.Hash) { f.fault[hash] = true }, check: func(t *testing.T, rl *txEraReload, set *txEraRetrySet, tx TxToRecheck) {
			require.Equal(t, 1, rl.faulted)
			require.Error(t, rl.fault)
			require.Equal(t, []TxToRecheck{tx}, set.faulted)
			require.Empty(t, set.later)
		}},
		{name: "a lock not met yet", mark: func(f *recheckFixture, hash chainhash.Hash) {
			f.later[hash], f.notBefore[hash] = true, 230
		}, check: func(t *testing.T, rl *txEraReload, set *txEraRetrySet, tx TxToRecheck) {
			require.Equal(t, 1, rl.later)
			require.Equal(t, []txEraLaterTx{{tx: tx, notBefore: 230}}, set.later)
			require.Empty(t, set.faulted)
			require.Equal(t, uint32(199), set.tip, "checked at the tip")
		}},
	}

	for _, tt := range notRemembered {
		t.Run(tt.name+" keeps its transaction out of this reload only, and is not remembered", func(t *testing.T) {
			f := newRecheckFixture()
			txs := unminedTxs("kept", "pass")
			tt.mark(f, txs[0].Node.Hash)

			heights := []uint32{199, 199}
			rl, _, err := f.run(context.Background(), txs, heights)
			require.NoError(t, err, "it does not fail the reload")
			require.Equal(t, []uint32{199, 200}, heights)
			require.Zero(t, rl.failed)

			passed, seen := f.stp.Verdicts.Lookup(200, txs[0].Node.Hash)
			require.True(t, seen && !passed, "held: a late copy is dropped without asking for a reset")

			set := f.b.txEraRetry.Load()
			require.NotNil(t, set, "handed to the probe")
			require.Zero(t, set.backoff, "a new set starts with no backoff")
			tt.check(t, rl, set, txToRecheck(txs[0]))

			// The next reload checks it again.
			f.fault, f.later = map[chainhash.Hash]bool{}, map[chainhash.Hash]bool{}

			heights = []uint32{199, 199}
			_, _, err = f.run(context.Background(), txs, heights)
			require.NoError(t, err)
			require.Equal(t, []uint32{200, 200}, heights)
			require.Equal(t, [][]chainhash.Hash{{txs[0].Node.Hash, txs[1].Node.Hash}, {txs[0].Node.Hash}}, f.call)
			require.Nil(t, f.b.txEraRetry.Load(), "a reload with nothing kept out clears the set")
		})
	}

	t.Run("at most txEraRetryMax are held, the rest left for a reset", func(t *testing.T) {
		f := newRecheckFixture()
		txs := unminedTxs("held", "not-held")
		f.fault[txs[0].Node.Hash], f.fault[txs[1].Node.Hash] = true, true

		saved := txEraRetryMax
		txEraRetryMax = 1

		t.Cleanup(func() { txEraRetryMax = saved })

		_, _, err := f.run(context.Background(), txs, []uint32{199, 199})
		require.NoError(t, err)
		require.Equal(t, []TxToRecheck{txToRecheck(txs[0])}, f.b.txEraRetry.Load().faulted)

		_, seen := f.stp.Verdicts.Lookup(200, txs[1].Node.Hash)
		require.False(t, seen, "not held: its late copy asks for a reset")
	})

	t.Run("an era set before the tip it reads checks at the era's lowest height", func(t *testing.T) {
		f := newRecheckFixture()
		f.setTip(150)

		_, _, err := f.run(context.Background(), unminedTxs("a"), []uint32{120})
		require.NoError(t, err)
		require.Equal(t, uint32(200), f.at[0].Height)
	})

	errorTests := []struct {
		name  string
		setup func(f *recheckFixture)
		ctx   func() context.Context
		calls int
	}{
		{name: "a failed check fails the reload", setup: func(f *recheckFixture) { f.failErr = errors.NewStorageError("store down") }, calls: 1},
		{name: "a verdict missing fails the reload", setup: func(f *recheckFixture) { f.short = true }, calls: 1},
		{name: "a cancelled reload stops before checking", ctx: func() context.Context {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()

			return ctx
		}},
	}

	for _, tt := range errorTests {
		t.Run(tt.name, func(t *testing.T) {
			f := newRecheckFixture()
			if tt.setup != nil {
				tt.setup(f)
			}

			ctx := context.Background()
			if tt.ctx != nil {
				ctx = tt.ctx()
			}

			heights := []uint32{199, 199}
			_, _, err := f.run(ctx, unminedTxs("a", "b"), heights)
			require.Error(t, err)
			require.Equal(t, tt.calls, f.calls())
			require.Equal(t, []uint32{199, 199}, heights, "nothing moves")

			// Nothing was remembered: the retry checks them again.
			f.failErr, f.short = nil, false
			_, _, err = f.run(context.Background(), unminedTxs("a", "b"), heights)
			require.NoError(t, err)
			require.Equal(t, tt.calls+1, f.calls())
		})
	}

	t.Run("without a rechecker or an era nothing is checked", func(t *testing.T) {
		f := newRecheckFixture()
		f.stp.Era.Store(nil)

		_, _, err := f.run(context.Background(), unminedTxs("a"), []uint32{199})
		require.NoError(t, err)

		f.b.txRechecker = nil
		f.stp.Era.Store(&[2]uint32{200, 299})

		_, _, err = f.run(context.Background(), unminedTxs("a"), []uint32{199})
		require.NoError(t, err)
		require.Zero(t, f.calls())
	})
}

// TestRecheckOutOfEraChunks pins how a reload's recheck splits its transactions into TxRechecker
// calls: by count, by their own sizes and by their inputs, one over a bound alone.
func TestRecheckOutOfEraChunks(t *testing.T) {
	f := newRecheckFixture()
	names := make([]string, txEraRecheckChunk+1)
	heights := make([]uint32, len(names))

	for i := range names {
		names[i] = string(rune('a'+i%26)) + string(rune(i))
		heights[i] = 199
	}

	_, _, err := f.run(context.Background(), unminedTxs(names...), heights)
	require.NoError(t, err)
	require.Len(t, f.call, 2)
	require.Len(t, f.call[0], txEraRecheckChunk)
	require.Len(t, f.call[1], 1)

	// Three transactions of half the byte bound: two calls, the second alone. One larger than
	// the bound is checked alone.
	f = newRecheckFixture()
	big := unminedTxs("big-1", "big-2", "big-3", "huge")

	for _, tx := range big[:3] {
		tx.Node.SizeInBytes = txEraRecheckChunkBytes / 2
	}

	big[3].Node.SizeInBytes = 2 * txEraRecheckChunkBytes

	_, _, err = f.run(context.Background(), big, []uint32{199, 199, 199, 199})
	require.NoError(t, err)
	require.Equal(t, [][]chainhash.Hash{{big[0].Node.Hash, big[1].Node.Hash}, {big[2].Node.Hash}, {big[3].Node.Hash}}, f.call)

	// Three transactions of half the input bound each: two calls.
	f = newRecheckFixture()
	wide := unminedTxs("wide-1", "wide-2", "wide-3")
	packed := make([]uint32, 1+txEraRecheckChunkInputs/2)
	packed[0] = txEraRecheckChunkInputs / 2

	for i := range packed[1:] {
		packed[1+i] = uint32(i) //nolint:gosec // a test vout
	}

	for _, tx := range wide {
		inpoints := subtree.NewTxInpointsFromPacked([]chainhash.Hash{{9}}, packed)
		tx.TxInpoints = &inpoints
	}

	_, _, err = f.run(context.Background(), wide, []uint32{199, 199, 199})
	require.NoError(t, err)
	require.Equal(t, [][]chainhash.Hash{{wide[0].Node.Hash, wide[1].Node.Hash}, {wide[2].Node.Hash}}, f.call)
}

// wrappedErr wraps an error, as a caller's own error type may.
type wrappedErr struct{ err error }

func (w wrappedErr) Error() string { return "wrapped: " + w.err.Error() }

func (w wrappedErr) Unwrap() error { return w.err }

// TestIsRecheckLater pins how a verdict that holds for the block checked only is told apart.
func TestIsRecheckLater(t *testing.T) {
	later := NewRecheckLaterError(errors.NewTxInvalidError("relative lock not met"))

	require.True(t, IsRecheckLater(later))
	require.True(t, IsRecheckLater(wrappedErr{later}), "anywhere in the chain")
	require.True(t, errors.Is(later, errors.ErrTxInvalid), "and is still the refusal it wraps")
	require.False(t, IsRecheckLater(errors.NewTxInvalidError("refused")))
	require.False(t, IsRecheckLater(nil))
	require.Equal(t, txEraLater, classifyTxEraVerdict(later))
}

// TestInputCount pins the input count read from a transaction's inpoints, which bounds a chunk.
func TestInputCount(t *testing.T) {
	require.Zero(t, inputCount(nil))
	require.Zero(t, inputCount(&subtree.TxInpoints{}))

	// two inputs spending parent 1 (vouts 0 and 3), one spending parent 2 (vout 1)
	inpoints := subtree.NewTxInpointsFromPacked([]chainhash.Hash{{1}, {2}}, []uint32{2, 0, 3, 1, 1})
	require.Equal(t, 3, inputCount(&inpoints))
}

// TestPollTxEraRecheck pins the dequeue's request: it queues one reset once the interval since the
// last reset has passed, stays pending until a reset completes, waits out a deep-reorg halt, and
// survives a reset when raised after the reset's reload took the previous one.
func TestPollTxEraRecheck(t *testing.T) {
	f := newRecheckFixture()
	b := f.b
	ctx := t.Context()
	require.Equal(t, defaultTxEraRecheckMinInterval, b.txEraRecheckInterval())

	b.txEraRecheckMinInterval = time.Hour

	queued := func() int { return len(b.resetCh) }

	// Nothing asked: nothing queued.
	b.pollTxEraRecheck(ctx)
	require.Zero(t, queued())

	// Asked while halted on a deep reorg: pending, not queued.
	f.stp.TxEraRecheckRequested.Store(true)
	b.deepReorgHalt.Store(&deepReorgHalt{})
	b.pollTxEraRecheck(ctx)
	require.Zero(t, queued())
	require.True(t, b.txEraRecheckPending)

	// Once the halt ends: queued at once.
	b.deepReorgHalt.Store(nil)
	b.pollTxEraRecheck(ctx)
	require.Equal(t, 1, queued())

	// Within the interval of the one just queued: not again.
	b.pollTxEraRecheck(ctx)
	require.Equal(t, 1, queued())

	// The reset failed: still pending, and retried once the interval has passed.
	<-b.resetCh
	b.onResetDone(false, subtreeprocessor.ResetResponse{}, errors.NewProcessingError("reload failed"))
	require.True(t, b.txEraRecheckPending)

	b.lastResetDone = time.Now().Add(-2 * time.Hour)
	b.pollTxEraRecheck(ctx)
	require.Equal(t, 1, queued())

	// A full resetCh does not block the main loop: a queued reset rechecks too.
	b.resetCh <- resetRequest{}
	b.lastResetDone = time.Time{}
	b.pollTxEraRecheck(ctx)
	require.Equal(t, 2, queued())

	// A reset that completes meets the pending request. The subtree processor's own is taken by
	// the reload before its scan (RestartDroppedTxs): one raised after it, while the reset ends,
	// is a transaction that reload never met, so the reset leaves it.
	finish := f.stp.RestartDroppedTxs()
	f.stp.TxEraRecheckRequested.Store(true)
	finish(true)
	b.onResetDone(false, subtreeprocessor.ResetResponse{}, nil)
	require.False(t, b.txEraRecheckPending)
	require.True(t, f.stp.TxEraRecheckRequested.Load(), "raised after the reload's scan: kept")

	<-b.resetCh
	<-b.resetCh
	b.lastResetDone = time.Now().Add(-2 * time.Hour)
	b.pollTxEraRecheck(ctx)
	require.Equal(t, 1, queued(), "and answered with another reset")

	// A probe backing off from a fault does not delay the dequeue's request: it waits the
	// interval only.
	<-b.resetCh
	b.txEraRecheckMinInterval = time.Minute
	b.txEraRetry.Store(&txEraRetrySet{lo: 200, faulted: []TxToRecheck{{}}, backoff: maxTxEraRecheckBackoff, faultChecked: time.Now()})
	f.stp.TxEraRecheckRequested.Store(true)
	b.lastResetDone = time.Now().Add(-2 * time.Minute)
	b.pollTxEraRecheck(ctx)
	require.Equal(t, 1, queued())
	require.Zero(t, f.calls(), "the faults are not due")

	// Both requests on one tick: both taken, one reset.
	<-b.resetCh
	f.stp.TxEraRecheckRequested.Store(true)
	b.txEraProbeFound.Store(true)
	b.lastResetDone = time.Now().Add(-2 * time.Minute)
	b.pollTxEraRecheck(ctx)
	require.Equal(t, 1, queued())
	require.False(t, f.stp.TxEraRecheckRequested.Load())
	require.False(t, b.txEraProbeFound.Load(), "neither is left for a later tick")

	// Without a rechecker the request is left for nobody.
	b.txRechecker = nil
	<-b.resetCh
	f.stp.TxEraRecheckRequested.Store(true)
	b.txEraRecheckPending = false
	b.lastResetDone = time.Time{}
	b.pollTxEraRecheck(ctx)
	require.Zero(t, queued())
	require.False(t, b.txEraRecheckPending)
}

// TestProbeTxEraRetries pins how transactions a reload held for a fault or until later are checked
// again: outside any reload, the faulted ones after a backoff of their own that doubles while they
// fault, a later one on a block that reaches its NotBefore; only a pass asks for a reset.
func TestProbeTxEraRetries(t *testing.T) {
	// poll runs one tick and waits for the probe it started.
	poll := func(t *testing.T, f *recheckFixture) {
		t.Helper()

		f.b.pollTxEraRecheck(t.Context())
		require.Eventually(t, func() bool { return !f.b.txEraProbing.Load() }, 5*time.Second, time.Millisecond)
	}

	// due makes the faulted ones' last check older than any wait.
	due := func(f *recheckFixture) {
		f.b.txEraRetry.Load().faultChecked = time.Now().Add(-2 * maxTxEraRecheckBackoff)
	}

	t.Run("a fault: checked again after a backoff that doubles, and a pass resets", func(t *testing.T) {
		f := newRecheckFixture()
		f.b.txEraRecheckMinInterval = time.Minute
		txs := unminedTxs("fault", "pass")
		f.fault[txs[0].Node.Hash] = true

		_, _, err := f.run(t.Context(), txs, []uint32{199, 199})
		require.NoError(t, err)

		// within the wait: not checked
		poll(t, f)
		require.Equal(t, 1, f.calls())

		// past it, still faulting: no reset, and the wait doubles
		for _, want := range []time.Duration{time.Minute, 2 * time.Minute, 4 * time.Minute} {
			due(f)
			poll(t, f)
			require.Equal(t, want, f.b.txEraRetry.Load().backoff)
			require.Equal(t, []chainhash.Hash{txs[0].Node.Hash}, f.call[len(f.call)-1], "only the held transaction")
		}

		require.Zero(t, len(f.b.resetCh), "a fault that persists resets nothing")
		require.False(t, f.b.txEraRecheckPending)

		f.b.txEraRetry.Load().backoff = maxTxEraRecheckBackoff
		due(f)
		poll(t, f)
		require.Equal(t, maxTxEraRecheckBackoff, f.b.txEraRetry.Load().backoff, "capped")

		// the fault ends: its pass is recorded, and the next tick resets to admit it
		delete(f.fault, txs[0].Node.Hash)
		due(f)
		poll(t, f)

		passed, seen := f.stp.Verdicts.Lookup(200, txs[0].Node.Hash)
		require.True(t, passed && seen)
		require.Nil(t, f.b.txEraRetry.Load(), "nothing left to check")

		f.b.pollTxEraRecheck(t.Context())
		require.Equal(t, 1, len(f.b.resetCh), "a pass found resets")
	})

	t.Run("a lock not met yet: checked again on a block that reaches its NotBefore", func(t *testing.T) {
		f := newRecheckFixture()
		txs := unminedTxs("each-block", "from-205")
		f.later[txs[0].Node.Hash], f.later[txs[1].Node.Hash] = true, true
		f.notBefore[txs[1].Node.Hash] = 205

		_, _, err := f.run(t.Context(), txs, []uint32{199, 199})
		require.NoError(t, err)

		poll(t, f)
		require.Equal(t, 1, f.calls(), "same tip: not checked again")

		f.setTip(200)
		poll(t, f)
		require.Equal(t, 2, f.calls())
		require.Equal(t, []chainhash.Hash{txs[0].Node.Hash}, f.call[1], "the one not before 205 waits")
		require.Equal(t, uint32(201), f.at[1].Height, "at the new next block")
		require.Equal(t, uint32(200), f.b.txEraRetry.Load().tip)

		poll(t, f)
		require.Equal(t, 2, f.calls(), "once per block")

		f.setTip(204)
		poll(t, f)
		require.ElementsMatch(t, []chainhash.Hash{txs[0].Node.Hash, txs[1].Node.Hash}, f.call[2], "205 reached")

		delete(f.later, txs[0].Node.Hash)
		delete(f.later, txs[1].Node.Hash)
		f.setTip(205)
		poll(t, f)
		require.Nil(t, f.b.txEraRetry.Load())

		f.b.pollTxEraRecheck(t.Context())
		require.Equal(t, 1, len(f.b.resetCh))
	})

	t.Run("a block due for a later one does not check the faulted ones", func(t *testing.T) {
		f := newRecheckFixture()
		txs := unminedTxs("fault", "locked")
		f.fault[txs[0].Node.Hash], f.later[txs[1].Node.Hash] = true, true

		_, _, err := f.run(t.Context(), txs, []uint32{199, 199})
		require.NoError(t, err)

		f.setTip(200)
		poll(t, f)
		require.Equal(t, []chainhash.Hash{txs[1].Node.Hash}, f.call[1])
		require.Equal(t, []TxToRecheck{txToRecheck(txs[0])}, f.b.txEraRetry.Load().faulted, "still held, its backoff untouched")
	})

	t.Run("a refusal found is recorded and resets nothing", func(t *testing.T) {
		f := newRecheckFixture()
		txs := unminedTxs("locked")
		f.later[txs[0].Node.Hash] = true

		_, _, err := f.run(t.Context(), txs, []uint32{199})
		require.NoError(t, err)

		delete(f.later, txs[0].Node.Hash)
		f.refuse[txs[0].Node.Hash] = true
		f.setTip(200)
		poll(t, f)

		passed, seen := f.stp.Verdicts.Lookup(200, txs[0].Node.Hash)
		require.True(t, seen)
		require.False(t, passed)
		require.False(t, f.b.txEraProbeFound.Load(), "the reset would admit nothing")
		require.Nil(t, f.b.txEraRetry.Load())
	})

	t.Run("a failed check holds the set for a fault, from now", func(t *testing.T) {
		f := newRecheckFixture()
		txs := unminedTxs("locked-1", "locked-2")
		f.later[txs[0].Node.Hash], f.later[txs[1].Node.Hash] = true, true

		_, _, err := f.run(t.Context(), txs, []uint32{199, 199})
		require.NoError(t, err)

		f.failErr = errors.NewStorageError("store down")
		f.setTip(200)
		f.b.txEraRetry.Load().faultChecked = time.Now().Add(-2 * maxTxEraRecheckBackoff)
		poll(t, f)

		set := f.b.txEraRetry.Load()
		require.Len(t, set.faulted, 2)
		require.Empty(t, set.later)
		require.Zero(t, set.backoff)
		require.False(t, set.faultsDue(time.Minute), "the first faults of the set wait from now")
		require.False(t, f.b.txEraProbeFound.Load())
	})

	t.Run("another era, or a reload since, owns the set", func(t *testing.T) {
		f := newRecheckFixture()
		txs := unminedTxs("fault")
		f.fault[txs[0].Node.Hash] = true

		_, _, err := f.run(t.Context(), txs, []uint32{199})
		require.NoError(t, err)

		set := f.b.txEraRetry.Load()

		// a reload completed while the probe ran: its set stays
		own := &txEraRetrySet{lo: 200}
		f.b.txEraRetry.Store(own)
		f.b.probeTxEraRetries(t.Context(), set, true, false)
		require.Same(t, own, f.b.txEraRetry.Load())

		// another era: its reload rechecks them anew
		f.b.txEraRetry.Store(set)
		f.stp.Era.Store(&[2]uint32{300, 399})
		f.b.probeTxEraRetries(t.Context(), set, true, false)
		require.Nil(t, f.b.txEraRetry.Load())

		f.b.txEraRetry.Store(set)
		f.b.startTxEraProbe(t.Context())
		require.Nil(t, f.b.txEraRetry.Load(), "and is dropped before a probe starts")
	})

	t.Run("a probe that outlives an era change records nothing, and leaves the new era's verdicts", func(t *testing.T) {
		f := newRecheckFixture()
		txs := unminedTxs("fault")
		f.fault[txs[0].Node.Hash] = true

		_, _, err := f.run(t.Context(), txs, []uint32{199})
		require.NoError(t, err)

		// the next era's reload starts, and records a verdict, while the probe checks
		verdicts := &f.stp.Verdicts
		gen := verdicts.NextGen(300)
		other := chainhash.HashH([]byte("other"))
		verdicts.Record(300, gen, other, true)

		delete(f.fault, txs[0].Node.Hash)
		out := &txEraRetrySet{lo: 200}
		passed, _, err := f.b.recheckTxEraRetries(t.Context(), []TxToRecheck{txToRecheck(txs[0])}, TxRecheckAt{Height: 200}, out)
		require.NoError(t, err)
		require.Zero(t, passed, "nothing to admit")

		ok, seen := verdicts.Lookup(300, other)
		require.True(t, ok && seen, "the new era's verdicts stay")
	})
}

// unlockFailingStore hands the load one locked transaction, which it does not hold, and fails, when
// fail is set, the unlock that ends a load after every transaction is added.
type unlockFailingStore struct {
	utxostore.Store
	batch []*utxostore.UnminedTransaction
	fail  bool
}

func (s *unlockFailingStore) GetUnminedTxIterator() (utxostore.UnminedTxIterator, error) {
	return &sliceUnminedIterator{batches: [][]*utxostore.UnminedTransaction{s.batch}}, nil
}

func (s *unlockFailingStore) SetLocked(context.Context, []chainhash.Hash, bool) error {
	if s.fail {
		return errors.NewStorageError("unlock refused")
	}

	return nil
}

// TestLoadUnminedTransactionsFinishesTheRecheckOnlyOnSuccess pins that a load's recheck record
// (the verdicts it keeps, the transactions it holds for the probe) is applied only once every step
// of it, the last unlock included, has succeeded; the start-up load's as a reset's.
func TestLoadUnminedTransactionsFinishesTheRecheckOnlyOnSuccess(t *testing.T) {
	tests := []struct {
		name     string
		isReload bool
		fail     bool
	}{
		{name: "a reload whose last unlock fails", isReload: true, fail: true},
		{name: "a reload that succeeds", isReload: true},
		{name: "the start-up load", isReload: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			initPrometheusMetrics()

			items := setupBlockAssemblyTest(t)
			ba := items.blockAssembler
			locked := &utxostore.UnminedTransaction{Node: &subtree.Node{Hash: chainhash.HashH([]byte("locked")), Fee: 1, SizeInBytes: 250}, TxInpoints: &subtree.TxInpoints{}, Locked: true, UnminedSince: 2}
			ba.utxoStore = &unlockFailingStore{Store: items.utxoStore, fail: tt.fail, batch: []*utxostore.UnminedTransaction{locked}}

			// every check faults, so the load holds what it rechecks
			ba.txRechecker = func(_ context.Context, txs []TxToRecheck, _ TxRecheckAt, _ func()) ([]error, error) {
				verdicts := make([]error, len(txs))
				for i := range verdicts {
					verdicts[i] = errors.NewProcessingError("blob missing")
				}

				return verdicts, nil
			}

			before := &txEraRetrySet{lo: 1}
			ba.txEraRetry.Store(before)

			// a later era than the transaction's, so the load rechecks it
			ba.subtreeProcessor.SetTxEra(ba.settings.ChainCfgParams.GenesisActivationHeight)
			lo, _, hasEra := ba.subtreeProcessor.TxEra()
			require.True(t, hasEra)
			require.Greater(t, lo, uint32(2))

			err := ba.loadUnminedTransactions(t.Context(), tt.isReload)
			require.Nil(t, ba.txEraReload, "the record is dropped either way")
			require.NotNil(t, ba.reloadTxEraRecord(), "a load outside one has a record of its own")

			if tt.fail {
				require.Error(t, err)
				require.Same(t, before, ba.txEraRetry.Load(), "a failed reload applies nothing")
			} else {
				require.NoError(t, err)

				set := ba.txEraRetry.Load()
				require.NotNil(t, set, "a load that succeeded applies its record")
				require.Equal(t, []TxToRecheck{txToRecheck(locked)}, set.faulted, "and holds the transaction it kept out for the probe")
			}
		})
	}
}
