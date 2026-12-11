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
// TxRechecker that records each call, refuses the hashes in refuse and faults those in fault.
type recheckFixture struct {
	b    *BlockAssembler
	stp  *subtreeprocessor.MockSubtreeProcessor
	mu   sync.Mutex
	call [][]chainhash.Hash
	// at is the block of every call.
	at      []TxRecheckAt
	refuse  map[chainhash.Hash]bool
	fault   map[chainhash.Hash]bool
	failErr error
	short   bool
}

func newRecheckFixture() *recheckFixture {
	f := &recheckFixture{stp: &subtreeprocessor.MockSubtreeProcessor{}, refuse: map[chainhash.Hash]bool{}, fault: map[chainhash.Hash]bool{}}
	f.stp.Era.Store(&[2]uint32{200, 299})

	f.b = &BlockAssembler{
		logger:           ulogger.TestLogger{},
		subtreeProcessor: f.stp,
		resetCh:          make(chan resetRequest, 2),
		txRechecker:      f.recheck,
	}
	f.setTip(199)

	return f
}

// setTip makes height the tip, with recheckTipMedianTime as its median time past.
func (f *recheckFixture) setTip(height uint32) {
	header := &model.BlockHeader{Version: 1, Timestamp: height, Bits: model.NBit{}, HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}}
	f.b.bestBlock.Store(&BestBlockInfo{Header: header, Height: height})
	f.b.mtpFloorMemo[0].Store(&mtpFloorEntry{parent: *header.Hash(), minTime: recheckTipMedianTime + 1})
}

func (f *recheckFixture) recheck(_ context.Context, hashes []chainhash.Hash, at TxRecheckAt) ([]error, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.call = append(f.call, append([]chainhash.Hash(nil), hashes...))
	f.at = append(f.at, at)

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
// forgotten once no reload meets it, and that a fault keeps only its own transaction out.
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
		require.Equal(t, []TxRecheckAt{{Height: 200, ParentMedianTime: recheckTipMedianTime}}, f.at, "the next block, on the tip's median time")
		require.Equal(t, 2, rl.checked)
		require.Equal(t, 1, rl.failed)
		require.Error(t, rl.sample)
		require.Len(t, passed, 1)
		require.Less(t, f.b.heartbeat.Age(), time.Minute, "a chunk beats the heartbeat")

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

	t.Run("a fault keeps its transaction out of this reload only, and is not remembered", func(t *testing.T) {
		f := newRecheckFixture()
		txs := unminedTxs("fault", "pass")
		f.fault[txs[0].Node.Hash] = true

		heights := []uint32{199, 199}
		rl, _, err := f.run(context.Background(), txs, heights)
		require.NoError(t, err, "a fault in one record does not fail the reload")
		require.Equal(t, []uint32{199, 200}, heights)
		require.Equal(t, 1, rl.faulted)
		require.Zero(t, rl.failed)
		require.Error(t, rl.fault)

		passed, seen := f.stp.Verdicts.Lookup(200, txs[0].Node.Hash)
		require.False(t, passed)
		require.False(t, seen, "no verdict for a fault")

		// The next reload checks it again.
		delete(f.fault, txs[0].Node.Hash)

		heights = []uint32{199, 199}
		_, _, err = f.run(context.Background(), txs, heights)
		require.NoError(t, err)
		require.Equal(t, []uint32{200, 200}, heights)
		require.Equal(t, [][]chainhash.Hash{{txs[0].Node.Hash, txs[1].Node.Hash}, {txs[0].Node.Hash}}, f.call)
	})

	t.Run("an era set before the tip it reads checks at the era's lowest height", func(t *testing.T) {
		f := newRecheckFixture()
		f.setTip(150)

		_, _, err := f.run(context.Background(), unminedTxs("a"), []uint32{120})
		require.NoError(t, err)
		require.Equal(t, uint32(200), f.at[0].Height)
	})

	t.Run("in chunks, by count and by size", func(t *testing.T) {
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

// TestInputCount pins the input count read from a transaction's inpoints, which bounds a chunk.
func TestInputCount(t *testing.T) {
	require.Zero(t, inputCount(nil))
	require.Zero(t, inputCount(&subtree.TxInpoints{}))

	// two inputs spending parent 1 (vouts 0 and 3), one spending parent 2 (vout 1)
	inpoints := subtree.NewTxInpointsFromPacked([]chainhash.Hash{{1}, {2}}, []uint32{2, 0, 3, 1, 1})
	require.Equal(t, 3, inputCount(&inpoints))
}

// TestPollTxEraRecheck pins the dequeue's request: it queues one reset once the interval since the
// last reset has passed, stays pending until a reset completes, and waits out a deep-reorg halt.
func TestPollTxEraRecheck(t *testing.T) {
	f := newRecheckFixture()
	b := f.b
	b.txEraRecheckMinInterval = time.Hour

	queued := func() int { return len(b.resetCh) }

	// Nothing asked: nothing queued.
	b.pollTxEraRecheck()
	require.Zero(t, queued())

	// Asked while halted on a deep reorg: pending, not queued.
	f.stp.TxEraRecheckRequested.Store(true)
	b.deepReorgHalt.Store(&deepReorgHalt{})
	b.pollTxEraRecheck()
	require.Zero(t, queued())
	require.True(t, b.txEraRecheckPending)

	// Once the halt ends: queued at once.
	b.deepReorgHalt.Store(nil)
	b.pollTxEraRecheck()
	require.Equal(t, 1, queued())

	// Within the interval of the one just queued: not again.
	b.pollTxEraRecheck()
	require.Equal(t, 1, queued())

	// The reset failed: still pending, and retried once the interval has passed.
	<-b.resetCh
	b.onResetDone(false, subtreeprocessor.ResetResponse{}, errors.NewProcessingError("reload failed"))
	require.True(t, b.txEraRecheckPending)

	b.lastResetDone = time.Now().Add(-2 * time.Hour)
	b.pollTxEraRecheck()
	require.Equal(t, 1, queued())

	// A full resetCh does not block the main loop: a queued reset rechecks too.
	b.resetCh <- resetRequest{}
	b.lastResetDone = time.Time{}
	b.pollTxEraRecheck()
	require.Equal(t, 2, queued())

	// A reset that completes meets the request.
	b.onResetDone(false, subtreeprocessor.ResetResponse{}, nil)
	require.False(t, b.txEraRecheckPending)

	// Without a rechecker the request is left for nobody.
	b.txRechecker = nil
	<-b.resetCh
	<-b.resetCh
	f.stp.TxEraRecheckRequested.Store(true)
	b.lastResetDone = time.Time{}
	b.pollTxEraRecheck()
	require.Zero(t, queued())
	require.False(t, b.txEraRecheckPending)
}
