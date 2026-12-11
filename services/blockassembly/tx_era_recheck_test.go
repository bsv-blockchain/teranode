package blockassembly

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockassembly/subtreeprocessor"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/stretchr/testify/require"
)

// recheckFixture is a bare assembler whose tip is 199 under an era of [200, 299], with a
// TxRechecker that records each call and refuses the hashes in refuse.
type recheckFixture struct {
	b    *BlockAssembler
	stp  *subtreeprocessor.MockSubtreeProcessor
	mu   sync.Mutex
	call [][]chainhash.Hash
	// at is the height of every call.
	at      []uint32
	refuse  map[chainhash.Hash]bool
	failErr error
	short   bool
}

func newRecheckFixture() *recheckFixture {
	f := &recheckFixture{stp: &subtreeprocessor.MockSubtreeProcessor{}, refuse: map[chainhash.Hash]bool{}}
	f.stp.Era.Store(&[2]uint32{200, 299})

	f.b = &BlockAssembler{
		logger:           ulogger.TestLogger{},
		subtreeProcessor: f.stp,
		resetCh:          make(chan resetRequest, 2),
		txRechecker:      f.recheck,
	}
	f.b.bestBlock.Store(&BestBlockInfo{Height: 199})

	return f
}

func (f *recheckFixture) recheck(_ context.Context, hashes []chainhash.Hash, blockHeight uint32) ([]error, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.call = append(f.call, append([]chainhash.Hash(nil), hashes...))
	f.at = append(f.at, blockHeight)

	if f.failErr != nil {
		return nil, f.failErr
	}

	verdicts := make([]error, len(hashes))
	for i, hash := range hashes {
		if f.refuse[hash] {
			verdicts[i] = errors.NewTxInvalidError("refused")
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

func unminedTxs(names ...string) []*utxostore.UnminedTransaction {
	txs := make([]*utxostore.UnminedTransaction, len(names))
	for i, name := range names {
		txs[i] = &utxostore.UnminedTransaction{Node: &subtree.Node{Hash: chainhash.HashH([]byte(name))}, TxInpoints: &subtree.TxInpoints{}}
	}

	return txs
}

// TestRecheckOutOfEra pins which reloaded transactions are rechecked (only those validated below
// the era), at which height, how a verdict moves the height, and that one is checked once per era.
func TestRecheckOutOfEra(t *testing.T) {
	t.Run("below the era: rechecked at the next height, moved there when it passes", func(t *testing.T) {
		f := newRecheckFixture()
		txs := unminedTxs("pass", "fail", "in-era", "above", "untagged")
		f.refuse[txs[1].Node.Hash] = true
		heights := []uint32{199, 150, 200, 300, 0}

		res, err := f.b.recheckOutOfEra(context.Background(), txs, heights)
		require.NoError(t, err)

		require.Equal(t, []uint32{200, 150, 200, 300, 0}, heights, "only the passing one moves; above the era and untagged are left alone")
		require.Equal(t, [][]chainhash.Hash{{txs[0].Node.Hash, txs[1].Node.Hash}}, f.call, "one call for the txs below the era")
		require.Equal(t, []uint32{200}, f.at)
		require.Equal(t, 2, res.checked)
		require.Equal(t, 1, res.failed)
		require.Error(t, res.sample)

		// A second reload in the same era takes the remembered verdicts.
		heights = []uint32{199, 150, 200, 300, 0}
		res, err = f.b.recheckOutOfEra(context.Background(), txs, heights)
		require.NoError(t, err)
		require.Equal(t, []uint32{200, 150, 200, 300, 0}, heights)
		require.Equal(t, 1, f.calls(), "a verdict is remembered for the era")
		require.Equal(t, 0, res.checked)
		require.Equal(t, 1, res.failed)
		require.Len(t, res.passed, 1)

		// A new era forgets them.
		f.stp.Era.Store(&[2]uint32{300, 399})
		f.b.bestBlock.Store(&BestBlockInfo{Height: 299})
		_, err = f.b.recheckOutOfEra(context.Background(), txs, []uint32{199, 150, 200, 300, 0})
		require.NoError(t, err)
		require.Equal(t, 2, f.calls())
		require.Equal(t, uint32(300), f.at[1])
	})

	t.Run("an era set before the tip it reads checks at the era's lowest height", func(t *testing.T) {
		f := newRecheckFixture()
		f.b.bestBlock.Store(&BestBlockInfo{Height: 150})

		_, err := f.b.recheckOutOfEra(context.Background(), unminedTxs("a"), []uint32{120})
		require.NoError(t, err)
		require.Equal(t, []uint32{200}, f.at)
	})

	t.Run("in chunks", func(t *testing.T) {
		f := newRecheckFixture()
		names := make([]string, txEraRecheckChunk+1)
		heights := make([]uint32, len(names))

		for i := range names {
			names[i] = string(rune('a'+i%26)) + string(rune(i))
			heights[i] = 199
		}

		_, err := f.b.recheckOutOfEra(context.Background(), unminedTxs(names...), heights)
		require.NoError(t, err)
		require.Len(t, f.call, 2)
		require.Len(t, f.call[0], txEraRecheckChunk)
		require.Len(t, f.call[1], 1)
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
			_, err := f.b.recheckOutOfEra(ctx, unminedTxs("a", "b"), heights)
			require.Error(t, err)
			require.Equal(t, tt.calls, f.calls())
			require.Equal(t, []uint32{199, 199}, heights, "nothing moves")

			// Nothing was remembered: the retry checks them again.
			f.failErr, f.short = nil, false
			_, err = f.b.recheckOutOfEra(context.Background(), unminedTxs("a", "b"), heights)
			require.NoError(t, err)
			require.Equal(t, tt.calls+1, f.calls())
		})
	}

	t.Run("without a rechecker or an era nothing is checked", func(t *testing.T) {
		f := newRecheckFixture()
		f.stp.Era.Store(nil)

		_, err := f.b.recheckOutOfEra(context.Background(), unminedTxs("a"), []uint32{199})
		require.NoError(t, err)

		f.b.txRechecker = nil
		f.stp.Era.Store(&[2]uint32{200, 299})

		_, err = f.b.recheckOutOfEra(context.Background(), unminedTxs("a"), []uint32{199})
		require.NoError(t, err)
		require.Zero(t, f.calls())
	})
}

// TestPollTxEraRecheck pins the dequeue's request: it queues one reset once the interval since the
// last reset has passed, and stays pending until a reset completes.
func TestPollTxEraRecheck(t *testing.T) {
	f := newRecheckFixture()
	b := f.b
	b.txEraRecheckMinInterval = time.Hour

	queued := func() int { return len(b.resetCh) }

	// Nothing asked: nothing queued.
	b.pollTxEraRecheck()
	require.Zero(t, queued())

	// Asked, and no reset ran yet: queued at once.
	f.stp.TxEraRecheckRequested.Store(true)
	b.pollTxEraRecheck()
	require.Equal(t, 1, queued())
	require.True(t, b.txEraRecheckPending)

	// Within the interval of the one just queued: not again.
	b.pollTxEraRecheck()
	require.Equal(t, 1, queued())

	// The reset failed: still pending, and retried once the interval has passed.
	<-b.resetCh
	b.noteResetForTxEraRecheck(errors.NewProcessingError("reload failed"))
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
	b.noteResetForTxEraRecheck(nil)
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
