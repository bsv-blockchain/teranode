package subtreeprocessor

import (
	"context"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	blob_memory "github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// Issue 2050: a multi-block catch-up drained the intake queue only on its last
// block, filtered against that block alone. A queued tx already mined in an
// earlier catch-up block went back into the subtrees and the node mined it
// again, in an invalid block.

// catchUpQueueFixture is a processor that is not started, so nothing but the
// catch-up itself consumes the queue, with two foreign blocks on top of start.
type catchUpQueueFixture struct {
	stp       *SubtreeProcessor
	blobStore *blob_memory.Memory
	start     *model.BlockHeader
	block1    *model.Block
	block2    *model.Block

	// block2's subtree files, kept so a test can store them late
	block2Key     *chainhash.Hash
	block2Subtree []byte
	block2Meta    []byte

	txA, txB, txC chainhash.Hash
}

func newCatchUpQueueFixture(t *testing.T, storeBlock2 bool, opts ...Options) *catchUpQueueFixture {
	t.Helper()

	ctx := t.Context()

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)

	utxoStore, err := sql.New(ctx, ulogger.TestLogger{}, test.CreateBaseTestSettings(t), utxoStoreURL)
	require.NoError(t, err)

	blobStore := blob_memory.New()

	blockchainClient := &blockchain.Mock{}
	blockchainClient.On("GetBlockIsMined", mock.Anything, mock.Anything).Return(true, nil)
	blockchainClient.On("SetBlockProcessedAt", mock.Anything, mock.Anything, mock.Anything).Return(nil)

	newSubtreeChan := make(chan NewSubtreeRequest, 16)
	go func() {
		for req := range newSubtreeChan {
			if req.ErrChan != nil {
				req.ErrChan <- nil
			}
		}
	}()
	t.Cleanup(func() { close(newSubtreeChan) })

	stp, err := NewSubtreeProcessor(ctx, ulogger.TestLogger{}, test.CreateBaseTestSettings(t), blobStore, blockchainClient, utxoStore, newSubtreeChan, opts...)
	require.NoError(t, err)
	t.Cleanup(func() { stp.Stop(context.Background()) })

	f := &catchUpQueueFixture{
		stp:       stp,
		blobStore: blobStore,
		start:     prevBlockHeader,
		txA:       chainhash.HashH([]byte("catchup-mined-in-block1")),
		txB:       chainhash.HashH([]byte("catchup-mined-in-block2")),
		txC:       chainhash.HashH([]byte("catchup-not-mined")),
	}

	block1Key := storeReorgSubtree(t, ctx, blobStore, []subtreepkg.Node{{Hash: f.txA, Fee: 100, SizeInBytes: 250}})

	scratch := blob_memory.New()
	_, f.block2Key, f.block2Meta = buildReorgSubtree(t, ctx, scratch, []subtreepkg.Node{{Hash: f.txB, Fee: 100, SizeInBytes: 250}})
	f.block2Subtree, err = scratch.Get(ctx, f.block2Key[:], fileformat.FileTypeSubtree)
	require.NoError(t, err)

	if storeBlock2 {
		f.storeBlock2(t)
	}

	h1 := childHeader(f.start, 2050_1)
	h2 := childHeader(h1, 2050_2)

	f.block1 = &model.Block{Height: 1, CoinbaseTx: coinbaseTx2, Subtrees: []*chainhash.Hash{block1Key}, Header: h1}
	f.block2 = &model.Block{Height: 2, CoinbaseTx: coinbaseTx3, Subtrees: []*chainhash.Hash{f.block2Key}, Header: h2}

	stp.InitCurrentBlockHeader(f.start)

	// Drain clock 1ms after the enqueue clock, so the drain cutoff admits the batch.
	enqueueAt := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	stp.queue.clock = fixedClock{t: enqueueAt}
	stp.clock = fixedClock{t: enqueueAt.Add(time.Millisecond)}

	// The backlog a stalled intake builds up while other nodes mine its txs.
	stp.queue.enqueueBatch(
		[]subtreepkg.Node{
			{Hash: f.txA, Fee: 100, SizeInBytes: 250},
			{Hash: f.txB, Fee: 100, SizeInBytes: 250},
			{Hash: f.txC, Fee: 100, SizeInBytes: 250},
		},
		[]*subtreepkg.TxInpoints{inpointsPtr(), inpointsPtr(), inpointsPtr()},
	)

	return f
}

func inpointsPtr() *subtreepkg.TxInpoints {
	in := subtreepkg.NewTxInpoints()
	return &in
}

func (f *catchUpQueueFixture) storeBlock2(t *testing.T) {
	t.Helper()

	require.NoError(t, f.blobStore.Set(t.Context(), f.block2Key[:], fileformat.FileTypeSubtree, f.block2Subtree))
	require.NoError(t, f.blobStore.Set(t.Context(), f.block2Key[:], fileformat.FileTypeSubtreeMeta, f.block2Meta))
}

func catchUpTxMapVariants(t *testing.T) map[string][]Options {
	return map[string][]Options{
		"in_memory":   nil,
		"disk_tx_map": {WithTxMapDirs([]string{t.TempDir(), t.TempDir()})},
	}
}

func TestReorgBlocks_CatchUp_FiltersQueueAgainstEveryBlock(t *testing.T) {
	for name, opts := range catchUpTxMapVariants(t) {
		t.Run(name, func(t *testing.T) {
			f := newCatchUpQueueFixture(t, true, opts...)

			prevHook := reorgDrainHook
			t.Cleanup(func() { reorgDrainHook = prevHook })

			var modes []bool
			reorgDrainHook = func(parallel bool) { modes = append(modes, parallel) }

			require.NoError(t, f.stp.reorgBlocks(t.Context(), []*model.Block{}, []*model.Block{f.block1, f.block2}))

			require.Equal(t, f.block2.Header.Hash(), f.stp.GetCurrentBlockHeader().Hash())
			require.Zero(t, f.stp.queue.length(), "the catch-up must drain the backlog")

			// the backlog before the first block and the queue after the last both drain on every
			// core, as a fork reorg's do: on one goroutine a large backlog held a catch-up for minutes
			require.Equal(t, []bool{true, true}, modes)
			require.False(t, f.stp.parallelReorgDrain, "a drain after the catch-up must not stay on the parallel path")

			hashes := collectSubtreeHashes(f.stp)
			require.NotContains(t, hashes, f.txA, "queued tx mined in an earlier catch-up block must not re-enter the subtrees")
			require.NotContains(t, hashes, f.txB, "queued tx mined in the last catch-up block must not re-enter the subtrees")
			require.Contains(t, hashes, f.txC, "queued tx mined in no block must be kept")
			require.Equal(t, uint64(len(hashes)), f.stp.txCount.Load(), "the catch-up leaves the transaction count equal to what the subtrees hold") // nolint:gosec
			require.Equal(t, int64(len(hashes)), f.stp.HeldCount(), "so the held total does not read low")                                           // nolint:gosec
		})
	}
}

// A head drain that fails stops with what it took off the queue in no subtree, so the catch-up
// requests a block assembly reset, as the drain after a block does.
func TestReorgBlocks_CatchUp_FailedDrainRequestsAReset(t *testing.T) {
	f := newCatchUpQueueFixture(t, true)

	// a context cancelled as the drain starts (shutdown) makes its parallel build fail
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	prevHook := reorgDrainHook
	t.Cleanup(func() { reorgDrainHook = prevHook })

	reorgDrainHook = func(bool) { cancel() }

	// a count the failed drain leaves stale: the catch-up must recount from the subtrees
	f.stp.txCount.Store(999_999)

	require.Error(t, f.stp.reorgBlocks(ctx, []*model.Block{}, []*model.Block{f.block1, f.block2}))
	require.True(t, f.stp.TakeDrainResetRequested(), "a failed catch-up drain must request a reset")

	var inSubtrees uint64

	for _, st := range f.stp.chainedSubtrees {
		inSubtrees += uint64(st.Length())
	}

	inSubtrees += uint64(f.stp.currentSubtree.Load().Length())

	require.Equal(t, inSubtrees, f.stp.TxCount(), "a failed head drain must recount from the subtrees")
	require.Equal(t, f.start.Hash(), f.stp.GetCurrentBlockHeader().Hash(), "the catch-up did not move")
}

// The last block drains the queue too. A drain there that fails leaves what it took off the queue
// out of the state the rollback puts back, so the catch-up requests a reset.
func TestReorgBlocks_CatchUp_FailedLastBlockDrainRequestsAReset(t *testing.T) {
	f := newCatchUpQueueFixture(t, true)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	prevHook := reorgDrainHook
	t.Cleanup(func() { reorgDrainHook = prevHook })

	drains := 0
	reorgDrainHook = func(bool) {
		drains++

		if drains == 2 { // the head drain is the first, the last block's the second
			queueTx := chainhash.HashH([]byte("queued-before-the-last-drain"))
			f.stp.queue.enqueueBatch([]subtreepkg.Node{{Hash: queueTx, Fee: 100, SizeInBytes: 250}}, []*subtreepkg.TxInpoints{inpointsPtr()})

			cancel()
		}
	}

	require.Error(t, f.stp.reorgBlocks(ctx, []*model.Block{}, []*model.Block{f.block1, f.block2}))
	require.Equal(t, 2, drains)
	require.True(t, f.stp.TakeDrainResetRequested(), "a failed drain on the last block must request a reset")
	require.Equal(t, f.start.Hash(), f.stp.GetCurrentBlockHeader().Hash(), "the catch-up rolled back")
}

// A catch-up whose block fails before its drain rolls back without a reset, even when an earlier
// failed drain left the flag set.
func TestReorgBlocks_CatchUp_FailedBlockRequestsNoReset(t *testing.T) {
	f := newCatchUpQueueFixture(t, false) // block2's subtree is missing
	f.stp.reorgDrainFailed = true         // left by an earlier catch-up whose drain failed

	require.Error(t, f.stp.reorgBlocks(t.Context(), []*model.Block{}, []*model.Block{f.block1, f.block2}))
	require.False(t, f.stp.TakeDrainResetRequested(), "only a failed drain needs a reset")
}

// A catch-up that fails part-way rolls back to its pre-loop state. The drain
// runs before that state is captured, so the rollback keeps what it drained
// instead of losing it, and a retry then filters it against both blocks.
func TestReorgBlocks_CatchUp_RollbackKeepsDrainedBacklog(t *testing.T) {
	for name, opts := range catchUpTxMapVariants(t) {
		t.Run(name, func(t *testing.T) {
			f := newCatchUpQueueFixture(t, false, opts...)

			require.Error(t, f.stp.reorgBlocks(t.Context(), []*model.Block{}, []*model.Block{f.block1, f.block2}),
				"block2's subtree is missing, so the catch-up must fail")

			require.Equal(t, f.start.Hash(), f.stp.GetCurrentBlockHeader().Hash(), "a failed catch-up must not advance the header")

			hashes := collectSubtreeHashes(f.stp)
			require.Contains(t, hashes, f.txA, "the rollback must keep the drained backlog")
			require.Contains(t, hashes, f.txB, "the rollback must keep the drained backlog")
			require.Contains(t, hashes, f.txC, "the rollback must keep the drained backlog")

			f.storeBlock2(t)

			require.NoError(t, f.stp.reorgBlocks(t.Context(), []*model.Block{}, []*model.Block{f.block1, f.block2}))
			require.Equal(t, f.block2.Header.Hash(), f.stp.GetCurrentBlockHeader().Hash())

			hashes = collectSubtreeHashes(f.stp)
			require.NotContains(t, hashes, f.txA)
			require.NotContains(t, hashes, f.txB)
			require.Contains(t, hashes, f.txC)
		})
	}
}

type heldProbeTxMap struct {
	TxInpointsMap
	probe func()
}

func (m *heldProbeTxMap) SetIfNotExists(hash chainhash.Hash, inpoints *subtreepkg.TxInpoints) (*subtreepkg.TxInpoints, bool) {
	m.probe()

	return m.TxInpointsMap.SetIfNotExists(hash, inpoints)
}

// SetIfNotExistsAt is the insert the drain makes, keeping the tx's lane position; it probes too.
func (m *heldProbeTxMap) SetIfNotExistsAt(hash chainhash.Hash, inpoints *subtreepkg.TxInpoints, positions lane.TxPositions) (*subtreepkg.TxInpoints, bool) {
	m.probe()

	return m.TxInpointsMap.SetIfNotExistsAt(hash, inpoints, positions)
}

func TestReorgBlocks_CatchUp_DrainKeepsTheHeldTotalAtEveryChunkBoundary(t *testing.T) {
	f := newCatchUpQueueFixture(t, true)
	f.stp.queue.maxHeld = 1 << 20

	// chunks of three transactions, so the drain crosses chunk boundaries
	prevChunk := drainChunkItems
	t.Cleanup(func() { drainChunkItems = prevChunk })

	drainChunkItems = 3

	for i := 0; i < 4; i++ {
		nodes, inpoints := distinctNodes(3, "catchup-held-"+string(rune('a'+i)))
		f.stp.queue.enqueueBatch(nodes, inpoints)
	}

	startHeld := f.stp.HeldCount()

	var (
		mu      sync.Mutex // the drain inserts on every core
		lowest  = startHeld
		samples int
	)

	f.stp.currentTxMap = &heldProbeTxMap{
		TxInpointsMap: f.stp.currentTxMap,
		probe: func() {
			held := f.stp.HeldCount()

			mu.Lock()
			defer mu.Unlock()

			samples++

			if held < lowest {
				lowest = held
			}
		},
	}

	require.NoError(t, f.stp.reorgBlocks(t.Context(), []*model.Block{}, []*model.Block{f.block1, f.block2}))

	require.Zero(t, f.stp.queue.length(), "precondition: the catch-up drained the backlog across several chunks")
	require.Positive(t, samples, "precondition: the probe sampled the held total on the drain's inserts")
	require.GreaterOrEqual(t, lowest, startHeld,
		"a producer reading the held total between two chunks of the drain must not see the transactions the earlier chunks placed missing")
}
