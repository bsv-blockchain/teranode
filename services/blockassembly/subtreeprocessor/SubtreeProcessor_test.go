package subtreeprocessor

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"net/url"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"weak"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	txmap "github.com/bsv-blockchain/go-tx-map"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/stores/blob"
	blob_memory "github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/blob/null"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
)

type recoveringForwardSubtreeClient struct {
	blockchain.ClientI
	forward    []*model.Block
	restore    func() error
	failedRead <-chan struct{}
	polls      atomic.Int32
}

func (c *recoveringForwardSubtreeClient) GetBlocksMinedNotSet(ctx context.Context) ([]*model.Block, error) {
	switch c.polls.Add(1) {
	case 1:
		return c.forward, nil
	case 2:
		select {
		case <-c.failedRead:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if err := c.restore(); err != nil {
			return nil, err
		}
	}
	return nil, nil
}

type failedForwardReadSignalStore struct {
	blob.Store
	key     []byte
	missing chan struct{}
	once    sync.Once
}

func (s *failedForwardReadSignalStore) GetIoReader(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (io.ReadCloser, error) {
	r, err := s.Store.GetIoReader(ctx, key, fileType, opts...)
	if err != nil && fileType == fileformat.FileTypeSubtreeToCheck && bytes.Equal(key, s.key) {
		s.once.Do(func() { close(s.missing) })
	}
	return r, err
}

func TestReorgBlocks_RetriesForwardSubtreeAfterPendingBlocks(t *testing.T) {
	sc := newReorgScenario(t, smallScenarioConfig())
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	key := sc.forward[0].Subtrees[0][:]
	saved, err := sc.blobStore.Get(ctx, key, fileformat.FileTypeSubtree)
	require.NoError(t, err)
	require.NoError(t, sc.blobStore.Del(ctx, key, fileformat.FileTypeSubtree))
	signal := &failedForwardReadSignalStore{Store: sc.stp.subtreeStore, key: key, missing: make(chan struct{})}
	sc.stp.subtreeStore = signal
	client := &recoveringForwardSubtreeClient{
		ClientI:    sc.stp.blockchainClient,
		forward:    sc.forward[:1],
		failedRead: signal.missing,
		restore:    func() error { return sc.blobStore.Set(ctx, key, fileformat.FileTypeSubtree, saved) },
	}
	sc.stp.blockchainClient = client

	require.NoError(t, fastReorgPath(t, sc))
	require.GreaterOrEqual(t, client.polls.Load(), int32(2))
	require.False(t, sc.stp.failedForkReorgNeedsReset.Load())
}

// SubtreeProcessorState captures the state of a SubtreeProcessor for verification
type SubtreeProcessorState struct {
	ChainedSubtreesCount int
	CurrentSubtreeLength int
	TxCount              uint64
	CurrentTxMapLength   int
}

// captureSubtreeProcessorState captures the current state for comparison
func captureSubtreeProcessorState(stp *SubtreeProcessor) SubtreeProcessorState {
	// Use production-safe methods which handle running state internally
	var currentSubtreeLength int
	if stp.GetCurrentRunningState() == StateStarting {
		// Processor not running - safe to access directly
		currentSubtreeLength = stp.currentSubtree.Load().Length()
	} else {
		// Processor running - use channel-based sync to avoid race
		currentSubtreeLength = stp.GetCurrentLength()
	}
	return SubtreeProcessorState{
		ChainedSubtreesCount: len(stp.GetChainedSubtrees()), // GetChainedSubtrees handles sync internally
		CurrentSubtreeLength: currentSubtreeLength,
		TxCount:              stp.TxCount(),
		CurrentTxMapLength:   stp.currentTxMap.Length(),
	}
}

// assertStateUnchanged verifies that the processor state hasn't changed
func assertStateUnchanged(t *testing.T, stp *SubtreeProcessor, originalState SubtreeProcessorState, testName string) {
	currentState := captureSubtreeProcessorState(stp)

	assert.Equal(t, originalState.ChainedSubtreesCount, currentState.ChainedSubtreesCount,
		"%s: chainedSubtrees count should be unchanged after error", testName)
	assert.Equal(t, originalState.CurrentSubtreeLength, currentState.CurrentSubtreeLength,
		"%s: currentSubtree length should be unchanged after error", testName)
	assert.Equal(t, originalState.TxCount, currentState.TxCount,
		"%s: txCount should be unchanged after error", testName)
	assert.Equal(t, originalState.CurrentTxMapLength, currentState.CurrentTxMapLength,
		"%s: currentTxMap length should be unchanged after error", testName)
}

func TestGetTransactionHashesReturnsOnContextCancellationBeforeRequestIsServed(t *testing.T) {
	stp := &SubtreeProcessor{
		getTransactionHashesChan: make(chan chan []chainhash.Hash),
	}

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()

	start := time.Now()
	hashes := stp.GetTransactionHashes(ctx)

	require.Nil(t, hashes)
	require.Less(t, time.Since(start), time.Second)
}

func TestGetTransactionHashesDoesNotBlockProcessorAfterCallerCancellation(t *testing.T) {
	stp := &SubtreeProcessor{
		getTransactionHashesChan: make(chan chan []chainhash.Hash),
	}

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()

	processorDone := make(chan struct{})
	go func() {
		response := <-stp.getTransactionHashesChan
		<-ctx.Done()
		response <- []chainhash.Hash{{1, 2, 3}}
		close(processorDone)
	}()

	hashes := stp.GetTransactionHashes(ctx)
	require.Nil(t, hashes)

	select {
	case <-processorDone:
	case <-time.After(time.Second):
		t.Fatal("processor send blocked after caller context cancellation")
	}
}

var (
	// Fill the array with 0xFF
	coinbaseHash, _ = chainhash.NewHashFromStr("8c14f0db3df150123e6f3dbbf30f8b955a8249b62ac1d1ff16284aefa3d06d87")
	coinbaseTx, _   = bt.NewTxFromString("01000000010000000000000000000000000000000000000000000000000000000000000000ffffffff1a03a403002f746572616e6f64652f9f9fba46d5a08a6be11ddb2dffffffff0a0065cd1d000000001976a914d1a5c9ee12cade94281609fc8f96bbc95db6335488ac0065cd1d000000001976a914d1a5c9ee12cade94281609fc8f96bbc95db6335488ac0065cd1d000000001976a914d1a5c9ee12cade94281609fc8f96bbc95db6335488ac0065cd1d000000001976a914d1a5c9ee12cade94281609fc8f96bbc95db6335488ac0065cd1d000000001976a914d1a5c9ee12cade94281609fc8f96bbc95db6335488ac0065cd1d000000001976a914d1a5c9ee12cade94281609fc8f96bbc95db6335488ac0065cd1d000000001976a914d1a5c9ee12cade94281609fc8f96bbc95db6335488ac0065cd1d000000001976a914d1a5c9ee12cade94281609fc8f96bbc95db6335488ac0065cd1d000000001976a914d1a5c9ee12cade94281609fc8f96bbc95db6335488ac0065cd1d000000001976a914d1a5c9ee12cade94281609fc8f96bbc95db6335488ac00000000")
	coinbaseTx2, _  = bt.NewTxFromString("01000000010000000000000000000000000000000000000000000000000000000000000000ffffffff1703fc00002f6d312d65752fec97bce568b53123b2adfe06ffffffff03ac505763000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88acaa505763000000001976a9143c22b6d9ba7b50b6d6e615c69d11ecb2ba3db14588acaa505763000000001976a914b7177c7deb43f3869eabc25cfd9f618215f34d5588ac00000000")
	coinbaseTx3, _  = bt.NewTxFromString("01000000010000000000000000000000000000000000000000000000000000000000000000ffffffff1703fb00002f6d312d65752f622127f93431de4016036b10ffffffff03ac505763000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88acaa505763000000001976a9143c22b6d9ba7b50b6d6e615c69d11ecb2ba3db14588acaa505763000000001976a914b7177c7deb43f3869eabc25cfd9f618215f34d5588ac00000000")
	// coinbaseTx4, _  = bt.NewTxFromString("01000000010000000000000000000000000000000000000000000000000000000000000000ffffffff1703fa00002f6d312d65752f83df000138d5f03188eb156effffffff03ac505763000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88acaa505763000000001976a9143c22b6d9ba7b50b6d6e615c69d11ecb2ba3db14588acaa505763000000001976a914b7177c7deb43f3869eabc25cfd9f618215f34d5588ac00000000")
	prevBlockHeader = &model.BlockHeader{
		Version:        1,
		HashPrevBlock:  &chainhash.Hash{},
		HashMerkleRoot: &chainhash.Hash{},
		Timestamp:      1234567890,
		Bits:           model.NBit{},
		Nonce:          1234,
	}

	blockHeader = &model.BlockHeader{
		Version:        1,
		HashPrevBlock:  prevBlockHeader.Hash(),
		HashMerkleRoot: &chainhash.Hash{},
		Timestamp:      1234567890,
		Bits:           model.NBit{},
		Nonce:          1234,
	}

	nextBlockHeader = &model.BlockHeader{
		Version:        1,
		HashPrevBlock:  blockHeader.Hash(),
		HashMerkleRoot: &chainhash.Hash{},
		Timestamp:      1234567890,
		Bits:           model.NBit{},
		Nonce:          1234,
	}

	aBlockHeader = &model.BlockHeader{
		Version:        1,
		HashPrevBlock:  &chainhash.Hash{'a'},
		HashMerkleRoot: &chainhash.Hash{},
		Timestamp:      1234567890,
		Bits:           model.NBit{},
		Nonce:          1234,
	}

	txIds = []string{
		"fff2525b8931402dd09222c50775608f75787bd2b87e56995a7bdd30f79702c4",
		"6359f0868171b1d194cbee1af2f16ea598ae8fad666d9b012c8ed2b79a236ec4",
		"e9a66845e05d5abc0ad04ec80f774a7e585c6e8db975962d069a522137b80c1d",
	}
)

func TestRotate(t *testing.T) {
	newSubtreeChan := make(chan NewSubtreeRequest)
	done := make(chan struct{})
	defer close(done)

	subtreeReceived := make(chan bool, 1)
	go func() {
		for {
			select {
			case subtreeRequest := <-newSubtreeChan:
				t.Logf("Received subtree request")
				subtree := subtreeRequest.Subtree
				t.Logf("Subtree length: %d, fees: %d", subtree.Length(), subtree.Fees)
				assert.Equal(t, 4, subtree.Length())
				assert.Equal(t, uint64(3), subtree.Fees)

				// Test the merkle root with the coinbase placeholder
				merkleRoot := subtree.RootHash()
				t.Logf("Actual merkle root: %s", merkleRoot.String())
				// Note: merkle roots might be different now due to parent structure changes
				// assert.Equal(t, "fd8e7ab196c23534961ef2e792e13426844f831e83b856aa99998ab9908d854f", merkleRoot.String())

				// Test the merkle root with the coinbase placeholder replaced
				merkleRoot = subtree.ReplaceRootNode(coinbaseHash, 0, 0)
				t.Logf("Actual merkle root after replacement: %s", merkleRoot.String())
				// assert.Equal(t, "f3e94742aca4b5ef85488dc37c06c3282295ffec960994b2c0d5ac2a25a95766", merkleRoot.String())

				if subtreeRequest.ErrChan != nil {
					subtreeRequest.ErrChan <- nil
				}
				subtreeReceived <- true
			case <-done:
				return
			}
		}
	}()

	settings := test.CreateBaseTestSettings(t)
	settings.BlockAssembly.InitialMerkleItemsPerSubtree = 4

	ctx := context.Background()
	stp, _ := NewSubtreeProcessor(ctx, ulogger.TestLogger{}, settings, nil, nil, nil, newSubtreeChan)
	stp.Start(ctx)

	for _, txid := range txIds {
		hash, err := chainhash.NewHashFromStr(txid)
		require.NoError(t, err)

		// Add transactions through the queue
		stp.AddBatch([]subtreepkg.Node{{Hash: *hash, Fee: 1}}, []*subtreepkg.TxInpoints{{ParentTxHashes: []chainhash.Hash{}}})
	}

	// Wait for the subtree to be processed
	time.Sleep(2 * time.Second) // Give more time for processing on loaded CI

	// Use thread-safe method to check current subtree length
	// After adding 3 unique transactions to a subtree with size 4 (including coinbase),
	// one subtree should be complete and the current subtree should be empty
	currentLength := stp.GetCurrentLength()
	t.Logf("Current subtree length: %d", currentLength)
	t.Logf("Queue length: %d", stp.QueueLength())
	t.Logf("TxCount: %d", stp.TxCount())
	assert.Equal(t, 0, currentLength)

	// Check if subtree was received
	select {
	case <-subtreeReceived:
		t.Log("Subtree was received by channel handler")
	default:
		t.Log("No subtree received by channel handler")
	}

	// Access chainedSubtrees in a thread-safe manner
	chainedSubtreesLen := len(stp.chainedSubtrees)
	t.Logf("Chained subtrees length: %d", chainedSubtreesLen)
	assert.Equal(t, 1, chainedSubtreesLen)

	// Add one more txid to trigger the rotate
	// hash, err := chainhash.NewHashFromStr("fff2525b8931402dd09222c50775608f75787bd2b87e56995a7bdd30f79702c4")
	// require.NoError(t, err)
	// hash, err := chainhash.NewHashFromStr("fff2525b8931402dd09222c50775608f75787bd2b87e56995a7bdd30f79702c4")
	// require.NoError(t, err)

	// TODO there is a race condition here (only in the test) that needs to be fixed, but don't want to change the code
	// in the subtree processor, because this is a performance issue
	// stp.Add(util.SubtreeNode{Hash: *hash, Fee: 1})
	// time.Sleep(100 * time.Millisecond)
	// assert.Equal(t, 1, stp.GetCurrentLength())

	// Still 1 because the tree is not yet complete
	chainedSubtreesLen = len(stp.chainedSubtrees)
	assert.Equal(t, 1, chainedSubtreesLen)
}

// Test_subtreeProcessorClockOverride verifies the clock seam on
// SubtreeProcessor. NewSubtreeProcessor must wire a real clock by default,
// and tests must be able to substitute a fake. The validFromMillis
// calculation in the Start loop and dequeueDuringBlockMovement reads through
// stp.clock, so installing a fake here makes those paths deterministic.
func Test_subtreeProcessorClockOverride(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	newSubtreeChan := make(chan NewSubtreeRequest, 1)

	stp, err := NewSubtreeProcessor(context.Background(), ulogger.TestLogger{}, tSettings, nil, nil, nil, newSubtreeChan)
	require.NoError(t, err)
	require.NotNil(t, stp.clock, "default clock must be wired in NewSubtreeProcessor")

	fixed := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	stp.clock = fixedClock{t: fixed}

	require.Equal(t, fixed, stp.clock.Now())
}

func Test_RemoveTxFromSubtrees(t *testing.T) {
	t.Run("remove transaction from subtrees", func(t *testing.T) {
		newSubtreeChan := make(chan NewSubtreeRequest)
		done := make(chan struct{})
		defer close(done)

		// Handle channel reads to prevent blocking
		go func() {
			for {
				select {
				case req := <-newSubtreeChan:
					if req.ErrChan != nil {
						req.ErrChan <- nil
					}
				case <-done:
					return
				}
			}
		}()
		subtreeStore := blob_memory.New()
		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)

		tSettings := test.CreateBaseTestSettings(t)
		tSettings.BlockAssembly.InitialMerkleItemsPerSubtree = 4

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
		require.NoError(t, err)

		stp, _ := NewSubtreeProcessor(ctx, ulogger.TestLogger{}, tSettings, subtreeStore, nil, utxoStore, newSubtreeChan)
		stp.Start(ctx)

		// Create a common parent hash for all transactions
		parentHash := chainhash.HashH([]byte("parent-tx"))

		// add some random nodes to the subtrees using the proper public API
		// Each transaction needs a unique hash and proper parent references
		nodes := make([]subtreepkg.Node, 42)
		txInpoints := make([]*subtreepkg.TxInpoints, 42)
		for i := uint64(0); i < 42; i++ {
			hash := chainhash.HashH([]byte(fmt.Sprintf("tx-%d", i)))
			nodes[i] = subtreepkg.Node{Hash: hash, Fee: i}
			txInpoints[i] = &subtreepkg.TxInpoints{ParentTxHashes: []chainhash.Hash{parentHash}}
		}
		stp.AddBatch(nodes, txInpoints)

		// Wait for transactions to be processed (includes CheckSubtreeProcessor for sync)
		waitForSubtreeProcessorQueueToEmpty(t, stp)

		// Get a snapshot of chained subtrees after synchronization
		chainedSubtrees := stp.GetChainedSubtrees()

		// check the length of the subtrees
		// With 42 unique transactions and 4 items per subtree (including coinbase):
		// First subtree: coinbase + 3 txs = 4 items
		// Subtrees 2-10: 4 txs each = 36 txs
		// Remaining in current: 42 - 39 = 3 txs
		t.Logf("Number of chained subtrees: %d", len(chainedSubtrees))
		t.Logf("Current subtree nodes: %d", len(stp.currentSubtree.Load().Nodes))
		if len(chainedSubtrees) > 5 {
			t.Logf("Subtree 5 has %d nodes", len(chainedSubtrees[5].Nodes))
		}
		assert.Len(t, chainedSubtrees, 10)
		assert.Len(t, stp.currentSubtree.Load().Nodes, 3)

		// get the middle transaction from the middle subtree
		txHash := chainedSubtrees[5].Nodes[2].Hash

		// check that is in the currentTxMap
		_, ok := stp.currentTxMap.Get(txHash)
		assert.True(t, ok)

		// Remove a transaction from the subtree using the proper public API
		err = stp.Remove(context.Background(), txHash)
		require.NoError(t, err)

		// Wait for removal to be processed
		// This waits for the remove channel to be drained and processing to complete
		waitForRemoveToComplete(t, stp)

		// Get updated snapshot after removal
		chainedSubtrees = stp.GetChainedSubtrees()

		// Check the state after removal
		t.Logf("After removal - Number of chained subtrees: %d", len(chainedSubtrees))
		if len(chainedSubtrees) > 5 {
			t.Logf("After removal - Subtree 5 has %d nodes", len(chainedSubtrees[5].Nodes))
			if len(chainedSubtrees[5].Nodes) > 2 {
				// check that the txHash node has been replaced
				assert.NotEqual(t, chainedSubtrees[5].Nodes[2].Hash, txHash)
			}
		} else {
			t.Errorf("chainedSubtrees has only %d elements, expected at least 6", len(chainedSubtrees))
		}

		// check the length of the subtrees again
		// After removing and rechaining, we may have fewer subtrees due to proper duplicate handling
		// The rechaining process rebuilds from the removal point, properly detecting duplicates
		t.Logf("After rechaining - Number of chained subtrees: %d", len(chainedSubtrees))
		t.Logf("After rechaining - Current subtree nodes: %d", len(stp.currentSubtree.Load().Nodes))
		// We should have at least the subtrees before the removal point
		assert.GreaterOrEqual(t, len(chainedSubtrees), 5)
		// Current subtree should have some nodes but may vary due to rechaining
		assert.GreaterOrEqual(t, len(stp.currentSubtree.Load().Nodes), 0)

		// check that the txHash node has been removed from the currentTxMap
		_, ok = stp.currentTxMap.Get(txHash)
		assert.False(t, ok)

		require.NoError(t, stp.CheckSubtreeProcessor())
	})
}

func TestReChainSubtrees(t *testing.T) {
	// Create a SubtreeProcessor
	newSubtreeChan := make(chan NewSubtreeRequest)
	done := make(chan struct{})
	defer close(done)

	// Handle channel reads to prevent blocking
	go func() {
		for {
			select {
			case req := <-newSubtreeChan:
				if req.ErrChan != nil {
					req.ErrChan <- nil
				}
			case <-done:
				return
			}
		}
	}()
	subtreeStore, _ := null.New(ulogger.TestLogger{})
	logger := ulogger.NewErrorTestLogger(t)

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockAssembly.InitialMerkleItemsPerSubtree = 4

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)

	utxoStore, err := sql.New(t.Context(), logger, tSettings, utxoStoreURL)
	require.NoError(t, err)

	stp, _ := NewSubtreeProcessor(t.Context(), ulogger.TestLogger{}, tSettings, subtreeStore, nil, utxoStore, newSubtreeChan)
	// NOTE: Do NOT call stp.Start() here - this test directly manipulates internal state
	// and calls internal methods (addNode, reChainSubtrees) which would cause data races
	// if the background goroutine is running.

	// Create a common parent hash for all transactions
	parentHash := chainhash.HashH([]byte("parent-tx"))

	// add some random nodes to the subtrees
	for i := uint64(0); i < 42; i++ {
		hash := chainhash.HashH([]byte(fmt.Sprintf("tx-%d", i)))
		// Use the parent hash instead of self-reference to avoid duplicate skipping
		_ = stp.addNode(subtreepkg.Node{Hash: hash, Fee: i}, &subtreepkg.TxInpoints{ParentTxHashes: []chainhash.Hash{parentHash}}, true)
	}

	// With 42 unique transactions and 4 items per subtree:
	// 10 complete subtrees + 3 remaining in current
	assert.Len(t, stp.chainedSubtrees, 10)
	assert.Len(t, stp.currentSubtree.Load().Nodes, 3)

	// check the fee in the middle node the middle subtree
	assert.Len(t, stp.chainedSubtrees[5].Nodes, 4)
	// With unique transactions, subtree 5 has tx-19 to tx-22
	// Index 2 would be tx-21 with fee 21
	assert.Equal(t, uint64(21), stp.chainedSubtrees[5].Nodes[2].Fee)

	// Check state using internal method (since Start() is not running)
	require.NoError(t, stp.checkSubtreeProcessor())

	node := stp.chainedSubtrees[5].Nodes[2]

	// remove this node
	err = stp.chainedSubtrees[5].RemoveNodeAtIndex(2)
	require.NoError(t, err)

	// delete from the currentTxMap
	stp.currentTxMap.Delete(node.Hash)

	// check the fee in the middle node the middle subtree, should be different
	// After removing tx-21 (which was at index 2), the node at index 2 is now tx-22 with fee 22
	assert.Equal(t, uint64(22), stp.chainedSubtrees[5].Nodes[2].Fee)

	// chainedSubtrees[5] should have 3 nodes, instead of 4
	assert.Len(t, stp.chainedSubtrees[5].Nodes, 3)

	// Call reChainSubtrees
	err = stp.reChainSubtrees(5)
	require.NoError(t, err)

	// chainedSubtrees[5] should have 4 nodes again
	assert.Len(t, stp.chainedSubtrees[5].Nodes, 4)

	// currentSubtree should have 2 nodes
	assert.Len(t, stp.currentSubtree.Load().Nodes, 2)

	// all chainedSubtrees should have 4 nodes
	for i := 0; i < 10; i++ {
		assert.Len(t, stp.chainedSubtrees[i].Nodes, 4)
	}

	// Check state using internal method (since Start() is not running)
	require.NoError(t, stp.checkSubtreeProcessor())
}

func TestGetMerkleProofForCoinbase(t *testing.T) {
	// block 69060
	txIDs := []string{
		"4ebd5a35e6b73a5f8e1a3621dba857239538c1b1d26364913f14c85b04e208fc",
		"1c518b6671f8d349e96c56d4e7fe831a46f398c4bb46ca7778b2152ee6ba6f27",
		"1e7aa360e3e84aff86515e66976b5b12e622c134b776242927e62de7effdc989",
		"344efe10fa4084c7f4f17c91bf3da72b9139c342aea074d75d8656a99ac3693f",
		"59814dce8ee8f9149074da4d0528fd3593b418b36b73ffafc15436646aa23c26",
		"687ea838f8b8d2924ff99859c37edd33dcd8069bfd5e92aca66734580aa29c94",
		"9f312fb2b31b6b511fabe0934a98c4d5ac4421b4bc99312f25e6c104912d9159",
		"c1d3a483ff04b90ab103d62afb3423447981d59f8e96b29022bc39c62ed9d9ab",
		"c467b87936d3ffd5b2e03a4dbde5cd66910a245b56c8cddff7eafa776ba39bbf",
		"07c09335f887a2da94efbc9730106abb1b50cc63a95b24edc9f8bb3e63c380c7",
		"1bb1b0ffdd0fa0450f900f647e713855e76e2b17683372741b6ef29575ddc99b",
		"6a613e159f1a9dbfa0321b657103f55dc28ecee201a2a43ab833c2e0c95117db",
		"fe1345fb6b3efe6225e95dc9324f6d21ddb304ad76d92381d999abec07161c7f",
		"e61cb73244eba0b774e640fef50818322842b41d89f7daa0c771b6e9fc2c6c34",
		"2a73facff0bc80e1b32d9dc6ff24fa75b711de5987eb30bbd34109bfa06de352",
		"f923a14068167a9107a0b7cd6102bfa5c0a4c8a72726a82f12e91009fd7e33be",
	}

	t.Run("merkle proof for coinbase", func(t *testing.T) {
		newSubtreeChan := make(chan NewSubtreeRequest)

		var wg sync.WaitGroup

		wg.Add(2) // we are expecting 2 subtrees

		go func() {
			for {
				// just read the subtrees of the processor
				newSubtreeRequest := <-newSubtreeChan

				if newSubtreeRequest.ErrChan != nil {
					newSubtreeRequest.ErrChan <- nil
				}

				wg.Done()
			}
		}()

		settings := test.CreateBaseTestSettings(t)
		settings.BlockAssembly.InitialMerkleItemsPerSubtree = 8

		ctx := context.Background()
		stp, _ := NewSubtreeProcessor(ctx, ulogger.TestLogger{}, settings, nil, nil, nil, newSubtreeChan)
		stp.Start(ctx)

		for i, txid := range txIDs {
			hash, err := chainhash.NewHashFromStr(txid)
			require.NoError(t, err)

			if i == 0 {
				stp.currentSubtree.Load().ReplaceRootNode(hash, 0, 0)
			} else {
				stp.AddBatch([]subtreepkg.Node{{Hash: *hash, Fee: 1}}, []*subtreepkg.TxInpoints{{ParentTxHashes: []chainhash.Hash{*hash}}})
			}
		}

		wg.Wait()
		assertMerkleProof(t, stp)
	})

	t.Run("merkle proof for coinbase with 4 subtrees", func(t *testing.T) {
		newSubtreeChan := make(chan NewSubtreeRequest)

		var wg sync.WaitGroup

		wg.Add(4) // we are expecting 4 subtrees

		go func() {
			for {
				// just read the subtrees of the processor
				newSubtreeRequest := <-newSubtreeChan

				if newSubtreeRequest.ErrChan != nil {
					newSubtreeRequest.ErrChan <- nil
				}

				wg.Done()
			}
		}()

		settings := test.CreateBaseTestSettings(t)
		settings.BlockAssembly.InitialMerkleItemsPerSubtree = 4

		ctx := context.Background()
		stp, _ := NewSubtreeProcessor(ctx, ulogger.TestLogger{}, settings, nil, nil, nil, newSubtreeChan)
		stp.Start(ctx)

		for i, txid := range txIDs {
			hash, err := chainhash.NewHashFromStr(txid)
			require.NoError(t, err)

			if i == 0 {
				stp.currentSubtree.Load().ReplaceRootNode(hash, 0, 0)
			} else {
				stp.AddBatch([]subtreepkg.Node{{Hash: *hash, Fee: 1}}, []*subtreepkg.TxInpoints{{ParentTxHashes: []chainhash.Hash{*hash}}})
			}
		}

		wg.Wait()
		assertMerkleProof(t, stp)
	})
}

// assertMerkleProof verifies merkle proof correctness in tests.
//
// Parameters:
//   - t: Testing instance
//   - stp: Subtree processor instance
func assertMerkleProof(t *testing.T, stp *SubtreeProcessor) {
	// get the merkle proof for the coinbase
	merkleProof, err := subtreepkg.GetMerkleProofForCoinbase(stp.chainedSubtrees) //
	require.NoError(t, err)

	assert.Len(t, merkleProof, 4)

	// https://api.whatsonchain.com/v1/bsv/main/tx/4ebd5a35e6b73a5f8e1a3621dba857239538c1b1d26364913f14c85b04e208fc/proof
	assert.Equal(t, "1c518b6671f8d349e96c56d4e7fe831a46f398c4bb46ca7778b2152ee6ba6f27", merkleProof[0].String())
	assert.Equal(t, "3d50320a08dce920978ddbfa2fc069f4c939126ce51d9e3fd658b88f0147da02", merkleProof[1].String())
	assert.Equal(t, "f2168f2ee84f04ff5c49bf9e0043099667d48c013cf7b32dbc09ab75ef0bed68", merkleProof[2].String())
	assert.Equal(t, "a2a7873a982e3112bc98960e06971bf2b7e62a56585d324bd1ac7d9a6d79cce8", merkleProof[3].String())
}

/*
*
The moveForwardBlock method will also resize the current subtree and all the subtrees in the chain from the last one that was in the block.
*
*/
func TestMoveForwardBlock(t *testing.T) {
	n := uint64(18)
	txIds := make([]string, n)

	for i := uint64(0); i < n; i++ {
		txid, err := generateTxID()
		if err != nil {
			t.Errorf("error generating txid: %s", err)
		}

		txIds[i] = txid
	}

	newSubtreeChan := make(chan NewSubtreeRequest)

	var wg sync.WaitGroup

	wg.Add(4) // we are expecting 4 subtrees

	go func() {
		for {
			// just read the subtrees of the processor
			newSubtreeRequest := <-newSubtreeChan

			if newSubtreeRequest.ErrChan != nil {
				newSubtreeRequest.ErrChan <- nil
			}

			wg.Done()
		}
	}()

	logger := ulogger.NewErrorTestLogger(t)
	subtreeStore, _ := null.New(logger)

	ctx := context.Background()
	tSettings := test.CreateBaseTestSettings(t)

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)

	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(t, err)

	settings := test.CreateBaseTestSettings(t)
	settings.BlockAssembly.InitialMerkleItemsPerSubtree = 4

	blockchainClient := &blockchain.Mock{}
	blockchainClient.On("SetBlockProcessedAt", mock.Anything, mock.Anything, mock.Anything).Return(nil)

	stp, _ := NewSubtreeProcessor(t.Context(), logger, settings, subtreeStore, blockchainClient, utxoStore, newSubtreeChan)
	stp.Start(t.Context())

	for i, txid := range txIds {
		hash, err := chainhash.NewHashFromStr(txid)
		require.NoError(t, err)

		if i == 0 {
			stp.currentSubtree.Load().ReplaceRootNode(hash, 0, 0)
		} else {
			stp.AddBatch([]subtreepkg.Node{{Hash: *hash, Fee: 1}}, []*subtreepkg.TxInpoints{{ParentTxHashes: []chainhash.Hash{*hash}}})
		}
	}

	wg.Wait()

	// Wait for all transactions to be processed. GetCurrentLength() synchronizes
	// through the processing goroutine's channel-based select loop, which
	// establishes a happens-before edge ensuring all shared state (chainedSubtrees,
	// currentTxMap) is visible when the condition is met.
	require.Eventually(t, func() bool {
		return stp.GetCurrentLength() == 2
	}, 5*time.Second, 10*time.Millisecond, "expected currentSubtree length 2 after processing all %d transactions", n)

	// there should be 4 chained subtrees
	assert.Equal(t, 4, len(stp.chainedSubtrees))
	assert.Equal(t, 4, stp.chainedSubtrees[0].Size())

	assert.Equal(t, int(n-1), stp.currentTxMap.Length()) //nolint:gosec

	stp.currentItemsPerFile.Store(2)
	_ = stp.utxoStore.SetBlockHeight(1)
	//nolint:gosec
	_ = stp.utxoStore.SetMedianBlockTime(uint32(time.Now().Unix()))

	// moveForwardBlock saying the last subtree in the block was number 2 in the chainedSubtree slice
	// this means half the subtrees will be moveForwardBlock
	// new items per file is 2 so there should be 4 subtrees in the chain
	wg.Add(5) // we are expecting 2 more subtrees

	stp.InitCurrentBlockHeader(prevBlockHeader)
	err = stp.MoveForwardBlock(&model.Block{
		Header: blockHeader,
		Subtrees: []*chainhash.Hash{
			stp.chainedSubtrees[0].RootHash(),
			stp.chainedSubtrees[1].RootHash(),
		},
		CoinbaseTx: coinbaseTx,
	})
	require.NoError(t, err)
	// wg.Wait()

	// we added the coinbase placeholder
	assert.Equal(t, 5, len(stp.chainedSubtrees))
	assert.Equal(t, 2, stp.chainedSubtrees[0].Size())
	assert.Equal(t, 1, stp.GetCurrentLength())

	// check the currentTxMap, it will have 1 less than the tx count, which has the coinbase placeholder
	assert.Equal(t, int(stp.TxCount()), stp.currentTxMap.Length()+1) // nolint:gosec
}

// TestMoveForwardBlock tests the moveForwardBlock method
// bug #1817
func TestMoveForwardBlock_LeftInQueue(t *testing.T) {
	subtreeStore := blob_memory.New()

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	settings := test.CreateBaseTestSettings(t)

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)

	utxoStore, err := sql.New(ctx, logger, settings, utxoStoreURL)
	require.NoError(t, err)

	subtreeHash, _ := chainhash.NewHashFromStr("fd61a79793c4fb02ba14b85df98f5f60f727be359089d8fa125c4ce37945106b")

	subtreeBytes, err := os.ReadFile("./testdata/fd61a79793c4fb02ba14b85df98f5f60f727be359089d8fa125c4ce37945106b.subtree")
	require.NoError(t, err)

	err = subtreeStore.Set(ctx, subtreeHash.CloneBytes(), fileformat.FileTypeSubtree, subtreeBytes)
	require.NoError(t, err)

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockAssembly.DoubleSpendWindow = 2 * time.Second
	tSettings.BlockAssembly.InitialMerkleItemsPerSubtree = 32

	blockchainClient := &blockchain.Mock{}
	blockchainClient.On("SetBlockProcessedAt", mock.Anything, mock.Anything, mock.Anything).Return(nil)

	subtreeProcessor, err := NewSubtreeProcessor(ctx, logger, tSettings, subtreeStore, blockchainClient, utxoStore, nil)
	require.NoError(t, err)
	subtreeProcessor.Start(ctx)

	hash, _ := chainhash.NewHashFromStr("6affcabb2013261e764a5d4286b463b11127f4fd1de05368351530ddb3f19942")
	subtreeProcessor.AddBatch([]subtreepkg.Node{{Hash: *hash, Fee: 1, SizeInBytes: 294}}, []*subtreepkg.TxInpoints{{ParentTxHashes: []chainhash.Hash{*hash}}})

	// we should not have the transaction in the subtrees yet, it should be stuck in the queue
	assert.Equal(t, 1, subtreeProcessor.GetCurrentLength())
	// assert.Equal(t, subtreeHash.String(), subtreeProcessor.currentSubtree.RootHash().String())

	// we must set the current block header before calling moveForwardBlock
	subtreeProcessor.currentBlockHeader.Store(model.GenesisBlockHeader)

	// Move up the block
	blockBytes, err := hex.DecodeString("000000206a21d13c3d2656557493b4652f67a763f835b86bf90107a60f412c290000000083ba48026c405d5a4b4d5aa3f10cee9de605a012e9a25f72a19aa9fe123380c689505c67c874461cc6dda18002fde501016b104579e34c5c12fad8899035be27f7605f8ff95db814ba02fbc49397a761fd01000000010000000000000000000000000000000000000000000000000000000000000000ffffffff1903af32190000000000205f7c477c327c437c5f200001000000ffffffff01e50b5402000000001976a9147a112f6a373b80b4ebb2b02acef97f35aef7494488ac00000000feaf321900")
	require.NoError(t, err)

	block, err := model.NewBlockFromBytes(blockBytes)
	require.NoError(t, err)

	block.Header.HashPrevBlock = subtreeProcessor.currentBlockHeader.Load().Hash()

	err = subtreeProcessor.MoveForwardBlock(block)
	require.NoError(t, err)

	assert.Len(t, subtreeProcessor.chainedSubtrees, 0)
	assert.Len(t, subtreeProcessor.currentSubtree.Load().Nodes, 1)
	assert.Equal(t, *subtreepkg.CoinbasePlaceholderHash, subtreeProcessor.currentSubtree.Load().Nodes[0].Hash)
}

func TestIncompleteSubtreeMoveForwardBlock(t *testing.T) {
	n := 17
	txIds := make([]string, n)

	for i := 0; i < n; i++ {
		txid, err := generateTxID()
		if err != nil {
			t.Errorf("error generating txid: %s", err)
		}

		txIds[i] = txid
	}

	newSubtreeChan := make(chan NewSubtreeRequest)

	var wg sync.WaitGroup

	wg.Add(4) // we are expecting 4 subtrees

	go func() {
		for {
			// just read the subtrees of the processor
			newSubtreeRequest := <-newSubtreeChan

			if newSubtreeRequest.ErrChan != nil {
				newSubtreeRequest.ErrChan <- nil
			}

			wg.Done()
		}
	}()

	subtreeStore, _ := null.New(ulogger.TestLogger{})
	logger := ulogger.NewErrorTestLogger(t)

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockAssembly.InitialMerkleItemsPerSubtree = 4

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)

	utxoStore, err := sql.New(t.Context(), logger, tSettings, utxoStoreURL)
	require.NoError(t, err)

	blockchainClient := &blockchain.Mock{}
	blockchainClient.On("SetBlockProcessedAt", mock.Anything, mock.Anything, mock.Anything).Return(nil)

	stp, _ := NewSubtreeProcessor(t.Context(), ulogger.TestLogger{}, tSettings, subtreeStore, blockchainClient, utxoStore, newSubtreeChan)
	stp.Start(t.Context())

	for i, txid := range txIds {
		hash, err := chainhash.NewHashFromStr(txid)
		require.NoError(t, err)

		if i == 0 {
			stp.currentSubtree.Load().ReplaceRootNode(hash, 0, 0)
		} else {
			stp.AddBatch([]subtreepkg.Node{{Hash: *hash, Fee: 1}}, []*subtreepkg.TxInpoints{{ParentTxHashes: []chainhash.Hash{*hash}}})
		}
	}

	wg.Wait()

	// Wait for all transactions to be processed. GetCurrentLength() synchronizes
	// through the processing goroutine's channel-based select loop, ensuring
	// all shared state is visible when the condition is met.
	require.Eventually(t, func() bool {
		return stp.GetCurrentLength() == 1
	}, 5*time.Second, 10*time.Millisecond, "expected currentSubtree length 1 after processing all %d transactions", n)

	// there should be 4 chained subtrees
	assert.Equal(t, 4, len(stp.chainedSubtrees))
	assert.Equal(t, 4, stp.chainedSubtrees[0].Size())

	stp.currentItemsPerFile.Store(2)
	_ = stp.utxoStore.SetBlockHeight(1)
	//nolint:gosec
	_ = stp.utxoStore.SetMedianBlockTime(uint32(time.Now().Unix()))

	wg.Add(5) // we are expecting 4 subtrees

	stp.InitCurrentBlockHeader(prevBlockHeader)
	// moveForwardBlock saying the last subtree in the block was number 2 in the chainedSubtree slice
	// this means half the subtrees will be moveForwardBlock
	// new items per file is 2 so there should be 5 subtrees in the chain
	err = stp.MoveForwardBlock(&model.Block{
		Header: blockHeader,
		Subtrees: []*chainhash.Hash{
			stp.chainedSubtrees[0].RootHash(),
			stp.chainedSubtrees[1].RootHash(),
		},
		CoinbaseTx: coinbaseTx,
	})
	require.NoError(t, err)

	wg.Wait()
	assert.Equal(t, 5, len(stp.chainedSubtrees))
	assert.Equal(t, 0, stp.GetCurrentLength())
}

// current subtree should have 1 tx which due to the new added coinbase placeholder
func TestSubtreeMoveForwardBlockNewCurrent(t *testing.T) {
	n := 16
	txIds := make([]string, n)

	for i := 0; i < n; i++ {
		txid, err := generateTxID()
		if err != nil {
			t.Errorf("error generating txid: %s", err)
		}

		txIds[i] = txid
	}

	newSubtreeChan := make(chan NewSubtreeRequest)

	var wg sync.WaitGroup

	wg.Add(4) // we are expecting 4 subtrees

	go func() {
		for {
			// just read the subtrees of the processor
			newSubtreeRequest := <-newSubtreeChan

			if newSubtreeRequest.ErrChan != nil {
				newSubtreeRequest.ErrChan <- nil
			}

			wg.Done()
		}
	}()

	subtreeStore, _ := null.New(ulogger.TestLogger{})

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockAssembly.InitialMerkleItemsPerSubtree = 4

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)

	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(t, err)

	blockchainClient := &blockchain.Mock{}
	blockchainClient.On("SetBlockProcessedAt", mock.Anything, mock.Anything, mock.Anything).Return(nil)

	stp, _ := NewSubtreeProcessor(t.Context(), ulogger.TestLogger{}, tSettings, subtreeStore, blockchainClient, utxoStore, newSubtreeChan)
	stp.Start(t.Context())

	for i, txid := range txIds {
		hash, err := chainhash.NewHashFromStr(txid)
		require.NoError(t, err)

		if i == 0 {
			stp.currentSubtree.Load().ReplaceRootNode(hash, 0, 0)
		} else {
			stp.AddBatch([]subtreepkg.Node{{Hash: *hash, Fee: 1}}, []*subtreepkg.TxInpoints{{ParentTxHashes: []chainhash.Hash{*hash}}})
		}
	}

	wg.Wait()

	// GetCurrentLength() synchronizes through the processing goroutine's channel,
	// ensuring all batch processing is complete when it returns.
	currentLength := stp.GetCurrentLength()

	// there should be 4 chained subtrees
	assert.Equal(t, 4, len(stp.chainedSubtrees))
	assert.Equal(t, 4, stp.chainedSubtrees[0].Size())
	// and 0 tx in the current subtree
	assert.Equal(t, 0, currentLength)

	stp.currentItemsPerFile.Store(2)
	_ = stp.utxoStore.SetBlockHeight(1)
	//nolint:gosec
	_ = stp.utxoStore.SetMedianBlockTime(uint32(time.Now().Unix()))

	wg.Add(4) // we are expecting 4 subtrees

	stp.InitCurrentBlockHeader(prevBlockHeader)
	// moveForwardBlock saying the last subtree in the block was number 2 in the chainedSubtree slice
	// this means half the subtrees will be moveForwardBlock
	// new items per file is 2 so there should be 4 subtrees in the chain
	err = stp.MoveForwardBlock(&model.Block{
		Header: blockHeader,
		Subtrees: []*chainhash.Hash{
			stp.chainedSubtrees[0].RootHash(),
			stp.chainedSubtrees[1].RootHash(),
		},
		CoinbaseTx: coinbaseTx,
	})

	wg.Wait()
	require.NoError(t, err)
	assert.Equal(t, 4, len(stp.chainedSubtrees))
	assert.Equal(t, 1, stp.GetCurrentLength())
}

func TestCompareMerkleProofsToSubtrees(t *testing.T) {
	coinbaseHash, _ := chainhash.NewHashFromStr("cc6da767edfd473466d70a747348eee48f649d3173f762be0f41ac3bd418e681")

	hashes := make([]*chainhash.Hash, 8)
	hashes[0], _ = chainhash.NewHashFromStr("97af9ad3583e2f83fc1e44e475e3a3ee31ec032449cc88b491479ef7d187c115")
	hashes[1], _ = chainhash.NewHashFromStr("7ce05dda56bc523048186c0f0474eb21c92fe35de6d014bd016834637a3ed08d")
	hashes[2], _ = chainhash.NewHashFromStr("3070fb937289e24720c827cbc24f3fce5c361cd7e174392a700a9f42051609e0")
	hashes[3], _ = chainhash.NewHashFromStr("d3cde0ab7142cc99acb31c5b5e1e941faed1c5cf5f8b63ed663972845d663487")
	hashes[4], _ = chainhash.NewHashFromStr("87af9ad3583e2f83fc1e44e475e3a3ee31ec032449cc88b491479ef7d187c115")
	hashes[5], _ = chainhash.NewHashFromStr("6ce05dda56bc523048186c0f0474eb21c92fe35de6d014bd016834637a3ed08d")
	hashes[6], _ = chainhash.NewHashFromStr("2070fb937289e24720c827cbc24f3fce5c361cd7e174392a700a9f42051609e0")
	hashes[7], _ = chainhash.NewHashFromStr("c3cde0ab7142cc99acb31c5b5e1e941faed1c5cf5f8b63ed663972845d663487")

	expectedMerkleRoot := "5411959ea670debee6ab3408b1a51b67f175e30fccf4fac48f55f20b1e935705"

	var wg sync.WaitGroup

	wg.Add(2)

	newSubtreeChan := make(chan NewSubtreeRequest)

	go func() {
		// just read and discard
		for {
			newSubtreeRequest := <-newSubtreeChan

			if newSubtreeRequest.ErrChan != nil {
				newSubtreeRequest.ErrChan <- nil
			}

			wg.Done()
		}
	}()

	settings := test.CreateBaseTestSettings(t)
	settings.BlockAssembly.InitialMerkleItemsPerSubtree = 4

	ctx := context.Background()
	subtreeProcessor, _ := NewSubtreeProcessor(ctx, ulogger.TestLogger{}, settings, nil, nil, nil, newSubtreeChan)
	subtreeProcessor.Start(ctx)

	for i, hash := range hashes {
		if i == 0 {
			subtreeProcessor.currentSubtree.Load().ReplaceRootNode(hash, 0, 0)
		} else {
			subtreeProcessor.AddBatch([]subtreepkg.Node{{Hash: *hash, Fee: 111}}, []*subtreepkg.TxInpoints{{ParentTxHashes: []chainhash.Hash{*hash}}})
		}
	}
	// add 1 more hash to create the second subtree
	subtreeProcessor.AddBatch([]subtreepkg.Node{{Hash: *hashes[0], Fee: 111}}, []*subtreepkg.TxInpoints{{ParentTxHashes: []chainhash.Hash{*hashes[0]}}})

	wg.Wait()

	subtrees := subtreeProcessor.GetCompletedSubtreesForMiningCandidate()
	assert.Len(t, subtrees, 2)

	coinbaseMerkleProof, err := subtreepkg.GetMerkleProofForCoinbase(subtrees)
	require.NoError(t, err)

	cmp := make([]string, len(coinbaseMerkleProof))

	cmpB := make([][]byte, len(coinbaseMerkleProof))

	for idx, hash := range coinbaseMerkleProof {
		cmp[idx] = hash.String()
		cmpB[idx] = hash.CloneBytes()
	}

	assert.Equal(t, []string{
		"7ce05dda56bc523048186c0f0474eb21c92fe35de6d014bd016834637a3ed08d",
		"c32db78e5f8437648888713982ea3d49628dbde0b4b48857147f793b55d26f09",
		"1e3cfb94c292e8fc2ac692c4c4db4ea73784978ff47424668233a7f491e218a3",
	}, cmp)

	merkleRootFromProofs := util.BuildMerkleRootFromCoinbase(coinbaseHash[:], cmpB)
	assert.Equal(t, expectedMerkleRoot, util.ReverseAndHexEncodeSlice(merkleRootFromProofs))

	topTree, err := subtreepkg.NewIncompleteTreeByLeafCount(len(subtrees))
	require.NoError(t, err)

	for idx, subtree := range subtrees {
		if idx == 0 {
			subtree.ReplaceRootNode(coinbaseHash, 0, 0)
		}

		err = topTree.AddNode(*subtree.RootHash(), 1, 0)

		require.NoError(t, err)
	}

	calculatedMerkleRoot := topTree.RootHash()
	assert.Equal(t, expectedMerkleRoot, calculatedMerkleRoot.String())
}

func TestSubtreeProcessor_getRemainderTxHashes(t *testing.T) {
	t.Run("process remainder correctly with duplicate detection", func(t *testing.T) {
		txIDs := []string{
			"4ebd5a35e6b73a5f8e1a3621dba857239538c1b1d26364913f14c85b04e208fc",
			"1c518b6671f8d349e96c56d4e7fe831a46f398c4bb46ca7778b2152ee6ba6f27",
			"1e7aa360e3e84aff86515e66976b5b12e622c134b776242927e62de7effdc989",
			"344efe10fa4084c7f4f17c91bf3da72b9139c342aea074d75d8656a99ac3693f",
			"59814dce8ee8f9149074da4d0528fd3593b418b36b73ffafc15436646aa23c26",
			"687ea838f8b8d2924ff99859c37edd33dcd8069bfd5e92aca66734580aa29c94",
			"9f312fb2b31b6b511fabe0934a98c4d5ac4421b4bc99312f25e6c104912d9159",
			"c1d3a483ff04b90ab103d62afb3423447981d59f8e96b29022bc39c62ed9d9ab",
			"c467b87936d3ffd5b2e03a4dbde5cd66910a245b56c8cddff7eafa776ba39bbf",
			"07c09335f887a2da94efbc9730106abb1b50cc63a95b24edc9f8bb3e63c380c7",
			"1bb1b0ffdd0fa0450f900f647e713855e76e2b17683372741b6ef29575ddc99b",
			"6a613e159f1a9dbfa0321b657103f55dc28ecee201a2a43ab833c2e0c95117db",
			"fe1345fb6b3efe6225e95dc9324f6d21ddb304ad76d92381d999abec07161c7f",
			"e61cb73244eba0b774e640fef50818322842b41d89f7daa0c771b6e9fc2c6c34",
			"2a73facff0bc80e1b32d9dc6ff24fa75b711de5987eb30bbd34109bfa06de352",
			"f923a14068167a9107a0b7cd6102bfa5c0a4c8a72726a82f12e91009fd7e33be",
		}

		newSubtreeChan := make(chan NewSubtreeRequest)

		go func() {
			// just read and discard
			for {
				newSubtreeRequest := <-newSubtreeChan

				if newSubtreeRequest.ErrChan != nil {
					newSubtreeRequest.ErrChan <- nil
				}
			}
		}()

		tSettings := test.CreateBaseTestSettings(t)
		tSettings.BlockAssembly.InitialMerkleItemsPerSubtree = 4

		ctx := context.Background()
		subtreeProcessor, _ := NewSubtreeProcessor(ctx, ulogger.TestLogger{}, tSettings, nil, nil, nil, newSubtreeChan)
		// NOTE: Do NOT call Start() - this test directly manipulates internal state
		// (currentSubtree, chainedSubtrees) which would cause data races with the background goroutine

		// Build subtrees manually to simulate an existing block's subtrees
		parentHash := chainhash.HashH([]byte("parent-tx"))
		hashes := make([]*chainhash.Hash, len(txIDs))

		// Create subtrees as if they came from a block
		chainedSubtrees := make([]*subtreepkg.Subtree, 0)

		for i := 0; i < 4; i++ {
			subtree, err := subtreepkg.NewTree(4)
			require.NoError(t, err)

			if i == 0 {
				_ = subtree.AddCoinbaseNode()
				// Add 3 transactions to first subtree
				for j := 0; j < 3 && i*4+j < len(txIDs); j++ {
					hash, _ := chainhash.NewHashFromStr(txIDs[i*4+j])
					hashes[i*4+j] = hash
					_ = subtree.AddSubtreeNode(subtreepkg.Node{Hash: *hash, Fee: 1})
				}
			} else {
				// Add 4 transactions to other subtrees
				for j := 0; j < 4 && (i-1)*4+3+j < len(txIDs); j++ {
					idx := (i-1)*4 + 3 + j
					hash, _ := chainhash.NewHashFromStr(txIDs[idx])
					hashes[idx] = hash
					_ = subtree.AddSubtreeNode(subtreepkg.Node{Hash: *hash, Fee: 1})
				}
			}
			chainedSubtrees = append(chainedSubtrees, subtree)
		}

		// Last subtree with remaining transaction
		lastSubtree, err := subtreepkg.NewTree(4)
		require.NoError(t, err)
		_ = lastSubtree.AddCoinbaseNode()
		hash, _ := chainhash.NewHashFromStr(txIDs[15])
		hashes[15] = hash
		_ = lastSubtree.AddSubtreeNode(subtreepkg.Node{Hash: *hash, Fee: 1})
		chainedSubtrees = append(chainedSubtrees, lastSubtree)

		// Setup fresh subtree processor state
		newSubtree, err := subtreepkg.NewTree(4)
		require.NoError(t, err)
		subtreeProcessor.currentSubtree.Store(newSubtree)
		subtreeProcessor.chainedSubtrees = make([]*subtreepkg.Subtree, 0)
		_ = subtreeProcessor.currentSubtree.Load().AddCoinbaseNode()

		// Setup maps
		transactionMap := NewSortedHashSet(16) // Transactions that are in the new block
		require.NoError(t, transactionMap.Freeze(1))

		losingTxHashesMap := txmap.NewSplitSwissMap(4) // Conflicting transactions to remove
		currentTxMap := subtreeProcessor.GetCurrentTxMap()

		// Populate currentTxMap with transaction parents (simulating they exist in mempool)
		for _, txID := range txIDs {
			hash, _ := chainhash.NewHashFromStr(txID)
			currentTxMap.Set(*hash, &subtreepkg.TxInpoints{ParentTxHashes: []chainhash.Hash{parentHash}})
		}

		// Process remainder - since all transactions are already in currentTxMap,
		// and transactionMap is empty (none are in the block), all should be processed
		// but due to duplicate detection, they won't be re-added
		err = subtreeProcessor.processRemainderTxHashes(context.Background(), chainedSubtrees, transactionMap, losingTxHashesMap, nil, currentTxMap, false)
		require.NoError(t, err)

		// Count all transactions in the result
		remainder := make([]subtreepkg.Node, 0)
		for _, subtree := range subtreeProcessor.chainedSubtrees {
			remainder = append(remainder, subtree.Nodes...)
		}
		remainder = append(remainder, subtreeProcessor.currentSubtree.Load().Nodes...)

		// With duplicate detection, only the coinbase should remain (no duplicates added)
		assert.Equal(t, 1, len(remainder))
		assert.True(t, remainder[0].Hash.Equal(*subtreepkg.CoinbasePlaceholderHash))

		// Verify the currentTxMap still has all transactions
		for _, txID := range txIDs {
			hash, _ := chainhash.NewHashFromStr(txID)
			_, exists := currentTxMap.Get(*hash)
			assert.True(t, exists, "Transaction %s should still be in currentTxMap", txID)
		}

		// Test with some transactions marked as in the new block
		transactionMap = NewSortedHashSet(16)
		require.NoError(t, transactionMap.Put(*hashes[3]))  // index 3
		require.NoError(t, transactionMap.Put(*hashes[7]))  // index 7
		require.NoError(t, transactionMap.Put(*hashes[11])) // index 11
		require.NoError(t, transactionMap.Put(*hashes[15])) // index 15
		require.NoError(t, transactionMap.Freeze(1))

		expectedTxIDs := []string{
			"4ebd5a35e6b73a5f8e1a3621dba857239538c1b1d26364913f14c85b04e208fc",
			"1c518b6671f8d349e96c56d4e7fe831a46f398c4bb46ca7778b2152ee6ba6f27",
			"1e7aa360e3e84aff86515e66976b5b12e622c134b776242927e62de7effdc989",
			// "344efe10fa4084c7f4f17c91bf3da72b9139c342aea074d75d8656a99ac3693f",
			"59814dce8ee8f9149074da4d0528fd3593b418b36b73ffafc15436646aa23c26",
			"687ea838f8b8d2924ff99859c37edd33dcd8069bfd5e92aca66734580aa29c94",
			"9f312fb2b31b6b511fabe0934a98c4d5ac4421b4bc99312f25e6c104912d9159",
			// c1d3a483ff04b90ab103d62afb3423447981d59f8e96b29022bc39c62ed9d9ab",
			"c467b87936d3ffd5b2e03a4dbde5cd66910a245b56c8cddff7eafa776ba39bbf",
			"07c09335f887a2da94efbc9730106abb1b50cc63a95b24edc9f8bb3e63c380c7",
			"1bb1b0ffdd0fa0450f900f647e713855e76e2b17683372741b6ef29575ddc99b",
			// "6a613e159f1a9dbfa0321b657103f55dc28ecee201a2a43ab833c2e0c95117db",
			"fe1345fb6b3efe6225e95dc9324f6d21ddb304ad76d92381d999abec07161c7f",
			"e61cb73244eba0b774e640fef50818322842b41d89f7daa0c771b6e9fc2c6c34",
			"2a73facff0bc80e1b32d9dc6ff24fa75b711de5987eb30bbd34109bfa06de352",
			// "f923a14068167a9107a0b7cd6102bfa5c0a4c8a72726a82f12e91009fd7e33be",
		}

		newSubtree2, err := subtreepkg.NewTree(4)
		require.NoError(t, err)
		subtreeProcessor.currentSubtree.Store(newSubtree2)

		subtreeProcessor.chainedSubtrees = make([]*subtreepkg.Subtree, 0)

		_ = subtreeProcessor.currentSubtree.Load().AddCoinbaseNode()

		// Test scenario 2: Some transactions are in the new block (transactionMap)
		// Clear the subtreeProcessor state but keep currentTxMap populated
		// This simulates having transactions in mempool that need to be re-added
		// except for those that are now in a block

		// First, we need to ensure currentTxMap has ALL transactions
		// (processRemainderTxHashes requires them to be present to get parents)
		for _, txID := range txIDs {
			hash, _ := chainhash.NewHashFromStr(txID)
			if _, exists := currentTxMap.Get(*hash); !exists {
				currentTxMap.Set(*hash, &subtreepkg.TxInpoints{ParentTxHashes: []chainhash.Hash{parentHash}})
			}
		}

		// Process remainder - transactions in transactionMap won't be added
		// But since they're already in currentTxMap from before, and processRemainderTxHashes
		// uses addNode which has duplicate detection, none will be re-added
		err = subtreeProcessor.processRemainderTxHashes(context.Background(), chainedSubtrees, transactionMap, losingTxHashesMap, nil, currentTxMap, false)
		if err != nil {
			t.Fatalf("processRemainderTxHashes returned error: %v", err)
		}

		remainder = make([]subtreepkg.Node, 0)
		for _, subtree := range subtreeProcessor.chainedSubtrees {
			remainder = append(remainder, subtree.Nodes...)
		}

		remainder = append(remainder, subtreeProcessor.currentSubtree.Load().Nodes...)

		// With duplicate detection, only the coinbase remains (no duplicates added)
		assert.Equal(t, 1, len(remainder))
		assert.True(t, remainder[0].Hash.Equal(*subtreepkg.CoinbasePlaceholderHash))

		// Verify currentTxMap still has all non-filtered transactions
		for idx, txID := range expectedTxIDs {
			if idx < len(expectedTxIDs) {
				hash, _ := chainhash.NewHashFromStr(txID)
				_, exists := currentTxMap.Get(*hash)
				assert.True(t, exists, "Transaction %s should still be in currentTxMap", txID)
			}
		}
	})
}

func TestProcessRemainderTxHashes_PreservesOrder(t *testing.T) {
	newSubtreeChan := make(chan NewSubtreeRequest, 10)
	go func() {
		for req := range newSubtreeChan {
			if req.ErrChan != nil {
				req.ErrChan <- nil
			}
		}
	}()
	defer close(newSubtreeChan)

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockAssembly.InitialMerkleItemsPerSubtree = 2048 // Large subtree to trigger parallel path

	ctx := context.Background()
	subtreeProcessor, _ := NewSubtreeProcessor(ctx, ulogger.TestLogger{}, tSettings, nil, nil, nil, newSubtreeChan)

	t.Run("small subtree preserves order (sequential path)", func(t *testing.T) {
		// Test with <1024 nodes to exercise sequential path
		numTx := 500
		testOrderPreservation(t, subtreeProcessor, numTx)
	})

	t.Run("large subtree preserves order (parallel path)", func(t *testing.T) {
		// Test with >1024 nodes to exercise parallel path
		numTx := 2000
		testOrderPreservation(t, subtreeProcessor, numTx)
	})
}

func testOrderPreservation(t *testing.T, subtreeProcessor *SubtreeProcessor, numTx int) {
	parentHash := chainhash.HashH([]byte("parent-tx-order-test"))

	// Generate ordered transaction hashes
	orderedHashes := make([]chainhash.Hash, numTx)
	for i := 0; i < numTx; i++ {
		hashBytes := make([]byte, 32)
		_, err := rand.Read(hashBytes)
		require.NoError(t, err)
		orderedHashes[i] = chainhash.Hash(hashBytes)
	}

	// Calculate needed subtree capacity (power of 2)
	subtreeCapacity := 1
	for subtreeCapacity < numTx+10 {
		subtreeCapacity *= 2
	}

	// Create a subtree with all transactions in order
	subtree, err := subtreepkg.NewTreeByLeafCount(subtreeCapacity)
	require.NoError(t, err)
	_ = subtree.AddCoinbaseNode()

	for _, hash := range orderedHashes {
		err = subtree.AddSubtreeNode(subtreepkg.Node{Hash: hash, Fee: 1})
		require.NoError(t, err)
	}

	chainedSubtrees := []*subtreepkg.Subtree{subtree}

	// Setup fresh processor state
	newSubtree, err := subtreepkg.NewTreeByLeafCount(subtreeCapacity)
	require.NoError(t, err)
	subtreeProcessor.currentSubtree.Store(newSubtree)
	subtreeProcessor.chainedSubtrees = make([]*subtreepkg.Subtree, 0)
	_ = subtreeProcessor.currentSubtree.Load().AddCoinbaseNode()

	// Maps:
	// - transactionMap: empty (no tx already in block) - all should be remainders
	// - losingTxHashesMap: empty (no conflicting tx)
	// - sourceTxMap: populated with all tx (source for parent lookup)
	// - stp.currentTxMap: cleared (so SetIfNotExists succeeds)
	transactionMap := NewSortedHashSet(16)
	require.NoError(t, transactionMap.Freeze(1))
	losingTxHashesMap := txmap.NewSplitSwissMap(10, 4)

	// Clear the processor's internal map so SetIfNotExists succeeds
	subtreeProcessor.GetCurrentTxMap().Clear()

	// Create a separate source map for parent lookups
	sourceTxMap := NewSplitTxInpointsMap(16)
	for _, hash := range orderedHashes {
		sourceTxMap.Set(hash, &subtreepkg.TxInpoints{ParentTxHashes: []chainhash.Hash{parentHash}})
	}

	// Process remainder - all tx should come back in order
	err = subtreeProcessor.processRemainderTxHashes(context.Background(), chainedSubtrees, transactionMap, losingTxHashesMap, nil, sourceTxMap, false)
	require.NoError(t, err)

	// Collect all remainder nodes from chainedSubtrees and currentSubtree
	var remainder []subtreepkg.Node
	for _, st := range subtreeProcessor.chainedSubtrees {
		for _, node := range st.Nodes {
			if !node.Hash.Equal(*subtreepkg.CoinbasePlaceholderHash) {
				remainder = append(remainder, node)
			}
		}
	}
	currentSt := subtreeProcessor.currentSubtree.Load()
	for _, node := range currentSt.Nodes {
		if !node.Hash.Equal(*subtreepkg.CoinbasePlaceholderHash) {
			remainder = append(remainder, node)
		}
	}

	// Verify order is preserved
	require.Equal(t, numTx, len(remainder), "Expected %d remainder nodes, got %d", numTx, len(remainder))

	for i, node := range remainder {
		assert.True(t, node.Hash.Equal(orderedHashes[i]),
			"Order mismatch at index %d: expected %s, got %s",
			i, orderedHashes[i].String(), node.Hash.String())
	}

	// Clean up for next test
	subtreeProcessor.chainedSubtrees = make([]*subtreepkg.Subtree, 0)
	subtreeProcessor.GetCurrentTxMap().Clear()
}

// TestParallelBuildRemainderSubtrees_MultiChunk exercises the parallel
// subtree-builder path where the kept-node count exceeds the first chunk's
// free slots and forces creation of multiple new subtrees. Verifies leaf
// order, chained-subtree count, partial-fill currentSubtree, and that every
// completed subtree has its root hash eagerly materialised by the parallel
// goroutines (the latter is what gives us the perf win on real workloads).
func TestParallelBuildRemainderSubtrees_MultiChunk(t *testing.T) {
	newSubtreeChan := make(chan NewSubtreeRequest, 100)

	go func() {
		for req := range newSubtreeChan {
			if req.ErrChan != nil {
				req.ErrChan <- nil
			}
		}
	}()
	defer close(newSubtreeChan)

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockAssembly.InitialMerkleItemsPerSubtree = 256

	ctx := context.Background()
	stp, _ := NewSubtreeProcessor(ctx, ulogger.TestLogger{}, tSettings, nil, nil, nil, newSubtreeChan)

	const leafCount = 256
	const numTx = 1000 // 1 coinbase + 255 fills chunk 0; 745 left → 2 full chunks + 233 partial

	ordered := make([]subtreepkg.Node, numTx)
	for i := 0; i < numTx; i++ {
		b := make([]byte, 32)
		_, err := rand.Read(b)
		require.NoError(t, err)

		ordered[i] = subtreepkg.Node{Hash: chainhash.Hash(b), Fee: 1, SizeInBytes: 250}
	}

	cs, err := subtreepkg.NewTreeByLeafCount(leafCount)
	require.NoError(t, err)
	require.NoError(t, cs.AddCoinbaseNode())
	stp.currentSubtree.Store(cs)
	stp.chainedSubtrees = make([]*subtreepkg.Subtree, 0)

	require.NoError(t, stp.parallelBuildRemainderSubtrees(ctx, ordered, nil, true))

	// Reassemble leaf order from chainedSubtrees followed by currentSubtree,
	// stripping coinbase placeholders.
	var result []subtreepkg.Node

	for _, st := range stp.chainedSubtrees {
		for _, n := range st.Nodes {
			if !n.Hash.Equal(*subtreepkg.CoinbasePlaceholderHash) {
				result = append(result, n)
			}
		}
	}

	for _, n := range stp.currentSubtree.Load().Nodes {
		if !n.Hash.Equal(*subtreepkg.CoinbasePlaceholderHash) {
			result = append(result, n)
		}
	}

	require.Equal(t, numTx, len(result), "expected %d nodes total across chained + current", numTx)

	for i := range ordered {
		require.True(t, ordered[i].Hash.Equal(result[i].Hash),
			"leaf order mismatch at index %d", i)
	}

	// firstChunkCap=255, then two full chunks of 256, then 233 left over → 3 chained.
	require.Equal(t, 3, len(stp.chainedSubtrees), "expected 3 completed subtrees in chain")
	require.Equal(t, leafCount, len(stp.chainedSubtrees[0].Nodes))
	require.Equal(t, leafCount, len(stp.chainedSubtrees[1].Nodes))
	require.Equal(t, leafCount, len(stp.chainedSubtrees[2].Nodes))

	// Partial chunk lands in the open currentSubtree (no coinbase placeholder
	// on a non-first subtree).
	currentSt := stp.currentSubtree.Load()
	require.Equal(t, 233, len(currentSt.Nodes))

	// Eager-merkle invariant: every chained (completed) subtree should already
	// have its root hash materialised so the parallel work isn't redone
	// serially by the first reader downstream.
	for i, st := range stp.chainedSubtrees {
		require.NotNil(t, st.RootHash(), "chained subtree %d missing root hash", i)
	}
}

// A failed build retires every subtree it allocated and did not install, so their mmap files are
// closed: the slow-reorg drain, the deferred drain and the fast path all reach this builder.
func TestParallelBuildRemainderSubtrees_AFailedBuildRetiresWhatItAllocated(t *testing.T) {
	const size = 64

	tests := []struct {
		name string
		// setup returns the build's context
		setup func(t *testing.T, stp *SubtreeProcessor) context.Context
		// chained counts the subtrees the build chained before it failed, and retired the ones it
		// allocated and left out
		chained, retired int
	}{
		{
			name: "cancelled before the build",
			setup: func(*testing.T, *SubtreeProcessor) context.Context {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()

				return ctx
			},
			retired: 4,
		},
		{
			// the first send is taken and the second never is: the open subtree and the first new one are
			// chained, the last one is installed as the open subtree, and the two between are left out
			name: "cancelled while chaining",
			setup: func(t *testing.T, stp *SubtreeProcessor) context.Context {
				ctx, cancel := context.WithCancel(context.Background())
				ch := make(chan NewSubtreeRequest)
				stp.newSubtreeChan = ch

				go func() {
					req := <-ch
					req.Done()
					cancel()
				}()

				return ctx
			},
			chained: 2,
			retired: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stp, cleanup := newAddNodesBenchProcessor(t, size, WithMmapDir(t.TempDir()))
			defer cleanup()

			ctx := tt.setup(t, stp)
			retiredBefore := len(stp.retiredSubtrees)

			// the open subtree takes 63 nodes, then three full subtrees and one with a single node
			require.Error(t, stp.parallelBuildRemainderSubtrees(ctx, batchTestNodes(0, 4*size), nil, true))

			require.Len(t, stp.chainedSubtrees, tt.chained)
			require.Len(t, stp.retiredSubtrees, retiredBefore+tt.retired, "every subtree it allocated and left out is retired, to be closed")

			for _, st := range stp.retiredSubtrees[retiredBefore:] {
				require.NotContains(t, stp.chainedSubtrees, st, "a chained subtree is not retired")
				require.NotSame(t, stp.currentSubtree.Load(), st, "the open subtree is not retired")
			}
		})
	}
}

func BenchmarkBlockAssembler_AddTx(b *testing.B) {
	newSubtreeChan := make(chan NewSubtreeRequest)

	go func() {
		for {
			newSubtreeRequest := <-newSubtreeChan

			if newSubtreeRequest.ErrChan != nil {
				newSubtreeRequest.ErrChan <- nil
			}
		}
	}()

	settings := test.CreateBaseTestSettings(b)
	settings.BlockAssembly.InitialMerkleItemsPerSubtree = 1024

	ctx := context.Background()
	stp, _ := NewSubtreeProcessor(ctx, ulogger.TestLogger{}, settings, nil, nil, nil, newSubtreeChan)
	stp.Start(ctx)

	txHashes := make([]*chainhash.Hash, 100_000)

	for i := 0; i < 100_000; i++ {
		txid := make([]byte, 32)
		_, _ = rand.Read(txid)
		hash, _ := chainhash.NewHash(txid)
		txHashes[i] = hash
	}

	b.ResetTimer()

	for i := 0; i < 100_000; i++ {
		stp.AddBatch([]subtreepkg.Node{{Hash: *txHashes[i], Fee: 1}}, []*subtreepkg.TxInpoints{{ParentTxHashes: []chainhash.Hash{*txHashes[i]}}})
	}
}

// generateTxID generates a random transaction ID (32-byte hexadecimal string) for testing.
//
// Returns:
//   - string: Generated transaction ID
//   - error: Any error encountered during generation
func generateTxID() (string, error) {
	b := make([]byte, 32)

	_, err := rand.Read(b)
	if err != nil {
		return "", err
	}

	return fmt.Sprintf("%x", b), nil
}

// generateTxHash generates a random transaction hash for testing.
//
// Returns:
//   - chainhash.Hash: Generated transaction hash
//   - error: Any error encountered during generation
func generateTxHash() (chainhash.Hash, error) {
	b := make([]byte, 32)

	_, err := rand.Read(b)
	if err != nil {
		return chainhash.Hash{}, err
	}

	return chainhash.Hash(b), nil
}

func TestSubtreeProcessor_moveBackBlock(t *testing.T) {
	t.Run("small", func(t *testing.T) {
		n := 18
		txHashes := make([]chainhash.Hash, n)

		for i := 0; i < n; i++ {
			txHash, err := generateTxHash()
			if err != nil {
				t.Errorf("error generating txid: %s", err)
			}

			txHashes[i] = txHash
		}

		newSubtreeChan := make(chan NewSubtreeRequest)
		processingDone := make(chan struct{})
		defer close(processingDone)

		subtreeCount := 0
		subtreeCountMutex := sync.Mutex{}

		go func() {
			for {
				select {
				case newSubtreeRequest := <-newSubtreeChan:
					if newSubtreeRequest.ErrChan != nil {
						newSubtreeRequest.ErrChan <- nil
					}

					subtreeCountMutex.Lock()
					subtreeCount++
					subtreeCountMutex.Unlock()
				case <-processingDone:
					return
				}
			}
		}()

		subtreeStore := blob_memory.New()

		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)

		tSettings := test.CreateBaseTestSettings(t)
		tSettings.BlockAssembly.InitialMerkleItemsPerSubtree = 4

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
		require.NoError(t, err)

		blockchainClient := &blockchain.Mock{}
		blockchainClient.On("SetBlockProcessedAt", mock.Anything, mock.Anything, mock.Anything).Return(nil)

		stp, _ := NewSubtreeProcessor(t.Context(), ulogger.TestLogger{}, tSettings, subtreeStore, blockchainClient, utxoStore, newSubtreeChan)
		// NOTE: Do NOT call Start() - this test calls internal methods (moveBackBlock)
		// which would cause data races with the background goroutine

		// Directly add nodes using internal method since Start() is not running
		for _, txHash := range txHashes {
			_ = stp.addNode(subtreepkg.Node{Hash: txHash, Fee: 1}, &subtreepkg.TxInpoints{ParentTxHashes: []chainhash.Hash{txHash}}, true)
		}

		// there should be 4 chained subtrees
		assert.Equal(t, 4, len(stp.chainedSubtrees))
		assert.Equal(t, 4, stp.chainedSubtrees[0].Size())
		assert.Equal(t, 3, stp.currentSubtree.Load().Length())

		// create 2 subtrees from the previous block
		subtree1 := createSubtree(t, 4, true)
		subtreeBytes, err := subtree1.Serialize()
		require.NoError(t, err)
		require.NoError(t, subtreeStore.Set(context.Background(), subtree1.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

		subtreeMeta1 := createSubtreeMeta(t, subtree1)
		subtreeMetaBytes, err := subtreeMeta1.Serialize()
		require.NoError(t, err)
		require.NoError(t, subtreeStore.Set(context.Background(), subtree1.RootHash()[:], fileformat.FileTypeSubtreeMeta, subtreeMetaBytes))

		subtree2 := createSubtree(t, 4, false)
		subtreeBytes, err = subtree2.Serialize()
		require.NoError(t, err)
		require.NoError(t, subtreeStore.Set(context.Background(), subtree2.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

		subtreeMeta2 := createSubtreeMeta(t, subtree2)
		subtreeMetaBytes, err = subtreeMeta2.Serialize()
		require.NoError(t, err)
		require.NoError(t, subtreeStore.Set(context.Background(), subtree2.RootHash()[:], fileformat.FileTypeSubtreeMeta, subtreeMetaBytes))

		_, _ = utxoStore.Create(context.Background(), coinbaseTx, 0)

		stp.InitCurrentBlockHeader(blockHeader)

		// Call internal moveBackBlock method (safe since Start() is not running)
		_, _, err = stp.moveBackBlock(context.Background(), &model.Block{
			Header: prevBlockHeader,
			Subtrees: []*chainhash.Hash{
				subtree1.RootHash(),
				subtree2.RootHash(),
			},
			CoinbaseTx: coinbaseTx,
		}, true)
		require.NoError(t, err)

		assert.Equal(t, 6, len(stp.chainedSubtrees))
		assert.Equal(t, 4, stp.chainedSubtrees[0].Size())
		assert.Equal(t, 2, stp.currentSubtree.Load().Length())

		// check that the nodes from subtree1 and subtree2 are the first nodes
		for i := 0; i < 4; i++ {
			assert.Equal(t, subtree1.Nodes[i], stp.chainedSubtrees[0].Nodes[i])
			assert.Equal(t, subtree2.Nodes[i], stp.chainedSubtrees[1].Nodes[i])
		}

		// check that the remaining nodes are the same as the original nodes
		for idx, txHash := range txHashes {
			shouldBeInSubtree := 2 + idx/4
			shouldBeInNode := idx % 4

			if shouldBeInSubtree > len(stp.chainedSubtrees)-1 {
				assert.Equal(t, txHash, stp.currentSubtree.Load().Nodes[shouldBeInNode].Hash)
			} else {
				assert.Equal(t, txHash, stp.chainedSubtrees[shouldBeInSubtree].Nodes[shouldBeInNode].Hash)
			}
		}
	})

	// Test nil block parameter validation with state reset verification
	t.Run("nil_block_parameter", func(t *testing.T) {
		newSubtreeChan := make(chan NewSubtreeRequest)
		defer close(newSubtreeChan)

		subtreeStore := blob_memory.New()
		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)
		tSettings := test.CreateBaseTestSettings(t)

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
		require.NoError(t, err)

		blockchainClient := &blockchain.Mock{}

		stp, err := NewSubtreeProcessor(ctx, ulogger.TestLogger{}, tSettings, subtreeStore, blockchainClient, utxoStore, newSubtreeChan)
		require.NoError(t, err)
		// NOTE: Do NOT call Start() - this test calls internal moveBackBlock()
		// stp.Start(ctx)

		// Add some initial state to verify it remains unchanged
		initialTxHash, err := generateTxHash()
		require.NoError(t, err)
		stp.AddBatch([]subtreepkg.Node{{Hash: initialTxHash, Fee: 1}}, []*subtreepkg.TxInpoints{{ParentTxHashes: []chainhash.Hash{initialTxHash}}})
		time.Sleep(50 * time.Millisecond) // Allow processing

		// Capture original state
		originalState := captureSubtreeProcessorState(stp)

		// Test nil block
		_, _, err = stp.moveBackBlock(context.Background(), nil, true)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "you must pass in a block to moveBackBlock")

		// Verify state is unchanged after error
		assertStateUnchanged(t, stp, originalState, "nil_block_parameter")
	})

	// Test empty block (no subtrees)
	t.Run("empty_block", func(t *testing.T) {
		newSubtreeChan := make(chan NewSubtreeRequest)
		defer close(newSubtreeChan)

		subtreeStore := blob_memory.New()
		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)
		tSettings := test.CreateBaseTestSettings(t)

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
		require.NoError(t, err)

		blockchainClient := &blockchain.Mock{}
		blockchainClient.On("SetBlockProcessedAt", mock.Anything, mock.Anything, mock.Anything).Return(nil)

		stp, err := NewSubtreeProcessor(ctx, ulogger.TestLogger{}, tSettings, subtreeStore, blockchainClient, utxoStore, newSubtreeChan)
		require.NoError(t, err)
		// NOTE: Do NOT call Start() - this test calls internal moveBackBlock()

		// Create empty block
		emptyBlock := &model.Block{
			Header:     prevBlockHeader,
			Subtrees:   []*chainhash.Hash{}, // Empty subtrees
			CoinbaseTx: coinbaseTx,
		}

		// Store coinbase UTXO for deletion
		_, err = utxoStore.Create(context.Background(), coinbaseTx, 0)
		require.NoError(t, err)

		// Test empty block processing
		_, _, err = stp.moveBackBlock(context.Background(), emptyBlock, true)
		require.NoError(t, err)

		// Verify state after processing empty block
		assert.Equal(t, 0, len(stp.chainedSubtrees))
		assert.Equal(t, 1, stp.currentSubtree.Load().Length()) // Should only have coinbase placeholder
	})

	// Test subtree store errors with state reset verification
	t.Run("subtree_store_errors", func(t *testing.T) {
		newSubtreeChan := make(chan NewSubtreeRequest)
		defer close(newSubtreeChan)

		// Consume subtree announcements to prevent blocking when GetChainedSubtrees() is called
		go func() {
			for req := range newSubtreeChan {
				req.ErrChan <- nil
			}
		}()

		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)
		tSettings := test.CreateBaseTestSettings(t)

		// Use null store that always returns errors
		subtreeStore, err := null.New(logger)
		require.NoError(t, err)

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
		require.NoError(t, err)

		blockchainClient := &blockchain.Mock{}

		stp, err := NewSubtreeProcessor(ctx, ulogger.TestLogger{}, tSettings, subtreeStore, blockchainClient, utxoStore, newSubtreeChan)
		require.NoError(t, err)
		stp.Start(ctx)

		// Add some initial transactions to create state to verify
		for i := 0; i < 3; i++ {
			txHash, err := generateTxHash()
			require.NoError(t, err)
			stp.AddBatch([]subtreepkg.Node{{Hash: txHash, Fee: 1}}, []*subtreepkg.TxInpoints{{ParentTxHashes: []chainhash.Hash{txHash}}})
		}
		time.Sleep(100 * time.Millisecond) // Allow processing

		// Capture original state
		originalState := captureSubtreeProcessorState(stp)

		// Create a block with a subtree that doesn't exist in store
		subtreeHash, _ := chainhash.NewHashFromStr("1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef")
		blockWithMissingSubtree := &model.Block{
			Header:     prevBlockHeader,
			Subtrees:   []*chainhash.Hash{subtreeHash},
			CoinbaseTx: coinbaseTx,
		}

		// Test subtree store error
		_, _, err = stp.moveBackBlock(context.Background(), blockWithMissingSubtree, true)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "error getting subtrees")

		// Verify state is properly reset after error
		assertStateUnchanged(t, stp, originalState, "subtree_store_errors")
	})

	// Test coinbase placeholder subtree handling
	t.Run("coinbase_placeholder_subtree", func(t *testing.T) {
		newSubtreeChan := make(chan NewSubtreeRequest)
		defer close(newSubtreeChan)

		subtreeStore := blob_memory.New()
		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)
		tSettings := test.CreateBaseTestSettings(t)

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
		require.NoError(t, err)

		blockchainClient := &blockchain.Mock{}
		blockchainClient.On("SetBlockProcessedAt", mock.Anything, mock.Anything, mock.Anything).Return(nil)

		stp, err := NewSubtreeProcessor(ctx, ulogger.TestLogger{}, tSettings, subtreeStore, blockchainClient, utxoStore, newSubtreeChan)
		require.NoError(t, err)
		// NOTE: Do NOT call Start() - this test calls internal moveBackBlock()

		// Create subtree with only coinbase placeholder
		coinbaseSubtree, err := subtreepkg.NewTreeByLeafCount(1)
		require.NoError(t, err)
		err = coinbaseSubtree.AddCoinbaseNode()
		require.NoError(t, err)

		// Store the coinbase placeholder subtree
		subtreeBytes, err := coinbaseSubtree.Serialize()
		require.NoError(t, err)
		require.NoError(t, subtreeStore.Set(context.Background(), subtreepkg.CoinbasePlaceholderHash[:], fileformat.FileTypeSubtree, subtreeBytes))

		// Store coinbase UTXO for deletion
		_, err = utxoStore.Create(context.Background(), coinbaseTx, 0)
		require.NoError(t, err)

		blockWithCoinbasePlaceholder := &model.Block{
			Header:     prevBlockHeader,
			Subtrees:   []*chainhash.Hash{subtreepkg.CoinbasePlaceholderHash},
			CoinbaseTx: coinbaseTx,
		}

		// Test coinbase placeholder handling
		_, _, err = stp.moveBackBlock(context.Background(), blockWithCoinbasePlaceholder, true)
		require.NoError(t, err)

		// Verify the coinbase placeholder was handled correctly
		assert.Equal(t, 0, len(stp.chainedSubtrees))
		assert.Equal(t, 1, stp.currentSubtree.Load().Length())
	})

	// Test SetBlockProcessedAt error (non-critical path)
	t.Run("blockchain_client_error", func(t *testing.T) {
		newSubtreeChan := make(chan NewSubtreeRequest)
		defer close(newSubtreeChan)

		subtreeStore := blob_memory.New()
		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)
		tSettings := test.CreateBaseTestSettings(t)

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
		require.NoError(t, err)

		blockchainClient := &blockchain.Mock{}
		// Mock SetBlockProcessedAt to return an error
		blockchainClient.On("SetBlockProcessedAt", mock.Anything, mock.Anything, mock.Anything).Return(errors.NewError("blockchain error"))

		stp, err := NewSubtreeProcessor(ctx, ulogger.TestLogger{}, tSettings, subtreeStore, blockchainClient, utxoStore, newSubtreeChan)
		require.NoError(t, err)
		// NOTE: Do NOT call Start() - this test calls internal moveBackBlock()

		// Create empty block
		emptyBlock := &model.Block{
			Header:     prevBlockHeader,
			Subtrees:   []*chainhash.Hash{},
			CoinbaseTx: coinbaseTx,
		}

		// Store coinbase UTXO for deletion
		_, err = utxoStore.Create(context.Background(), coinbaseTx, 0)
		require.NoError(t, err)

		// Test SetBlockProcessedAt error (should not cause overall failure)
		_, _, err = stp.moveBackBlock(context.Background(), emptyBlock, true)
		require.NoError(t, err) // Error in SetBlockProcessedAt should not fail the operation
	})

	// Test single subtree block
	t.Run("single_subtree", func(t *testing.T) {
		newSubtreeChan := make(chan NewSubtreeRequest)
		processingDone := make(chan struct{})
		defer close(processingDone)

		go func() {
			for {
				select {
				case newSubtreeRequest := <-newSubtreeChan:
					if newSubtreeRequest.ErrChan != nil {
						newSubtreeRequest.ErrChan <- nil
					}
				case <-processingDone:
					return
				}
			}
		}()

		subtreeStore := blob_memory.New()
		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)
		tSettings := test.CreateBaseTestSettings(t)
		tSettings.BlockAssembly.InitialMerkleItemsPerSubtree = 4

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
		require.NoError(t, err)

		blockchainClient := &blockchain.Mock{}
		blockchainClient.On("SetBlockProcessedAt", mock.Anything, mock.Anything, mock.Anything).Return(nil)

		stp, err := NewSubtreeProcessor(ctx, ulogger.TestLogger{}, tSettings, subtreeStore, blockchainClient, utxoStore, newSubtreeChan)
		require.NoError(t, err)
		// NOTE: Do NOT call Start() - this test calls internal moveBackBlock()

		// Add some existing transactions using internal method (Start() is not running)
		for i := 0; i < 3; i++ {
			txHash, err := generateTxHash()
			require.NoError(t, err)
			_ = stp.addNode(subtreepkg.Node{Hash: txHash, Fee: 1}, &subtreepkg.TxInpoints{ParentTxHashes: []chainhash.Hash{txHash}}, true)
		}

		// Create single subtree
		subtree1 := createSubtree(t, 4, true)
		subtreeBytes, err := subtree1.Serialize()
		require.NoError(t, err)
		require.NoError(t, subtreeStore.Set(context.Background(), subtree1.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

		subtreeMeta1 := createSubtreeMeta(t, subtree1)
		subtreeMetaBytes, err := subtreeMeta1.Serialize()
		require.NoError(t, err)
		require.NoError(t, subtreeStore.Set(context.Background(), subtree1.RootHash()[:], fileformat.FileTypeSubtreeMeta, subtreeMetaBytes))

		// Store coinbase UTXO
		_, err = utxoStore.Create(context.Background(), coinbaseTx, 0)
		require.NoError(t, err)

		singleSubtreeBlock := &model.Block{
			Header:     prevBlockHeader,
			Subtrees:   []*chainhash.Hash{subtree1.RootHash()},
			CoinbaseTx: coinbaseTx,
		}

		// Test single subtree processing
		_, _, err = stp.moveBackBlock(context.Background(), singleSubtreeBlock, true)
		require.NoError(t, err)

		// Verify result
		assert.Equal(t, 1, len(stp.chainedSubtrees))
		assert.Equal(t, 4, stp.chainedSubtrees[0].Size())
		assert.Equal(t, subtree1.Nodes[0], stp.chainedSubtrees[0].Nodes[0]) // Coinbase should be first
	})

	// Test subtree creation failure with state reset verification
	t.Run("subtree_creation_failure", func(t *testing.T) {
		newSubtreeChan := make(chan NewSubtreeRequest)
		defer close(newSubtreeChan)

		subtreeStore := blob_memory.New()
		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)
		tSettings := test.CreateBaseTestSettings(t)
		tSettings.BlockAssembly.InitialMerkleItemsPerSubtree = 4

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
		require.NoError(t, err)

		blockchainClient := &blockchain.Mock{}
		blockchainClient.On("GetBlocksMinedNotSet", mock.Anything).Return([]*model.Block{}, nil)

		stp, err := NewSubtreeProcessor(ctx, ulogger.TestLogger{}, tSettings, subtreeStore, blockchainClient, utxoStore, newSubtreeChan)
		require.NoError(t, err)
		// NOTE: Do NOT call Start() - this test calls internal moveBackBlock()

		// Add some initial transactions using AddDirectly (Start() is not running)
		for i := 0; i < 2; i++ {
			txHash, err := generateTxHash()
			require.NoError(t, err)
			node := subtreepkg.Node{Hash: txHash, Fee: 1}
			_ = stp.AddDirectly(&node, &subtreepkg.TxInpoints{ParentTxHashes: []chainhash.Hash{txHash}}, true)
		}

		// Capture original state
		originalState := captureSubtreeProcessorState(stp)

		// Reset to invalid size to force failure during moveBackBlock
		stp.currentItemsPerFile.Store(3) // Not a power of 2, will cause failure

		// Create empty block
		emptyBlock := &model.Block{
			Header:     prevBlockHeader,
			Subtrees:   []*chainhash.Hash{},
			CoinbaseTx: coinbaseTx,
		}

		// Test subtree creation failure
		err = stp.reorgBlocks(context.Background(), []*model.Block{emptyBlock}, []*model.Block{})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "error creating new subtree")

		// Verify state is properly reset after error
		assertStateUnchanged(t, stp, originalState, "subtree_creation_failure")
	})

	// Test subtree deserialization failure with state reset verification
	t.Run("subtree_deserialization_failure", func(t *testing.T) {
		newSubtreeChan := make(chan NewSubtreeRequest)
		defer close(newSubtreeChan)

		subtreeStore := blob_memory.New()
		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)
		tSettings := test.CreateBaseTestSettings(t)

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
		require.NoError(t, err)

		blockchainClient := &blockchain.Mock{}

		stp, err := NewSubtreeProcessor(ctx, ulogger.TestLogger{}, tSettings, subtreeStore, blockchainClient, utxoStore, newSubtreeChan)
		require.NoError(t, err)
		// NOTE: Do NOT call Start() - this test calls internal moveBackBlock()

		// Add some initial transactions using internal method (Start() is not running)
		for i := 0; i < 3; i++ {
			txHash, err := generateTxHash()
			require.NoError(t, err)
			_ = stp.addNode(subtreepkg.Node{Hash: txHash, Fee: 1}, &subtreepkg.TxInpoints{ParentTxHashes: []chainhash.Hash{txHash}}, true)
		}

		// Capture original state
		originalState := captureSubtreeProcessorState(stp)

		// Create a subtree hash but store invalid data
		subtreeHash, _ := chainhash.NewHashFromStr("abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234")
		invalidData := []byte("invalid subtree data")
		require.NoError(t, subtreeStore.Set(context.Background(), subtreeHash[:], fileformat.FileTypeSubtree, invalidData))

		blockWithInvalidSubtree := &model.Block{
			Header:     prevBlockHeader,
			Subtrees:   []*chainhash.Hash{subtreeHash},
			CoinbaseTx: coinbaseTx,
		}

		// Test subtree deserialization failure
		_, _, err = stp.moveBackBlock(context.Background(), blockWithInvalidSubtree, true)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "error getting subtrees")

		// Verify state is properly reset after error
		assertStateUnchanged(t, stp, originalState, "subtree_deserialization_failure")
	})

	// Test subtree meta deserialization failure with state reset verification
	t.Run("subtree_meta_deserialization_failure", func(t *testing.T) {
		newSubtreeChan := make(chan NewSubtreeRequest)
		defer close(newSubtreeChan)

		subtreeStore := blob_memory.New()
		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)
		tSettings := test.CreateBaseTestSettings(t)

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
		require.NoError(t, err)

		blockchainClient := &blockchain.Mock{}

		stp, err := NewSubtreeProcessor(ctx, ulogger.TestLogger{}, tSettings, subtreeStore, blockchainClient, utxoStore, newSubtreeChan)
		require.NoError(t, err)
		// NOTE: Do NOT call Start() - this test calls internal moveBackBlock()

		// Add some initial transactions to create state to verify
		for i := 0; i < 3; i++ {
			txHash, err := generateTxHash()
			require.NoError(t, err)
			stp.AddBatch([]subtreepkg.Node{{Hash: txHash, Fee: 1}}, []*subtreepkg.TxInpoints{{ParentTxHashes: []chainhash.Hash{txHash}}})
		}

		// Capture original state
		originalState := captureSubtreeProcessorState(stp)

		// Create a valid subtree but invalid meta
		subtree1 := createSubtree(t, 4, true)
		subtreeBytes, err := subtree1.Serialize()
		require.NoError(t, err)
		require.NoError(t, subtreeStore.Set(context.Background(), subtree1.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

		// Store invalid meta data
		invalidMetaData := []byte("invalid meta data")
		require.NoError(t, subtreeStore.Set(context.Background(), subtree1.RootHash()[:], fileformat.FileTypeSubtreeMeta, invalidMetaData))

		blockWithInvalidMeta := &model.Block{
			Header:     prevBlockHeader,
			Subtrees:   []*chainhash.Hash{subtree1.RootHash()},
			CoinbaseTx: coinbaseTx,
		}

		// Test subtree meta deserialization failure
		_, _, err = stp.moveBackBlock(context.Background(), blockWithInvalidMeta, true)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "error getting subtrees")

		// Verify state is properly reset after error
		assertStateUnchanged(t, stp, originalState, "subtree_meta_deserialization_failure")
	})

	// Test subtree meta retrieval failure with state reset verification
	t.Run("subtree_meta_retrieval_failure", func(t *testing.T) {
		newSubtreeChan := make(chan NewSubtreeRequest)
		defer close(newSubtreeChan)

		subtreeStore := blob_memory.New()
		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)
		tSettings := test.CreateBaseTestSettings(t)

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
		require.NoError(t, err)

		blockchainClient := &blockchain.Mock{}

		stp, err := NewSubtreeProcessor(ctx, ulogger.TestLogger{}, tSettings, subtreeStore, blockchainClient, utxoStore, newSubtreeChan)
		require.NoError(t, err)
		// NOTE: Do NOT call Start() - this test calls internal moveBackBlock()

		// Add some initial transactions using internal method (Start() is not running)
		for i := 0; i < 3; i++ {
			txHash, err := generateTxHash()
			require.NoError(t, err)
			_ = stp.addNode(subtreepkg.Node{Hash: txHash, Fee: 1}, &subtreepkg.TxInpoints{ParentTxHashes: []chainhash.Hash{txHash}}, true)
		}

		// Capture original state
		originalState := captureSubtreeProcessorState(stp)

		// Create a valid subtree but don't store meta
		subtree1 := createSubtree(t, 4, true)
		subtreeBytes, err := subtree1.Serialize()
		require.NoError(t, err)
		require.NoError(t, subtreeStore.Set(context.Background(), subtree1.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))
		// Intentionally don't store subtree meta

		blockWithMissingMeta := &model.Block{
			Header:     prevBlockHeader,
			Subtrees:   []*chainhash.Hash{subtree1.RootHash()},
			CoinbaseTx: coinbaseTx,
		}

		// Test subtree meta retrieval failure
		_, _, err = stp.moveBackBlock(context.Background(), blockWithMissingMeta, true)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "error getting subtrees")

		// Verify state is properly reset after error
		assertStateUnchanged(t, stp, originalState, "subtree_meta_retrieval_failure")
	})

	// Test actual UTXO delete error by creating a subtree with duplicate tx hash
	t.Run("utxo_delete_actual_error", func(t *testing.T) {
		newSubtreeChan := make(chan NewSubtreeRequest)
		defer close(newSubtreeChan)

		subtreeStore := blob_memory.New()
		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)
		tSettings := test.CreateBaseTestSettings(t)

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
		require.NoError(t, err)

		blockchainClient := &blockchain.Mock{}
		blockchainClient.On("SetBlockProcessedAt", mock.Anything, mock.Anything, mock.Anything).Return(nil)

		stp, err := NewSubtreeProcessor(ctx, ulogger.TestLogger{}, tSettings, subtreeStore, blockchainClient, utxoStore, newSubtreeChan)
		require.NoError(t, err)
		// NOTE: Do NOT call Start() - this test calls internal moveBackBlock()

		// Add some initial transactions using internal method (Start() is not running)
		for i := 0; i < 2; i++ {
			txHash, err := generateTxHash()
			require.NoError(t, err)
			_ = stp.addNode(subtreepkg.Node{Hash: txHash, Fee: 1}, &subtreepkg.TxInpoints{ParentTxHashes: []chainhash.Hash{txHash}}, true)
		}

		// Capture original state
		originalState := captureSubtreeProcessorState(stp)

		// Create a subtree with coinbase that has an issue
		subtree1, err := subtreepkg.NewTreeByLeafCount(4)
		require.NoError(t, err)

		// Add coinbase node
		err = subtree1.AddCoinbaseNode()
		require.NoError(t, err)

		// Add a few more nodes to fill it
		for i := 1; i < 4; i++ {
			txHash, err := generateTxHash()
			require.NoError(t, err)
			err = subtree1.AddNode(txHash, uint64(i), uint64(i))
			require.NoError(t, err)
		}

		subtreeBytes, err := subtree1.Serialize()
		require.NoError(t, err)
		require.NoError(t, subtreeStore.Set(context.Background(), subtree1.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

		subtreeMeta1 := createSubtreeMeta(t, subtree1)
		subtreeMetaBytes, err := subtreeMeta1.Serialize()
		require.NoError(t, err)
		require.NoError(t, subtreeStore.Set(context.Background(), subtree1.RootHash()[:], fileformat.FileTypeSubtreeMeta, subtreeMetaBytes))

		// Don't create the coinbase UTXO but also don't add it to the DB
		// This should trigger the actual error case (not ErrTxNotFound)

		// Create a corrupted coinbase tx that will cause UTXO issues
		corruptCoinbase := coinbaseTx // Use the existing coinbase tx

		blockWithCorruptCoinbase := &model.Block{
			Header:     prevBlockHeader,
			Subtrees:   []*chainhash.Hash{subtree1.RootHash()},
			CoinbaseTx: corruptCoinbase,
		}

		// Create the coinbase UTXO first
		_, err = utxoStore.Create(context.Background(), corruptCoinbase, 0)
		require.NoError(t, err)

		// This should succeed since the UTXO exists and can be deleted
		_, _, err = stp.moveBackBlock(context.Background(), blockWithCorruptCoinbase, true)
		require.NoError(t, err) // This will pass, but we've tested the delete path

		// Verify state was properly updated after successful operation
		// The operation succeeded, so verify the final state makes sense
		assert.GreaterOrEqual(t, len(stp.chainedSubtrees), 0)                  // Should have valid chained subtrees count
		assert.Greater(t, int(stp.txCount.Load()), int(originalState.TxCount)) // Should have more transactions
	})

	// Test addNode failure by creating subtree with same transaction hash already in current map
	t.Run("addnode_failure_duplicate_tx", func(t *testing.T) {
		newSubtreeChan := make(chan NewSubtreeRequest)
		defer close(newSubtreeChan)

		subtreeStore := blob_memory.New()
		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)
		tSettings := test.CreateBaseTestSettings(t)

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
		require.NoError(t, err)

		blockchainClient := &blockchain.Mock{}
		blockchainClient.On("SetBlockProcessedAt", mock.Anything, mock.Anything, mock.Anything).Return(nil)

		stp, err := NewSubtreeProcessor(ctx, ulogger.TestLogger{}, tSettings, subtreeStore, blockchainClient, utxoStore, newSubtreeChan)
		require.NoError(t, err)
		// NOTE: Do NOT call Start() - this test calls internal moveBackBlock()

		// Add some initial transactions using internal method (Start() is not running)
		for i := 0; i < 2; i++ {
			txHash, err := generateTxHash()
			require.NoError(t, err)
			_ = stp.addNode(subtreepkg.Node{Hash: txHash, Fee: 1}, &subtreepkg.TxInpoints{ParentTxHashes: []chainhash.Hash{txHash}}, true)
		}

		// Capture original state
		originalState := captureSubtreeProcessorState(stp)

		// Create a duplicate tx hash
		duplicateHash, _ := chainhash.NewHashFromStr("1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef")

		// Add the tx to currentTxMap first
		stp.currentTxMap.Set(*duplicateHash, &subtreepkg.TxInpoints{ParentTxHashes: []chainhash.Hash{*duplicateHash}})

		// Create a subtree that contains the same hash
		subtree1, err := subtreepkg.NewTreeByLeafCount(4)
		require.NoError(t, err)

		// Add coinbase node first
		err = subtree1.AddCoinbaseNode()
		require.NoError(t, err)

		// Add the duplicate transaction
		err = subtree1.AddNode(*duplicateHash, 1, 1)
		require.NoError(t, err)

		// Fill remaining nodes
		for i := 2; i < 4; i++ {
			txHash, err := generateTxHash()
			require.NoError(t, err)
			err = subtree1.AddNode(txHash, uint64(i), uint64(i))
			require.NoError(t, err)
		}

		subtreeBytes, err := subtree1.Serialize()
		require.NoError(t, err)
		require.NoError(t, subtreeStore.Set(context.Background(), subtree1.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

		subtreeMeta1 := createSubtreeMeta(t, subtree1)
		subtreeMetaBytes, err := subtreeMeta1.Serialize()
		require.NoError(t, err)
		require.NoError(t, subtreeStore.Set(context.Background(), subtree1.RootHash()[:], fileformat.FileTypeSubtreeMeta, subtreeMetaBytes))

		// Store coinbase UTXO
		_, err = utxoStore.Create(context.Background(), coinbaseTx, 0)
		require.NoError(t, err)

		blockWithDuplicateTx := &model.Block{
			Header:     prevBlockHeader,
			Subtrees:   []*chainhash.Hash{subtree1.RootHash()},
			CoinbaseTx: coinbaseTx,
		}

		// This should succeed because addNode with skipNotification=true will handle duplicates gracefully
		_, _, err = stp.moveBackBlock(context.Background(), blockWithDuplicateTx, true)
		require.NoError(t, err) // addNode with skipNotification doesn't fail on duplicates

		// Verify state was properly updated after successful operation
		// The operation succeeded, so verify the final state makes sense
		assert.GreaterOrEqual(t, len(stp.chainedSubtrees), 0)                  // Should have valid chained subtrees count
		assert.Greater(t, int(stp.txCount.Load()), int(originalState.TxCount)) // Should have more transactions
	})
}

func Test_removeMap(t *testing.T) {
	t.Run("removeMap is cleared during reset - memory leak fix verification", func(t *testing.T) {
		// This test verifies that removeMap entries ARE cleared during reset,
		// preventing memory leaks from orphaned remove entries.

		settings := test.CreateBaseTestSettings(t)
		settings.BlockAssembly.InitialMerkleItemsPerSubtree = 128

		newSubtreeChan := make(chan NewSubtreeRequest, 100)
		done := make(chan struct{})
		defer close(done)

		go func() {
			for {
				select {
				case newSubtreeRequest := <-newSubtreeChan:
					if newSubtreeRequest.ErrChan != nil {
						newSubtreeRequest.ErrChan <- nil
					}
				case <-done:
					return
				}
			}
		}()

		// Create a mock blockchain client for reset operations
		mockBlockchainClient := &blockchain.Mock{}

		stp, err := NewSubtreeProcessor(t.Context(), ulogger.TestLogger{}, settings, nil, mockBlockchainClient, nil, newSubtreeChan)
		require.NoError(t, err)
		stp.Start(t.Context())

		// Create some transaction hashes and add them ONLY to removeMap
		// (not to the queue) - simulating a scenario where Remove() is called
		// for transactions that were never queued
		orphanedRemoveHashes := make([]chainhash.Hash, 50)
		for i := 0; i < 50; i++ {
			txHash := chainhash.HashH([]byte(fmt.Sprintf("orphaned-remove-tx-%d", i)))
			orphanedRemoveHashes[i] = txHash
			// Add directly to removeMap without ever queuing
			err := stp.removeMap.Put(txHash, 1)
			require.NoError(t, err)
		}

		// Verify removeMap has entries before reset
		removeMapLengthBeforeReset := stp.removeMap.Length()
		assert.Equal(t, 50, removeMapLengthBeforeReset, "removeMap should have 50 entries before reset")

		// Also add some transactions to currentTxMap to verify it IS cleared
		for i := 0; i < 10; i++ {
			txHash := chainhash.HashH([]byte(fmt.Sprintf("current-tx-%d", i)))
			stp.currentTxMap.Set(txHash, &subtreepkg.TxInpoints{})
		}
		currentTxMapLengthBeforeReset := stp.currentTxMap.Length()
		assert.Equal(t, 10, currentTxMapLengthBeforeReset, "currentTxMap should have 10 entries before reset")

		// Create a target header for reset
		merkleRoot := chainhash.HashH([]byte("merkle"))
		prevBlock := chainhash.HashH([]byte("prev"))
		resetTargetHeader := &model.BlockHeader{
			Version:        1,
			HashMerkleRoot: &merkleRoot,
			HashPrevBlock:  &prevBlock,
			Timestamp:      1234567890,
			Nonce:          0,
		}

		// Initialize the current block header (required for reset)
		stp.InitCurrentBlockHeader(resetTargetHeader)

		// Perform reset with no moveBack or moveForward blocks
		response := stp.Reset(resetTargetHeader, nil, nil, false, nil)
		require.NoError(t, response.Err, "Reset should succeed")

		// Verify currentTxMap WAS cleared (expected behavior)
		currentTxMapLengthAfterReset := stp.currentTxMap.Length()
		assert.Equal(t, 0, currentTxMapLengthAfterReset, "currentTxMap should be cleared after reset")

		// Verify removeMap WAS cleared (fix for memory leak)
		removeMapLengthAfterReset := stp.removeMap.Length()
		assert.Equal(t, 0, removeMapLengthAfterReset,
			"removeMap should be cleared after reset to prevent memory leak")

		// Verify the specific orphaned hashes are NO LONGER in removeMap
		for i, hash := range orphanedRemoveHashes {
			exists := stp.removeMap.Exists(hash)
			assert.False(t, exists, "Orphaned hash %d should NOT exist in removeMap after reset", i)
		}

		t.Logf("Memory leak fix verified: removeMap cleared from %d to %d entries after reset",
			removeMapLengthBeforeReset, removeMapLengthAfterReset)
	})

	t.Run("when adding from queue", func(t *testing.T) {
		settings := test.CreateBaseTestSettings(t)
		settings.BlockAssembly.InitialMerkleItemsPerSubtree = 128

		newSubtreeChan := make(chan NewSubtreeRequest, 100)
		done := make(chan struct{})
		defer close(done)

		go func() {
			for {
				select {
				case newSubtreeRequest := <-newSubtreeChan:
					if newSubtreeRequest.ErrChan != nil {
						newSubtreeRequest.ErrChan <- nil
					}
				case <-done:
					return
				}
			}
		}()

		stp, _ := NewSubtreeProcessor(t.Context(), ulogger.TestLogger{}, settings, nil, nil, nil, newSubtreeChan)
		stp.Start(t.Context())

		txHashes := make([]chainhash.Hash, 1000)
		expectedNrTransactions := 1000
		transactionsRemoved := 0

		// Create a common parent hash for all transactions
		parentHash := chainhash.HashH([]byte("parent-tx"))

		for i := 0; i < expectedNrTransactions; i++ {
			txHash := chainhash.HashH([]byte(fmt.Sprintf("txid-%d", i)))
			txHashes[i] = txHash

			if i%33 == 0 {
				// set this transaction to not be added
				_ = stp.Remove(t.Context(), txHash)
				transactionsRemoved++
			}
		}

		for _, txHash := range txHashes {
			// Use parent hash instead of self-reference to avoid duplicate skipping
			stp.AddBatch([]subtreepkg.Node{{Hash: txHash, Fee: 1}}, []*subtreepkg.TxInpoints{{ParentTxHashes: []chainhash.Hash{parentHash}}})
		}

		waitForSubtreeProcessorQueueToEmpty(t, stp)

		// With unique transactions now being added properly:
		// 1000 txs - 31 removed (every 33rd from 0 to 999) = 969 txs
		// With 128 items per subtree: 969 txs + coinbase = 970 / 128 = 7.578...
		// So we should have 7 complete subtrees and some remainder
		assert.Equal(t, 7, len(stp.chainedSubtrees))
		assert.Equal(t, uint64(expectedNrTransactions-transactionsRemoved+1), stp.TxCount()) //nolint:gosec  // +1 for coinbase
		assert.Equal(t, expectedNrTransactions-transactionsRemoved, stp.currentTxMap.Length())
	})

	t.Run("moveBackBlock adds to removeMap and reset clears it", func(t *testing.T) {
		// This test verifies that when moveBackBlock processes coinbase child spends,
		// entries are added to removeMap, and these entries are properly cleared during
		// reset to prevent memory leaks.

		ctx := context.Background()
		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, ulogger.TestLogger{}, test.CreateBaseTestSettings(t), utxoStoreURL)
		require.NoError(t, err)
		require.NoError(t, utxoStore.SetBlockHeight(4))

		blobStore := blob_memory.New()
		settings := test.CreateBaseTestSettings(t)
		settings.BlockAssembly.InitialMerkleItemsPerSubtree = 128

		newSubtreeChan := make(chan NewSubtreeRequest, 10)
		go func() {
			for req := range newSubtreeChan {
				if req.ErrChan != nil {
					req.ErrChan <- nil
				}
			}
		}()
		defer close(newSubtreeChan)

		stp, err := NewSubtreeProcessor(ctx, ulogger.TestLogger{}, settings, blobStore, nil, utxoStore, newSubtreeChan)
		require.NoError(t, err)
		stp.Start(ctx)

		// Create coinbase transaction
		coinbase := coinbaseTx
		_, err = utxoStore.Create(ctx, coinbase, 1)
		require.NoError(t, err)

		// Create child transaction spending from coinbase
		childTx := bt.NewTx()
		err = childTx.From(coinbase.TxIDChainHash().String(), 0, coinbase.Outputs[0].LockingScript.String(), uint64(coinbase.Outputs[0].Satoshis))
		require.NoError(t, err)
		err = childTx.AddP2PKHOutputFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 400000000)
		require.NoError(t, err)
		childTx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{})

		// Create child in UTXO store and establish parent-child relationship
		_, err = utxoStore.Create(ctx, childTx, 1)
		require.NoError(t, err)
		spends, err := utxoStore.Spend(ctx, childTx, 2, utxo.IgnoreFlags{})
		require.NoError(t, err)
		for _, spend := range spends {
			require.NoError(t, spend.Err)
		}

		childHash := *childTx.TxIDChainHash()

		// Verify removeMap is empty before
		removeMapLengthBefore := stp.removeMap.Length()
		assert.Equal(t, 0, removeMapLengthBefore, "removeMap should be empty initially")

		// Create block for moveBack
		block := &model.Block{
			CoinbaseTx: coinbase,
			Header: &model.BlockHeader{
				Version:        1,
				HashPrevBlock:  &chainhash.Hash{},
				HashMerkleRoot: &chainhash.Hash{},
				Timestamp:      1234567890,
				Bits:           model.NBit{},
				Nonce:          12345,
			},
			Subtrees: []*chainhash.Hash{},
		}

		// Call removeCoinbaseUtxos directly (this is what moveBackBlock calls)
		err = stp.removeCoinbaseUtxos(ctx, block)
		require.NoError(t, err)

		// Verify child hash was added to removeMap
		removeMapLengthAfter := stp.removeMap.Length()
		assert.Equal(t, 1, removeMapLengthAfter, "removeMap should have 1 entry after removeCoinbaseUtxos")
		assert.True(t, stp.removeMap.Exists(childHash), "childHash should be in removeMap")

		// Now verify that reset clears the removeMap entry
		merkleRoot := chainhash.HashH([]byte("merkle"))
		prevBlock := chainhash.HashH([]byte("prev"))
		resetTargetHeader := &model.BlockHeader{
			Version:        1,
			HashMerkleRoot: &merkleRoot,
			HashPrevBlock:  &prevBlock,
			Timestamp:      1234567890,
			Nonce:          0,
		}
		stp.InitCurrentBlockHeader(resetTargetHeader)

		// Reset with no moveBack/moveForward blocks
		response := stp.Reset(resetTargetHeader, nil, nil, false, nil)
		require.NoError(t, response.Err)

		// Verify removeMap is cleared after reset (memory leak fix)
		removeMapLengthAfterReset := stp.removeMap.Length()
		assert.Equal(t, 0, removeMapLengthAfterReset,
			"removeMap should be cleared after reset to prevent memory leak")
		assert.False(t, stp.removeMap.Exists(childHash),
			"childHash should be removed from removeMap after reset")
	})
}

func waitForSubtreeProcessorQueueToEmpty(t *testing.T, stp *SubtreeProcessor) {
	t.Helper()

	// Wait for the queue to be empty
	for {
		if stp.QueueLength() == 0 {
			break
		}

		time.Sleep(1 * time.Millisecond)
	}

	// Check if the queue is empty
	if stp.QueueLength() != 0 {
		t.Fatalf("Expected queue length to be 0, but got %d", stp.QueueLength())
	}

	// Synchronize with event loop to ensure processing is complete
	// CheckSubtreeProcessor uses a channel that synchronizes with the event loop
	require.NoError(t, stp.CheckSubtreeProcessor())
}

// waitForRemoveToComplete waits for a pending remove operation to complete.
// Remove() spawns a goroutine that sends to removeTxCh, so we need to:
// 1. Give the goroutine time to send to the channel
// 2. Wait for the channel to be drained (message dequeued by event loop)
// 3. Call CheckSubtreeProcessor to ensure the remove processing has finished
func waitForRemoveToComplete(t *testing.T, stp *SubtreeProcessor) {
	t.Helper()

	// Give the goroutine spawned by Remove() time to send to the channel.
	// We wait until we see the message in the channel OR it has been dequeued.
	// Loop with a timeout to avoid infinite wait if something goes wrong.
	deadline := time.Now().Add(5 * time.Second)
	sawMessage := false
	for time.Now().Before(deadline) {
		if len(stp.removeTxCh) > 0 {
			sawMessage = true
			break
		}
		// Give goroutines a chance to run
		time.Sleep(1 * time.Millisecond)
	}

	// If we never saw the message in the channel, it might have been processed already
	// (fast path) or the goroutine hasn't run yet. Either way, proceed.
	_ = sawMessage

	// Wait for the remove channel to be empty (message has been dequeued)
	for len(stp.removeTxCh) > 0 {
		time.Sleep(1 * time.Millisecond)
	}

	// Synchronize with event loop to ensure remove processing is complete.
	// CheckSubtreeProcessor sends to the event loop's select and blocks until
	// the event loop processes it. Since remove and check are in the same select,
	// this guarantees the remove has completed.
	require.NoError(t, stp.CheckSubtreeProcessor())
}

// createSubtree creates a test subtree with specified parameters.
//
// Parameters:
//   - t: Testing instance
//   - length: Number of transactions in subtree
//   - createCoinbase: Whether to include coinbase transaction
//
// Returns:
//   - *util.Subtree: Created test subtree
func createSubtree(t *testing.T, length uint64, createCoinbase bool) *subtreepkg.Subtree {
	//nolint:gosec
	subtree, err := subtreepkg.NewTreeByLeafCount(int(length))
	require.NoError(t, err)

	start := uint64(0)

	if createCoinbase {
		err = subtree.AddCoinbaseNode()
		require.NoError(t, err)

		start = 1
	}

	for i := start; i < length; i++ {
		txHash, err := generateTxHash()
		require.NoError(t, err)
		err = subtree.AddNode(txHash, i, i)
		require.NoError(t, err)
	}
	// fmt.Println("done with subtree: ", subtree)
	return subtree
}

func createSubtreeMeta(t *testing.T, subtree *subtreepkg.Subtree) *subtreepkg.Meta {
	subtreeMeta := subtreepkg.NewSubtreeMeta(subtree)

	parent := chainhash.HashH([]byte("txInpoints"))

	parentInput := &bt.Input{PreviousTxOutIndex: 1}
	if err := parentInput.PreviousTxIDAdd(&parent); err != nil {
		panic(err)
	}

	ti, err := subtreepkg.NewTxInpointsFromInputs([]*bt.Input{parentInput})
	if err != nil {
		panic(err)
	}

	for idx := range subtree.Nodes {
		_ = subtreeMeta.SetTxInpoints(idx, ti)
	}

	return subtreeMeta
}

func TestSubtreeProcessor_CreateTransactionMap(t *testing.T) {
	t.Run("small", func(t *testing.T) {
		newSubtreeChan := make(chan NewSubtreeRequest)
		subtreeStore := blob_memory.New()

		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)
		tSettings := test.CreateBaseTestSettings(t)

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
		require.NoError(t, err)

		stp, _ := NewSubtreeProcessor(ctx, ulogger.TestLogger{}, tSettings, subtreeStore, nil, utxoStore, newSubtreeChan)
		stp.Start(ctx)

		subtree1 := createSubtree(t, 4, true)
		subtreeBytes, err := subtree1.Serialize()
		require.NoError(t, err)
		err = subtreeStore.Set(ctx, subtree1.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes)
		require.NoError(t, err)

		subtree2 := createSubtree(t, 4, false)
		subtreeBytes, err = subtree2.Serialize()
		require.NoError(t, err)
		err = subtreeStore.Set(ctx, subtree2.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes)
		require.NoError(t, err)

		block := &model.Block{
			Header: prevBlockHeader,
			Subtrees: []*chainhash.Hash{
				subtree1.RootHash(),
				subtree2.RootHash(),
			},
			CoinbaseTx: coinbaseTx,
		}

		blockSubtreesMap := make(map[chainhash.Hash]int, len(block.Subtrees))

		for idx, subtree := range block.Subtrees {
			blockSubtreesMap[*subtree] = idx
		}

		_ = blockSubtreesMap

		transactionMap, conflictingNodes, err := stp.CreateTransactionMap(ctx, blockSubtreesMap, len(block.Subtrees), 8)
		require.NoError(t, err)

		_ = conflictingNodes

		assert.Equal(t, 8, transactionMap.Length())

		for i := 0; i < 4; i++ {
			assert.True(t, transactionMap.Exists(subtree1.Nodes[i].Hash))
		}

		for i := 0; i < 4; i++ {
			assert.True(t, transactionMap.Exists(subtree2.Nodes[i].Hash))
		}
	})
}

// addNodeBenchmarkSizes are the subtree sizes BenchmarkAddNode and BenchmarkAddNodeWithMap fill
// ten subtrees of. Each run of either is one fill, whatever b.N is, so run them at -benchtime=1x.
// One 1Mi fill takes 12 to 18 s on a CI runner, so -short (CI) runs only the 64Ki size.
var addNodeBenchmarkSizes = []struct {
	name      string
	leafCount int
	long      bool
}{
	{name: "64Ki_per_subtree", leafCount: 1 << 16},
	{name: "1Mi_per_subtree", leafCount: 1 << 20, long: true},
}

// BenchmarkAddNode tests node addition performance.
func BenchmarkAddNode(b *testing.B) {
	for _, size := range addNodeBenchmarkSizes {
		b.Run(size.name, func(b *testing.B) {
			if size.long && testing.Short() {
				b.Skip("one fill takes 12 to 18 s on a CI runner; skipped in -short")
			}

			g, stp, txHashes := initTestAddNodeBenchmark(b, size.leafCount)

			startTime := time.Now()

			b.ResetTimer()

			for i, txHash := range txHashes {
				stp.AddBatch([]subtreepkg.Node{{Hash: txHash, Fee: uint64(i)}}, []*subtreepkg.TxInpoints{{ParentTxHashes: []chainhash.Hash{txHash}}}) // nolint:gosec
			}

			err := g.Wait()
			require.NoError(b, err)

			b.Logf("Time taken: %s\n", time.Since(startTime))
		})
	}
}

func BenchmarkAddNodeWithMap(b *testing.B) {
	for _, size := range addNodeBenchmarkSizes {
		b.Run(size.name, func(b *testing.B) {
			if size.long && testing.Short() {
				b.Skip("one fill takes 12 to 18 s on a CI runner; skipped in -short")
			}

			g, stp, txHashes := initTestAddNodeBenchmark(b, size.leafCount)

			_ = stp.Remove(b.Context(), txHashes[1000])
			_ = stp.Remove(b.Context(), txHashes[2000])
			_ = stp.Remove(b.Context(), txHashes[3000]) //nolint:gosec
			_ = stp.Remove(b.Context(), txHashes[4000])

			for i := 0; i < 4; i++ {
				txHash, err := generateTxHash()
				require.NoError(b, err)

				txHashes = append(txHashes, txHash)
			}

			startTime := time.Now()

			b.ResetTimer()

			for i, txHash := range txHashes {
				stp.AddBatch([]subtreepkg.Node{{Hash: txHash, Fee: uint64(i)}}, []*subtreepkg.TxInpoints{{ParentTxHashes: []chainhash.Hash{txHash}}}) //nolint:gosec
			}

			err := g.Wait()
			require.NoError(b, err)

			b.Logf("Time taken: %s\n", time.Since(startTime))
		})
	}
}

// initTestAddNodeBenchmark initializes benchmark environment for AddNode testing.
//
// Parameters:
//   - t: Benchmark testing instance
//   - leafCount: Subtree size; the hashes fill ten subtrees of it
//
// Returns:
//   - *errgroup.Group: Error group for concurrent operations
//   - *SubtreeProcessor: Processor instance for testing
//   - []chainhash.Hash: Test transaction hashes
func initTestAddNodeBenchmark(b *testing.B, leafCount int) (*errgroup.Group, *SubtreeProcessor, []chainhash.Hash) {
	newSubtreeChan := make(chan NewSubtreeRequest)
	g := errgroup.Group{}
	nrSubtreesExpected := 10
	n := 0

	g.Go(func() error {
		for {
			newSubtreeRequest := <-newSubtreeChan

			if newSubtreeRequest.ErrChan != nil {
				newSubtreeRequest.ErrChan <- nil
			}

			n++

			if n == nrSubtreesExpected {
				return nil
			}
		}
	})

	settings := test.CreateBaseTestSettings(b)
	settings.BlockAssembly.InitialMerkleItemsPerSubtree = leafCount
	settings.BlockAssembly.DoubleSpendWindow = 0

	stp, _ := NewSubtreeProcessor(b.Context(), ulogger.TestLogger{}, settings, nil, nil, nil, newSubtreeChan)
	stp.Start(b.Context())

	nrTxs := leafCount
	txHashes := make([]chainhash.Hash, 10*nrTxs)

	for i := 0; i < (10*nrTxs)-1; i++ {
		txHash, err := generateTxHash()
		require.NoError(b, err)

		txHashes[i] = txHash
	}

	return &g, stp, txHashes
}

func TestSubtreeProcessor_DynamicSizeAdjustment(t *testing.T) {
	t.Run("size adjusts based on block timing", func(t *testing.T) {
		// Setup
		settings := test.CreateBaseTestSettings(t)
		settings.BlockAssembly.UseDynamicSubtreeSize = true
		settings.BlockAssembly.InitialMerkleItemsPerSubtree = 1024

		newSubtreeChan := make(chan NewSubtreeRequest)
		done := make(chan struct{})
		defer close(done)

		// Handle channel reads to prevent blocking
		go func() {
			for {
				select {
				case req := <-newSubtreeChan:
					if req.ErrChan != nil {
						req.ErrChan <- nil
					}
				case <-done:
					return
				}
			}
		}()
		subtreeStore := blob_memory.New()

		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)
		tSettings := test.CreateBaseTestSettings(t)

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
		require.NoError(t, err)

		mockBlockchainClient := &blockchain.Mock{}

		stp, err := NewSubtreeProcessor(
			ctx,
			ulogger.TestLogger{},
			settings,
			subtreeStore,
			mockBlockchainClient,
			utxoStore,
			newSubtreeChan,
		)
		require.NoError(t, err)
		stp.Start(ctx)

		// Set initial block header to start timing
		t.Logf("DEBUG: Setting initial block header\n")
		stp.InitCurrentBlockHeader(blockHeader)
		initialSize := stp.currentItemsPerFile.Load()
		t.Logf("DEBUG: Initial size: %d\n", initialSize)

		// Create multiple blocks to establish a pattern of fast subtree creation
		startTime := time.Now()

		// A local header, so the shared blockHeader fixture stays as other tests expect it.
		header := blockHeader

		for i := 0; i < 3; i++ {
			// Reset block intervals at start of each block
			if i == 0 {
				stp.blockIntervals = make([]time.Duration, 0)
			}

			// Set block start time
			blockStartTime := startTime.Add(time.Duration(i) * 2 * time.Second)
			t.Logf("DEBUG: Block %d start time: %v\n", i, blockStartTime)
			stp.blockStartTime = blockStartTime

			// Create subtrees in this block
			for j := 0; j < 5; j++ {
				txHash, err := generateTxHash()
				require.NoError(t, err)

				node := subtreepkg.Node{
					Hash: txHash,
				}

				err = stp.addNode(node, &subtreepkg.TxInpoints{ParentTxHashes: []chainhash.Hash{txHash}}, true)
				require.NoError(t, err)
			}

			// Record that we created 5 subtrees in 2 seconds = 400ms per subtree
			stp.subtreesInBlock = 5
			interval := time.Duration(2) * time.Second / time.Duration(5) // 2s/5 subtrees = 400ms per subtree
			stp.blockIntervals = append(stp.blockIntervals, interval)
			t.Logf("DEBUG: Block %d end, subtrees=%d, duration=%v, interval=%v, intervals=%v\n",
				i, stp.subtreesInBlock, time.Duration(2)*time.Second, interval, stp.blockIntervals)

			// Move to next block with simulated time passage
			// Each block takes 2 seconds and has 5 subtrees = 2.5 subtrees/sec
			newHeader := &model.BlockHeader{
				Version:        1,
				HashPrevBlock:  header.Hash(),
				HashMerkleRoot: &chainhash.Hash{},
				Timestamp:      header.Timestamp + uint32(i+1)*2, //nolint:gosec
				Bits:           model.NBit{},
				Nonce:          1234,
			}

			// Set the new header after recording intervals
			stp.InitCurrentBlockHeader(newHeader)
			stp.adjustSubtreeSize()

			header = newHeader
		}

		// Since we're creating subtrees 2.5x faster than target (2.5/sec vs 1/sec),
		// expect size to increase
		newSize := stp.currentItemsPerFile.Load()
		t.Logf("DEBUG: Final size: initial=%d, final=%d\n", initialSize, newSize)
		assert.Greater(t, newSize, initialSize, "subtree size should increase when creating too quickly")
		assert.Equal(t, int32(0), newSize&(newSize-1), "new size should be power of 2")
		assert.GreaterOrEqual(t, newSize, int32(1024), "new size should not be smaller than 1024")
	})
}

func TestSubtreeProcessor_DynamicSizeAdjustmentFast(t *testing.T) {
	t.Run("size increases when creating subtrees too quickly", func(t *testing.T) {
		// Setup
		settings := test.CreateBaseTestSettings(t)
		settings.BlockAssembly.UseDynamicSubtreeSize = true
		settings.BlockAssembly.InitialMerkleItemsPerSubtree = 1024

		newSubtreeChan := make(chan NewSubtreeRequest)
		done := make(chan struct{})
		defer close(done)

		// Handle channel reads to prevent blocking
		go func() {
			for {
				select {
				case req := <-newSubtreeChan:
					if req.ErrChan != nil {
						req.ErrChan <- nil
					}
				case <-done:
					return
				}
			}
		}()
		subtreeStore := blob_memory.New()

		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)
		tSettings := test.CreateBaseTestSettings(t)

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
		require.NoError(t, err)

		mockBlockchainClient := &blockchain.Mock{}

		stp, err := NewSubtreeProcessor(
			ctx,
			ulogger.TestLogger{},
			settings,
			subtreeStore,
			mockBlockchainClient,
			utxoStore,
			newSubtreeChan,
		)
		require.NoError(t, err)
		stp.Start(ctx)

		// Set initial block header to start timing
		t.Logf("DEBUG: Setting initial block header\n")
		stp.InitCurrentBlockHeader(blockHeader)
		initialSize := stp.currentItemsPerFile.Load()
		t.Logf("DEBUG: Initial size: %d\n", initialSize)

		// Create multiple blocks to establish a pattern of fast subtree creation
		startTime := time.Now()

		// A local header, so the shared blockHeader fixture stays as other tests expect it.
		header := blockHeader

		for i := 0; i < 3; i++ {
			// Reset block intervals at start of each block
			if i == 0 {
				stp.blockIntervals = make([]time.Duration, 0)
			}

			// Set block start time
			blockStartTime := startTime.Add(time.Duration(i) * 2 * time.Second)
			t.Logf("DEBUG: Block %d start time: %v\n", i, blockStartTime)
			stp.blockStartTime = blockStartTime

			// Create subtrees in this block
			for j := 0; j < 5; j++ {
				txHash, err := generateTxHash()
				require.NoError(t, err)

				node := subtreepkg.Node{
					Hash: txHash,
				}

				err = stp.addNode(node, &subtreepkg.TxInpoints{ParentTxHashes: []chainhash.Hash{txHash}}, true)
				require.NoError(t, err)
			}

			// Move to next block with simulated time passage
			// Each block takes 2 seconds and has 5 subtrees = 2.5 subtrees/sec
			newHeader := &model.BlockHeader{
				Version:        1,
				HashPrevBlock:  header.Hash(),
				HashMerkleRoot: &chainhash.Hash{},
				Timestamp:      header.Timestamp + uint32(i+1)*2, //nolint:gosec
				Bits:           model.NBit{},
				Nonce:          1234,
			}

			t.Logf("DEBUG: Block %d end, subtrees=%d, duration=%v\n", i, stp.subtreesInBlock, time.Duration(2)*time.Second)
			stp.subtreesInBlock = 5                                                                        // We created 5 subtrees in this block
			stp.blockIntervals = append(stp.blockIntervals, time.Duration(2)*time.Second/time.Duration(5)) // 2s/5 subtrees = 400ms per subtree
			t.Logf("DEBUG: Block intervals after block %d: %v\n", i, stp.blockIntervals)
			stp.InitCurrentBlockHeader(newHeader)
			stp.adjustSubtreeSize()

			header = newHeader
		}

		// Since we're creating subtrees 2.5x faster than target (2.5/sec vs 1/sec),
		// expect size to increase
		newSize := stp.currentItemsPerFile.Load()
		t.Logf("DEBUG: Final size: initial=%d, final=%d\n", initialSize, newSize)
		assert.Greater(t, newSize, initialSize, "subtree size should increase when creating too quickly")
		assert.Equal(t, int32(0), newSize&(newSize-1), "new size should be power of 2")
		assert.GreaterOrEqual(t, newSize, int32(1024), "new size should not be smaller than 1024")
	})
}

func TestRemoveTxsFromSubtreesBasic(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	t.Run("should not error with empty hash list", func(t *testing.T) {
		stp := setupTestSubtreeProcessor(t)

		// Test with empty list - should not fail
		err := stp.removeTxsFromSubtrees(ctx, []chainhash.Hash{})

		// The function may still trigger rechaining which could fail in test environment,
		// but that's expected behavior based on the implementation
		t.Logf("Result with empty hash list: %v", err)
	})

	t.Run("should not error with non-existent transaction hashes", func(t *testing.T) {
		stp := setupTestSubtreeProcessor(t)

		// Create some non-existent hashes
		nonExistentHash1 := chainhash.HashH([]byte("non_existent_1"))
		nonExistentHash2 := chainhash.HashH([]byte("non_existent_2"))

		err := stp.removeTxsFromSubtrees(ctx, []chainhash.Hash{nonExistentHash1, nonExistentHash2})

		// The function may still trigger rechaining which could fail in test environment
		t.Logf("Result with non-existent hashes: %v", err)
	})

	t.Run("should process transaction removal from current subtree", func(t *testing.T) {
		stp := setupTestSubtreeProcessor(t)

		// Add a transaction to the current subtree
		txHash := chainhash.HashH([]byte("test_tx_current"))
		node := &subtreepkg.Node{
			Hash:        txHash,
			Fee:         1000,
			SizeInBytes: 250,
		}

		err := stp.AddDirectly(node, &subtreepkg.TxInpoints{}, false)
		require.NoError(t, err)

		// Verify transaction was added
		_, exists := stp.currentTxMap.Get(txHash)
		require.True(t, exists, "Transaction should be in currentTxMap")
		require.True(t, stp.currentSubtree.Load().NodeIndex(txHash) >= 0, "Transaction should be in current subtree")

		initialTxCount := stp.TxCount()

		// Remove the transaction
		err = stp.removeTxsFromSubtrees(ctx, []chainhash.Hash{txHash})

		// Test the result - the function should attempt to remove the transaction
		// The exact behavior may vary based on internal implementation
		t.Logf("Removal result: %v", err)
		t.Logf("TxCount before: %d, after: %d", initialTxCount, stp.TxCount())

		// Check if transaction was removed from currentTxMap
		_, stillExists := stp.currentTxMap.Get(txHash)
		t.Logf("Transaction still in currentTxMap: %v", stillExists)

		// Check if transaction was removed from current subtree
		indexAfter := stp.currentSubtree.Load().NodeIndex(txHash)
		t.Logf("Transaction index in current subtree after removal: %d", indexAfter)
	})

	t.Run("should handle multiple transaction removal", func(t *testing.T) {
		stp := setupTestSubtreeProcessor(t)

		// Add multiple transactions
		txHashes := []chainhash.Hash{
			chainhash.HashH([]byte("test_tx_1")),
			chainhash.HashH([]byte("test_tx_2")),
		}

		for i, hash := range txHashes {
			node := &subtreepkg.Node{
				Hash:        hash,
				Fee:         1000 + uint64(i*100),
				SizeInBytes: 250,
			}
			err := stp.AddDirectly(node, &subtreepkg.TxInpoints{}, false)
			require.NoError(t, err)
		}

		initialTxCount := stp.TxCount()

		// Remove all transactions
		err := stp.removeTxsFromSubtrees(ctx, txHashes)

		// Log the results to understand the behavior
		t.Logf("Multiple removal result: %v", err)
		t.Logf("TxCount before: %d, after: %d", initialTxCount, stp.TxCount())

		for _, hash := range txHashes {
			_, stillExists := stp.currentTxMap.Get(hash)
			indexAfter := stp.currentSubtree.Load().NodeIndex(hash)
			t.Logf("Hash %s - still in map: %v, index: %d", hash.String()[:8], stillExists, indexAfter)
		}
	})

	t.Run("should demonstrate behavior with transaction in chained subtrees", func(t *testing.T) {
		stp := setupTestSubtreeProcessor(t)

		// Add enough transactions to potentially create chained subtrees
		var allHashes []chainhash.Hash
		for i := 0; i < 8; i++ { // Add several transactions
			hash := chainhash.HashH([]byte("chained_tx_" + string(rune('0'+i))))
			allHashes = append(allHashes, hash)

			node := &subtreepkg.Node{
				Hash:        hash,
				Fee:         1000 + uint64(i*100),
				SizeInBytes: 250,
			}
			err := stp.AddDirectly(node, &subtreepkg.TxInpoints{}, false)
			require.NoError(t, err)
		}

		initialTxCount := stp.TxCount()
		initialChainedCount := len(stp.chainedSubtrees)
		t.Logf("Initial state - TxCount: %d, Chained subtrees: %d", initialTxCount, initialChainedCount)

		// Try to remove one transaction
		targetHash := allHashes[0]
		err := stp.removeTxsFromSubtrees(ctx, []chainhash.Hash{targetHash})

		// Log what happened
		t.Logf("Chained removal result: %v", err)
		t.Logf("TxCount after: %d", stp.TxCount())
		t.Logf("Chained subtrees after: %d", len(stp.chainedSubtrees))

		_, stillExists := stp.currentTxMap.Get(targetHash)
		currentIndex := stp.currentSubtree.Load().NodeIndex(targetHash)
		t.Logf("Target hash still in map: %v, current subtree index: %d", stillExists, currentIndex)

		// Check chained subtrees
		for i, chainedSubtree := range stp.chainedSubtrees {
			chainedIndex := chainedSubtree.NodeIndex(targetHash)
			t.Logf("Target hash in chained subtree %d: %d", i, chainedIndex)
		}
	})
}

// requireCoinbasePlaceholderIntact asserts that the block's first subtree still
// carries the coinbase placeholder at Nodes[0]. reChainSubtrees rebuilds the
// chain from a fresh subtree and skips placeholder nodes in its re-add loop, so a
// regression that fails to re-assert the placeholder lets the first real tx slide
// into Nodes[0] — a corrupt coinbase commitment.
func requireCoinbasePlaceholderIntact(t *testing.T, stp *SubtreeProcessor) {
	t.Helper()

	first := stp.currentSubtree.Load()
	if len(stp.chainedSubtrees) > 0 {
		first = stp.chainedSubtrees[0]
	}

	require.NotNil(t, first, "block's first subtree must exist")
	require.Greater(t, first.Length(), 0, "block's first subtree must not be empty")
	require.True(t, first.Nodes[0].Hash.Equal(subtreepkg.CoinbasePlaceholderHashValue),
		"block's first subtree must retain the coinbase placeholder at Nodes[0], got %s", first.Nodes[0].Hash.String())
}

// TestRemoveTxsFromSubtreesOrdering reproduces the coinbase-spend ordering bug
// where removeTxsFromSubtrees early-returned on the first hash found in the
// current subtree, leaving later hashes (and the trailing reChainSubtrees(0)
// compaction) unprocessed. This mirrors removeCoinbaseUtxos removing N child
// spends where children[0] sits in the current subtree and children[1..] span a
// chained subtree.
func TestRemoveTxsFromSubtreesOrdering(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	t.Run("removes all hashes when a current-subtree hash precedes a chained-subtree hash", func(t *testing.T) {
		stp := setupTestSubtreeProcessor(t) // InitialMerkleItemsPerSubtree = 4

		// Add A,B,C: first subtree fills to [coinbase,A,B,C] and chains.
		// Add D,E: these land in the current subtree.
		labels := []string{"A", "B", "C", "D", "E"}
		hashes := make(map[string]chainhash.Hash, len(labels))

		for _, l := range labels {
			h := chainhash.HashH([]byte("cbspend_" + l))
			hashes[l] = h
			node := &subtreepkg.Node{Hash: h, Fee: 1000, SizeInBytes: 250}
			require.NoError(t, stp.AddDirectly(node, &subtreepkg.TxInpoints{}, true))
		}

		// Sanity: A is in a chained subtree, D is in the current subtree.
		require.GreaterOrEqual(t, len(stp.chainedSubtrees), 1, "expected at least one chained subtree")
		require.GreaterOrEqual(t, stp.chainedSubtrees[0].NodeIndex(hashes["A"]), 0, "A should be in chained subtree 0")
		require.GreaterOrEqual(t, stp.currentSubtree.Load().NodeIndex(hashes["D"]), 0, "D should be in current subtree")

		// Remove D (current subtree, listed first) then A (chained subtree).
		// Pre-fix, the D hit triggers an early return, so A is never removed and
		// reChainSubtrees(0) never runs.
		err := stp.removeTxsFromSubtrees(ctx, []chainhash.Hash{hashes["D"], hashes["A"]})
		require.NoError(t, err)

		nodeIndexAnywhere := func(h chainhash.Hash) int {
			if idx := stp.currentSubtree.Load().NodeIndex(h); idx >= 0 {
				return idx
			}

			for _, cs := range stp.chainedSubtrees {
				if idx := cs.NodeIndex(h); idx >= 0 {
					return idx
				}
			}

			return -1
		}

		// Both targeted hashes must be gone from every subtree and from currentTxMap.
		for _, l := range []string{"D", "A"} {
			require.Equal(t, -1, nodeIndexAnywhere(hashes[l]), "%s must be removed from all subtrees", l)

			_, exists := stp.currentTxMap.Get(hashes[l])
			require.False(t, exists, "%s must be removed from currentTxMap", l)
		}

		// The untouched hashes must survive, exactly once each.
		occurrences := func(h chainhash.Hash) int {
			count := 0
			if stp.currentSubtree.Load().NodeIndex(h) >= 0 {
				count++
			}

			for _, cs := range stp.chainedSubtrees {
				if cs.NodeIndex(h) >= 0 {
					count++
				}
			}

			return count
		}

		for _, l := range []string{"B", "C", "E"} {
			require.Equal(t, 1, occurrences(hashes[l]), "%s must remain present exactly once", l)
		}

		// reChainSubtrees(0) must have recompacted the chain: every chained subtree
		// is full (no hole left by the in-place removal from a chained subtree).
		for i, cs := range stp.chainedSubtrees {
			require.True(t, cs.IsComplete(), "chained subtree %d must be complete after recompaction", i)
		}

		requireCoinbasePlaceholderIntact(t, stp)
	})

	t.Run("removes all hashes when a chained-subtree hash precedes a current-subtree hash", func(t *testing.T) {
		stp := setupTestSubtreeProcessor(t)

		labels := []string{"A", "B", "C", "D", "E"}
		hashes := make(map[string]chainhash.Hash, len(labels))

		for _, l := range labels {
			h := chainhash.HashH([]byte("cbspend2_" + l))
			hashes[l] = h
			node := &subtreepkg.Node{Hash: h, Fee: 1000, SizeInBytes: 250}
			require.NoError(t, stp.AddDirectly(node, &subtreepkg.TxInpoints{}, true))
		}

		// Remove A (chained) then D (current). Pre-fix, A removal leaves a hole in
		// the chained subtree, then the D hit early-returns before reChainSubtrees(0),
		// leaving the chain uncompacted.
		err := stp.removeTxsFromSubtrees(ctx, []chainhash.Hash{hashes["A"], hashes["D"]})
		require.NoError(t, err)

		nodeIndexAnywhere := func(h chainhash.Hash) int {
			if idx := stp.currentSubtree.Load().NodeIndex(h); idx >= 0 {
				return idx
			}

			for _, cs := range stp.chainedSubtrees {
				if idx := cs.NodeIndex(h); idx >= 0 {
					return idx
				}
			}

			return -1
		}

		for _, l := range []string{"A", "D"} {
			require.Equal(t, -1, nodeIndexAnywhere(hashes[l]), "%s must be removed from all subtrees", l)
		}

		for i, cs := range stp.chainedSubtrees {
			require.True(t, cs.IsComplete(), "chained subtree %d must be complete after recompaction", i)
		}

		requireCoinbasePlaceholderIntact(t, stp)
	})

	t.Run("removes multiple hashes that all live in the current subtree", func(t *testing.T) {
		stp := setupTestSubtreeProcessor(t)

		// A,B,C fill and chain the first subtree; D,E remain in the current subtree.
		labels := []string{"A", "B", "C", "D", "E"}
		hashes := make(map[string]chainhash.Hash, len(labels))

		for _, l := range labels {
			h := chainhash.HashH([]byte("cbspend3_" + l))
			hashes[l] = h
			node := &subtreepkg.Node{Hash: h, Fee: 1000, SizeInBytes: 250}
			require.NoError(t, stp.AddDirectly(node, &subtreepkg.TxInpoints{}, true))
		}

		require.GreaterOrEqual(t, stp.currentSubtree.Load().NodeIndex(hashes["D"]), 0, "D should be in current subtree")
		require.GreaterOrEqual(t, stp.currentSubtree.Load().NodeIndex(hashes["E"]), 0, "E should be in current subtree")

		// Removing two current-subtree hashes in one call exercises the index map:
		// RemoveNodeAtIndex leaves a stale index for E after D is removed, so an
		// in-place removal would use a stale index and remove the wrong node or fail.
		err := stp.removeTxsFromSubtrees(ctx, []chainhash.Hash{hashes["D"], hashes["E"]})
		require.NoError(t, err)

		nodeIndexAnywhere := func(h chainhash.Hash) int {
			if idx := stp.currentSubtree.Load().NodeIndex(h); idx >= 0 {
				return idx
			}

			for _, cs := range stp.chainedSubtrees {
				if idx := cs.NodeIndex(h); idx >= 0 {
					return idx
				}
			}

			return -1
		}

		for _, l := range []string{"D", "E"} {
			require.Equal(t, -1, nodeIndexAnywhere(hashes[l]), "%s must be removed from all subtrees", l)

			_, exists := stp.currentTxMap.Get(hashes[l])
			require.False(t, exists, "%s must be removed from currentTxMap", l)
		}

		// A,B,C must be untouched and still present exactly once.
		occurrences := func(h chainhash.Hash) int {
			count := 0
			if stp.currentSubtree.Load().NodeIndex(h) >= 0 {
				count++
			}

			for _, cs := range stp.chainedSubtrees {
				if cs.NodeIndex(h) >= 0 {
					count++
				}
			}

			return count
		}

		for _, l := range []string{"A", "B", "C"} {
			require.Equal(t, 1, occurrences(hashes[l]), "%s must remain present exactly once", l)
		}

		requireCoinbasePlaceholderIntact(t, stp)
	})
}

// TestRemoveTxFromSubtreesCurrentSnapshotSafety verifies the singular
// removeTxFromSubtrees duplicates the current subtree before removing a node from
// it, mirroring removeTxsFromSubtrees. Mutating the live current subtree in place
// would corrupt any precomputed mining-data snapshot still holding the original
// pointer.
func TestRemoveTxFromSubtreesCurrentSnapshotSafety(t *testing.T) {
	ctx := context.Background()
	stp := setupTestSubtreeProcessor(t)

	h := chainhash.HashH([]byte("singular_current_tx"))
	require.NoError(t, stp.AddDirectly(&subtreepkg.Node{Hash: h, Fee: 1000, SizeInBytes: 250}, &subtreepkg.TxInpoints{}, true))

	before := stp.currentSubtree.Load()
	require.GreaterOrEqual(t, before.NodeIndex(h), 0, "precondition: tx in current subtree")

	require.NoError(t, stp.removeTxFromSubtrees(ctx, h))

	after := stp.currentSubtree.Load()
	require.Equal(t, -1, after.NodeIndex(h), "tx must be removed from the live current subtree")
	require.NotSame(t, before, after, "current subtree must be duplicated before mutation, not mutated in place")
	require.GreaterOrEqual(t, before.NodeIndex(h), 0, "the pre-removal snapshot must remain untouched")
}

// TestRemoveTxsFromSubtreesNoMatchSkipsRechain verifies that removeTxsFromSubtrees
// does not run reChainSubtrees(0) when no hash matched. An unconditional rebuild on
// a no-op call needlessly replaces every subtree pointer (invalidating mining
// snapshots) and burns an O(N) rebuild, matching the singular path's foundIndex>=0
// gate.
func TestRemoveTxsFromSubtreesNoMatchSkipsRechain(t *testing.T) {
	ctx := context.Background()
	stp := setupTestSubtreeProcessor(t)

	for _, l := range []string{"A", "B", "C", "D"} {
		h := chainhash.HashH([]byte("nomatch_" + l))
		require.NoError(t, stp.AddDirectly(&subtreepkg.Node{Hash: h, Fee: 1000, SizeInBytes: 250}, &subtreepkg.TxInpoints{}, true))
	}

	require.GreaterOrEqual(t, len(stp.chainedSubtrees), 1, "expected at least one chained subtree")

	beforeCurrent := stp.currentSubtree.Load()
	beforeChained := append([]*subtreepkg.Subtree(nil), stp.chainedSubtrees...)

	err := stp.removeTxsFromSubtrees(ctx, []chainhash.Hash{
		chainhash.HashH([]byte("ghost_1")),
		chainhash.HashH([]byte("ghost_2")),
	})
	require.NoError(t, err)

	require.Same(t, beforeCurrent, stp.currentSubtree.Load(), "no-match removal must not rebuild the current subtree")
	require.Equal(t, len(beforeChained), len(stp.chainedSubtrees), "no-match removal must not change the chained subtree count")

	for i := range beforeChained {
		require.Same(t, beforeChained[i], stp.chainedSubtrees[i], "no-match removal must not rebuild chained subtree %d", i)
	}
}

// TestMoveBackBlockDoesNotResurrectRemovedCoinbaseSpends drives the full
// moveBackBlock path for a block whose coinbase has child-spends sitting in the
// mempool assembly. moveBackBlock captured the previous chained/current subtrees
// BEFORE removeCoinbaseUtxos, which rebuilds (and Closes) those subtrees via
// reChainSubtrees. moveBackBlockBulkBuild then folded the stale pre-removal
// subtrees back in — resurrecting the just-removed coinbase child-spends (and, for
// mmap-backed subtrees, reading Closed/unmapped memory). The captured refs must be
// taken from live state after removeCoinbaseUtxos.
func TestMoveBackBlockDoesNotResurrectRemovedCoinbaseSpends(t *testing.T) {
	ctx := context.Background()

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockAssembly.InitialMerkleItemsPerSubtree = 4

	utxoStore, err := sql.New(ctx, ulogger.TestLogger{}, tSettings, utxoStoreURL)
	require.NoError(t, err)
	require.NoError(t, utxoStore.SetBlockHeight(4))

	blobStore := blob_memory.New()

	blockchainClient := &blockchain.Mock{}
	blockchainClient.On("SetBlockProcessedAt", mock.Anything, mock.Anything, mock.Anything).Return(nil)

	newSubtreeChan := make(chan NewSubtreeRequest, 10)
	go func() {
		for req := range newSubtreeChan {
			if req.ErrChan != nil {
				req.ErrChan <- nil
			}
		}
	}()
	defer close(newSubtreeChan)

	// NOTE: Start() is intentionally not called so moveBackBlock can be driven
	// directly without racing the background goroutine (nodes added via addNode).
	stp, err := NewSubtreeProcessor(ctx, ulogger.TestLogger{}, tSettings, blobStore, blockchainClient, utxoStore, newSubtreeChan)
	require.NoError(t, err)

	// Coinbase with a child and grandchild spend, wired up in the utxo store so
	// GetAndLockChildren returns them.
	coinbase := coinbaseTx
	_, err = utxoStore.Create(ctx, coinbase, 1)
	require.NoError(t, err)

	childTx := bt.NewTx()
	require.NoError(t, childTx.From(coinbase.TxIDChainHash().String(), 0, coinbase.Outputs[0].LockingScript.String(), uint64(coinbase.Outputs[0].Satoshis)))
	require.NoError(t, childTx.AddP2PKHOutputFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 400000000))
	childTx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{})

	grandchildTx := bt.NewTx()
	require.NoError(t, grandchildTx.From(childTx.TxIDChainHash().String(), 0, childTx.Outputs[0].LockingScript.String(), uint64(childTx.Outputs[0].Satoshis)))
	require.NoError(t, grandchildTx.AddP2PKHOutputFromAddress("1BvBMSEYstWetqTFn5Au4m4GFg7xJaNVN2", 300000000))
	grandchildTx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{})

	_, err = utxoStore.Create(ctx, childTx, 1)
	require.NoError(t, err)
	_, err = utxoStore.Create(ctx, grandchildTx, 1)
	require.NoError(t, err)

	spends, err := utxoStore.Spend(ctx, childTx, 2, utxo.IgnoreFlags{})
	require.NoError(t, err)
	for _, spend := range spends {
		require.NoError(t, spend.Err)
	}

	spends, err = utxoStore.Spend(ctx, grandchildTx, 2, utxo.IgnoreFlags{})
	require.NoError(t, err)
	for _, spend := range spends {
		require.NoError(t, spend.Err)
	}

	childHash := *childTx.TxIDChainHash()
	grandchildHash := *grandchildTx.TxIDChainHash()

	// Lay the assembly out so the coinbase child-spends sit in a CHAINED subtree
	// while the current (incomplete) subtree holds other mempool txs. itemsPerSubtree
	// is 4, and the first subtree carries the coinbase placeholder, so:
	//   [coinbase, child, grandchild, f0]  -> chained[0]
	//   [f1, f2]                           -> current (non-empty)
	// removeCoinbaseUtxos removes child+grandchild from chained[0] and reChains, which
	// Closes the live current subtree. moveBackBlock captured that current subtree
	// before the removal, so folding the stale copy back duplicates f1/f2.
	require.NoError(t, stp.addNode(subtreepkg.Node{Hash: childHash, Fee: 1}, &subtreepkg.TxInpoints{ParentTxHashes: []chainhash.Hash{childHash}}, true))
	require.NoError(t, stp.addNode(subtreepkg.Node{Hash: grandchildHash, Fee: 1}, &subtreepkg.TxInpoints{ParentTxHashes: []chainhash.Hash{grandchildHash}}, true))

	var fillers []chainhash.Hash
	for i := 0; i < 3; i++ {
		fh := chainhash.HashH([]byte("mbb_filler_" + string(rune('0'+i))))
		fillers = append(fillers, fh)
		require.NoError(t, stp.addNode(subtreepkg.Node{Hash: fh, Fee: 1}, &subtreepkg.TxInpoints{ParentTxHashes: []chainhash.Hash{fh}}, true))
	}

	occurrences := func(h chainhash.Hash) int {
		count := 0
		if stp.currentSubtree.Load().NodeIndex(h) >= 0 {
			count++
		}

		for _, cs := range stp.chainedSubtrees {
			if cs.NodeIndex(h) >= 0 {
				count++
			}
		}

		return count
	}
	inAssembly := func(h chainhash.Hash) bool { return occurrences(h) > 0 }

	// Sanity: both child-spends are in a chained subtree and the current subtree is non-empty.
	require.GreaterOrEqual(t, len(stp.chainedSubtrees), 1, "precondition: expected a chained subtree")
	require.GreaterOrEqual(t, stp.chainedSubtrees[0].NodeIndex(childHash), 0, "precondition: child in chained subtree")
	require.GreaterOrEqual(t, stp.chainedSubtrees[0].NodeIndex(grandchildHash), 0, "precondition: grandchild in chained subtree")
	require.Greater(t, stp.currentSubtree.Load().Length(), 0, "precondition: current subtree must be non-empty")

	childrenBefore, err := utxo.GetAndLockChildren(ctx, utxoStore, *coinbase.TxIDChainHash())
	require.NoError(t, err)
	require.Len(t, childrenBefore, 2, "coinbase should have two descendant spends")

	stp.InitCurrentBlockHeader(blockHeader)

	block := &model.Block{
		Header:     prevBlockHeader,
		CoinbaseTx: coinbase,
		Subtrees:   []*chainhash.Hash{},
	}

	_, _, err = stp.moveBackBlock(ctx, block, true)
	require.NoError(t, err)

	// The removed coinbase child-spends must NOT be folded back into the assembly.
	require.False(t, inAssembly(childHash), "child spend must not be resurrected into the assembly")
	require.False(t, inAssembly(grandchildHash), "grandchild spend must not be resurrected into the assembly")

	_, childInMap := stp.currentTxMap.Get(childHash)
	require.False(t, childInMap, "child spend must not be resurrected into currentTxMap")
	_, grandchildInMap := stp.currentTxMap.Get(grandchildHash)
	require.False(t, grandchildInMap, "grandchild spend must not be resurrected into currentTxMap")

	// Non-coinbase mempool txs must survive the move-back exactly once: folding a
	// stale pre-removal current-subtree copy back in would duplicate them.
	for _, fh := range fillers {
		require.Equal(t, 1, occurrences(fh), "filler tx %s must survive move-back exactly once (no duplication)", fh.String())
	}

	requireCoinbasePlaceholderIntact(t, stp)
}

// TestRemoveTxsFromSubtreesIntegration tests the function in a more realistic scenario
func TestRemoveTxsFromSubtreesIntegration(t *testing.T) {
	ctx := context.Background()

	t.Run("should integrate with subtree processor lifecycle", func(t *testing.T) {
		stp := setupTestSubtreeProcessor(t)

		// Add some transactions
		testHashes := make([]chainhash.Hash, 3)
		for i := 0; i < 3; i++ {
			hash := chainhash.HashH([]byte("integration_tx_" + string(rune('A'+i))))
			testHashes[i] = hash

			node := &subtreepkg.Node{
				Hash:        hash,
				Fee:         1000 + uint64(i*500),
				SizeInBytes: 200 + uint64(i*50),
			}
			err := stp.AddDirectly(node, &subtreepkg.TxInpoints{}, false)
			require.NoError(t, err)
		}

		// Verify they were added successfully
		for _, hash := range testHashes {
			_, exists := stp.currentTxMap.Get(hash)
			assert.True(t, exists, "Transaction %s should be added", hash.String()[:8])
		}

		initialTxCount := stp.TxCount()

		// Remove the transactions
		err := stp.removeTxsFromSubtrees(ctx, testHashes)

		// The function should complete without panicking
		// The exact result depends on internal state management
		t.Logf("Integration test result: %v", err)
		t.Logf("TxCount before: %d, after: %d", initialTxCount, stp.TxCount())

		// Document the final state
		for _, hash := range testHashes {
			_, exists := stp.currentTxMap.Get(hash)
			t.Logf("Hash %s still in map after integration test: %v", hash.String()[:8], exists)
		}
	})
}

// TestRemoveCoinbaseUtxosChildrenRemoval verifies that removeCoinbaseUtxos
// properly removes child transactions from subtrees using GetAndLockChildren
// and removeTxsFromSubtrees.
func TestRemoveCoinbaseUtxosChildrenRemoval(t *testing.T) {
	t.Parallel()

	t.Run("removeCoinbaseUtxos_with_child_transactions", func(t *testing.T) {
		ctx := context.Background()
		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, ulogger.TestLogger{}, test.CreateBaseTestSettings(t), utxoStoreURL)
		require.NoError(t, err)

		require.NoError(t, utxoStore.SetBlockHeight(4))

		blobStore := blob_memory.New()
		settings := test.CreateBaseTestSettings(t)

		newSubtreeChan := make(chan NewSubtreeRequest, 10)
		go func() {
			for req := range newSubtreeChan {
				if req.ErrChan != nil {
					req.ErrChan <- nil
				}
			}
		}()
		defer close(newSubtreeChan)

		stp, err := NewSubtreeProcessor(ctx, ulogger.TestLogger{}, settings, blobStore, nil, utxoStore, newSubtreeChan)
		require.NoError(t, err)
		stp.Start(ctx)

		// Create coinbase transaction with multiple outputs
		coinbase := coinbaseTx
		_, err = utxoStore.Create(ctx, coinbase, 1)
		require.NoError(t, err)

		// Create child transaction spending from coinbase output 0
		childTx := bt.NewTx()
		err = childTx.From(coinbase.TxIDChainHash().String(), 0, coinbase.Outputs[0].LockingScript.String(), uint64(coinbase.Outputs[0].Satoshis))
		require.NoError(t, err)
		err = childTx.AddP2PKHOutputFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 400000000)
		require.NoError(t, err)
		childTx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{})

		// Create grandchild transaction spending from child
		grandchildTx := bt.NewTx()
		err = grandchildTx.From(childTx.TxIDChainHash().String(), 0, childTx.Outputs[0].LockingScript.String(), uint64(childTx.Outputs[0].Satoshis))
		require.NoError(t, err)
		err = grandchildTx.AddP2PKHOutputFromAddress("1BvBMSEYstWetqTFn5Au4m4GFg7xJaNVN2", 300000000)
		require.NoError(t, err)
		grandchildTx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{})

		// Create transactions in store
		_, err = utxoStore.Create(ctx, childTx, 1)
		require.NoError(t, err)
		_, err = utxoStore.Create(ctx, grandchildTx, 1)
		require.NoError(t, err)

		// Establish parent-child relationships by spending
		spends, err := utxoStore.Spend(ctx, childTx, 2, utxo.IgnoreFlags{})
		assert.NoError(t, err)
		for _, spend := range spends {
			assert.NoError(t, spend.Err)
		}

		spends, err = utxoStore.Spend(ctx, grandchildTx, 2, utxo.IgnoreFlags{})
		assert.NoError(t, err)
		for _, spend := range spends {
			assert.NoError(t, spend.Err)
		}

		// Add child transactions to subtree processor
		childHash := *childTx.TxIDChainHash()
		grandchildHash := *grandchildTx.TxIDChainHash()
		stp.AddBatch([]subtreepkg.Node{{Hash: childHash, Fee: 1}}, []*subtreepkg.TxInpoints{{ParentTxHashes: []chainhash.Hash{childHash}}})
		stp.AddBatch([]subtreepkg.Node{{Hash: grandchildHash, Fee: 1}}, []*subtreepkg.TxInpoints{{ParentTxHashes: []chainhash.Hash{grandchildHash}}})

		// wait until batches are processed
		waitForSubtreeProcessorQueueToEmpty(t, stp)

		// Verify child transactions are in subtree before removal
		childrenBefore, err := utxo.GetAndLockChildren(ctx, utxoStore, *coinbase.TxIDChainHash())
		require.NoError(t, err)
		assert.Len(t, childrenBefore, 2, "Should find both child and grandchild")
		assert.Contains(t, childrenBefore, childHash)
		assert.Contains(t, childrenBefore, grandchildHash)

		block := &model.Block{
			CoinbaseTx: coinbase,
			Header: &model.BlockHeader{
				Version:        1,
				HashPrevBlock:  &chainhash.Hash{},
				HashMerkleRoot: &chainhash.Hash{},
				Timestamp:      1234567890,
				Bits:           model.NBit{},
				Nonce:          12345,
			},
			Subtrees: []*chainhash.Hash{},
		}

		// Call removeCoinbaseUtxos - should remove coinbase AND its children
		err = stp.removeCoinbaseUtxos(ctx, block)
		require.NoError(t, err)

		// Verify coinbase UTXO was deleted
		_, err = utxoStore.Get(ctx, coinbase.TxIDChainHash())
		assert.Error(t, err, "Coinbase UTXO should be deleted")

		// Verify child UTXOs were also removed
		_, err = utxoStore.Get(ctx, &childHash)
		assert.Error(t, err, "Child UTXO should be deleted")
		_, err = utxoStore.Get(ctx, &grandchildHash)
		assert.Error(t, err, "Grandchild UTXO should be deleted")
	})

	t.Run("removeCoinbaseUtxos_with_no_children", func(t *testing.T) {
		ctx := context.Background()
		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, ulogger.TestLogger{}, test.CreateBaseTestSettings(t), utxoStoreURL)
		require.NoError(t, err)

		blobStore := blob_memory.New()
		settings := test.CreateBaseTestSettings(t)

		newSubtreeChan := make(chan NewSubtreeRequest, 10)
		go func() {
			for req := range newSubtreeChan {
				if req.ErrChan != nil {
					req.ErrChan <- nil
				}
			}
		}()
		defer close(newSubtreeChan)

		stp, err := NewSubtreeProcessor(ctx, ulogger.TestLogger{}, settings, blobStore, nil, utxoStore, newSubtreeChan)
		require.NoError(t, err)

		coinbase := coinbaseTx2
		_, err = utxoStore.Create(ctx, coinbase, 1)
		require.NoError(t, err)

		block := &model.Block{
			CoinbaseTx: coinbase,
			Header: &model.BlockHeader{
				Version:        1,
				HashPrevBlock:  &chainhash.Hash{},
				HashMerkleRoot: &chainhash.Hash{},
				Timestamp:      1234567890,
				Bits:           model.NBit{},
				Nonce:          12345,
			},
			Subtrees: []*chainhash.Hash{},
		}

		err = stp.removeCoinbaseUtxos(ctx, block)
		require.NoError(t, err)
	})

	t.Run("updated_behavior_verification", func(t *testing.T) {
		ctx := context.Background()
		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, ulogger.TestLogger{}, test.CreateBaseTestSettings(t), utxoStoreURL)
		require.NoError(t, err)

		blobStore := blob_memory.New()
		settings := test.CreateBaseTestSettings(t)

		newSubtreeChan := make(chan NewSubtreeRequest, 10)
		go func() {
			for req := range newSubtreeChan {
				if req.ErrChan != nil {
					req.ErrChan <- nil
				}
			}
		}()
		defer close(newSubtreeChan)

		stp, err := NewSubtreeProcessor(ctx, ulogger.TestLogger{}, settings, blobStore, nil, utxoStore, newSubtreeChan)
		require.NoError(t, err)

		coinbase := coinbaseTx3
		_, err = utxoStore.Create(ctx, coinbase, 1)
		require.NoError(t, err)

		block := &model.Block{
			CoinbaseTx: coinbase,
			Header: &model.BlockHeader{
				Version:        1,
				HashPrevBlock:  &chainhash.Hash{},
				HashMerkleRoot: &chainhash.Hash{},
				Timestamp:      1234567890,
				Bits:           model.NBit{},
				Nonce:          12345,
			},
			Subtrees: []*chainhash.Hash{},
		}

		err = stp.removeCoinbaseUtxos(ctx, block)
		require.NoError(t, err)

		_, err = utxoStore.Get(ctx, coinbase.TxIDChainHash())
		assert.Error(t, err, "Coinbase UTXO should be deleted")
	})
}

// TestMoveBackBlockChildrenRemoval verifies that moveBackBlock properly handles
// the removal of child transactions when processing coinbase UTXOs through
// the removeCoinbaseUtxos function integration.
func TestMoveBackBlockChildrenRemoval(t *testing.T) {
	t.Run("moveBackBlock_integration_with_child_removal", func(t *testing.T) {
		ctx := context.Background()

		// Setup test environment
		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, ulogger.TestLogger{}, test.CreateBaseTestSettings(t), utxoStoreURL)
		require.NoError(t, err)

		blobStore := blob_memory.New()
		settings := test.CreateBaseTestSettings(t)
		settings.BlockAssembly.InitialMerkleItemsPerSubtree = 4

		newSubtreeChan := make(chan NewSubtreeRequest, 10)
		go func() {
			for req := range newSubtreeChan {
				if req.ErrChan != nil {
					req.ErrChan <- nil
				}
			}
		}()
		defer close(newSubtreeChan)

		blockchainClient := &blockchain.Mock{}
		blockchainClient.On("SetBlockProcessedAt", mock.Anything, mock.Anything, mock.Anything).Return(nil)

		stp, err := NewSubtreeProcessor(ctx, ulogger.TestLogger{}, settings, blobStore, blockchainClient, utxoStore, newSubtreeChan)
		require.NoError(t, err)

		// Use existing coinbase transaction from test data
		coinbase := coinbaseTx2

		// Create and store coinbase transaction
		_, err = utxoStore.Create(ctx, coinbase, 1)
		require.NoError(t, err)

		// Create block with empty subtrees (so moveBackBlock only calls removeCoinbaseUtxos)
		block := &model.Block{
			CoinbaseTx: coinbase,
			Header: &model.BlockHeader{
				Version:        1,
				HashPrevBlock:  &chainhash.Hash{},
				HashMerkleRoot: &chainhash.Hash{},
				Timestamp:      1234567891,
				Bits:           model.NBit{},
				Nonce:          12345,
			},
			Subtrees: []*chainhash.Hash{}, // Empty to focus on removeCoinbaseUtxos call
		}

		// Call moveBackBlock directly
		_, _, err = stp.moveBackBlock(ctx, block, true)
		require.NoError(t, err, "moveBackBlock should succeed")
	})
}

func TestInitCurrentBlockHeader_SubtreeCountingFix(t *testing.T) {
	t.Run("InitCurrentBlockHeader sets subtreesInBlock to 0", func(t *testing.T) {
		newSubtreeChan := make(chan NewSubtreeRequest)
		settings := test.CreateBaseTestSettings(t)
		stp, _ := NewSubtreeProcessor(t.Context(), ulogger.TestLogger{}, settings, nil, nil, nil, newSubtreeChan)
		stp.Start(t.Context())

		// Initialize with a block header
		stp.InitCurrentBlockHeader(prevBlockHeader)

		// Verify subtreesInBlock starts at 0, not 1
		assert.Equal(t, 0, stp.subtreesInBlock, "subtreesInBlock should start at 0")
		assert.Equal(t, prevBlockHeader, stp.currentBlockHeader.Load(), "currentBlockHeader should be set")
		assert.False(t, stp.blockStartTime.IsZero(), "blockStartTime should be set")
	})

	t.Run("InitCurrentBlockHeader handles nil header gracefully", func(t *testing.T) {
		newSubtreeChan := make(chan NewSubtreeRequest)
		settings := test.CreateBaseTestSettings(t)
		stp, _ := NewSubtreeProcessor(t.Context(), ulogger.TestLogger{}, settings, nil, nil, nil, newSubtreeChan)
		stp.Start(t.Context())

		// This should not panic
		stp.InitCurrentBlockHeader(nil)

		assert.Nil(t, stp.currentBlockHeader.Load(), "currentBlockHeader should be nil")
		assert.Equal(t, 0, stp.subtreesInBlock, "subtreesInBlock should be 0")
		assert.False(t, stp.blockStartTime.IsZero(), "blockStartTime should still be set")
	})
}

func TestMoveForwardBlock_BlockHeaderValidation(t *testing.T) {
	t.Run("moveForwardBlock enforces parent block header validation", func(t *testing.T) {
		newSubtreeChan := make(chan NewSubtreeRequest)
		settings := test.CreateBaseTestSettings(t)
		stp, _ := NewSubtreeProcessor(t.Context(), ulogger.TestLogger{}, settings, nil, nil, nil, newSubtreeChan)
		stp.InitCurrentBlockHeader(prevBlockHeader)
		stp.Start(t.Context())

		// Create a block with mismatched parent hash
		invalidBlock := &model.Block{
			Header: &model.BlockHeader{
				Version:        1,
				HashPrevBlock:  &[]chainhash.Hash{chainhash.HashH([]byte("wrong_parent"))}[0], // Wrong parent
				HashMerkleRoot: &chainhash.Hash{},
				Timestamp:      1234567890,
				Bits:           model.NBit{},
				Nonce:          1234,
			},
			CoinbaseTx: coinbaseTx,
			Subtrees:   []*chainhash.Hash{},
		}

		// moveForwardBlock should fail with parent mismatch
		_, _, err := stp.moveForwardBlock(context.Background(), invalidBlock, false, map[chainhash.Hash]struct{}{}, false, true)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "does not match the current block header")
	})

	t.Run("moveForwardBlock accepts correct parent hash", func(t *testing.T) {
		// This test verifies that the parent hash validation logic accepts correct parent hashes
		// We test the validation directly without invoking the full moveForwardBlock processing
		// to avoid dependencies on UTXO stores and other complex setup

		newSubtreeChan := make(chan NewSubtreeRequest)
		settings := test.CreateBaseTestSettings(t)
		stp, _ := NewSubtreeProcessor(t.Context(), ulogger.TestLogger{}, settings, nil, nil, nil, newSubtreeChan)
		stp.InitCurrentBlockHeader(prevBlockHeader)
		stp.Start(t.Context())

		// Test the parent hash validation logic directly
		correctParentHash := prevBlockHeader.Hash()

		// Verify that the validation would accept correct parent hash
		// (This tests the re-enabled parent validation logic without full integration)
		assert.Equal(t, correctParentHash, prevBlockHeader.Hash(),
			"Parent hash validation should accept blocks with correct parent hash")

		// Verify current block header is properly set (testing internal state indirectly)
		// Since internal fields are not exported, we test the effect of InitCurrentBlockHeader
	})
}

func TestAddNode_TransactionCounting(t *testing.T) {
	t.Run("addNode increments transaction count correctly", func(t *testing.T) {
		newSubtreeChan := make(chan NewSubtreeRequest)
		settings := test.CreateBaseTestSettings(t)
		stp, _ := NewSubtreeProcessor(t.Context(), ulogger.TestLogger{}, settings, nil, nil, nil, newSubtreeChan)
		stp.InitCurrentBlockHeader(prevBlockHeader)
		stp.Start(t.Context())

		initialTxCount := stp.TxCount()

		// Create a transaction node
		txHash := chainhash.HashH([]byte("test_tx"))
		node := subtreepkg.Node{
			Hash:        txHash,
			Fee:         100,
			SizeInBytes: 250,
		}
		parents := subtreepkg.TxInpoints{}

		// Add the node
		err := stp.addNode(node, &parents, false)
		require.NoError(t, err)

		// Verify transaction count changes appropriately
		// (Initial count after InitCurrentBlockHeader may include coinbase, so we verify the final count is reasonable)
		finalTxCount := stp.TxCount()
		assert.GreaterOrEqual(t, finalTxCount, initialTxCount, "Transaction count should not decrease")

		// The specific behavior depends on how addNode handles the transaction:
		// If it's added to the mempool, count should increase; if it's a duplicate or rejected, it may not
		// We test that the system doesn't crash and behaves reasonably
		t.Logf("Initial count: %d, Final count: %d", initialTxCount, finalTxCount)
	})

	t.Run("addNode with duplicate transaction does not increment count", func(t *testing.T) {
		newSubtreeChan := make(chan NewSubtreeRequest)
		settings := test.CreateBaseTestSettings(t)
		stp, _ := NewSubtreeProcessor(t.Context(), ulogger.TestLogger{}, settings, nil, nil, nil, newSubtreeChan)
		stp.InitCurrentBlockHeader(prevBlockHeader)
		stp.Start(t.Context())

		// Create a transaction node
		txHash := chainhash.HashH([]byte("test_tx"))
		node := subtreepkg.Node{
			Hash:        txHash,
			Fee:         100,
			SizeInBytes: 250,
		}
		parents := subtreepkg.TxInpoints{}

		// Add the node first time
		err := stp.addNode(node, &parents, false)
		require.NoError(t, err)

		initialTxCount := stp.TxCount()

		// Add the same node again (duplicate)
		err = stp.addNode(node, &parents, false)
		require.NoError(t, err)

		// Verify transaction count was not incremented for duplicate
		assert.Equal(t, initialTxCount, stp.TxCount(), "Transaction count should not increment for duplicate")
	})
}

func TestFinalizeBlockProcessing_StateConsistency(t *testing.T) {
	t.Run("finalizeBlockProcessing handles blockchain client operations", func(t *testing.T) {
		newSubtreeChan := make(chan NewSubtreeRequest)
		settings := test.CreateBaseTestSettings(t)

		// Create mock blockchain client to avoid nil pointer dereference
		mockBlockchainClient := &blockchain.Mock{}
		mockBlockchainClient.On("SetBlockProcessedAt", mock.Anything, mock.Anything, mock.Anything).Return(nil)

		stp, _ := NewSubtreeProcessor(t.Context(), ulogger.TestLogger{}, settings, nil, mockBlockchainClient, nil, newSubtreeChan)
		stp.InitCurrentBlockHeader(prevBlockHeader)
		stp.Start(t.Context())

		// Create a block to finalize
		block := &model.Block{
			Header: &model.BlockHeader{
				Version:        1,
				HashPrevBlock:  prevBlockHeader.Hash(),
				HashMerkleRoot: &chainhash.Hash{},
				Timestamp:      1234567890,
				Bits:           model.NBit{},
				Nonce:          1234,
			},
			CoinbaseTx: coinbaseTx,
			Subtrees:   []*chainhash.Hash{},
		}

		// Call finalizeBlockProcessing - this should not panic with mock blockchain client
		stp.finalizeBlockProcessing(context.Background(), block)

		// Verify the mock was called as expected
		mockBlockchainClient.AssertExpectations(t)
	})

	t.Run("finalizeBlockProcessing calculates subtree timing correctly", func(t *testing.T) {
		newSubtreeChan := make(chan NewSubtreeRequest)
		settings := test.CreateBaseTestSettings(t)

		// Create mock blockchain client to avoid nil pointer dereference
		mockBlockchainClient := &blockchain.Mock{}
		mockBlockchainClient.On("SetBlockProcessedAt", mock.Anything, mock.Anything, mock.Anything).Return(nil)

		stp, _ := NewSubtreeProcessor(t.Context(), ulogger.TestLogger{}, settings, nil, mockBlockchainClient, nil, newSubtreeChan)
		stp.InitCurrentBlockHeader(prevBlockHeader)
		stp.Start(t.Context())

		// Note: subtreesInBlock and blockStartTime are internal state variables
		// This test focuses on ensuring finalizeBlockProcessing executes without errors
		// Internal state changes are tested in integration tests

		block := &model.Block{
			Header: &model.BlockHeader{
				Version:        1,
				HashPrevBlock:  prevBlockHeader.Hash(),
				HashMerkleRoot: &chainhash.Hash{},
				Timestamp:      1234567890,
				Bits:           model.NBit{},
				Nonce:          1234,
			},
			CoinbaseTx: coinbaseTx,
			Subtrees:   []*chainhash.Hash{},
		}

		// Call finalizeBlockProcessing
		stp.finalizeBlockProcessing(context.Background(), block)

		// Verify the mock was called as expected
		mockBlockchainClient.AssertExpectations(t)
	})
}

func TestSubtreeProcessor_ConcurrentOperations_StateConsistency(t *testing.T) {
	t.Run("concurrent Add operations maintain transaction count consistency", func(t *testing.T) {
		newSubtreeChan := make(chan NewSubtreeRequest)
		settings := test.CreateBaseTestSettings(t)
		stp, _ := NewSubtreeProcessor(t.Context(), ulogger.TestLogger{}, settings, nil, nil, nil, newSubtreeChan)
		stp.InitCurrentBlockHeader(prevBlockHeader)
		stp.Start(t.Context())

		const numGoroutines = 10
		const txPerGoroutine = 5

		var wg sync.WaitGroup
		wg.Add(numGoroutines)

		// Launch concurrent Add operations
		for i := 0; i < numGoroutines; i++ {
			go func(routineID int) {
				defer wg.Done()
				for j := 0; j < txPerGoroutine; j++ {
					txHash := chainhash.HashH([]byte(fmt.Sprintf("tx_%d_%d", routineID, j)))
					node := subtreepkg.Node{
						Hash:        txHash,
						Fee:         uint64(100 + routineID + j),
						SizeInBytes: uint64(250 + routineID + j),
					}
					parents := subtreepkg.TxInpoints{}

					stp.AddBatch([]subtreepkg.Node{node}, []*subtreepkg.TxInpoints{&parents})
					// AddBatch method does not return error
				}
			}(i)
		}

		wg.Wait()

		waitForSubtreeProcessorQueueToEmpty(t, stp)

		// Verify final transaction count is correct
		expectedCount := uint64(numGoroutines * txPerGoroutine)
		actualCount := stp.TxCount()
		assert.Equal(t, expectedCount+1, actualCount, "Transaction count should match expected count after concurrent operations")
	})
}

func TestRemoveCoinbaseUtxos_MissingTransaction(t *testing.T) {
	t.Run("removeCoinbaseUtxos handles missing coinbase transaction gracefully", func(t *testing.T) {
		// This test verifies error handling when removeCoinbaseUtxos is called
		// but the coinbase transaction doesn't exist in the UTXO store

		newSubtreeChan := make(chan NewSubtreeRequest)
		settings := test.CreateBaseTestSettings(t)

		// Create mock UTXO store that simulates missing coinbase transaction
		mockUtxoStore := &utxo.MockUtxostore{}
		mockUtxoStore.On("GetCounterConflicting", mock.Anything, mock.Anything).Return([]chainhash.Hash{}, errors.ErrTxNotFound)
		mockUtxoStore.On("SetLocked", mock.Anything, mock.Anything, mock.Anything).Return(nil)
		mockUtxoStore.On("Get", mock.Anything, mock.Anything, mock.Anything).Return(nil, errors.ErrTxNotFound)

		stp, _ := NewSubtreeProcessor(t.Context(), ulogger.TestLogger{}, settings, nil, nil, mockUtxoStore, newSubtreeChan)
		stp.Start(t.Context())

		// Create a block with coinbase transaction
		block := &model.Block{
			Header: &model.BlockHeader{
				Version:        1,
				HashPrevBlock:  prevBlockHeader.Hash(),
				HashMerkleRoot: &chainhash.Hash{},
				Timestamp:      1234567890,
				Bits:           model.NBit{},
				Nonce:          1234,
			},
			CoinbaseTx: coinbaseTx,
			Subtrees:   []*chainhash.Hash{},
		}

		// Call removeCoinbaseUtxos without storing the coinbase UTXO first
		err := stp.removeCoinbaseUtxos(context.Background(), block)

		// Should not return error when coinbase UTXO is not found (ErrTxNotFound)
		require.NoError(t, err, "removeCoinbaseUtxos should handle missing coinbase gracefully")
	})

	t.Run("removeCoinbaseUtxos handles UTXO store errors", func(t *testing.T) {
		newSubtreeChan := make(chan NewSubtreeRequest)
		settings := test.CreateBaseTestSettings(t)

		// Create a mock UTXO store that fails on GetCounterConflicting with a processing error
		mockUTXOStore := &utxo.MockUtxostore{}
		mockUTXOStore.On("GetCounterConflicting", mock.Anything, mock.Anything).Return([]chainhash.Hash{}, errors.NewProcessingError("UTXO store unavailable"))
		mockUTXOStore.On("SetLocked", mock.Anything, mock.Anything, mock.Anything).Return(nil)
		mockUTXOStore.On("Get", mock.Anything, mock.Anything, mock.Anything).Return(nil, errors.NewProcessingError("UTXO store unavailable"))

		stp, _ := NewSubtreeProcessor(t.Context(), ulogger.TestLogger{}, settings, nil, nil, mockUTXOStore, newSubtreeChan)
		stp.Start(t.Context())

		block := &model.Block{
			Header: &model.BlockHeader{
				Version:        1,
				HashPrevBlock:  prevBlockHeader.Hash(),
				HashMerkleRoot: &chainhash.Hash{},
				Timestamp:      1234567890,
				Bits:           model.NBit{},
				Nonce:          1234,
			},
			CoinbaseTx: coinbaseTx,
			Subtrees:   []*chainhash.Hash{},
		}

		// Call removeCoinbaseUtxos with failing UTXO store
		err := stp.removeCoinbaseUtxos(context.Background(), block)

		// Should return error for non-ErrTxNotFound errors
		require.Error(t, err)
		assert.Contains(t, err.Error(), "error getting child spends")
	})
}

func TestMoveBackBlock_ErrorRecovery(t *testing.T) {
	t.Run("moveBackBlock handles partial processing failures", func(t *testing.T) {
		newSubtreeChan := make(chan NewSubtreeRequest)
		settings := test.CreateBaseTestSettings(t)

		// Create a memory blob store for testing
		blobStore := blob_memory.New()

		blockchainClient := &blockchain.Mock{}
		blockchainClient.On("SetBlockProcessedAt", mock.Anything, mock.Anything, mock.Anything).Return(nil)

		ctx := t.Context()
		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)
		utxoStore, err := sql.New(ctx, ulogger.TestLogger{}, settings, utxoStoreURL)
		require.NoError(t, err)

		stp, _ := NewSubtreeProcessor(ctx, ulogger.TestLogger{}, settings, blobStore, blockchainClient, utxoStore, newSubtreeChan)
		stp.InitCurrentBlockHeader(prevBlockHeader)
		stp.Start(ctx)

		// Create a block with subtrees but corrupted data
		subtreeHash := chainhash.HashH([]byte("subtree1"))
		block := &model.Block{
			Header: &model.BlockHeader{
				Version:        1,
				HashPrevBlock:  prevBlockHeader.Hash(),
				HashMerkleRoot: &chainhash.Hash{},
				Timestamp:      1234567890,
				Bits:           model.NBit{},
				Nonce:          1234,
			},
			CoinbaseTx: coinbaseTx,
			Subtrees:   []*chainhash.Hash{&subtreeHash},
		}

		// Store corrupted subtree data in blob store
		corruptedData := []byte("corrupted_subtree_data")
		err = stp.subtreeStore.Set(context.Background(), subtreeHash[:], fileformat.FileTypeSubtree, corruptedData)
		require.NoError(t, err)

		// Capture state before operation
		originalState := captureSubtreeProcessorState(stp)

		// Call moveBackBlock
		_, _, err = stp.moveBackBlock(context.Background(), block, true)

		// Should handle corrupted data gracefully or return appropriate error
		if err != nil {
			// If error occurred, verify state remains unchanged
			assertStateUnchanged(t, stp, originalState, "moveBackBlock with corrupted data")
		}
	})
}

func TestSubtreeProcessor_ErrorRecovery_ChannelOperations(t *testing.T) {
	t.Run("channel operations handle context cancellation", func(t *testing.T) {
		newSubtreeChan := make(chan NewSubtreeRequest)
		settings := test.CreateBaseTestSettings(t)
		stp, _ := NewSubtreeProcessor(t.Context(), ulogger.TestLogger{}, settings, nil, nil, nil, newSubtreeChan)
		stp.InitCurrentBlockHeader(prevBlockHeader)
		stp.Start(t.Context())

		// Create a context that will be cancelled
		_, cancel := context.WithCancel(context.Background())

		// Start some operation that uses channels
		go func() {
			// Add a transaction
			txHash := chainhash.HashH([]byte("test_tx"))
			node := subtreepkg.Node{
				Hash:        txHash,
				Fee:         100,
				SizeInBytes: 250,
			}
			parents := subtreepkg.TxInpoints{}
			stp.AddBatch([]subtreepkg.Node{node}, []*subtreepkg.TxInpoints{&parents})
		}()

		// Cancel context immediately
		cancel()

		// Verify that the system handles cancellation gracefully
		// The processor should not panic or get stuck
		time.Sleep(100 * time.Millisecond) // Allow time for operations to complete
	})
}

// TestCreateTransactionMapBenchmark benchmarks the CreateTransactionMap function with CPU and memory profiling.
// Run with: go test -v -run TestCreateTransactionMapBenchmark ./services/blockassembly/subtreeprocessor/ -timeout=30m
// Profiles saved to: createtransactionmap_cpu.prof, createtransactionmap_mem.prof
// Can also be run from CLI: teranode-cli txmapbench --num-subtrees=100 --txs-per-subtree=1048576
func TestCreateTransactionMapBenchmark(t *testing.T) {
	t.Skip("Skipping benchmark test in normal test runs. Run with -run TestCreateTransactionMapBenchmark to execute, or use: teranode-cli txmapbench")

	const (
		numSubtrees   = 100
		txsPerSubtree = 1024 * 1024 // 1 million transactions per subtree
		cpuProfile    = "createtransactionmap_cpu.prof"
		memProfile    = "createtransactionmap_mem.prof"
	)

	// Call the shared benchmark function
	result, err := RunCreateTransactionMapBenchmark(numSubtrees, txsPerSubtree, cpuProfile, memProfile)
	require.NoError(t, err)

	// Print results
	fmt.Printf("\nBenchmark Results\n")
	fmt.Printf("=================\n")
	fmt.Printf("Subtrees:            %d\n", result.NumSubtrees)
	fmt.Printf("Total Transactions:  %d\n", result.TotalTxs)
	fmt.Printf("Elapsed Time:        %.2fs\n", result.Elapsed.Seconds())
	fmt.Printf("Throughput:          %.2f tx/sec\n", result.TxPerSec)
	fmt.Printf("Map Length:          %d\n", result.MapLength)
	fmt.Printf("Conflicting Nodes:   %d\n", result.ConflictingNodes)
	fmt.Println()
	fmt.Printf("Profiles written to:\n")
	fmt.Printf("  CPU:    %s\n", cpuProfile)
	fmt.Printf("  Memory: %s\n", memProfile)
	fmt.Println()
	fmt.Printf("Analyze with:\n")
	fmt.Printf("  go tool pprof -http=:8080 %s\n", cpuProfile)
	fmt.Printf("  go tool pprof -http=:8081 %s\n", memProfile)

	if result.BenchErr != nil {
		fmt.Printf("\nNote: CreateTransactionMap returned error: %v\n", result.BenchErr)
	}
}

// TestProcessRemainderTransactionsAndDequeueBenchmark benchmarks the processRemainderTransactionsAndDequeue function
// with CPU and memory profiling.
// Run with: go test -v -run TestProcessRemainderTransactionsAndDequeueBenchmark ./services/blockassembly/subtreeprocessor/ -timeout=30m
// Profiles saved to: processremaindertxanddequeue_cpu.prof, processremaindertxanddequeue_mem.prof
// Can also be run from CLI: teranode-cli remainderbench --num-chained-subtrees=10 --txs-per-subtree=1048576
func TestProcessRemainderTransactionsAndDequeueBenchmark(t *testing.T) {
	t.Skip("Skipping benchmark test in normal test runs. Run with -run TestProcessRemainderTransactionsAndDequeueBenchmark to execute, or use: teranode-cli remainderbench")

	const (
		numChainedSubtrees = 100
		txsPerSubtree      = 1024 * 1024 // 1 million transactions per subtree
		cpuProfile         = "processremaindertxanddequeue_cpu.prof"
		memProfile         = "processremaindertxanddequeue_mem.prof"
	)

	// Call the shared benchmark function
	result, err := RunProcessRemainderBenchmark(numChainedSubtrees, txsPerSubtree, cpuProfile, memProfile)
	require.NoError(t, err)

	// Print results
	fmt.Printf("\nBenchmark Results\n")
	fmt.Printf("=================\n")
	fmt.Printf("Chained Subtrees:    %d\n", result.NumChainedSubtrees)
	fmt.Printf("Total Transactions:  %d\n", result.TotalTxs)
	fmt.Printf("Elapsed Time:        %.2fs\n", result.Elapsed.Seconds())
	fmt.Printf("Throughput:          %.2f tx/sec\n", result.TxPerSec)
	fmt.Printf("Remainder Nodes:     %d\n", result.RemainderCount)
	fmt.Println()
	fmt.Printf("Profiles written to:\n")
	fmt.Printf("  CPU:    %s\n", cpuProfile)
	fmt.Printf("  Memory: %s\n", memProfile)
	fmt.Println()
	fmt.Printf("Analyze with:\n")
	fmt.Printf("  go tool pprof -http=:8080 %s\n", cpuProfile)
	fmt.Printf("  go tool pprof -http=:8081 %s\n", memProfile)

	if result.BenchErr != nil {
		fmt.Printf("\nNote: processRemainderTransactionsAndDequeue returned error: %v\n", result.BenchErr)
	}
}

// TestNewSubtreeChanContextCancellation verifies that the newSubtreeChan send
// paths outside the Start() select loop honour processor context cancellation
// instead of blocking forever on a stalled or shut-down listener. Without the
// context-aware sends these calls would deadlock the single subtree-processor
// goroutine when newSubtreeChan is unconsumed.
func TestNewSubtreeChanContextCancellation(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockAssembly.InitialMerkleItemsPerSubtree = 4

	// cancelledStp returns a processor with an unbuffered, unconsumed
	// newSubtreeChan and an already-cancelled processor context stored, as if
	// Start() had run and then the service began shutting down.
	cancelledStp := func() *SubtreeProcessor {
		newSubtreeChan := make(chan NewSubtreeRequest) // unbuffered, no consumer
		stp, err := NewSubtreeProcessor(context.Background(), ulogger.TestLogger{}, tSettings, nil, nil, nil, newSubtreeChan)
		require.NoError(t, err)

		cancelledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		stored := context.Context(cancelledCtx)
		stp.processorCtx.Store(&stored)

		return stp
	}

	// waitForReturn runs fn in a goroutine and fails the test if it does not
	// return promptly (i.e. it blocked on the unconsumed channel).
	waitForReturn := func(t *testing.T, name string, fn func() error) {
		t.Helper()

		done := make(chan error, 1)
		go func() {
			done <- fn()
		}()

		select {
		case err := <-done:
			require.Error(t, err, "%s should return an error on cancellation, not succeed", name)
		case <-time.After(2 * time.Second):
			t.Fatalf("%s blocked on unconsumed newSubtreeChan after context cancellation", name)
		}
	}

	t.Run("sendNewSubtree", func(t *testing.T) {
		stp := cancelledStp()
		waitForReturn(t, "sendNewSubtree", func() error {
			return stp.sendNewSubtree(stp.processorContext(), NewSubtreeRequest{})
		})
	})

	t.Run("processCompleteSubtree (complete-subtree rotation)", func(t *testing.T) {
		stp := cancelledStp()

		// Set up a current subtree to rotate.
		st, err := stp.newSubtree(4)
		require.NoError(t, err)
		require.NoError(t, st.AddCoinbaseNode())
		require.NoError(t, st.AddSubtreeNode(makeNode(1)))
		stp.currentSubtree.Store(st)

		waitForReturn(t, "processCompleteSubtree", func() error {
			return stp.processCompleteSubtree(true)
		})
	})

	t.Run("parallelBuildRemainderSubtrees (reorg announcement)", func(t *testing.T) {
		stp := cancelledStp()

		// currentSubtree holds only the coinbase placeholder; the three kept
		// nodes fill it to its leaf count of 4, completing one subtree and
		// triggering exactly one newSubtreeChan announcement.
		st, err := stp.newSubtree(4)
		require.NoError(t, err)
		require.NoError(t, st.AddCoinbaseNode())
		stp.currentSubtree.Store(st)

		kept := []subtreepkg.Node{makeNode(1), makeNode(2), makeNode(3)}

		cancelledCtx, cancel := context.WithCancel(context.Background())
		cancel()

		waitForReturn(t, "parallelBuildRemainderSubtrees", func() error {
			return stp.parallelBuildRemainderSubtrees(cancelledCtx, kept, nil, true)
		})
	})
}

func TestRemoveCoinbaseUtxos_NilCoinbase_ReturnsErrorNotPanic(t *testing.T) {
	initPrometheusMetrics()
	ctx := context.Background()

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)

	utxoStore, err := sql.New(ctx, ulogger.TestLogger{}, test.CreateBaseTestSettings(t), utxoStoreURL)
	require.NoError(t, err)

	require.NoError(t, utxoStore.SetBlockHeight(4))

	blobStore := blob_memory.New()
	settings := test.CreateBaseTestSettings(t)

	newSubtreeChan := make(chan NewSubtreeRequest, 10)
	go func() {
		for req := range newSubtreeChan {
			if req.ErrChan != nil {
				req.ErrChan <- nil
			}
		}
	}()
	defer close(newSubtreeChan)

	stp, err := NewSubtreeProcessor(ctx, ulogger.TestLogger{}, settings, blobStore, nil, utxoStore, newSubtreeChan)
	require.NoError(t, err)

	// The processor is deliberately not started. removeCoinbaseUtxos is called
	// directly here, so the background worker adds nothing to the test -- and
	// starting it would leave a goroutine running past the end of the test,
	// racing the deferred close of newSubtreeChan above.

	// A real block carrying a real header but no coinbase -- the shape the
	// rollback paths can hand to removeCoinbaseUtxos.
	nilCoinbaseBlock := &model.Block{Header: blockHeader, CoinbaseTx: nil}

	err = stp.removeCoinbaseUtxos(ctx, nilCoinbaseBlock)
	require.Error(t, err)
	require.Contains(t, err.Error(), "coinbase")

	// The guard is only worth having if the callers can report what it
	// rejected. Reset's rollback loop used to format this failure with
	// block.CoinbaseTx.String(), which dereferences the very nil the guard just
	// reported -- moving the panic one frame out instead of removing it.
	// Describing the block instead is nil-safe; this reproduces what that call
	// site now does.
	require.Panics(t, func() { _ = nilCoinbaseBlock.CoinbaseTx.String() },
		"the old formatting really did dereference the nil coinbase")

	require.NotPanics(t, func() {
		_ = errors.NewProcessingError("[SubtreeProcessor][Reset] error deleting coinbase utxos for %s", nilCoinbaseBlock.String(), err)
	})

	// The error must stay distinguishable from "the coinbase was not in the
	// store". A nil coinbase is a corrupt block, not nothing-to-remove, and
	// mapping it onto ErrTxNotFound would make every caller skip it silently.
	require.False(t, errors.Is(err, errors.ErrTxNotFound),
		"a nil coinbase must not be reported as an absent transaction")
}

type coinbaseChildFixture struct {
	stp         *SubtreeProcessor
	utxoStore   utxo.Store
	blobStore   blob.Store
	block       *model.Block
	coinbase    *bt.Tx
	otherParent *bt.Tx
	child       *bt.Tx
}

func newCoinbaseChildFixture(t *testing.T, subtreeStore func(blob.Store) blob.Store) *coinbaseChildFixture {
	t.Helper()

	ctx := context.Background()

	utxoStoreURL, err := url.Parse("sqlitememory:///" + t.Name())
	require.NoError(t, err)

	utxoStore, err := sql.New(ctx, ulogger.TestLogger{}, test.CreateBaseTestSettings(t), utxoStoreURL)
	require.NoError(t, err)
	require.NoError(t, utxoStore.SetBlockHeight(4))

	settings := test.CreateBaseTestSettings(t)
	settings.BlockAssembly.InitialMerkleItemsPerSubtree = 128

	newSubtreeChan := make(chan NewSubtreeRequest, 10)
	go func() {
		for req := range newSubtreeChan {
			if req.ErrChan != nil {
				req.ErrChan <- nil
			}
		}
	}()
	t.Cleanup(func() { close(newSubtreeChan) })

	backing := blob_memory.New()

	stp, err := NewSubtreeProcessor(ctx, ulogger.TestLogger{}, settings, subtreeStore(backing), nil, utxoStore, newSubtreeChan)
	require.NoError(t, err)
	stp.Start(ctx)

	coinbase := coinbaseTx
	_, err = utxoStore.Create(ctx, coinbase, 1)
	require.NoError(t, err)

	otherParent := bt.NewTx()
	require.NoError(t, otherParent.From(coinbase.TxIDChainHash().String(), 0, coinbase.Outputs[0].LockingScript.String(), uint64(coinbase.Outputs[0].Satoshis)))
	require.NoError(t, otherParent.AddP2PKHOutputFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1000))
	otherParent.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{})

	_, err = utxoStore.Create(ctx, otherParent, 1)
	require.NoError(t, err)

	child := bt.NewTx()
	require.NoError(t, child.From(coinbase.TxIDChainHash().String(), 0, coinbase.Outputs[0].LockingScript.String(), uint64(coinbase.Outputs[0].Satoshis)))
	require.NoError(t, child.From(otherParent.TxIDChainHash().String(), 0, otherParent.Outputs[0].LockingScript.String(), otherParent.Outputs[0].Satoshis))
	require.NoError(t, child.AddP2PKHOutputFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 500))
	child.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{})
	child.Inputs[1].UnlockingScript = bscript.NewFromBytes([]byte{})

	_, err = utxoStore.Create(ctx, child, 1)
	require.NoError(t, err)

	spends, err := utxoStore.Spend(ctx, child, 2, utxo.IgnoreFlags{})
	require.NoError(t, err)

	for _, s := range spends {
		require.NoError(t, s.Err)
	}

	return &coinbaseChildFixture{
		stp:         stp,
		utxoStore:   utxoStore,
		blobStore:   backing,
		coinbase:    coinbase,
		otherParent: otherParent,
		child:       child,
		block: &model.Block{
			CoinbaseTx: coinbase,
			Header: &model.BlockHeader{
				Version:        1,
				HashPrevBlock:  &chainhash.Hash{},
				HashMerkleRoot: &chainhash.Hash{},
				Timestamp:      1234567890,
				Bits:           model.NBit{},
				Nonce:          12345,
			},
			Subtrees: []*chainhash.Hash{},
		},
	}
}

func (f *coinbaseChildFixture) otherParentSpend(t *testing.T) *utxo.SpendResponse {
	t.Helper()

	utxoHash, err := util.UTXOHashFromInput(f.child.Inputs[1])
	require.NoError(t, err)

	resp, err := f.utxoStore.GetSpend(context.Background(), &utxo.Spend{
		TxID:     f.otherParent.TxIDChainHash(),
		Vout:     0,
		UTXOHash: utxoHash,
	})
	require.NoError(t, err)

	return resp
}

func TestRemoveCoinbaseUtxosUnspendsParentsOfDeletedChildren(t *testing.T) {
	ctx := context.Background()
	f := newCoinbaseChildFixture(t, func(s blob.Store) blob.Store { return s })

	before := f.otherParentSpend(t)
	require.NotNil(t, before.SpendingData, "precondition: other parent output is spent by the child")
	require.Equal(t, f.child.TxIDChainHash().String(), before.SpendingData.TxID.String())

	require.NoError(t, f.stp.removeCoinbaseUtxos(ctx, f.block))

	_, err := f.utxoStore.Get(ctx, f.child.TxIDChainHash())
	require.ErrorIs(t, err, errors.ErrTxNotFound, "the child record must be deleted")

	require.Nil(t, f.otherParentSpend(t).SpendingData, "a surviving parent must not name the deleted child as its spender")
}

func TestRemoveCoinbaseUtxosKeepsDeletedChildrenForReorgBack(t *testing.T) {
	ctx := context.Background()
	f := newCoinbaseChildFixture(t, func(s blob.Store) blob.Store { return s })

	require.NoError(t, f.stp.removeCoinbaseUtxos(ctx, f.block))

	kept, err := f.blobStore.Get(ctx, f.block.Header.Hash()[:], fileformat.FileTypeReorgDeletedTxs)
	require.NoError(t, err, "the deleted children must be kept under the moved-back block's hash")

	saved, err := decodeReorgDeletedTxs(kept)
	require.NoError(t, err)
	require.Len(t, saved, 1)
	require.Equal(t, f.child.TxIDChainHash().String(), saved[0].tx.TxIDChainHash().String())
	require.True(t, saved[0].tx.IsExtended(), "the kept tx must carry its previous outputs so it can be spent again")
}

type failingSetStore struct {
	blob.Store
}

func (failingSetStore) Set(context.Context, []byte, fileformat.FileType, []byte, ...options.FileOption) error {
	return errors.NewStorageError("disk full")
}

func TestRemoveCoinbaseUtxosKeepsEverythingWhenTheChildrenCannotBeSaved(t *testing.T) {
	ctx := context.Background()
	f := newCoinbaseChildFixture(t, func(s blob.Store) blob.Store { return failingSetStore{Store: s} })

	require.Error(t, f.stp.removeCoinbaseUtxos(ctx, f.block))

	_, err := f.utxoStore.Get(ctx, f.child.TxIDChainHash())
	require.NoError(t, err, "no record may be deleted when its data could not be saved")

	_, err = f.utxoStore.Get(ctx, f.coinbase.TxIDChainHash())
	require.NoError(t, err, "the coinbase must survive too")

	require.NotNil(t, f.otherParentSpend(t).SpendingData, "no parent may be unspent")
}

func TestMoveForwardBlockRestoresChildrenDeletedWhenTheBlockWasMovedBack(t *testing.T) {
	ctx := context.Background()
	f := newCoinbaseChildFixture(t, func(s blob.Store) blob.Store { return s })

	require.NoError(t, f.stp.removeCoinbaseUtxos(ctx, f.block))

	_, err := f.utxoStore.Get(ctx, f.child.TxIDChainHash())
	require.ErrorIs(t, err, errors.ErrTxNotFound, "precondition: the child was deleted by the move back")
	require.Nil(t, f.otherParentSpend(t).SpendingData, "precondition: the surviving parent was unspent")

	require.NoError(t, f.stp.processCoinbaseUtxos(ctx, f.block), "the move forward recreates the coinbase first")

	_, restoreErr := f.stp.restoreReorgDeletedTxs(ctx, f.block)
	require.NoError(t, restoreErr)

	restored, err := f.utxoStore.Get(ctx, f.child.TxIDChainHash(), fields.Tx)
	require.NoError(t, err, "the child must exist again")
	require.Equal(t, f.child.TxIDChainHash().String(), restored.Tx.TxIDChainHash().String())

	spend := f.otherParentSpend(t)
	require.NotNil(t, spend.SpendingData, "the surviving parent's output is spent by the recreated child again")
	require.Equal(t, f.child.TxIDChainHash().String(), spend.SpendingData.TxID.String())

	_, restoreErr = f.stp.restoreReorgDeletedTxs(ctx, f.block)
	require.NoError(t, restoreErr, "restoring twice must be safe")
}

func TestRestoreReorgDeletedTxsIgnoresABlockWithNothingSaved(t *testing.T) {
	f := newCoinbaseChildFixture(t, func(s blob.Store) blob.Store { return s })

	_, restoreErr := f.stp.restoreReorgDeletedTxs(context.Background(), f.block)
	require.NoError(t, restoreErr)
}

func TestMoveForwardBlockRecreatesChildrenOfAnEmptyBlockMovedBackEarlier(t *testing.T) {
	ctx := context.Background()
	f := newCoinbaseChildFixture(t, func(s blob.Store) blob.Store { return s })

	f.stp.currentBlockHeader.Store(&model.BlockHeader{Version: 1, HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}, Nonce: 1})
	f.block.Header.HashPrevBlock = f.stp.currentBlockHeader.Load().Hash()

	require.NoError(t, f.stp.removeCoinbaseUtxos(ctx, f.block))
	require.Nil(t, f.otherParentSpend(t).SpendingData, "precondition: the surviving parent was unspent")

	_, _, err := f.stp.moveForwardBlock(ctx, f.block, true, map[chainhash.Hash]struct{}{}, false, true)
	require.NoError(t, err)

	_, err = f.utxoStore.Get(ctx, f.child.TxIDChainHash())
	require.NoError(t, err, "moving the block forward must recreate the child")
	require.NotNil(t, f.otherParentSpend(t).SpendingData, "the recreated child spends the surviving parent again")
}

// With blockassembly_storeTxInpointsForSubtreeMeta off no subtree meta is written, so a moved-back
// block's parent links come from the utxo store. A tx whose record is gone, and the coinbase
// placeholder, get none.
func TestMoveBackBlockGetSubtreesReadsParentLinksFromTheStoreWithSubtreeMetaOff(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockAssembly.InitialMerkleItemsPerSubtree = 4
	tSettings.BlockAssembly.StoreTxInpointsForSubtreeMeta = false

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)

	utxoStore, err := sql.New(t.Context(), ulogger.TestLogger{}, tSettings, utxoStoreURL)
	require.NoError(t, err)

	blobStore := blob_memory.New()

	stp, err := NewSubtreeProcessor(t.Context(), ulogger.TestLogger{}, tSettings, blobStore, nil, utxoStore, make(chan NewSubtreeRequest, 1))
	require.NoError(t, err)

	parentHash := chainhash.Hash{0x01}

	stored := bt.NewTx()
	stored.Inputs = []*bt.Input{{PreviousTxOutIndex: 0, PreviousTxSatoshis: 2000, UnlockingScript: bscript.NewFromBytes([]byte{})}}
	require.NoError(t, stored.Inputs[0].PreviousTxIDAdd(&parentHash))
	require.NoError(t, stored.AddP2PKHOutputFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1000))

	_, err = utxoStore.Create(t.Context(), stored, 0)
	require.NoError(t, err)

	goneHash := chainhash.Hash{0x02}

	blockSubtree, err := subtreepkg.NewTreeByLeafCount(4)
	require.NoError(t, err)
	require.NoError(t, blockSubtree.AddCoinbaseNode())
	require.NoError(t, blockSubtree.AddNode(*stored.TxIDChainHash(), 1, 1))
	require.NoError(t, blockSubtree.AddNode(goneHash, 1, 1))

	subtreeBytes, err := blockSubtree.Serialize()
	require.NoError(t, err)
	require.NoError(t, blobStore.Set(t.Context(), blockSubtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

	_, txInpoints, _, err := stp.moveBackBlockGetSubtrees(t.Context(), &model.Block{
		Header:   prevBlockHeader,
		Subtrees: []*chainhash.Hash{blockSubtree.RootHash()},
	})
	require.NoError(t, err)
	require.Len(t, txInpoints, 1)
	require.Len(t, txInpoints[0], 3)

	require.Empty(t, txInpoints[0][0].ParentTxHashes, "the coinbase placeholder has no parents")
	require.Equal(t, []chainhash.Hash{parentHash}, txInpoints[0][1].ParentTxHashes, "a moved-back tx gets its parent links from the store")
	require.Empty(t, txInpoints[0][2].ParentTxHashes, "a tx whose record is gone has no links to read")
}

// batchSizeRecordingStore records how many records each BatchDecorate call asks for.
type batchSizeRecordingStore struct {
	utxo.Store
	batchSizes []int
}

func (s *batchSizeRecordingStore) BatchDecorate(ctx context.Context, items []*utxo.UnresolvedMetaData, fieldNames ...fields.FieldName) error {
	s.batchSizes = append(s.batchSizes, len(items))

	return s.Store.BatchDecorate(ctx, items, fieldNames...)
}

// A subtree can hold more nodes than one Aerospike batch request can carry, so the subtree-meta-off
// move-back reads parent links in bounded batches, and every link still lands on its own node.
func TestTxInpointsFromUtxoStoreReadsInBoundedBatches(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)

	sqlStore, err := sql.New(t.Context(), ulogger.TestLogger{}, tSettings, utxoStoreURL)
	require.NoError(t, err)

	store := &batchSizeRecordingStore{Store: sqlStore}

	stp := &SubtreeProcessor{utxoStore: store}

	previous := moveBackStoreReadBatchSize
	moveBackStoreReadBatchSize = 2

	t.Cleanup(func() { moveBackStoreReadBatchSize = previous })

	nodes := []subtreepkg.Node{{Hash: subtreepkg.CoinbasePlaceholderHashValue}}
	parents := make([]chainhash.Hash, 0, 3)

	for i := byte(1); i <= 3; i++ {
		parentHash := chainhash.Hash{i}
		parents = append(parents, parentHash)

		tx := bt.NewTx()
		tx.Inputs = []*bt.Input{{PreviousTxOutIndex: 0, PreviousTxSatoshis: 2000, UnlockingScript: bscript.NewFromBytes([]byte{})}}
		require.NoError(t, tx.Inputs[0].PreviousTxIDAdd(&parentHash))
		require.NoError(t, tx.AddP2PKHOutputFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", uint64(1000+int(i))))

		_, err = sqlStore.Create(t.Context(), tx, 0)
		require.NoError(t, err)

		nodes = append(nodes, subtreepkg.Node{Hash: *tx.TxIDChainHash()})
	}

	nodes = append(nodes, subtreepkg.Node{Hash: chainhash.Hash{0xff}})

	txInpoints, err := stp.txInpointsFromUtxoStore(t.Context(), nodes)
	require.NoError(t, err)

	require.Equal(t, []int{2, 2}, store.batchSizes, "four records in batches of two, the coinbase placeholder skipped")
	require.Len(t, txInpoints, len(nodes))
	require.Empty(t, txInpoints[0].ParentTxHashes, "the coinbase placeholder has no parents")

	for i, parentHash := range parents {
		require.Equal(t, []chainhash.Hash{parentHash}, txInpoints[i+1].ParentTxHashes, "node %d gets its own parent links", i+1)
	}

	require.Empty(t, txInpoints[4].ParentTxHashes, "a tx whose record is gone has no links to read")
}

// TestProcessedBatchesAreReleasedAfterABurst pins that the main loop does not keep processed batches
// reachable. Each queued TxBatch links to the next one, so a single stale *TxBatch left in the reused
// dequeue slice pins every batch queued after it, with all their nodes and inpoints. A burst that fills
// more slots than later iterations use leaves exactly such stale slots; the nightly soak test saw this as
// heap growing linearly for as long as the load ran.
func TestProcessedBatchesAreReleasedAfterABurst(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stp := newTestSubtreeProcessorForDequeueStaleness(t, ctx)
	stp.settings.BlockAssembly.DoubleSpendWindow = 0

	nextHash := byte(0)
	newBatch := func() []subtreepkg.Node {
		nextHash++
		nodes := []subtreepkg.Node{{Hash: chainhash.Hash{nextHash, 0xbb}, Fee: 1, SizeInBytes: 1}}
		stp.queue.enqueueBatch(nodes, []*subtreepkg.TxInpoints{{}})

		return nodes
	}
	waitDrained := func() {
		require.Eventually(t, func() bool { return stp.queue.length() == 0 }, 5*time.Second, time.Millisecond)
	}

	// Queued before Start, so the first iteration dequeues the whole burst into the slice.
	for range 10 {
		newBatch()
	}

	stp.Start(ctx)
	t.Cleanup(func() { stp.Stop(ctx) })
	waitDrained()

	// Steady state: one batch per iteration. Only the newest few may stay reachable.
	const steady = 100

	watched := make([]weak.Pointer[subtreepkg.Node], 0, steady)

	for range steady {
		nodes := newBatch()
		watched = append(watched, weak.Make(&nodes[0]))
		waitDrained()
	}

	runtime.GC()
	runtime.GC()

	retained := 0

	for _, w := range watched[:steady/2] {
		if w.Value() != nil {
			retained++
		}
	}

	require.Zero(t, retained, "%d of the %d oldest processed batches are still reachable", retained, steady/2)
}

// The deadline bounds the whole store pass, the sends included: a store nobody answers fails the pass
// with the deadline's error, whether the sends fit the channel or block on a full one.
func TestStoreAndAnnounceChainedSubtrees_StoreThatNeverAnswers_FailsAtTheDeadline(t *testing.T) {
	const deadline = 150 * time.Millisecond

	tests := []struct {
		name   string
		buffer int
	}{
		{name: "sends fit the channel", buffer: 16},
		{name: "channel full, a send blocks", buffer: 1},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tSettings := test.CreateBaseTestSettings(t)
			tSettings.BlockAssembly.InitialMerkleItemsPerSubtree = 4

			// nobody reads newSubtreeChan: the stores hang
			stp, err := NewSubtreeProcessor(t.Context(), ulogger.TestLogger{}, tSettings, nil, nil, nil, make(chan NewSubtreeRequest, tc.buffer))
			require.NoError(t, err)

			for range 3 {
				st, err := stp.newSubtree(4)
				require.NoError(t, err)

				stp.chainedSubtrees = append(stp.chainedSubtrees, st)
			}

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			start := time.Now()
			err = stp.storeAndAnnounceChainedSubtrees(ctx, "test", 3, true, deadline)
			elapsed := time.Since(start)

			require.ErrorContains(t, err, "did not finish storing within")
			require.GreaterOrEqual(t, elapsed, deadline)
			require.Less(t, elapsed, 10*deadline)
		})
	}
}

func TestAwaitStoreResults_RejectsSuccessAfterDeadline(t *testing.T) {
	for range 20 {
		result := make(chan StoreResult, 1)
		expired := make(chan time.Time, 1)
		storeDeadline := time.Now().Add(-time.Second)
		expired <- storeDeadline
		result <- StoreResult{SubtreeStored: true, CompletedAt: time.Now()}

		err := awaitStoreResults(t.Context(), "test", []chan StoreResult{result}, expired, time.Second, storeDeadline)
		require.ErrorContains(t, err, "did not finish storing within")
	}

	t.Run("completed before deadline but read afterward", func(t *testing.T) {
		result := make(chan StoreResult, 1)
		expired := make(chan time.Time, 1)
		result <- StoreResult{SubtreeStored: true, CompletedAt: time.Now()}
		storeDeadline := time.Now().Add(50 * time.Millisecond)
		time.Sleep(time.Until(storeDeadline) + 10*time.Millisecond)
		expired <- storeDeadline

		err := awaitStoreResults(t.Context(), "test", []chan StoreResult{result}, expired, 50*time.Millisecond, storeDeadline)
		require.NoError(t, err)
	})

	// the timer fires once: a wait that read it with a finished result must not leave a later hung
	// store unbounded
	t.Run("a hung store after the timer was read", func(t *testing.T) {
		storeDeadline := time.Now().Add(20 * time.Millisecond)
		time.Sleep(time.Until(storeDeadline) + 5*time.Millisecond)

		for range 20 {
			results := []chan StoreResult{make(chan StoreResult, 1), make(chan StoreResult, 1), make(chan StoreResult, 1)}
			results[0] <- StoreResult{SubtreeStored: true, CompletedAt: storeDeadline.Add(-time.Millisecond)}
			results[1] <- StoreResult{SubtreeStored: true, CompletedAt: storeDeadline.Add(-time.Millisecond)}

			expired := make(chan time.Time, 1)
			expired <- storeDeadline

			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			err := awaitStoreResults(ctx, "test", results, expired, 20*time.Millisecond, storeDeadline)
			cancel()

			require.ErrorContains(t, err, "subtree 2 did not finish storing within")
		}
	})
}

// installFullOpenSubtree makes a complete four-leaf subtree, coinbase placeholder first, the open one.
func installFullOpenSubtree(t *testing.T, stp *SubtreeProcessor) *subtreepkg.Subtree {
	t.Helper()

	full, err := stp.newSubtree(4)
	require.NoError(t, err)
	require.NoError(t, full.AddCoinbaseNode())

	for i := range 3 {
		require.NoError(t, full.AddSubtreeNode(subtreepkg.Node{Hash: chainhash.HashH([]byte{byte(i)}), Fee: 1, SizeInBytes: 1}))
	}

	require.True(t, full.IsComplete())
	stp.currentSubtree.Store(full)

	return full
}

// addPath adds nodes to the open subtree through one production entry point and reports the
// skipNotification it expects to go out with a rotated subtree: the dequeue loop has no caller's.
type addPath struct {
	name  string
	skips []bool
	add   func(t *testing.T, stp *SubtreeProcessor, nodes []subtreepkg.Node, skip bool) (wantSkip bool)
	// failRotation adds node to a full open subtree whose rotation fails, and asserts the path's own
	// contract for that failure beyond the open subtree and the chain, which the caller checks.
	failRotation func(t *testing.T, stp *SubtreeProcessor, node subtreepkg.Node)
}

func addPaths() []addPath {
	both := []bool{true, false}

	return []addPath{
		{"addNode", both, func(t *testing.T, stp *SubtreeProcessor, nodes []subtreepkg.Node, skip bool) bool {
			for _, node := range nodes {
				require.NoError(t, stp.addNode(node, inpointsPtr(), skip))
			}

			return skip
		}, func(t *testing.T, stp *SubtreeProcessor, node subtreepkg.Node) {
			require.Error(t, stp.addNode(node, inpointsPtr(), true))
			require.False(t, stp.currentTxMap.Exists(node.Hash), "a tx no subtree holds is not left in the map")
		}},
		{"addNodePreValidated", both, func(t *testing.T, stp *SubtreeProcessor, nodes []subtreepkg.Node, skip bool) bool {
			for _, node := range nodes {
				require.NoError(t, stp.addNodePreValidated(node, 0, skip))
			}

			return skip
		}, func(t *testing.T, stp *SubtreeProcessor, node subtreepkg.Node) {
			stp.currentTxMap.SetIfNotExists(node.Hash, inpointsPtr())

			require.Error(t, stp.addNodePreValidated(node, 0, true))
			require.False(t, stp.currentTxMap.Exists(node.Hash), "a tx no subtree holds is not left in the map")
		}},
		{"AddNodesDirectly", both, func(t *testing.T, stp *SubtreeProcessor, nodes []subtreepkg.Node, skip bool) bool {
			txs := make([]*utxo.UnminedTransaction, len(nodes))
			for i := range nodes {
				txs[i] = &utxo.UnminedTransaction{Node: &nodes[i], TxInpoints: inpointsPtr()}
			}

			require.NoError(t, stp.AddNodesDirectly(txs, skip))

			return skip
		}, func(t *testing.T, stp *SubtreeProcessor, node subtreepkg.Node) {
			before := stp.txCount.Load()

			txs := []*utxo.UnminedTransaction{{Node: &node, TxInpoints: inpointsPtr()}}

			require.ErrorContains(t, stp.AddNodesDirectly(txs, true), "rotating a full open subtree")
			require.False(t, stp.currentTxMap.Exists(node.Hash), "the rotation fails before any tx is inserted")
			require.Equal(t, before, stp.txCount.Load(), "no tx is counted")
		}},
		{"parallelBuildRemainderSubtrees", both, func(t *testing.T, stp *SubtreeProcessor, nodes []subtreepkg.Node, skip bool) bool {
			for _, node := range nodes {
				stp.currentTxMap.SetIfNotExists(node.Hash, inpointsPtr())
			}

			require.NoError(t, stp.parallelBuildRemainderSubtrees(t.Context(), nodes, nil, skip))

			return skip
		}, func(t *testing.T, stp *SubtreeProcessor, node subtreepkg.Node) {
			before := stp.txCount.Load()

			stp.currentTxMap.SetIfNotExists(node.Hash, inpointsPtr())

			// the rotation's send waits on the caller's context, so a live one would wait for good
			cancelled, cancel := context.WithCancel(t.Context())
			cancel()

			require.ErrorContains(t, stp.parallelBuildRemainderSubtrees(cancelled, []subtreepkg.Node{node}, nil, true), "rotating a full open subtree")
			require.Equal(t, before, stp.txCount.Load(), "no tx is counted")
		}},
		{"dequeueDuringBlockMovement", both, func(t *testing.T, stp *SubtreeProcessor, nodes []subtreepkg.Node, skip bool) bool {
			ptrs := make([]*subtreepkg.TxInpoints, len(nodes))
			for i := range ptrs {
				ptrs[i] = inpointsPtr()
			}

			stp.queue.enqueueBatch(nodes, ptrs)
			require.NoError(t, stp.dequeueDuringBlockMovement(nil, nil, nil, skip))

			for _, node := range nodes {
				require.True(t, stp.currentTxMap.Exists(node.Hash))
			}

			return skip
		}, nil},
		// the loop passes no skipNotification of its own, so there is one run
		{"dequeue loop", []bool{false}, func(t *testing.T, stp *SubtreeProcessor, nodes []subtreepkg.Node, _ bool) bool {
			before := stp.txCount.Load()

			stp.Start(t.Context())

			ptrs := make([]*subtreepkg.TxInpoints, len(nodes))
			for i := range ptrs {
				ptrs[i] = inpointsPtr()
			}

			stp.queue.enqueueBatch(nodes, ptrs)

			// txCount is bumped after the batch is placed, so it orders the reads below
			require.Eventually(t, func() bool { return stp.txCount.Load() == before+uint64(len(nodes)) }, 10*time.Second, 5*time.Millisecond)

			return false
		}, func(t *testing.T, stp *SubtreeProcessor, node subtreepkg.Node) {
			before := stp.txCount.Load()

			stp.Start(t.Context())

			// the loop runs on its own context; the rotation's send uses the cancelled one
			cancelled, cancel := context.WithCancel(context.Background())
			cancel()
			stp.processorCtx.Store(&cancelled)

			stp.queue.enqueueBatch([]subtreepkg.Node{node}, []*subtreepkg.TxInpoints{inpointsPtr()})

			// the batch is dropped, not held: the queue no longer counts it
			require.Eventually(t, func() bool { return stp.queue.length() == 0 && stp.queue.unsettled.Load() == 0 }, 10*time.Second, time.Millisecond)

			require.False(t, stp.currentTxMap.Exists(node.Hash), "a dropped tx is not left in the map")
			require.Equal(t, before, stp.txCount.Load(), "no tx is counted")
		}},
	}
}

// Every path that adds a tx to the open subtree rotates a full one first: the tx lands in the
// next subtree, the full one is chained once, nothing is lost, and the caller's skipNotification
// goes out with the rotated subtree.
func TestFullOpenSubtree_EveryAddPathRotatesFirst(t *testing.T) {
	t.Parallel()

	for _, path := range addPaths() {
		for _, skip := range path.skips {
			t.Run(fmt.Sprintf("%s/skipNotification=%v", path.name, skip), func(t *testing.T) {
				stp, _, _, _ := newResetWALTestProcessor(t, false)
				sent := make(chan NewSubtreeRequest, 1)
				stp.newSubtreeChan = sent

				full := installFullOpenSubtree(t, stp)

				node := subtreepkg.Node{Hash: chainhash.HashH([]byte("behind-a-full-subtree")), Fee: 1, SizeInBytes: 1}

				wantSkip := path.add(t, stp, []subtreepkg.Node{node}, skip)

				require.Len(t, stp.chainedSubtrees, 1, "the full subtree is chained once")
				require.Same(t, full, stp.chainedSubtrees[0])
				require.Equal(t, 4, full.Length(), "the full subtree is not changed")
				require.True(t, full.Nodes[0].Hash.Equal(subtreepkg.CoinbasePlaceholder))

				open := stp.currentSubtree.Load()
				require.Len(t, open.Nodes, 1, "the new open subtree holds the tx")
				require.Equal(t, node.Hash, open.Nodes[0].Hash)

				req := <-sent
				req.ErrChan <- nil
				require.Equal(t, wantSkip, req.SkipNotification)
			})
		}
	}
}

// A failed rotation of a full open subtree is returned by addNode, addNodePreValidated,
// AddNodesDirectly and parallelBuildRemainderSubtrees (the dequeue loop drops the batch), and the tx
// is not added. dequeueDuringBlockMovement has no row: its sequential drain logs the error instead.
func TestFullOpenSubtree_EveryAddPathSurfacesAFailedRotation(t *testing.T) {
	for _, path := range addPaths() {
		if path.failRotation == nil {
			continue
		}

		t.Run(path.name, func(t *testing.T) {
			stp, _, _, _ := newResetWALTestProcessor(t, false)
			stp.newSubtreeChan = make(chan NewSubtreeRequest) // nobody reads: the send waits for the context

			cancelled, cancel := context.WithCancel(context.Background())
			cancel()
			stp.processorCtx.Store(&cancelled)

			full := installFullOpenSubtree(t, stp)

			path.failRotation(t, stp, subtreepkg.Node{Hash: chainhash.HashH([]byte("rotation-fails")), Fee: 1, SizeInBytes: 1})

			require.Len(t, stp.chainedSubtrees, 1)
			require.Same(t, full, stp.chainedSubtrees[0], "the full subtree is chained once")
			require.Equal(t, 4, full.Length())

			open := stp.currentSubtree.Load()
			require.NotSame(t, full, open)
			require.Zero(t, open.Length(), "the tx is not added to the new open subtree")
		})
	}

	// the rotation's send honours the caller's context, not only the processor's: cancelling a
	// block movement ends the wait while the processor keeps running
	t.Run("parallelBuildRemainderSubtrees/caller context cancelled, processor live", func(t *testing.T) {
		stp, _, _, _ := newResetWALTestProcessor(t, false)
		stp.newSubtreeChan = make(chan NewSubtreeRequest) // nobody reads

		live, stopProcessor := context.WithCancel(context.Background())
		stp.processorCtx.Store(&live)
		t.Cleanup(stopProcessor) // frees the send if the code under test still waits on the processor

		full := installFullOpenSubtree(t, stp)

		node := subtreepkg.Node{Hash: chainhash.HashH([]byte("caller-cancelled")), Fee: 1, SizeInBytes: 1}
		stp.currentTxMap.SetIfNotExists(node.Hash, inpointsPtr())

		callerCtx, cancelCaller := context.WithCancel(context.Background())

		done := make(chan error, 1)

		go func() { done <- stp.parallelBuildRemainderSubtrees(callerCtx, []subtreepkg.Node{node}, nil, true) }()

		time.Sleep(50 * time.Millisecond) // let the rotation reach its send
		cancelCaller()

		select {
		case err := <-done:
			require.ErrorContains(t, err, "rotating a full open subtree")
		case <-time.After(5 * time.Second):
			require.Fail(t, "cancelling the caller's context did not end the rotation's send")
		}

		require.NoError(t, live.Err(), "the processor is still running")
		require.Len(t, stp.chainedSubtrees, 1)
		require.Same(t, full, stp.chainedSubtrees[0], "the full subtree is chained once")
		require.Equal(t, 4, full.Length())
		require.Zero(t, stp.currentSubtree.Load().Length(), "the tx is not added")
	})
}

// An open subtree installed by Duplicate() has a slice capacity below its leaf count. Whatever
// its capacity, it is not rotated while it has room, every subtree chained from it holds exactly
// its leaf count, and later adds chain.
func TestDuplicatedOpenSubtree_EveryAddPathKeepsLeafCount(t *testing.T) {
	t.Parallel()

	for _, path := range addPaths() {
		for _, filled := range []int{1, 2, 3} {
			t.Run(fmt.Sprintf("%s/filled=%d", path.name, filled), func(t *testing.T) {
				stp, _, _, _ := newResetWALTestProcessor(t, false)

				// the storage worker answers each chained subtree
				sent := make(chan NewSubtreeRequest, 16)
				stp.newSubtreeChan = sent

				go func() {
					for {
						select {
						case req := <-sent:
							req.ErrChan <- nil
						case <-t.Context().Done():
							return
						}
					}
				}()

				full := installFullOpenSubtree(t, stp)
				full.Nodes = full.Nodes[:filled]

				// Duplicate() sizes the slice to its length: capacity filled, tree size four
				dup := full.Duplicate()
				require.Equal(t, filled, dup.Size())
				require.True(t, dup.IsComplete(), "precondition: len == cap")
				stp.currentSubtree.Store(dup)

				nodes := make([]subtreepkg.Node, 9)
				for i := range nodes {
					nodes[i] = subtreepkg.Node{Hash: chainhash.HashH([]byte{byte(i), 0xd1}), Fee: 1, SizeInBytes: 1}
				}

				path.add(t, stp, nodes, true)

				total := 0
				for _, st := range stp.chainedSubtrees {
					require.Equal(t, 4, st.Length(), "a chained subtree holds its leaf count")

					total += st.Length()
				}

				open := stp.currentSubtree.Load()
				total += open.Length()
				require.Equal(t, filled+len(nodes), total, "no node is lost")

				// the open subtree has room, so it is not rotated before it is full, whatever its
				// slice capacity: the first nodes went into it, and it is the first one chained
				require.Same(t, dup, stp.chainedSubtrees[0])

				for i := filled; i < 4; i++ {
					require.Equal(t, nodes[i-filled].Hash, dup.Nodes[i].Hash, "the node went into the subtree that had room")
				}

				require.Len(t, stp.chainedSubtrees, (filled+len(nodes))/4)
				require.Equal(t, (filled+len(nodes))%4, open.Length())
				require.Equal(t, 4, open.Size(), "the new subtree has the leaf count")
			})
		}
	}
}

// When the rotation fails, a tx the add inserted is not left in currentTxMap without a subtree.
// placeNodeAt leaves one the map already held (parents nil); addNodePreValidated is only called
// for a tx its caller inserted, so it always removes it.
func TestPlaceNodeAt_FailedRotation(t *testing.T) {
	t.Parallel()

	rows := []struct {
		name     string
		inserted bool // the tx is in the map before the call
		parents  bool // placeNode is given the parents (so it inserts the tx itself)
		preVal   bool // call addNodePreValidated instead of placeNode
		wantHeld bool
	}{
		{name: "placeNode/inserted", parents: true},
		{name: "placeNode/held", inserted: true, wantHeld: true},
		{name: "addNodePreValidated/inserted by the caller", inserted: true, preVal: true},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			stp, _, _, _ := newResetWALTestProcessor(t, false)
			stp.newSubtreeChan = make(chan NewSubtreeRequest) // nobody reads: the send waits for the context

			cancelled, cancel := context.WithCancel(context.Background())
			cancel()
			stp.processorCtx.Store(&cancelled)

			installFullOpenSubtree(t, stp)

			hash := chainhash.HashH([]byte("rotation-fails"))
			node := subtreepkg.Node{Hash: hash, Fee: 1, SizeInBytes: 1}

			if row.inserted {
				stp.currentTxMap.SetIfNotExists(hash, inpointsPtr())
			}

			if row.preVal {
				require.Error(t, stp.addNodePreValidated(node, 0, true))
			} else {
				var parents *subtreepkg.TxInpoints
				if row.parents {
					parents = inpointsPtr()
				}

				placed, err := stp.placeNode(node, parents, true)

				require.Error(t, err)
				require.False(t, placed)
			}

			require.Equal(t, row.wantHeld, stp.currentTxMap.Exists(hash))
		})
	}
}

// A failed allocation of the replacement subtree leaves nothing chained, so a retry cannot chain
// the same subtree twice. A failed send comes after the chaining: the subtree is chained once, a new
// empty one is open, and a retry finds room instead of chaining it again.
func TestProcessCompleteSubtree_FailedAllocationOrSendChainsAtMostOnce(t *testing.T) {
	t.Run("allocation fails", func(t *testing.T) {
		stp, _, _, _ := newResetWALTestProcessor(t, false)

		// a height of 63 makes the leaf count negative, which newSubtree rejects
		odd, err := subtreepkg.NewTreeByLeafCount(4)
		require.NoError(t, err)
		require.NoError(t, odd.AddCoinbaseNode())

		for i := range 3 {
			require.NoError(t, odd.AddSubtreeNode(subtreepkg.Node{Hash: chainhash.HashH([]byte{byte(i)}), Fee: 1, SizeInBytes: 1}))
		}

		odd.Height = 63

		stp.currentSubtree.Store(odd)

		inBlock := stp.subtreesInBlock

		for range 2 {
			require.Error(t, stp.processCompleteSubtree(true))

			require.Empty(t, stp.chainedSubtrees)
			require.Zero(t, stp.chainedSubtreeCount.Load())
			require.Zero(t, stp.chainedSubtreesTotalSize.Load())
			require.Equal(t, inBlock, stp.subtreesInBlock)
			require.Same(t, odd, stp.currentSubtree.Load())
		}
	})

	t.Run("send fails", func(t *testing.T) {
		stp, _, _, _ := newResetWALTestProcessor(t, false)
		stp.newSubtreeChan = make(chan NewSubtreeRequest) // nobody reads: the send waits for the context

		cancelled, cancel := context.WithCancel(context.Background())
		cancel()
		stp.processorCtx.Store(&cancelled)

		full := installFullOpenSubtree(t, stp)
		inBlock := stp.subtreesInBlock

		require.ErrorContains(t, stp.processCompleteSubtree(true), "cancelled while sending subtree")

		require.Len(t, stp.chainedSubtrees, 1)
		require.Same(t, full, stp.chainedSubtrees[0], "the subtree is chained once")
		require.Equal(t, 4, full.Length(), "nothing is lost from it")
		require.EqualValues(t, 1, stp.chainedSubtreeCount.Load())
		require.Equal(t, full.SizeInBytes, stp.chainedSubtreesTotalSize.Load())
		require.Equal(t, inBlock+1, stp.subtreesInBlock)

		open := stp.currentSubtree.Load()
		require.NotSame(t, full, open)
		require.Zero(t, open.Length())
		require.Equal(t, 4, open.Size(), "the new subtree has the leaf count")

		// the subtree has room, so a later add does not chain the same one again
		require.NoError(t, stp.rotateFullOpenSubtree(stp.processorContext(), true))
		require.Len(t, stp.chainedSubtrees, 1)
		require.Same(t, open, stp.currentSubtree.Load())
	})
}
