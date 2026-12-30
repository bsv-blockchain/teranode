package model

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

var (
	tx0 = newTx(0)
	tx1 = newTx(1)
	tx2 = newTx(2)
	tx3 = newTx(3)
	tx4 = newTx(4)
	tx5 = newTx(5)
	tx6 = newTx(6)
	tx7 = newTx(7)
)

func TestUpdateTxMinedStatus(t *testing.T) {
	t.Run("set mined status for block transactions", func(t *testing.T) {
		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)
		tSettings := test.CreateBaseTestSettings(t)

		tSettings.ChainCfgParams = &chaincfg.RegressionNetParams

		tSettings.UtxoStore = settings.UtxoStoreSettings{
			SpendBatcherSize:  1,
			MaxMinedBatchSize: 1024,
			MaxMinedRoutines:  1,                // SQLite only supports one writer at a time
			DBTimeout:         30 * time.Second, // Increase timeout for SQLite in-memory operations
		}
		setWorkerSettings(tSettings)

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
		require.NoError(t, err)

		_, err = utxoStore.Create(context.Background(), tx0, 1)
		require.NoError(t, err)
		_, err = utxoStore.Create(context.Background(), tx1, 1)
		require.NoError(t, err)
		_, err = utxoStore.Create(context.Background(), tx2, 1)
		require.NoError(t, err)
		_, err = utxoStore.Create(context.Background(), tx3, 1)
		require.NoError(t, err)
		_, err = utxoStore.Create(context.Background(), tx4, 1)
		require.NoError(t, err)
		_, err = utxoStore.Create(context.Background(), tx5, 1)
		require.NoError(t, err)
		_, err = utxoStore.Create(context.Background(), tx6, 1)
		require.NoError(t, err)
		_, err = utxoStore.Create(context.Background(), tx7, 1)
		require.NoError(t, err)

		block := &Block{}
		block.CoinbaseTx = tx0
		block.Subtrees = []*chainhash.Hash{
			tx1.TxIDChainHash(),
			tx2.TxIDChainHash(),
		}
		block.SubtreeSlices = []*subtree.Subtree{
			{
				Nodes: []subtree.Node{
					{
						Hash: *subtree.CoinbasePlaceholderHash,
					},
					{
						Hash: *tx1.TxIDChainHash(),
					},
					{
						Hash: *tx2.TxIDChainHash(),
					},
					{
						Hash: *tx3.TxIDChainHash(),
					},
				},
			},
			{
				Nodes: []subtree.Node{
					{
						Hash: *tx4.TxIDChainHash(),
					},
					{
						Hash: *tx5.TxIDChainHash(),
					},
					{
						Hash: *tx6.TxIDChainHash(),
					},
					{
						Hash: *tx7.TxIDChainHash(),
					},
				},
			},
		}

		err = UpdateTxMinedStatus(
			ctx,
			logger,
			tSettings,
			utxoStore,
			block,
			1,
			[]uint32{0},
			true,
			nil,
			false,
		)
		require.NoError(t, err)

		txMeta, err := utxoStore.Get(ctx, tx0.TxIDChainHash())
		require.NoError(t, err)
		assert.Empty(t, txMeta.BlockIDs) // tx0 is a coinbase tx, so it should not have any block IDs set by the SetMinedMulti process - its done in the block assembly process at the point of creating the coinbasetx

		txMeta, err = utxoStore.Get(ctx, tx1.TxIDChainHash())
		require.NoError(t, err)
		assert.Equal(t, uint32(1), txMeta.BlockIDs[0])

		txMeta, err = utxoStore.Get(ctx, tx2.TxIDChainHash())
		require.NoError(t, err)
		assert.Equal(t, uint32(1), txMeta.BlockIDs[0])

		txMeta, err = utxoStore.Get(ctx, tx3.TxIDChainHash())
		require.NoError(t, err)
		assert.Equal(t, uint32(1), txMeta.BlockIDs[0])

		txMeta, err = utxoStore.Get(ctx, tx4.TxIDChainHash())
		require.NoError(t, err)
		assert.Equal(t, uint32(1), txMeta.BlockIDs[0])

		txMeta, err = utxoStore.Get(ctx, tx5.TxIDChainHash())
		require.NoError(t, err)
		assert.Equal(t, uint32(1), txMeta.BlockIDs[0])

		txMeta, err = utxoStore.Get(ctx, tx6.TxIDChainHash())
		require.NoError(t, err)
		assert.Equal(t, uint32(1), txMeta.BlockIDs[0])

		txMeta, err = utxoStore.Get(ctx, tx7.TxIDChainHash())
		require.NoError(t, err)
		assert.Equal(t, uint32(1), txMeta.BlockIDs[0])

		// Now unset the mined status
		err = UpdateTxMinedStatus(
			ctx,
			logger,
			tSettings,
			utxoStore,
			block,
			1,
			[]uint32{0},
			false,
			nil,
			true,
		)
		require.NoError(t, err)

		txMeta, err = utxoStore.Get(ctx, tx1.TxIDChainHash())
		require.NoError(t, err)
		assert.Empty(t, txMeta.BlockIDs)

		txMeta, err = utxoStore.Get(ctx, tx2.TxIDChainHash())
		require.NoError(t, err)
		assert.Empty(t, txMeta.BlockIDs)

		txMeta, err = utxoStore.Get(ctx, tx3.TxIDChainHash())
		require.NoError(t, err)
		assert.Empty(t, txMeta.BlockIDs)

		txMeta, err = utxoStore.Get(ctx, tx4.TxIDChainHash())
		require.NoError(t, err)
		assert.Empty(t, txMeta.BlockIDs)

		txMeta, err = utxoStore.Get(ctx, tx5.TxIDChainHash())
		require.NoError(t, err)
		assert.Empty(t, txMeta.BlockIDs)

		txMeta, err = utxoStore.Get(ctx, tx6.TxIDChainHash())
		require.NoError(t, err)
		assert.Empty(t, txMeta.BlockIDs)

		txMeta, err = utxoStore.Get(ctx, tx7.TxIDChainHash())
		require.NoError(t, err)
		assert.Empty(t, txMeta.BlockIDs)
	})
}

func newTx(lockTime uint32) *bt.Tx {
	tx := bt.NewTx()
	tx.LockTime = lockTime

	tx.Inputs = []*bt.Input{{
		UnlockingScript:    &bscript.Script{},
		PreviousTxOutIndex: 0,
	}}

	_ = tx.Inputs[0].PreviousTxIDAdd(&chainhash.Hash{})

	return tx
}

// realMinedReturn returns a func that synthesizes a realistic blockIDsMap for use
// with testify mock.Call.Return. Each submitted hash maps to [blockID] so the
// SetMinedMulti coverage postcondition in UpdateTxMinedStatus is satisfied.
func realMinedReturn(blockID uint32) func(context.Context, []*chainhash.Hash, utxo.MinedBlockInfo) map[chainhash.Hash][]uint32 {
	return func(_ context.Context, hashes []*chainhash.Hash, _ utxo.MinedBlockInfo) map[chainhash.Hash][]uint32 {
		m := make(map[chainhash.Hash][]uint32, len(hashes))
		for _, h := range hashes {
			m[*h] = []uint32{blockID}
		}
		return m
	}
}

// TestUpdateTxMinedStatus_BlockIDCollisionDetection tests the critical new feature
// where transactions are checked against current chain block IDs
func TestUpdateTxMinedStatus_BlockIDCollisionDetection(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	tSettings.UtxoStore = settings.UtxoStoreSettings{
		SpendBatcherSize:  1,
		MaxMinedBatchSize: 10,
		MaxMinedRoutines:  1,
	}
	setWorkerSettings(tSettings)

	mockStore := &utxo.MockUtxostore{}

	// Create test transactions
	testTx1 := newTx(100)
	testTx2 := newTx(200)

	// Create a block with these transactions
	block := &Block{}
	block.CoinbaseTx = newTx(0)
	block.Height = 100
	block.Subtrees = []*chainhash.Hash{testTx1.TxIDChainHash()}
	block.SubtreeSlices = []*subtree.Subtree{
		{
			Nodes: []subtree.Node{
				{Hash: *testTx1.TxIDChainHash()},
				{Hash: *testTx2.TxIDChainHash()},
			},
		},
	}

	t.Run("should return BlockInvalidError when transaction already on chain", func(t *testing.T) {
		// Mock SetMinedMulti to return block IDs indicating tx is already mined on current chain.
		// The current blockID (15) is also present per the SetMinedMulti postcondition.
		expectedBlockIDsMap := map[chainhash.Hash][]uint32{
			*testTx1.TxIDChainHash(): {5, 15},  // Historically in block 5, now also 15.
			*testTx2.TxIDChainHash(): {10, 15}, // Historically in block 10, now also 15.
		}

		mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
			Return(expectedBlockIDsMap, nil).Once()

		// Chain contains block IDs 5 and 10
		chainBlockIDs := []uint32{5, 10}

		err := UpdateTxMinedStatus(ctx, logger, tSettings, mockStore, block, 15, chainBlockIDs, true, nil)

		// Should get BlockInvalidError because transaction was already mined in block 5 (on current chain)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "block contains a transaction already on our chain")

		mockStore.AssertExpectations(t)
	})

	t.Run("should succeed when transaction mined in different chain", func(t *testing.T) {
		mockStore = &utxo.MockUtxostore{} // Reset mock

		// Mock SetMinedMulti to return block IDs from a different chain plus the current
		// blockID (15) per the postcondition.
		expectedBlockIDsMap := map[chainhash.Hash][]uint32{
			*testTx1.TxIDChainHash(): {99, 15},
			*testTx2.TxIDChainHash(): {100, 15},
		}

		mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
			Return(expectedBlockIDsMap, nil).Once()

		// Chain contains different block IDs
		chainBlockIDs := []uint32{5, 10, 15}

		err := UpdateTxMinedStatus(ctx, logger, tSettings, mockStore, block, 15, chainBlockIDs, true, nil)

		// Should succeed because transactions are not on current chain
		require.NoError(t, err)

		mockStore.AssertExpectations(t)
	})

	t.Run("should succeed when same block ID as current being mined", func(t *testing.T) {
		mockStore = &utxo.MockUtxostore{} // Reset mock

		// Mock SetMinedMulti to return the same block ID we're currently mining,
		// for every submitted tx (postcondition requires coverage of all hashes).
		expectedBlockIDsMap := map[chainhash.Hash][]uint32{
			*testTx1.TxIDChainHash(): {15},
			*testTx2.TxIDChainHash(): {15},
		}

		mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
			Return(expectedBlockIDsMap, nil).Once()

		chainBlockIDs := []uint32{5, 10, 15}

		err := UpdateTxMinedStatus(ctx, logger, tSettings, mockStore, block, 15, chainBlockIDs, true, nil)

		// Should succeed because it's the same block being mined
		require.NoError(t, err)

		mockStore.AssertExpectations(t)
	})

	t.Run("should handle empty chainBlockIDsMap", func(t *testing.T) {
		mockStore = &utxo.MockUtxostore{} // Reset mock

		expectedBlockIDsMap := map[chainhash.Hash][]uint32{
			*testTx1.TxIDChainHash(): {99, 15},
			*testTx2.TxIDChainHash(): {15},
		}

		mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
			Return(expectedBlockIDsMap, nil).Once()

		// Empty chain block IDs - should skip validation
		chainBlockIDs := []uint32{}

		err := UpdateTxMinedStatus(ctx, logger, tSettings, mockStore, block, 15, chainBlockIDs, true, nil)

		require.NoError(t, err)

		mockStore.AssertExpectations(t)
	})

	t.Run("should detect transaction mined outside retention window", func(t *testing.T) {
		mockStore = &utxo.MockUtxostore{} // Reset mock

		// Simulate a transaction that was mined in block 1000 (very old).
		// The current blockID (1600) is also present per the SetMinedMulti
		// postcondition; testTx2 is in the same subtree so must be covered too.
		expectedBlockIDsMap := map[chainhash.Hash][]uint32{
			*testTx1.TxIDChainHash(): {1000, 1600},
			*testTx2.TxIDChainHash(): {1600},
		}

		mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
			Return(expectedBlockIDsMap, nil).Once()

		// Chain includes many blocks including the old block 1000
		// This simulates unlimited depth fetch (the security fix)
		chainBlockIDs := []uint32{1000, 1100, 1200, 1300, 1400, 1500, 1600}

		// Trying to mine block 1600 which contains a transaction already in block 1000
		warnLogger := &warnCaptureLogger{Logger: ulogger.TestLogger{}}
		err := UpdateTxMinedStatus(ctx, warnLogger, tSettings, mockStore, block, 1600, chainBlockIDs, true, nil)

		// Should get BlockInvalidError because transaction was already mined in block 1000 (on same chain)
		// even though it's way outside the old retention*2 window (which would have been ~576 blocks)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "block contains a transaction already on our chain")
		// The conflicting block's store id is logged; the verdict names the transaction.
		require.NotContains(t, err.Error(), "blockID")
		require.NotContains(t, err.Error(), "block ID 1000")
		require.Contains(t, fmt.Sprint(warnLogger.warned()), "block ID 1000")

		mockStore.AssertExpectations(t)
	})
}

// TestUpdateTxMinedStatus_ContextCancellation tests context cancellation scenarios
func TestUpdateTxMinedStatus_ContextCancellation(t *testing.T) {
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	tSettings.UtxoStore = settings.UtxoStoreSettings{
		SpendBatcherSize:  1,
		MaxMinedBatchSize: 10,
		MaxMinedRoutines:  1,
	}
	setWorkerSettings(tSettings)

	mockStore := &utxo.MockUtxostore{}

	testTx := newTx(100)
	block := &Block{}
	block.Height = 100
	block.Subtrees = []*chainhash.Hash{testTx.TxIDChainHash()}
	block.SubtreeSlices = []*subtree.Subtree{
		{
			Nodes: []subtree.Node{
				{Hash: *testTx.TxIDChainHash()},
			},
		},
	}

	t.Run("should handle context cancellation during processing", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())

		// Cancel context before processing
		cancel()

		emptyBlockIDsMap := map[chainhash.Hash][]uint32{}
		mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
			Return(emptyBlockIDsMap, errors.NewStorageError("storage error")).Maybe()

		err := UpdateTxMinedStatus(ctx, logger, tSettings, mockStore, block, 15, []uint32{}, true, nil)

		require.Error(t, err)
		assert.Contains(t, err.Error(), "context canceled")
	})

}

// TestUpdateTxMinedStatus_DuplicateDetection tests the duplicate block processing detection
func TestUpdateTxMinedStatus_DuplicateDetection(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	tSettings.UtxoStore = settings.UtxoStoreSettings{
		SpendBatcherSize:  1,
		MaxMinedBatchSize: 10,
		MaxMinedRoutines:  1,
	}

	testTx := newTx(100)
	block := &Block{}
	block.Height = 100
	block.Subtrees = []*chainhash.Hash{testTx.TxIDChainHash()}
	block.SubtreeSlices = []*subtree.Subtree{
		{
			Nodes: []subtree.Node{
				{Hash: *testTx.TxIDChainHash()},
			},
		},
	}

	t.Run("should ignore duplicate calls for same block", func(t *testing.T) {
		// Reset worker settings and in-flight tracking for this test
		setWorkerSettings(tSettings)
		inFlightBlocksMu.Lock()
		inFlightBlocks = make(map[uint32]bool)
		inFlightBlocksMu.Unlock()

		mockStore := &utxo.MockUtxostore{}

		// Setup a controlled delay for SetMinedMulti to ensure we can test concurrent calls
		processingStarted := make(chan struct{})
		mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
			Run(func(args mock.Arguments) {
				close(processingStarted)
				time.Sleep(50 * time.Millisecond) // Delay to ensure the second call happens during processing
			}).
			Return(realMinedReturn(15), nil).Once()

		// Start the first call in a goroutine
		done1 := make(chan error)
		go func() {
			err := UpdateTxMinedStatus(ctx, logger, tSettings, mockStore, block, 15, []uint32{}, true, nil)
			done1 <- err
		}()

		// Wait for the first call to actually start processing
		<-processingStarted

		// Second call should be ignored immediately (duplicate detection)
		err2 := UpdateTxMinedStatus(ctx, logger, tSettings, mockStore, block, 15, []uint32{}, true, nil)
		require.Error(t, err2) // Should return parent not mined error
		assert.Contains(t, err2.Error(), "already being processed")

		// Wait for first call to complete
		err1 := <-done1
		require.NoError(t, err1)

		// SetMinedMulti should only be called once (not twice)
		mockStore.AssertExpectations(t)
	})

	t.Run("should allow processing of different blocks concurrently", func(t *testing.T) {
		// Reset worker settings and in-flight tracking for this test
		setWorkerSettings(tSettings)
		inFlightBlocksMu.Lock()
		inFlightBlocks = make(map[uint32]bool)
		inFlightBlocksMu.Unlock()

		mockStore1 := &utxo.MockUtxostore{}
		mockStore2 := &utxo.MockUtxostore{}

		mockStore1.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
			Return(realMinedReturn(15), nil).Once()
		mockStore2.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
			Return(realMinedReturn(16), nil).Once()

		// Call with different block IDs
		done1 := make(chan error)
		done2 := make(chan error)

		go func() {
			err := UpdateTxMinedStatus(ctx, logger, tSettings, mockStore1, block, 15, []uint32{}, true, nil)
			done1 <- err
		}()

		go func() {
			err := UpdateTxMinedStatus(ctx, logger, tSettings, mockStore2, block, 16, []uint32{}, true, nil)
			done2 <- err
		}()

		// Both should complete successfully
		err1 := <-done1
		err2 := <-done2
		require.NoError(t, err1)
		require.NoError(t, err2)

		// Both should have called SetMinedMulti
		mockStore1.AssertExpectations(t)
		mockStore2.AssertExpectations(t)
	})
}

// TestUpdateTxMinedStatus_DifferentBatchSizes tests different batch size configurations
func TestUpdateTxMinedStatus_DifferentBatchSizes(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)

	// Create a fresh mock for this test to avoid interference from previous tests
	freshMockStore := &utxo.MockUtxostore{}

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore = settings.UtxoStoreSettings{
		SpendBatcherSize:  1,
		MaxMinedBatchSize: 1, // Very small batch size
		MaxMinedRoutines:  1,
	}
	setWorkerSettings(tSettings)

	// Create block with multiple transactions to test batching
	multiTxBlock := &Block{}
	multiTxBlock.Height = 100
	multiTxHash := newTx(1).TxIDChainHash()
	multiTxBlock.Subtrees = []*chainhash.Hash{multiTxHash}
	multiTxBlock.SubtreeSlices = []*subtree.Subtree{
		{
			Nodes: []subtree.Node{
				{Hash: *newTx(1).TxIDChainHash()},
				{Hash: *newTx(2).TxIDChainHash()},
				{Hash: *newTx(3).TxIDChainHash()},
			},
		},
	}

	// Should be called multiple times due to small batch size
	// With 3 transactions and batch size 1:
	// - idx=0: added to batch
	// - idx=1: added to batch, condition met (1 > 0 && 1%1==0), calls SetMinedMulti with 2 hashes, clears batch
	// - idx=2: added to batch, condition met (2 > 0 && 2%1==0), calls SetMinedMulti with 1 hash, clears batch
	// - end: no remaining hashes, so no remainder call
	freshMockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
		Return(realMinedReturn(15), nil).Times(2) // 2 calls: first with 2 hashes, second with 1 hash

	err := UpdateTxMinedStatus(ctx, logger, tSettings, freshMockStore, multiTxBlock, 15, []uint32{}, true, nil)

	require.NoError(t, err)
	// Allow some time for any async processing to complete
	time.Sleep(10 * time.Millisecond)
	freshMockStore.AssertExpectations(t)
}

// TestUpdateTxMinedStatus_CoinbasePlaceholderHandling tests coinbase placeholder handling
func TestUpdateTxMinedStatus_CoinbasePlaceholderHandling(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	tSettings.UtxoStore = settings.UtxoStoreSettings{
		SpendBatcherSize:  1,
		MaxMinedBatchSize: 10,
		MaxMinedRoutines:  1,
	}
	setWorkerSettings(tSettings)

	mockStore := &utxo.MockUtxostore{}

	testTx := newTx(100)
	block := &Block{}
	block.Height = 100
	block.Subtrees = []*chainhash.Hash{testTx.TxIDChainHash()}
	block.SubtreeSlices = []*subtree.Subtree{
		{
			Nodes: []subtree.Node{
				{Hash: *subtree.CoinbasePlaceholderHash}, // Coinbase placeholder (should be skipped)
				{Hash: *testTx.TxIDChainHash()},          // Regular transaction
			},
		},
	}

	t.Run("should skip coinbase placeholder in first subtree", func(t *testing.T) {
		expectedBlockIDsMap := map[chainhash.Hash][]uint32{
			*testTx.TxIDChainHash(): {15},
		}

		// Should only be called once for the regular transaction (coinbase placeholder skipped)
		mockStore.On("SetMinedMulti", mock.Anything, mock.AnythingOfType("[]*chainhash.Hash"), mock.Anything).
			Run(func(args mock.Arguments) {
				hashes := args.Get(1).([]*chainhash.Hash)
				// Should only have 1 hash (the regular tx, not the coinbase placeholder)
				assert.Len(t, hashes, 1)
				assert.Equal(t, testTx.TxIDChainHash(), hashes[0])
			}).
			Return(expectedBlockIDsMap, nil).Once()

		err := UpdateTxMinedStatus(ctx, logger, tSettings, mockStore, block, 15, []uint32{}, true, nil)

		require.NoError(t, err)
		mockStore.AssertExpectations(t)
	})

	t.Run("should warn about coinbase placeholder in wrong position", func(t *testing.T) {
		mockStore = &utxo.MockUtxostore{} // Reset mock

		// Create block with coinbase placeholder in wrong position
		wrongPosBlock := &Block{}
		wrongPosBlock.Height = 100
		wrongPosBlock.Subtrees = []*chainhash.Hash{testTx.TxIDChainHash()}
		wrongPosBlock.SubtreeSlices = []*subtree.Subtree{
			{
				Nodes: []subtree.Node{
					{Hash: *testTx.TxIDChainHash()},          // Regular transaction first
					{Hash: *subtree.CoinbasePlaceholderHash}, // Coinbase placeholder in wrong position
				},
			},
		}

		expectedBlockIDsMap := map[chainhash.Hash][]uint32{
			*testTx.TxIDChainHash(): {15},
		}

		mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
			Return(expectedBlockIDsMap, nil).Once()

		err := UpdateTxMinedStatus(ctx, logger, tSettings, mockStore, wrongPosBlock, 15, []uint32{}, true, nil)

		require.NoError(t, err)
		mockStore.AssertExpectations(t)
	})
}

// TestUpdateTxMinedStatus_ConcurrentProcessing tests concurrent processing of multiple subtrees
func TestUpdateTxMinedStatus_ConcurrentProcessing(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	tSettings.UtxoStore = settings.UtxoStoreSettings{
		SpendBatcherSize:  1,
		MaxMinedBatchSize: 10,
		MaxMinedRoutines:  3, // Allow concurrent processing
	}
	setWorkerSettings(tSettings)

	mockStore := &utxo.MockUtxostore{}

	// Create block with multiple subtrees
	block := &Block{}
	block.Height = 100
	block.Subtrees = []*chainhash.Hash{
		newTx(1).TxIDChainHash(),
		newTx(3).TxIDChainHash(),
		newTx(5).TxIDChainHash(),
	}
	block.SubtreeSlices = []*subtree.Subtree{
		{
			Nodes: []subtree.Node{
				{Hash: *newTx(1).TxIDChainHash()},
				{Hash: *newTx(2).TxIDChainHash()},
			},
		},
		{
			Nodes: []subtree.Node{
				{Hash: *newTx(3).TxIDChainHash()},
				{Hash: *newTx(4).TxIDChainHash()},
			},
		},
		{
			Nodes: []subtree.Node{
				{Hash: *newTx(5).TxIDChainHash()},
			},
		},
	}

	t.Run("should process multiple subtrees concurrently", func(t *testing.T) {
		// Should be called 3 times (once per subtree)
		mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
			Return(realMinedReturn(15), nil).Times(3)

		err := UpdateTxMinedStatus(ctx, logger, tSettings, mockStore, block, 15, []uint32{}, true, nil)

		require.NoError(t, err)
		mockStore.AssertExpectations(t)
	})
}

// TestUpdateTxMinedStatus_MissingSubtree tests handling of missing subtree
func TestUpdateTxMinedStatus_MissingSubtree(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	tSettings.UtxoStore = settings.UtxoStoreSettings{
		SpendBatcherSize:  1,
		MaxMinedBatchSize: 10,
		MaxMinedRoutines:  1,
	}
	setWorkerSettings(tSettings)

	mockStore := &utxo.MockUtxostore{}

	t.Run("should return error for missing subtree", func(t *testing.T) {
		block := &Block{}
		block.Height = 100
		block.Subtrees = []*chainhash.Hash{newTx(1).TxIDChainHash()}
		block.SubtreeSlices = []*subtree.Subtree{nil} // Missing subtree

		err := UpdateTxMinedStatus(ctx, logger, tSettings, mockStore, block, 15, []uint32{}, true, nil)

		require.Error(t, err)
		assert.Contains(t, err.Error(), "missing subtree")
	})
}

// Test_updateTxMinedStatus_Internal tests the internal updateTxMinedStatus function directly
func Test_updateTxMinedStatus_Internal(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	tSettings.UtxoStore = settings.UtxoStoreSettings{
		SpendBatcherSize:  1,
		MaxMinedBatchSize: 2, // Small batch size for testing
		MaxMinedRoutines:  1,
	}
	setWorkerSettings(tSettings)

	t.Run("should handle different batch remainder scenarios", func(t *testing.T) {
		mockStore := &utxo.MockUtxostore{}

		// Create block with 5 transactions (will create 2 full batches + 1 remainder)
		block := &Block{}
		block.Height = 100
		subtreeHash := newTx(1).TxIDChainHash()
		block.Subtrees = []*chainhash.Hash{subtreeHash}
		block.SubtreeSlices = []*subtree.Subtree{
			{
				Nodes: []subtree.Node{
					{Hash: *newTx(1).TxIDChainHash()},
					{Hash: *newTx(2).TxIDChainHash()},
					{Hash: *newTx(3).TxIDChainHash()},
					{Hash: *newTx(4).TxIDChainHash()},
					{Hash: *newTx(5).TxIDChainHash()},
				},
			},
		}

		// With batch size 2 and 5 transactions:
		// idx=0,1: accumulate → hashes=[0,1]
		// idx=2: accumulate then trigger (2%2==0) → SetMinedMulti with 3 hashes [0,1,2], reset
		// idx=3: accumulate → hashes=[3]
		// idx=4: accumulate then trigger (4%2==0) → SetMinedMulti with 2 hashes [3,4], reset
		// So expect 2 calls: first with 3 hashes, second with 2 hashes
		mockStore.On("SetMinedMulti", mock.Anything, mock.AnythingOfType("[]*chainhash.Hash"), mock.Anything).
			Run(func(args mock.Arguments) {
				hashes := args.Get(1).([]*chainhash.Hash)
				// First call should have 3 hashes, second call should have 2 hashes
				assert.True(t, len(hashes) == 3 || len(hashes) == 2, "Batch size should be 3 or 2")
			}).
			Return(realMinedReturn(15), nil).Times(2)

		chainBlockIDsMap := map[uint32]bool{}

		err := updateTxMinedStatus(ctx, logger, tSettings, mockStore, block, 15, chainBlockIDsMap, true, nil, false)

		require.NoError(t, err)
		mockStore.AssertExpectations(t)
	})

	t.Run("should validate block IDs against current chain in internal function", func(t *testing.T) {
		mockStore := &utxo.MockUtxostore{}

		testTx := newTx(100)
		block := &Block{}
		block.Height = 100
		block.Subtrees = []*chainhash.Hash{testTx.TxIDChainHash()}
		block.SubtreeSlices = []*subtree.Subtree{
			{
				Nodes: []subtree.Node{
					{Hash: *testTx.TxIDChainHash()},
				},
			},
		}

		// Mock SetMinedMulti to return conflicting block IDs plus the current
		// blockID 15 (required by the coverage postcondition).
		conflictingBlockIDsMap := map[chainhash.Hash][]uint32{
			*testTx.TxIDChainHash(): {5, 10, 15},
		}

		mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
			Return(conflictingBlockIDsMap, nil).Once()

		// Chain contains block IDs that conflict
		chainBlockIDsMap := map[uint32]bool{5: true, 10: true, 15: true}

		err := updateTxMinedStatus(ctx, logger, tSettings, mockStore, block, 15, chainBlockIDsMap, true, nil, false)

		require.Error(t, err)
		assert.Contains(t, err.Error(), "block contains a transaction already on our chain")

		mockStore.AssertExpectations(t)
	})

	t.Run("should handle mixed block ID validation results", func(t *testing.T) {
		mockStore := &utxo.MockUtxostore{}

		tx1 := newTx(1)
		tx2 := newTx(2)
		tx3 := newTx(3)

		block := &Block{}
		block.Height = 100
		subtreeHash := tx1.TxIDChainHash()
		block.Subtrees = []*chainhash.Hash{subtreeHash}
		block.SubtreeSlices = []*subtree.Subtree{
			{
				Nodes: []subtree.Node{
					{Hash: *tx1.TxIDChainHash()},
					{Hash: *tx2.TxIDChainHash()},
					{Hash: *tx3.TxIDChainHash()},
				},
			},
		}

		// Mixed results: tx1 conflicts, tx2 is new, tx3 is same block.
		// All slices include the current blockID 15 per the coverage postcondition.
		mixedBlockIDsMap := map[chainhash.Hash][]uint32{
			*tx1.TxIDChainHash(): {5, 15},  // Conflicts with current chain
			*tx2.TxIDChainHash(): {99, 15}, // Not on current chain (OK)
			*tx3.TxIDChainHash(): {15},     // Same block being mined (OK)
		}

		mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
			Return(mixedBlockIDsMap, nil).Once()

		// Chain contains block ID 5 and 15
		chainBlockIDsMap := map[uint32]bool{5: true, 15: true}

		warnLogger := &warnCaptureLogger{Logger: ulogger.TestLogger{}}
		err := updateTxMinedStatus(ctx, warnLogger, tSettings, mockStore, block, 15, chainBlockIDsMap, true, nil, false)

		// Should fail because tx1 conflicts (block ID 5 is on current chain)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "block contains a transaction already on our chain")
		// The conflicting block's store id is logged; the verdict names the transaction.
		require.NotContains(t, err.Error(), "blockID")
		require.NotContains(t, err.Error(), "block ID 5")
		require.Contains(t, fmt.Sprint(warnLogger.warned()), "block ID 5")

		mockStore.AssertExpectations(t)
	})

	t.Run("should error when SetMinedMulti returns empty blockIDsMap (coverage gap)", func(t *testing.T) {
		mockStore := &utxo.MockUtxostore{}

		testTx := newTx(100)
		block := &Block{}
		block.Height = 100
		block.Subtrees = []*chainhash.Hash{testTx.TxIDChainHash()}
		block.SubtreeSlices = []*subtree.Subtree{
			{
				Nodes: []subtree.Node{
					{Hash: *testTx.TxIDChainHash()},
				},
			},
		}

		// Empty blockIDsMap — every submitted hash is unaccounted for, which the
		// SetMinedMulti coverage postcondition now treats as a hard error.
		emptyBlockIDsMap := map[chainhash.Hash][]uint32{}

		mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
			Return(emptyBlockIDsMap, nil).Once()

		chainBlockIDsMap := map[uint32]bool{5: true, 10: true}

		err := updateTxMinedStatus(ctx, logger, tSettings, mockStore, block, 15, chainBlockIDsMap, true, nil, false)

		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to set mined status")

		mockStore.AssertExpectations(t)
	})

	t.Run("should error when SetMinedMulti omits the current blockID for a hash", func(t *testing.T) {
		mockStore := &utxo.MockUtxostore{}

		testTx := newTx(101)
		block := &Block{}
		block.Height = 100
		block.Subtrees = []*chainhash.Hash{testTx.TxIDChainHash()}
		block.SubtreeSlices = []*subtree.Subtree{
			{
				Nodes: []subtree.Node{
					{Hash: *testTx.TxIDChainHash()},
				},
			},
		}

		// The hash is present but its slice does not contain blockID 15.
		blockIDsMap := map[chainhash.Hash][]uint32{
			*testTx.TxIDChainHash(): {7, 9}, // current blockID 15 missing
		}

		mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
			Return(blockIDsMap, nil).Once()

		err := updateTxMinedStatus(ctx, logger, tSettings, mockStore, block, 15, map[uint32]bool{}, true, nil, false)

		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to set mined status")

		mockStore.AssertExpectations(t)
	})

	t.Run("should error when SetMinedMulti partially omits hashes (expression path empty BlockIDs)", func(t *testing.T) {
		// Simulates the Aerospike expression path returning an empty state.BlockIDs
		// for one record: that hash gets dropped from blockIDsMap entirely while
		// other hashes in the same batch are returned correctly. The model-layer
		// coverage check must flag the missing hash as a postcondition violation.
		mockStore := &utxo.MockUtxostore{}

		tx1 := newTx(201)
		tx2 := newTx(202) // expression path returns empty BlockIDs → omitted from map
		block := &Block{}
		block.Height = 100
		block.Subtrees = []*chainhash.Hash{tx1.TxIDChainHash()}
		block.SubtreeSlices = []*subtree.Subtree{
			{
				Nodes: []subtree.Node{
					{Hash: *tx1.TxIDChainHash()},
					{Hash: *tx2.TxIDChainHash()},
				},
			},
		}

		blockIDsMap := map[chainhash.Hash][]uint32{
			*tx1.TxIDChainHash(): {15},
			// tx2 absent — simulates state.BlockIDs == 0 in the expression path
			// where `if len(state.BlockIDs) > 0 { blockIDs[*hash] = ... }` skips
			// the assignment.
		}

		mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
			Return(blockIDsMap, nil).Once()

		err := updateTxMinedStatus(ctx, logger, tSettings, mockStore, block, 15, map[uint32]bool{}, true, nil, false)

		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to set mined status")

		mockStore.AssertExpectations(t)
	})

	t.Run("should tolerate empty blockIDsMap when unsetMined is true", func(t *testing.T) {
		mockStore := &utxo.MockUtxostore{}

		testTx := newTx(102)
		block := &Block{}
		block.Height = 100
		block.Subtrees = []*chainhash.Hash{testTx.TxIDChainHash()}
		block.SubtreeSlices = []*subtree.Subtree{
			{
				Nodes: []subtree.Node{
					{Hash: *testTx.TxIDChainHash()},
				},
			},
		}

		// Empty map is intentional during unset-mined (e.g. tx already gone).
		mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
			Return(map[chainhash.Hash][]uint32{}, nil).Once()

		err := updateTxMinedStatus(ctx, logger, tSettings, mockStore, block, 15, map[uint32]bool{}, true, nil, true)

		require.NoError(t, err)
		mockStore.AssertExpectations(t)
	})

	t.Run("coverage-only failure reports a coverage-specific error", func(t *testing.T) {
		// Pure coverage-gap scenario: SetMinedMulti returns nil error but omits the
		// current blockID for one hash. The final error must identify this as a
		// coverage gap, not as a batch I/O failure.
		mockStore := &utxo.MockUtxostore{}

		testTx := newTx(301)
		block := &Block{}
		block.Height = 100
		block.Subtrees = []*chainhash.Hash{testTx.TxIDChainHash()}
		block.SubtreeSlices = []*subtree.Subtree{
			{
				Nodes: []subtree.Node{{Hash: *testTx.TxIDChainHash()}},
			},
		}

		// Hash present, but its slice does not contain current blockID 15.
		blockIDsMap := map[chainhash.Hash][]uint32{
			*testTx.TxIDChainHash(): {},
		}

		mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
			Return(blockIDsMap, nil).Once()

		err := updateTxMinedStatus(ctx, logger, tSettings, mockStore, block, 15, map[uint32]bool{9: true}, true, nil, false)

		require.Error(t, err)
		require.Contains(t, err.Error(), "coverage gap(s) from SetMinedMulti")
		require.NotContains(t, err.Error(), "batches", "pure coverage-gap error must not mention batches")
		require.False(t, minedWriteIncomplete(err), "a coverage gap does not say the record is missing")
		mockStore.AssertExpectations(t)
	})

	// Pure I/O: SetMinedMulti returns an error, which the model layer surfaces as a batches-failed
	// error. Only a run that marks the block, and whose store says its only failures are missing
	// records, is marked as having left only unmarked records.
	for _, c := range []struct {
		name       string
		unsetMined bool
		// onlyMissing has the store say every failure is a transaction with no record; cleanupOnTop
		// joins a failed lock clear of extra records on top of that error, as the store does.
		onlyMissing  bool
		cleanupOnTop bool
	}{
		{name: "I/O-only failure reports a batch-specific error"},
		{name: "a batch whose only failures are missing records is marked as only unmarked records", onlyMissing: true},
		{name: "an I/O failure of a run that unmarks the block is not marked as only unmarked records", unsetMined: true, onlyMissing: true},
		{name: "a lock clear of extra records that did not finish is not marked as only unmarked records", onlyMissing: true, cleanupOnTop: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			mockStore := &utxo.MockUtxostore{}

			testTx := newTx(302)
			block := &Block{}
			block.Height = 100
			block.Subtrees = []*chainhash.Hash{testTx.TxIDChainHash()}
			block.SubtreeSlices = []*subtree.Subtree{{Nodes: []subtree.Node{{Hash: *testTx.TxIDChainHash()}}}}

			var storeErr error = errors.NewNetworkTimeoutError("simulated timeout")
			if c.onlyMissing {
				storeErr = utxo.MarkSetMinedOnlyMissing(errors.NewTxNotFoundError("transaction not found"))
			}

			if c.cleanupOnTop {
				// The store's cleanup error comes first and wraps the mined update's.
				storeErr = errors.Join(errors.NewStorageError("[clearLockedOnRecordsMulti] failed to clear locked flag"), storeErr)
			}

			mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
				Return(map[chainhash.Hash][]uint32(nil), storeErr).Once()

			err := updateTxMinedStatus(ctx, logger, tSettings, mockStore, block, 15, map[uint32]bool{9: true}, true, nil, c.unsetMined)

			require.Error(t, err)
			require.Contains(t, err.Error(), "failed to set mined status for")
			require.Contains(t, err.Error(), "1 batches")
			require.NotContains(t, err.Error(), "coverage gap", "pure I/O error must not mention coverage gaps")
			require.Equal(t, !c.unsetMined && c.onlyMissing && !c.cleanupOnTop, minedWriteIncomplete(err), "only a write that marks the block and failed only on missing records judges what it left")
			mockStore.AssertExpectations(t)
		})
	}

	t.Run("mixed I/O and coverage failures report a combined error", func(t *testing.T) {
		// Two SetMinedMulti calls: one returns success with a coverage gap, the
		// other returns an I/O error. The final error must mention both counts
		// so operators can tell them apart.
		//
		// With MaxMinedBatchSize=1 and 3 nodes the batching code flushes at
		// idx==1 (2 hashes) and again at idx==2 (1 hash). See the comment in
		// updateTxMinedStatus describing the idx > 0 && idx%MaxMinedBatchSize==0
		// trigger.
		freshSettings := test.CreateBaseTestSettings(t)
		freshSettings.UtxoStore = settings.UtxoStoreSettings{
			SpendBatcherSize:  1,
			MaxMinedBatchSize: 1,
			MaxMinedRoutines:  1,
		}
		setWorkerSettings(freshSettings)

		mockStore := &utxo.MockUtxostore{}

		tx1 := newTx(401)
		tx2 := newTx(402)
		tx3 := newTx(403)
		block := &Block{}
		block.Height = 100
		block.Subtrees = []*chainhash.Hash{tx1.TxIDChainHash()}
		block.SubtreeSlices = []*subtree.Subtree{
			{
				Nodes: []subtree.Node{
					{Hash: *tx1.TxIDChainHash()},
					{Hash: *tx2.TxIDChainHash()},
					{Hash: *tx3.TxIDChainHash()},
				},
			},
		}

		// First batch ([tx1, tx2]): success but tx1's slice omits blockID 15 -> 1 coverage gap.
		mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
			Return(map[chainhash.Hash][]uint32{
				*tx1.TxIDChainHash(): {},   // coverage gap: 15 missing
				*tx2.TxIDChainHash(): {15}, // covered
			}, nil).Once()
		// Second batch ([tx3]): I/O failure -> 1 batch error.
		mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
			Return(map[chainhash.Hash][]uint32(nil), errors.NewNetworkTimeoutError("simulated timeout")).Once()

		err := updateTxMinedStatus(ctx, logger, freshSettings, mockStore, block, 15, map[uint32]bool{9: true}, true, nil, false)

		require.Error(t, err)
		require.Contains(t, err.Error(), "failed to set mined status for 1 batches and 1 coverage gap(s) detected")
		require.False(t, minedWriteIncomplete(err), "neither a timeout nor a coverage gap says the records are missing")
		mockStore.AssertExpectations(t)
	})

	// A batch flushed before the subtree's last is judged like the last: an unmarked failure there
	// leaves the block unmarked even when the last batch failed only on missing records.
	for _, c := range []struct {
		name        string
		firstMarked bool
	}{
		{name: "an unmarked failure in a batch before the last leaves the block unmarked"},
		{name: "marked failures in every batch mark the block", firstMarked: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			freshSettings := test.CreateBaseTestSettings(t)
			freshSettings.UtxoStore = settings.UtxoStoreSettings{SpendBatcherSize: 1, MaxMinedBatchSize: 2, MaxMinedRoutines: 1}
			setWorkerSettings(freshSettings)

			mockStore := &utxo.MockUtxostore{}

			tx1, tx2, tx3, tx4 := newTx(451), newTx(452), newTx(453), newTx(454)
			block := &Block{}
			block.Height = 100
			block.Subtrees = []*chainhash.Hash{tx1.TxIDChainHash()}
			block.SubtreeSlices = []*subtree.Subtree{{Nodes: []subtree.Node{
				{Hash: *tx1.TxIDChainHash()}, {Hash: *tx2.TxIDChainHash()}, {Hash: *tx3.TxIDChainHash()}, {Hash: *tx4.TxIDChainHash()},
			}}}

			missing := utxo.MarkSetMinedOnlyMissing(errors.NewTxNotFoundError("transaction not found"))

			var firstErr error = errors.NewNetworkTimeoutError("simulated timeout")
			if c.firstMarked {
				firstErr = missing
			}

			// With a batch size of 2 the loop flushes [tx1, tx2, tx3] at idx 2 and leaves [tx4] for the remainder.
			batchOf := func(n int) interface{} {
				return mock.MatchedBy(func(hashes []*chainhash.Hash) bool { return len(hashes) == n })
			}
			mockStore.On("SetMinedMulti", mock.Anything, batchOf(3), mock.Anything).
				Return(map[chainhash.Hash][]uint32(nil), firstErr).Once()
			mockStore.On("SetMinedMulti", mock.Anything, batchOf(1), mock.Anything).
				Return(map[chainhash.Hash][]uint32(nil), missing).Once()

			err := updateTxMinedStatus(ctx, logger, freshSettings, mockStore, block, 15, map[uint32]bool{9: true}, true, nil, false)

			require.ErrorContains(t, err, "failed to set mined status for 2 batches")
			require.Equal(t, c.firstMarked, minedWriteIncomplete(err))
			mockStore.AssertExpectations(t)
		})
	}

	// The error for unmarked records hides a verdict the write also reached, so it must not say the
	// write found nothing else.
	for _, c := range []struct {
		name     string
		ids      []uint32
		chainIDs map[uint32]bool
		client   *mockBlockchainClientForSlowPath
		marked   bool
	}{
		{name: "a transaction already on our chain beside a failed batch", ids: []uint32{15, 9}, chainIDs: map[uint32]bool{9: true}},
		{name: "an older block id with no blockchain client to check it", ids: []uint32{15, 3}, chainIDs: map[uint32]bool{9: true}},
		{name: "an empty list of the chain's block ids, which skips the check", ids: []uint32{15, 9}, chainIDs: map[uint32]bool{}},
		// The control: the same older id, checked and found off our chain, leaves only the unmarked records.
		{name: "an older block id the blockchain finds off our chain", ids: []uint32{15, 3}, chainIDs: map[uint32]bool{9: true}, client: &mockBlockchainClientForSlowPath{checkBlockResult: false}, marked: true},
	} {
		t.Run(fmt.Sprintf("%s, marked as only unmarked records %t", c.name, c.marked), func(t *testing.T) {
			freshSettings := test.CreateBaseTestSettings(t)
			freshSettings.UtxoStore = settings.UtxoStoreSettings{
				SpendBatcherSize:  1,
				MaxMinedBatchSize: 1,
				MaxMinedRoutines:  1,
			}
			setWorkerSettings(freshSettings)

			mockStore := &utxo.MockUtxostore{}

			tx1, tx2, tx3 := newTx(501), newTx(502), newTx(503)
			block := &Block{}
			block.Height = 100
			block.Subtrees = []*chainhash.Hash{tx1.TxIDChainHash()}
			block.SubtreeSlices = []*subtree.Subtree{
				{
					Nodes: []subtree.Node{
						{Hash: *tx1.TxIDChainHash()},
						{Hash: *tx2.TxIDChainHash()},
						{Hash: *tx3.TxIDChainHash()},
					},
				},
			}

			mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
				Return(map[chainhash.Hash][]uint32{
					*tx1.TxIDChainHash(): c.ids,
					*tx2.TxIDChainHash(): {15},
				}, nil).Once()
			mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
				Return(map[chainhash.Hash][]uint32(nil), utxo.MarkSetMinedOnlyMissing(errors.NewTxNotFoundError("transaction not found"))).Once()

			var client blockchainClientI
			if c.client != nil {
				client = c.client
			}

			err := updateTxMinedStatus(ctx, logger, freshSettings, mockStore, block, 15, c.chainIDs, true, client, false)

			require.ErrorContains(t, err, "failed to set mined status for 1 batches")
			require.Equal(t, c.marked, minedWriteIncomplete(err))
			mockStore.AssertExpectations(t)
		})
	}

	// The mined write passes over the transactions the lane bitmaps files list as stored without a
	// record, sends no batch they fill whole, and still submits them all when unsetting.
	t.Run("transactions listed without a record are passed over", func(t *testing.T) {
		freshSettings := test.CreateBaseTestSettings(t)
		freshSettings.UtxoStore = settings.UtxoStoreSettings{SpendBatcherSize: 1, MaxMinedBatchSize: 1, MaxMinedRoutines: 1}
		setWorkerSettings(freshSettings)

		txs := []*bt.Tx{newTx(501), newTx(502), newTx(503)}
		block := &Block{}
		block.Height = 100
		block.Subtrees = []*chainhash.Hash{txs[0].TxIDChainHash()}
		block.SubtreeSlices = []*subtree.Subtree{{Nodes: []subtree.Node{{Hash: *txs[0].TxIDChainHash()}, {Hash: *txs[1].TxIDChainHash()}, {Hash: *txs[2].TxIDChainHash()}}}}

		listed := ContextWithTxsWithoutRecord(ctx, map[int]*roaring64.Bitmap{0: roaring64.BitmapOf(0, 1)})

		for _, unset := range []bool{false, true} {
			var batches [][]chainhash.Hash

			mockStore := &utxo.MockUtxostore{}
			mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
				batch := make([]chainhash.Hash, 0, 2)
				for _, hash := range args.Get(1).([]*chainhash.Hash) {
					batch = append(batch, *hash)
				}

				batches = append(batches, batch)
			}).Return(map[chainhash.Hash][]uint32{*txs[2].TxIDChainHash(): {15}}, nil)

			err := updateTxMinedStatus(listed, logger, freshSettings, mockStore, block, 15, map[uint32]bool{}, true, nil, unset)
			require.NoError(t, err)

			if unset {
				require.Equal(t, [][]chainhash.Hash{{*txs[0].TxIDChainHash(), *txs[1].TxIDChainHash()}, {*txs[2].TxIDChainHash()}}, batches)
			} else {
				require.Equal(t, [][]chainhash.Hash{{*txs[2].TxIDChainHash()}}, batches)
			}
		}
	})
}

// minedWriteIncomplete reports whether err carries MinedWriteIncompleteKey.
func minedWriteIncomplete(err error) bool {
	var e *errors.Error

	return errors.As(err, &e) && e.GetData(MinedWriteIncompleteKey) == true
}

// Test_updateTxMinedStatus_EdgeCases tests additional edge cases and boundary conditions
func Test_updateTxMinedStatus_EdgeCases(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	tSettings.UtxoStore = settings.UtxoStoreSettings{
		SpendBatcherSize:  1,
		MaxMinedBatchSize: 10,
		MaxMinedRoutines:  1,
	}
	setWorkerSettings(tSettings)

	t.Run("should handle zero length subtree nodes", func(t *testing.T) {
		mockStore := &utxo.MockUtxostore{}

		block := &Block{}
		block.Height = 100
		emptyHash := newTx(1).TxIDChainHash() // Placeholder hash for empty subtree
		block.Subtrees = []*chainhash.Hash{emptyHash}
		block.SubtreeSlices = []*subtree.Subtree{
			{
				Nodes: []subtree.Node{}, // Empty subtree
			},
		}

		chainBlockIDsMap := map[uint32]bool{}

		err := updateTxMinedStatus(ctx, logger, tSettings, mockStore, block, 15, chainBlockIDsMap, true, nil, false)

		// Should succeed without calling SetMinedMulti (no nodes to process)
		require.NoError(t, err)
		mockStore.AssertNotCalled(t, "SetMinedMulti")
	})

	t.Run("should handle all coinbase placeholders in subtree", func(t *testing.T) {
		mockStore := &utxo.MockUtxostore{}

		block := &Block{}
		block.Height = 100
		placeholderHash := subtree.CoinbasePlaceholderHash
		block.Subtrees = []*chainhash.Hash{placeholderHash}
		block.SubtreeSlices = []*subtree.Subtree{
			{
				Nodes: []subtree.Node{
					{Hash: *subtree.CoinbasePlaceholderHash}, // All placeholders
					{Hash: *subtree.CoinbasePlaceholderHash},
					{Hash: *subtree.CoinbasePlaceholderHash},
				},
			},
		}

		chainBlockIDsMap := map[uint32]bool{}

		err := updateTxMinedStatus(ctx, logger, tSettings, mockStore, block, 15, chainBlockIDsMap, true, nil, false)

		// Should succeed without calling SetMinedMulti (all placeholders skipped)
		require.NoError(t, err)
		mockStore.AssertNotCalled(t, "SetMinedMulti")
	})

	t.Run("should handle very large batch processing", func(t *testing.T) {
		mockStore := &utxo.MockUtxostore{}

		// Create large batch size settings
		largeBatchSettings := test.CreateBaseTestSettings(t)
		largeBatchSettings.UtxoStore = settings.UtxoStoreSettings{
			SpendBatcherSize:  1,
			MaxMinedBatchSize: 1000, // Very large batch
			MaxMinedRoutines:  1,
		}

		// Create subtree with many transactions
		nodes := make([]subtree.Node, 500)
		for i := 0; i < 500; i++ {
			nodes[i] = subtree.Node{Hash: *newTx(uint32(i + 1)).TxIDChainHash()}
		}

		block := &Block{}
		block.Height = 100
		largeBatchHash := newTx(1).TxIDChainHash()
		block.Subtrees = []*chainhash.Hash{largeBatchHash}
		block.SubtreeSlices = []*subtree.Subtree{{Nodes: nodes}}

		// Should be called once with all 500 transactions
		mockStore.On("SetMinedMulti", mock.Anything, mock.AnythingOfType("[]*chainhash.Hash"), mock.Anything).
			Run(func(args mock.Arguments) {
				hashes := args.Get(1).([]*chainhash.Hash)
				assert.Len(t, hashes, 500, "Should process all 500 transactions in one batch")
			}).
			Return(realMinedReturn(15), nil).Once()

		chainBlockIDsMap := map[uint32]bool{}

		err := updateTxMinedStatus(ctx, logger, largeBatchSettings, mockStore, block, 15, chainBlockIDsMap, true, nil, false)

		require.NoError(t, err)
		mockStore.AssertExpectations(t)
	})

	t.Run("should handle exact batch boundary conditions", func(t *testing.T) {
		mockStore := &utxo.MockUtxostore{}

		boundarySettings := test.CreateBaseTestSettings(t)
		boundarySettings.UtxoStore = settings.UtxoStoreSettings{
			SpendBatcherSize:  1,
			MaxMinedBatchSize: 3, // Exact boundary testing
			MaxMinedRoutines:  1,
		}

		// Create exactly 3 transactions (should fit in one batch exactly)
		block := &Block{}
		block.Height = 100
		boundaryHash := newTx(1).TxIDChainHash()
		block.Subtrees = []*chainhash.Hash{boundaryHash}
		block.SubtreeSlices = []*subtree.Subtree{
			{
				Nodes: []subtree.Node{
					{Hash: *newTx(1).TxIDChainHash()},
					{Hash: *newTx(2).TxIDChainHash()},
					{Hash: *newTx(3).TxIDChainHash()},
				},
			},
		}

		// Should be called exactly once with all 3 transactions
		mockStore.On("SetMinedMulti", mock.Anything, mock.AnythingOfType("[]*chainhash.Hash"), mock.Anything).
			Run(func(args mock.Arguments) {
				hashes := args.Get(1).([]*chainhash.Hash)
				assert.Len(t, hashes, 3, "Should process exactly 3 transactions in one batch")
			}).
			Return(realMinedReturn(15), nil).Once()

		chainBlockIDsMap := map[uint32]bool{}

		err := updateTxMinedStatus(ctx, logger, boundarySettings, mockStore, block, 15, chainBlockIDsMap, true, nil, false)

		require.NoError(t, err)
		mockStore.AssertExpectations(t)
	})

	t.Run("should continue processing all transactions even when SetMinedMulti errors occur", func(t *testing.T) {
		mockStore := &utxo.MockUtxostore{}

		// Create block with multiple transactions
		tx1 := newTx(1)
		tx2 := newTx(2)
		tx3 := newTx(3)

		block := &Block{}
		block.Height = 100
		block.Subtrees = []*chainhash.Hash{tx1.TxIDChainHash()}
		block.SubtreeSlices = []*subtree.Subtree{
			{
				Nodes: []subtree.Node{
					{Hash: *tx1.TxIDChainHash()},
					{Hash: *tx2.TxIDChainHash()},
					{Hash: *tx3.TxIDChainHash()},
				},
			},
		}

		emptyBlockIDsMap := map[chainhash.Hash][]uint32{}

		// Mock SetMinedMulti to return an error - simulating a timeout or storage error
		// The new behavior should log this error but continue processing
		mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
			Return(emptyBlockIDsMap, errors.NewNetworkTimeoutError("timeout error")).Once()

		chainBlockIDsMap := map[uint32]bool{}

		// Call with unsetMined=false (valid block) - errors should be returned
		err := updateTxMinedStatus(ctx, logger, tSettings, mockStore, block, 15, chainBlockIDsMap, true, nil, false)

		// Should return error for valid blocks when SetMinedMulti fails
		require.Error(t, err)
		// Error message should be generic, not containing the original "timeout error" string
		assert.Contains(t, err.Error(), "failed to set mined status for")
		assert.Contains(t, err.Error(), "1 batches") // 1 batch failed

		mockStore.AssertExpectations(t)
	})

	t.Run("should return error for invalid blocks when SetMinedMulti errors occur", func(t *testing.T) {
		mockStore := &utxo.MockUtxostore{}

		testTx := newTx(100)
		block := &Block{}
		block.Height = 100
		block.Subtrees = []*chainhash.Hash{testTx.TxIDChainHash()}
		block.SubtreeSlices = []*subtree.Subtree{
			{
				Nodes: []subtree.Node{
					{Hash: *testTx.TxIDChainHash()},
				},
			},
		}

		emptyBlockIDsMap := map[chainhash.Hash][]uint32{}

		// Mock SetMinedMulti to return an error
		mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
			Return(emptyBlockIDsMap, errors.NewStorageError("storage error")).Once()

		chainBlockIDsMap := map[uint32]bool{}

		// Call with unsetMined=true (invalid block). A swallowed error here let the caller
		// set mined_set with the revert incomplete, so the block was never revisited (GAP-BV-057).
		err := updateTxMinedStatus(ctx, logger, tSettings, mockStore, block, 15, chainBlockIDsMap, true, nil, true)

		require.Error(t, err)
		require.Contains(t, err.Error(), "failed to set mined status for 1 batches")

		mockStore.AssertExpectations(t)
	})
}

// mockBlockchainClientForSlowPath is a simple mock implementation of blockchainClientI for testing slow-path detection
// We define it locally to avoid import cycles since services/blockchain imports model
type mockBlockchainClientForSlowPath struct {
	checkBlockResult bool
	checkBlockError  error
	calledWith       []uint32
	calledWithHash   *chainhash.Hash
	wasCalled        bool
}

func (m *mockBlockchainClientForSlowPath) CheckBlockIsAncestorOfBlock(ctx context.Context, blockIDs []uint32, blockHash *chainhash.Hash) (bool, error) {
	m.calledWith = blockIDs
	m.calledWithHash = blockHash
	m.wasCalled = true
	return m.checkBlockResult, m.checkBlockError
}

// warnCaptureLogger records Warnf messages so a test can assert what was logged,
// delegating every other method to an embedded test logger.
type warnCaptureLogger struct {
	ulogger.Logger

	mu       sync.Mutex
	warnings []string
}

func (l *warnCaptureLogger) Warnf(format string, args ...interface{}) {
	l.mu.Lock()
	l.warnings = append(l.warnings, fmt.Sprintf(format, args...))
	l.mu.Unlock()
	l.Logger.Warnf(format, args...)
}

func (l *warnCaptureLogger) warned() []string {
	l.mu.Lock()
	defer l.mu.Unlock()

	out := make([]string, len(l.warnings))
	copy(out, l.warnings)

	return out
}

// TestUpdateTxMinedStatus_BlockIDsStayOutOfTheVerdict: block ids are this node's
// store keys, not block hashes or heights, and the verdict crosses to RPC and is
// stored as the invalid block's reason. The id, and on the slow path the number
// of ids checked, go to the log. The fast-path verdict names the transaction; the
// slow-path verdict names none, as before.
func TestUpdateTxMinedStatus_BlockIDsStayOutOfTheVerdict(t *testing.T) {
	ctx := context.Background()
	tSettings := test.CreateBaseTestSettings(t)
	setWorkerSettings(tSettings)

	minedBlock := func(tx *bt.Tx) *Block {
		return &Block{
			Height:        100,
			Subtrees:      []*chainhash.Hash{tx.TxIDChainHash()},
			SubtreeSlices: []*subtree.Subtree{{Nodes: []subtree.Node{{Hash: *tx.TxIDChainHash()}}}},
		}
	}

	t.Run("fast path", func(t *testing.T) {
		logger := &warnCaptureLogger{Logger: ulogger.TestLogger{}}
		testTx := newTx(100)
		mockStore := &utxo.MockUtxostore{}
		mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
			Return(map[chainhash.Hash][]uint32{*testTx.TxIDChainHash(): {77123, 15}}, nil).Once()

		err := updateTxMinedStatus(ctx, logger, tSettings, mockStore, minedBlock(testTx), 15, map[uint32]bool{77123: true}, true, nil, false)
		require.ErrorIs(t, err, errors.ErrBlockInvalid)
		require.Contains(t, err.Error(), "block contains a transaction already on our chain")
		require.NotContains(t, err.Error(), "77123")

		require.Contains(t, fmt.Sprint(logger.warned()), "77123", "the id is still recorded")
	})

	t.Run("fast path, two transactions already on our chain", func(t *testing.T) {
		// The verdict is stored as the block's invalid reason, so the transaction it
		// names must be the one whose block id was logged: otherwise that
		// transaction's id is recorded nowhere.
		logger := &warnCaptureLogger{Logger: ulogger.TestLogger{}}
		txA, txB := newTx(100), newTx(200)
		blockIDOf := map[string]string{txA.TxID(): "block ID 77123", txB.TxID(): "block ID 77124"}

		block := minedBlock(txA)
		block.SubtreeSlices[0].Nodes = append(block.SubtreeSlices[0].Nodes, subtree.Node{Hash: *txB.TxIDChainHash()})

		mockStore := &utxo.MockUtxostore{}
		mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
			Return(map[chainhash.Hash][]uint32{
				*txA.TxIDChainHash(): {77123, 15},
				*txB.TxIDChainHash(): {77124, 15},
			}, nil).Once()

		err := updateTxMinedStatus(ctx, logger, tSettings, mockStore, block, 15, map[uint32]bool{77123: true, 77124: true}, true, nil, false)
		require.ErrorIs(t, err, errors.ErrBlockInvalid)

		var logged []string
		for _, line := range logger.warned() {
			if strings.Contains(line, "is already on our chain in block ID") {
				logged = append(logged, line)
			}
		}

		require.Len(t, logged, 1, "once per block")

		named := 0
		for txID, blockID := range blockIDOf {
			if strings.Contains(err.Error(), txID) {
				named++
				require.Contains(t, logged[0], txID, "the logged transaction is the one the verdict names")
				require.Contains(t, logged[0], blockID)
			}
		}

		require.Equal(t, 1, named, "the verdict names exactly one transaction")
	})

	t.Run("slow path", func(t *testing.T) {
		logger := &warnCaptureLogger{Logger: ulogger.TestLogger{}}
		testTx := newTx(100)
		mockStore := &utxo.MockUtxostore{}
		mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
			Return(map[chainhash.Hash][]uint32{*testTx.TxIDChainHash(): {88445, 15}}, nil).Once()

		err := updateTxMinedStatus(ctx, logger, tSettings, mockStore, minedBlock(testTx), 15, map[uint32]bool{10: true}, true,
			&mockBlockchainClientForSlowPath{checkBlockResult: true}, false)
		require.ErrorIs(t, err, errors.ErrBlockInvalid)
		require.Contains(t, err.Error(), "block contains a transaction already on our chain")
		require.Contains(t, err.Error(), "slow path")
		require.NotContains(t, err.Error(), "block IDs", "neither the ids nor how many of them the store holds")

		require.Contains(t, fmt.Sprint(logger.warned()), "1 unique old block IDs", "the count is still recorded")
	})
}

func TestUpdateTxMinedStatus_SlowPathDetection(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	setWorkerSettings(tSettings)

	t.Run("should detect collision via slow-path when block ID is not in chainBlockIDsMap", func(t *testing.T) {
		mockStore := &utxo.MockUtxostore{}

		testTx := newTx(100)
		block := &Block{}
		block.Height = 100
		block.Subtrees = []*chainhash.Hash{testTx.TxIDChainHash()}
		block.SubtreeSlices = []*subtree.Subtree{
			{
				Nodes: []subtree.Node{
					{Hash: *testTx.TxIDChainHash()},
				},
			},
		}

		// SetMinedMulti returns block ID 5 (which is NOT in chainBlockIDsMap)
		blockIDsMap := map[chainhash.Hash][]uint32{
			*testTx.TxIDChainHash(): {5},
		}

		mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
			Return(blockIDsMap, nil).Once()

		// chainBlockIDsMap only contains block ID 10 (not 5)
		chainBlockIDsMap := map[uint32]bool{10: true}

		// Mock blockchain client returns true (block 5 is on current chain)
		mockClient := &mockBlockchainClientForSlowPath{checkBlockResult: true}

		err := updateTxMinedStatus(ctx, logger, tSettings, mockStore, block, 15, chainBlockIDsMap, true, mockClient, false)

		// Should get BlockInvalidError because slow-path detected collision
		require.Error(t, err)
		assert.Contains(t, err.Error(), "slow path")
		assert.Contains(t, err.Error(), "transaction already on our chain")

		// Verify the blockchain client was called with block ID 5
		require.True(t, mockClient.wasCalled)
		require.Contains(t, mockClient.calledWith, uint32(5))

		mockStore.AssertExpectations(t)
	})

	t.Run("should not error when slow-path finds block IDs not on current chain", func(t *testing.T) {
		mockStore := &utxo.MockUtxostore{}

		testTx := newTx(200)
		block := &Block{}
		block.Height = 200
		block.Subtrees = []*chainhash.Hash{testTx.TxIDChainHash()}
		block.SubtreeSlices = []*subtree.Subtree{
			{
				Nodes: []subtree.Node{
					{Hash: *testTx.TxIDChainHash()},
				},
			},
		}

		// SetMinedMulti returns block IDs 99 (historical, NOT in chainBlockIDsMap)
		// and 25 (the current blockID being mined; required by the postcondition).
		blockIDsMap := map[chainhash.Hash][]uint32{
			*testTx.TxIDChainHash(): {99, 25},
		}

		mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
			Return(blockIDsMap, nil).Once()

		// chainBlockIDsMap does not contain block ID 99
		chainBlockIDsMap := map[uint32]bool{10: true, 20: true}

		// Mock blockchain client returns false (block 99 is NOT on current chain - orphaned block)
		mockClient := &mockBlockchainClientForSlowPath{checkBlockResult: false}

		err := updateTxMinedStatus(ctx, logger, tSettings, mockStore, block, 25, chainBlockIDsMap, true, mockClient, false)

		// Should succeed because block 99 is not on current chain
		require.NoError(t, err)

		// Verify the blockchain client was called
		require.True(t, mockClient.wasCalled)
		require.Contains(t, mockClient.calledWith, uint32(99))

		mockStore.AssertExpectations(t)
	})

	t.Run("should skip slow-path when unsetMined is true", func(t *testing.T) {
		mockStore := &utxo.MockUtxostore{}

		testTx := newTx(300)
		block := &Block{}
		block.Height = 300
		block.Subtrees = []*chainhash.Hash{testTx.TxIDChainHash()}
		block.SubtreeSlices = []*subtree.Subtree{
			{
				Nodes: []subtree.Node{
					{Hash: *testTx.TxIDChainHash()},
				},
			},
		}

		// SetMinedMulti returns block ID 5 (which is NOT in chainBlockIDsMap)
		blockIDsMap := map[chainhash.Hash][]uint32{
			*testTx.TxIDChainHash(): {5},
		}

		mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
			Return(blockIDsMap, nil).Once()

		chainBlockIDsMap := map[uint32]bool{10: true}

		// Mock blockchain client - should NOT be called when unsetMined is true
		mockClient := &mockBlockchainClientForSlowPath{checkBlockResult: true}

		// unsetMined=true should skip slow-path check
		err := updateTxMinedStatus(ctx, logger, tSettings, mockStore, block, 15, chainBlockIDsMap, true, mockClient, true)

		require.NoError(t, err)

		// Verify the blockchain client was NOT called
		require.False(t, mockClient.wasCalled)

		mockStore.AssertExpectations(t)
	})

	t.Run("should handle blockchain client error gracefully", func(t *testing.T) {
		mockStore := &utxo.MockUtxostore{}

		testTx := newTx(400)
		block := &Block{}
		block.Height = 400
		block.Subtrees = []*chainhash.Hash{testTx.TxIDChainHash()}
		block.SubtreeSlices = []*subtree.Subtree{
			{
				Nodes: []subtree.Node{
					{Hash: *testTx.TxIDChainHash()},
				},
			},
		}

		blockIDsMap := map[chainhash.Hash][]uint32{
			*testTx.TxIDChainHash(): {5},
		}

		mockStore.On("SetMinedMulti", mock.Anything, mock.Anything, mock.Anything).
			Return(blockIDsMap, nil).Once()

		chainBlockIDsMap := map[uint32]bool{10: true}

		// Mock blockchain client returns an error
		mockClient := &mockBlockchainClientForSlowPath{checkBlockError: errors.NewStorageError("database error")}

		err := updateTxMinedStatus(ctx, logger, tSettings, mockStore, block, 15, chainBlockIDsMap, true, mockClient, false)

		// Should return error from blockchain client
		require.Error(t, err)
		require.Contains(t, err.Error(), "failed to check old block IDs")
		require.False(t, minedWriteIncomplete(err), "the older-block check never ran to a verdict")

		mockStore.AssertExpectations(t)
	})
}
