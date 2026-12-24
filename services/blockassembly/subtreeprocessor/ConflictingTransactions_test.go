package subtreeprocessor

import (
	"context"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	bt "github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	txmap "github.com/bsv-blockchain/go-tx-map"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	lanesettings "github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	blob_memory "github.com/bsv-blockchain/teranode/stores/blob/memory"
	blobOptions "github.com/bsv-blockchain/teranode/stores/blob/options"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/lanereader/lanetest"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// laneCoinbaseHex is a coinbase for the blocks a test stores in a real blockchain store.
const laneCoinbaseHex = "01000000010000000000000000000000000000000000000000000000000000000000000000ffffffff17030100002f6d312d65752f29c267ffea1adb87f33b398fffffffff03ac505763000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88acaa505763000000001976a9143c22b6d9ba7b50b6d6e615c69d11ecb2ba3db14588acaa505763000000001976a914b7177c7deb43f3869eabc25cfd9f618215f34d5588ac00000000"

// Using the existing MockUtxostore from the utxo package

func TestProcessConflictingTransactions(t *testing.T) {
	// Setup
	mockBlockchainClient := new(blockchain.Mock)
	mockUtxoStore := new(utxo.MockUtxostore)

	blobStore := blob_memory.New()
	settings := test.CreateBaseTestSettings(t)
	settings.BlockAssembly.InitialMerkleItemsPerSubtree = 4

	newSubtreeChan := make(chan NewSubtreeRequest, 10)

	// Create a subtree processor with mocked dependencies
	ctx := context.Background()
	stp, err := NewSubtreeProcessor(
		ctx,
		ulogger.TestLogger{},
		settings,
		blobStore,
		mockBlockchainClient,
		mockUtxoStore,
		newSubtreeChan,
	)
	require.NoError(t, err)
	stp.Start(ctx)

	// Create test data
	block := &model.Block{
		Header: &model.BlockHeader{
			Version:        1,
			HashPrevBlock:  &chainhash.Hash{},
			HashMerkleRoot: &chainhash.Hash{},
			Timestamp:      1234567890,
			Bits:           model.NBit{},
			Nonce:          1234,
		},
		Subtrees: []*chainhash.Hash{},
	}

	// Create conflicting transactions
	conflictingTx1 := chainhash.HashH([]byte("conflicting-tx-1"))
	conflictingTx2 := chainhash.HashH([]byte("conflicting-tx-2"))
	conflictingNodes := []chainhash.Hash{conflictingTx1, conflictingTx2}
	loserTx1 := chainhash.HashH([]byte("losing-tx-1"))
	loserTx2 := chainhash.HashH([]byte("losing-tx-2"))

	// Setup mock expectations
	mockBlockchainClient.On("GetBlockIsMined", mock.Anything, mock.Anything).Return(true, nil)
	mockBlockchainClient.On("GetBlockHeader", mock.Anything, mock.Anything).Return(&model.BlockHeader{}, &model.BlockHeaderMeta{
		Height: 1,
	}, nil)

	// Create a TxMap for the losing transactions - using the same implementation as in ProcessConflicting
	losingTxMap := txmap.NewSplitSwissMap(2)
	// Put calls require both hash and a value (using 1 as in the actual code)
	_ = losingTxMap.Put(loserTx1, 1)
	_ = losingTxMap.Put(loserTx2, 1)

	mockUtxoStore.On("ProcessConflicting", mock.Anything, conflictingNodes).Return(losingTxMap, nil)
	mockUtxoStore.On("Get", mock.Anything, mock.Anything, mock.Anything).Return(&meta.Data{Conflicting: true, Tx: bt.NewTx()}, nil)
	mockUtxoStore.On("GetCounterConflicting", mock.Anything, mock.Anything).Return([]chainhash.Hash{loserTx1, loserTx2}, nil)
	mockUtxoStore.On("SetConflicting", mock.Anything, mock.Anything, mock.Anything).Return([]*utxo.Spend{}, []chainhash.Hash{}, nil)
	mockUtxoStore.On("Unspend", mock.Anything, mock.Anything, mock.Anything).Return(nil)
	mockUtxoStore.On("SpendAndCreate", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil, []*utxo.Spend{}, nil)
	mockUtxoStore.On("SetLocked", mock.Anything, mock.Anything, mock.Anything).Return(nil)

	// Conflict resolution is now chain-authorised: before demoting a losing
	// transaction it reads that transaction's block IDs and asks whether any of
	// them is on the applying block's own ancestry. Leaving Data unset means
	// "cannot resolve", which deliberately fails open, so the demotions below
	// proceed exactly as before.
	mockUtxoStore.On("BatchDecorate", mock.Anything, mock.Anything, mock.Anything).Return(nil)
	mockBlockchainClient.On("CheckBlockIsAncestorOfBlock", mock.Anything, mock.Anything, mock.Anything).Return(false, nil)

	// Mock the markConflictingTxsInSubtrees method
	// This is a complex method that would require extensive mocking, so we'll test it separately

	// Call the method under test
	result, _, err := stp.processConflictingTransactions(context.Background(), block, conflictingNodes, map[chainhash.Hash]struct{}{})

	// Verify results
	require.NoError(t, err)
	require.Equal(t, 2, result.Length(), "Expected 2 losing transactions")
	require.True(t, result.Exists(loserTx1), "Expected loserTx1 to be in the result")
	require.True(t, result.Exists(loserTx2), "Expected loserTx2 to be in the result")
	require.False(t, result.Exists(conflictingTx1), "A winner must not be in the result")
	require.False(t, result.Exists(conflictingTx2), "A winner must not be in the result")
}

func TestWaitForBlockBeingMined(t *testing.T) {
	t.Parallel()

	// Setup
	mockBlockchainClient := new(blockchain.Mock)

	blobStore := blob_memory.New()
	settings := test.CreateBaseTestSettings(t)

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)

	utxoStore, err := sql.New(t.Context(), ulogger.TestLogger{}, settings, utxoStoreURL)
	require.NoError(t, err)

	newSubtreeChan := make(chan NewSubtreeRequest, 10)

	// Create a subtree processor with mocked blockchain client
	ctx := context.Background()
	stp, err := NewSubtreeProcessor(
		ctx,
		ulogger.TestLogger{},
		settings,
		blobStore,
		mockBlockchainClient,
		utxoStore,
		newSubtreeChan,
	)
	require.NoError(t, err)
	stp.Start(ctx)

	// Create test data
	blockHash := chainhash.HashH([]byte("test-block"))

	// Test case 1: Block is mined immediately
	t.Run("block is mined immediately", func(t *testing.T) {
		mockBlockchainClient.On("GetBlockIsMined", mock.Anything, &blockHash).Return(true, nil).Once()

		// Call the method under test with a short timeout
		ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
		defer cancel()

		mined, err := stp.waitForBlockBeingMined(ctx, &blockHash)

		// Verify results
		require.NoError(t, err)
		require.True(t, mined, "Expected block to be mined")

		// Verify mock expectations
		mockBlockchainClient.AssertExpectations(t)
	})

	// Test case 2: Block is mined after a delay
	t.Run("block is mined after delay", func(t *testing.T) {
		// First call returns not mined, second call returns mined
		mockBlockchainClient.On("GetBlockIsMined", mock.Anything, &blockHash).Return(false, nil).Once()
		mockBlockchainClient.On("GetBlockIsMined", mock.Anything, &blockHash).Return(true, nil).Once()

		// Call the method under test with a short timeout
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		mined, err := stp.waitForBlockBeingMined(ctx, &blockHash)

		// Verify results
		require.NoError(t, err)
		require.True(t, mined, "Expected block to be mined")

		// Verify mock expectations
		mockBlockchainClient.AssertExpectations(t)
	})

	// Test case 3: Context timeout
	t.Run("context timeout", func(t *testing.T) {
		// Always return not mined
		mockBlockchainClient.On("GetBlockIsMined", mock.Anything, &blockHash).Return(false, nil).Times(3)

		// Call the method under test with a very short timeout
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()

		_, err := stp.waitForBlockBeingMined(ctx, &blockHash)

		// Verify results
		require.Error(t, err, "Expected error due to context timeout")
		require.Contains(t, err.Error(), "block not mined within")
	})
}

func TestGetBlockIDsMap(t *testing.T) {
	// Setup
	mockBlockchainClient := new(blockchain.Mock)
	mockUtxoStore := new(utxo.MockUtxostore)

	blobStore := blob_memory.New()
	settings := test.CreateBaseTestSettings(t)

	newSubtreeChan := make(chan NewSubtreeRequest, 10)

	// Create a subtree processor with mocked dependencies
	ctx := context.Background()
	stp, err := NewSubtreeProcessor(
		ctx,
		ulogger.TestLogger{},
		settings,
		blobStore,
		mockBlockchainClient,
		mockUtxoStore,
		newSubtreeChan,
	)
	require.NoError(t, err)
	stp.Start(ctx)

	// Create test data
	tx1Hash := chainhash.HashH([]byte("tx1"))
	tx2Hash := chainhash.HashH([]byte("tx2"))

	// Create a TxMap for the losing transactions - using the same implementation as in ProcessConflicting
	losingTxMap := txmap.NewSplitSwissMap(2)
	// Put calls require both hash and a value (using 1 as in the actual code)
	_ = losingTxMap.Put(tx1Hash, 1)
	_ = losingTxMap.Put(tx2Hash, 1)

	// Create test transaction metadata
	tx1Meta := &meta.Data{
		BlockIDs: []uint32{100, 101},
	}
	tx2Meta := &meta.Data{
		BlockIDs: []uint32{101, 102},
	}

	mockUtxoStore.On("Get", mock.Anything, &tx1Hash, []fields.FieldName{fields.BlockIDs}).Return(tx1Meta, nil)
	mockUtxoStore.On("Get", mock.Anything, &tx2Hash, []fields.FieldName{fields.BlockIDs}).Return(tx2Meta, nil)

	// Call the method under test
	result, err := stp.getBLockIDsMap(context.Background(), losingTxMap)

	// Verify results
	require.NoError(t, err)
	require.Equal(t, 3, len(result), "Expected 3 block IDs in the map")

	// Check block 100 contains tx1
	require.Contains(t, result, uint32(100))
	require.Contains(t, result[100], tx1Hash)

	// Check block 101 contains both tx1 and tx2
	require.Contains(t, result, uint32(101))
	require.Contains(t, result[101], tx1Hash)
	require.Contains(t, result[101], tx2Hash)

	// Check block 102 contains tx2
	require.Contains(t, result, uint32(102))
	require.Contains(t, result[102], tx2Hash)

	// Verify mock expectations
	mockUtxoStore.AssertExpectations(t)
}

// At utxostore_laneMigration lanes a loser mined since the switch lists no block: the blocks whose rows
// took its own lane position, on any chain, join those its record lists. A settled block below the
// floor keeps no row, so it is not listed; at shadow only the record's list counts.
func TestGetBlockIDsMapByLanes(t *testing.T) {
	lanetest.Install(t, lanetest.Options{})

	listedAndRow, forkOnly, belowFloor := chainhash.HashH([]byte("listed")), chainhash.HashH([]byte("fork")), chainhash.HashH([]byte("floor"))
	records := map[chainhash.Hash]*meta.Data{
		listedAndRow: {BlockIDs: []uint32{100}, LanePosition: lanetest.RowPos},
		forkOnly:     {LanePosition: lanetest.ForkPos},
		belowFloor:   {LanePosition: lanetest.FloorPos},
	}

	forkTip := &model.ChainTip{Hash: lanetest.Hash(lanetest.ForkBlock).String(), Height: lanetest.ForkHeight, Status: "valid-fork"}
	// A fork tip the index cannot load fails the listing rather than leave its blocks out.
	unloadedTip := &model.ChainTip{Hash: lanetest.Hash(9_999).String(), Height: lanetest.Tip, Status: "valid-fork"}
	activeTip := &model.ChainTip{Hash: lanetest.Hash(lanetest.Tip).String(), Height: lanetest.Tip, Status: "active"}
	// The best block, when the follower has not reached it, is loaded like a fork.
	unloadedActive := &model.ChainTip{Hash: lanetest.Hash(9_996).String(), Height: lanetest.Tip + 1, Status: "active"}
	// Below the newest folded block, and not a validated fork: neither is asked.
	skipped := []*model.ChainTip{{Hash: lanetest.Hash(9_998).String(), Height: lanetest.Anchor, Status: "valid-fork"}, {Hash: lanetest.Hash(9_997).String(), Height: lanetest.Tip, Status: "invalid"}}

	for _, tc := range []struct {
		name      string
		migration lanesettings.LaneMigration
		tips      []*model.ChainTip
		want      map[uint32][]chainhash.Hash
		wantErr   bool
	}{
		{name: "lanes", migration: lanesettings.LaneMigrationLanes, tips: append([]*model.ChainTip{activeTip, forkTip}, skipped...),
			want: map[uint32][]chainhash.Hash{100: {listedAndRow}, lanetest.RowHeight: {listedAndRow}, lanetest.ForkBlock: {forkOnly}}},
		// Two chains whose rows name the same block list it once.
		{name: "lanes, the same block named twice", migration: lanesettings.LaneMigrationLanes, tips: []*model.ChainTip{activeTip, activeTip},
			want: map[uint32][]chainhash.Hash{100: {listedAndRow}, lanetest.RowHeight: {listedAndRow}, lanetest.ForkBlock: {forkOnly}}},
		{name: "lanes, a fork tip the index cannot load", migration: lanesettings.LaneMigrationLanes, tips: []*model.ChainTip{unloadedTip}, wantErr: true},
		{name: "lanes, a best block the index cannot load", migration: lanesettings.LaneMigrationLanes, tips: []*model.ChainTip{unloadedActive}, wantErr: true},
		{name: "shadow", migration: lanesettings.LaneMigrationShadow, want: map[uint32][]chainhash.Hash{100: {listedAndRow}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tSettings := test.CreateBaseTestSettings(t)
			tSettings.UtxoStore.LaneMigration = tc.migration

			read := []fields.FieldName{fields.BlockIDs}
			if tc.migration == lanesettings.LaneMigrationLanes {
				read = append(read, fields.LanePosition)
			}

			mockUtxoStore := new(utxo.MockUtxostore)
			losers := txmap.NewSplitSwissMap(3)

			for h, record := range records {
				_ = losers.Put(h, 1)

				mockUtxoStore.On("Get", mock.Anything, &h, read).Return(record, nil)
			}

			chainClient := &blockchain.Mock{}
			if tc.tips != nil {
				chainClient.On("GetChainTips", mock.Anything).Return(tc.tips, nil)
			}

			stp := &SubtreeProcessor{settings: tSettings, utxoStore: mockUtxoStore, blockchainClient: chainClient}

			got, err := stp.getBLockIDsMap(t.Context(), losers)
			chainClient.AssertExpectations(t)

			if tc.wantErr {
				require.Error(t, err)

				return
			}

			require.NoError(t, err)
			require.Len(t, got, len(tc.want))

			for id, hashes := range tc.want {
				require.ElementsMatch(t, hashes, got[id], "block %d", id)
			}

			mockUtxoStore.AssertExpectations(t)
		})
	}
}

// A fork the lane index does not hold is loaded through its chain tip, so a loser that only its
// block took is listed under that block; the index's own listing cannot name it.
func TestGetBlockIDsMapByLanesLoadsAForkTheIndexLacks(t *testing.T) {
	ctx := t.Context()
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.LaneMigration = lanesettings.LaneMigrationLanes

	// The fork tip must sit above the index's anchor, at a lane depth of 100: the coinbase maturity,
	// above the test retention of 10.
	params := *tSettings.ChainCfgParams
	params.CoinbaseMaturity = 100
	tSettings.ChainCfgParams = &params
	tSettings.UtxoStore.AllowRetentionBelowReorgDepth = false

	u, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	store, err := blockchainsql.New(ulogger.TestLogger{}, u, tSettings)
	require.NoError(t, err)

	t.Cleanup(func() { _ = store.Close(context.Background()) })

	genesis, _, err := store.GetBestBlockHeader(ctx)
	require.NoError(t, err)

	nonce := uint32(1_000)
	addBlock := func(prev *chainhash.Hash, height uint32, positions ...uint64) (chainhash.Hash, uint32) {
		coinbase, err := bt.NewTxFromString(laneCoinbaseHex)
		require.NoError(t, err)

		bits, err := model.NewNBitFromString("207fffff")
		require.NoError(t, err)

		nonce++
		blk := &model.Block{
			Header:           &model.BlockHeader{Version: 1, Timestamp: 1729259727 + nonce, Nonce: nonce, HashPrevBlock: prev, HashMerkleRoot: &chainhash.Hash{}, Bits: *bits},
			Height:           height,
			CoinbaseTx:       coinbase,
			TransactionCount: 2,
		}

		id, _, err := store.StoreBlock(ctx, blk, "")
		require.NoError(t, err)

		if len(positions) > 0 {
			rows, err := lane.BuildMapRows(3, roaring64.BitmapOf(positions...))
			require.NoError(t, err)
			require.NoError(t, store.InsertLaneMapRows(ctx, uint32(id), rows)) //nolint:gosec // test block IDs are small
		}

		return *blk.Hash(), uint32(id) //nolint:gosec // test block IDs are small
	}

	b1, _ := addBlock(genesis.Hash(), 1, 1)
	b2, _ := addBlock(&b1, 2, 2)
	tip, tipID := addBlock(&b2, 3)
	fork, forkID := addBlock(&b1, 2, 5)

	reader := lanereader.Start(ctx, ulogger.TestLogger{}, tSettings, store)
	t.Cleanup(func() { lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil) })

	require.Eventually(t, func() bool {
		s := reader.Snapshot()
		return s != nil && s.TipID() == tipID
	}, 10*time.Second, 10*time.Millisecond)

	loser := chainhash.HashH([]byte("fork loser"))
	pos := lane.Pack(3, 5)

	taking, unjudged := reader.BlocksTaking(pos)
	require.Empty(t, unjudged)
	require.NotContains(t, taking, forkID, "the index does not hold the fork")

	utxoStore := new(utxo.MockUtxostore)
	utxoStore.On("Get", mock.Anything, &loser, []fields.FieldName{fields.BlockIDs, fields.LanePosition}).Return(&meta.Data{LanePosition: pos}, nil)

	chainClient := &blockchain.Mock{}
	chainClient.On("GetChainTips", mock.Anything).Return([]*model.ChainTip{
		{Hash: tip.String(), Height: 3, Status: "active"},
		{Hash: fork.String(), Height: 2, Status: "valid-fork"},
	}, nil)

	losers := txmap.NewSplitSwissMap(1)
	require.NoError(t, losers.Put(loser, 1))

	stp := &SubtreeProcessor{settings: tSettings, utxoStore: utxoStore, blockchainClient: chainClient}

	got, err := stp.getBLockIDsMap(ctx, losers)
	require.NoError(t, err)
	require.Equal(t, map[uint32][]chainhash.Hash{forkID: {loser}}, got)

	utxoStore.AssertExpectations(t)
	chainClient.AssertExpectations(t)
}

// A loser is listed once per block, whether its block's slice listed it before the fork walk or a
// second chain names the same block after the first added it.
func TestBlockLosersAdd(t *testing.T) {
	listed, found := chainhash.HashH([]byte("listed")), chainhash.HashH([]byte("found"))
	byBlock := map[uint32][]chainhash.Hash{1: {listed}}
	lister := newBlockLosers(byBlock)

	lister.add(1, listed)
	lister.add(2, found)
	lister.add(2, found)
	lister.add(1, found)

	require.Equal(t, map[uint32][]chainhash.Hash{1: {listed, found}, 2: {found}}, byBlock)
}

func TestGetSubtreeAndConflictingTransactionsMap(t *testing.T) {
	// Setup
	blobStore := blob_memory.New()
	settings := test.CreateBaseTestSettings(t)

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)

	utxoStore, err := sql.New(t.Context(), ulogger.TestLogger{}, settings, utxoStoreURL)
	require.NoError(t, err)

	newSubtreeChan := make(chan NewSubtreeRequest, 10)

	// Create a subtree processor
	ctx := context.Background()
	stp, err := NewSubtreeProcessor(
		ctx,
		ulogger.TestLogger{},
		settings,
		blobStore,
		nil,
		utxoStore,
		newSubtreeChan,
	)
	require.NoError(t, err)
	stp.Start(ctx)

	// Create a subtree with some transactions
	subtree, err := subtreepkg.NewTreeByLeafCount(4)
	require.NoError(t, err)

	tx1Hash := chainhash.HashH([]byte("tx1"))
	tx2Hash := chainhash.HashH([]byte("tx2"))
	tx3Hash := chainhash.HashH([]byte("tx3"))

	err = subtree.AddNode(tx1Hash, 1, 100)
	require.NoError(t, err)

	err = subtree.AddNode(tx2Hash, 2, 200)
	require.NoError(t, err)

	err = subtree.AddNode(tx3Hash, 3, 300)
	require.NoError(t, err)

	// Store the subtree in the blob store
	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)

	subtreeHash := subtree.RootHash()
	err = blobStore.Set(context.Background(), subtreeHash[:], fileformat.FileTypeSubtree, subtreeBytes)
	require.NoError(t, err)

	// Call the method under test with tx1 and tx3 as conflicting
	conflictingTxHashes := []chainhash.Hash{tx1Hash, tx3Hash}
	resultSubtree, conflictingMap, err := stp.getSubtreeAndConflictingTransactionsMap(context.Background(), subtreeHash, conflictingTxHashes)

	// Verify results
	require.NoError(t, err)
	require.NotNil(t, resultSubtree, "Expected subtree to be returned")
	require.Equal(t, 2, len(conflictingMap), "Expected 2 conflicting transactions")

	// Check that tx1 and tx3 are in the conflicting map with correct indices
	require.Equal(t, 0, conflictingMap[tx1Hash], "Expected tx1 to be at index 0")
	require.Equal(t, 2, conflictingMap[tx3Hash], "Expected tx3 to be at index 2")

	// tx2 should not be in the conflicting map
	_, exists := conflictingMap[tx2Hash]
	require.False(t, exists, "tx2 should not be in the conflicting map")
}

func TestMarkConflictingTxsInSubtrees(t *testing.T) {
	retention := test.CreateBaseTestSettings(t).GlobalBlockHeightRetention

	for _, c := range []struct {
		name        string
		lanes       lanesettings.LaneMigration
		bitmapsDAHs []laneBitmapsDAH
	}{
		{"lanes off", lanesettings.LaneMigrationOff, nil},
		{"lanes at shadow", lanesettings.LaneMigrationShadow, []laneBitmapsDAH{
			{fileType: fileformat.FileTypeSubtreeLaneBitmaps, dah: 100 + retention, extendOnly: true},
			{fileType: fileformat.FileTypeLaneProof, dah: 100 + retention, extendOnly: true},
		}},
		{"lanes at lanes", lanesettings.LaneMigrationLanes, []laneBitmapsDAH{
			{fileType: fileformat.FileTypeSubtreeLaneBitmaps, dah: 100 + retention, extendOnly: true},
			{fileType: fileformat.FileTypeSubtreeLanePositions, dah: 100 + retention, extendOnly: true},
			{fileType: fileformat.FileTypeSubtreeMeta, dah: 100 + retention, extendOnly: true},
			{fileType: fileformat.FileTypeLaneProof, dah: 100 + retention, extendOnly: true},
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			// This test requires extensive setup and mocking
			// We'll create a simplified version that tests the core functionality

			// Setup
			mockBlockchainClient := new(blockchain.Mock)
			mockUtxoStore := new(utxo.MockUtxostore)
			mockUtxoStore.On("GetBlockHeight").Return(uint32(100))

			blobStore := &laneBitmapsDAHStore{Store: blob_memory.New()}
			settings := test.CreateBaseTestSettings(t)
			settings.UtxoStore.LaneMigration = c.lanes

			newSubtreeChan := make(chan NewSubtreeRequest, 10)

			// Create a subtree processor with mocked dependencies
			ctx := context.Background()
			stp, err := NewSubtreeProcessor(
				ctx,
				ulogger.TestLogger{},
				settings,
				blobStore,
				mockBlockchainClient,
				mockUtxoStore,
				newSubtreeChan,
			)
			require.NoError(t, err)
			stp.Start(ctx)

			// Create test data
			tx1Hash := chainhash.HashH([]byte("tx1"))
			tx2Hash := chainhash.HashH([]byte("tx2"))

			// Create a subtree with the transactions
			subtree, err := subtreepkg.NewTreeByLeafCount(4)
			require.NoError(t, err)

			err = subtree.AddNode(tx1Hash, 1, 100)
			require.NoError(t, err)

			err = subtree.AddNode(tx2Hash, 2, 200)
			require.NoError(t, err)

			// Store the subtree in the blob store
			subtreeBytes, err := subtree.Serialize()
			require.NoError(t, err)

			subtreeHash := subtree.RootHash()
			err = blobStore.Set(context.Background(), subtreeHash[:], fileformat.FileTypeSubtree, subtreeBytes)
			require.NoError(t, err)
			require.NoError(t, blobStore.Set(context.Background(), subtreeHash[:], fileformat.FileTypeSubtreeLaneBitmaps, []byte("bitmaps")))
			blobStore.subtreeWrites = nil

			// Create a block that includes this subtree
			block := &model.Block{
				Header:   &model.BlockHeader{Version: 1, HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}},
				Height:   123,
				Subtrees: []*chainhash.Hash{subtreeHash},
			}
			require.NoError(t, blobStore.Set(context.Background(), block.Hash()[:], fileformat.FileTypeLaneProof, []byte("proof")))

			// Create a mock TxMap for the losing transactions
			losingTxMap := txmap.NewSplitSwissMap(1)
			// Fix the Put call to match the interface
			_ = losingTxMap.Put(tx1Hash, 1)

			// Setup mock expectations
			tx1Meta := &meta.Data{
				BlockIDs: []uint32{123},
			}

			read := []fields.FieldName{fields.BlockIDs}

			// at lanes the blocks a loser is in are also the lane rows that took its position
			if c.lanes == lanesettings.LaneMigrationLanes {
				lanetest.Install(t, lanetest.Options{})

				read = append(read, fields.LanePosition)
				tx1Meta.LanePosition = lanetest.FloorPos

				mockBlockchainClient.On("GetChainTips", mock.Anything).Return([]*model.ChainTip{}, nil)
			}

			mockUtxoStore.On("Get", mock.Anything, &tx1Hash, read).Return(tx1Meta, nil)
			mockBlockchainClient.On("GetBlockByID", mock.Anything, uint64(123)).Return(block, nil)

			// Call the method under test
			err = stp.markConflictingTxsInSubtrees(context.Background(), losingTxMap)

			// Verify results
			require.NoError(t, err)

			// Verify that the subtree was updated with tx1 marked as conflicting
			updatedSubtreeBytes, err := blobStore.Get(context.Background(), subtreeHash[:], fileformat.FileTypeSubtree)
			require.NoError(t, err)

			updatedSubtree, err := subtreepkg.NewSubtreeFromBytes(updatedSubtreeBytes)
			require.NoError(t, err)

			_ = updatedSubtree

			// Check that tx1 is marked as conflicting
			// Note: IsConflicting is not a field or method on subtree.Subtree, so we need to check another way
			// For example, we could check if the node is still in the subtree or if its status has changed

			// The companion files keep the rewritten subtree file's delete-at height, never shortened, and are
			// extended before the subtree file is written, so a stop between keeps them longer.
			require.Equal(t, c.bitmapsDAHs, blobStore.dahs)
			require.Equal(t, []int{len(c.bitmapsDAHs)}, blobStore.subtreeWrites)

			// Verify mock expectations
			mockBlockchainClient.AssertExpectations(t)
			mockUtxoStore.AssertExpectations(t)
		})
	}
}

// laneBitmapsDAH is one delete-at height given to a companion file of a subtree or block.
type laneBitmapsDAH struct {
	fileType   fileformat.FileType
	dah        uint32
	extendOnly bool
}

// laneBitmapsDAHStore records each delete-at height given to a lane bitmaps, lane positions, meta or
// proof file, and for each subtree file write how many of those came before it.
type laneBitmapsDAHStore struct {
	blob.Store

	mu            sync.Mutex
	dahs          []laneBitmapsDAH
	subtreeWrites []int
}

func (s *laneBitmapsDAHStore) Set(ctx context.Context, key []byte, fileType fileformat.FileType, value []byte, opts ...blobOptions.FileOption) error {
	if fileType == fileformat.FileTypeSubtree {
		s.mu.Lock()
		s.subtreeWrites = append(s.subtreeWrites, len(s.dahs))
		s.mu.Unlock()
	}

	return s.Store.Set(ctx, key, fileType, value, opts...)
}

func (s *laneBitmapsDAHStore) SetDAH(ctx context.Context, key []byte, fileType fileformat.FileType, dah uint32, opts ...blobOptions.FileOption) error {
	if fileType != fileformat.FileTypeSubtree {
		s.mu.Lock()
		s.dahs = append(s.dahs, laneBitmapsDAH{fileType: fileType, dah: dah, extendOnly: blobOptions.MergeOptions(nil, opts).ExtendOnly})
		s.mu.Unlock()
	}

	return s.Store.SetDAH(ctx, key, fileType, dah, opts...)
}
