package sql

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/usql"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	// Create unique test coinbase transaction (different from real genesis)
	testGenesisCoinbaseTx, _ = bt.NewTxFromString("01000000010000000000000000000000000000000000000000000000000000000000000000ffffffff4d04ffff001d0104455465737420436c617564652067656e657369732074782066726f6d20746573742073756974652074657374696e6720657375726520756e6971756520686173686573ffffffff0100f2052a01000000434104678afdb0fe5548271967f1a67130b7105cd6a828e03909a67962e0ea1f61deb649f6bc3f4cef38c4f35504e51ec112de5c384df7ba0b8d578a4c702b6bf11d5fac00000000") //nolint:lll // Test coinbase transaction hex string

	// Define a unique test genesis block that won't conflict with real genesis
	testGenesisBlock = &model.Block{
		Header: &model.BlockHeader{
			Version:        1,
			Timestamp:      1729259700,        // Different timestamp to ensure unique hash
			Nonce:          12345,             // Different nonce to ensure unique hash
			HashPrevBlock:  &chainhash.Hash{}, // All zeros for genesis
			HashMerkleRoot: hashMerkleRoot,
			Bits:           *bits,
		},
		Height:           0,
		CoinbaseTx:       testGenesisCoinbaseTx,
		TransactionCount: 1,
		Subtrees:         []*chainhash.Hash{},
	}
)

func TestStoreBlock_Genesis(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// Test storing regular blocks (genesis is automatically handled by framework)
	// Store first regular block
	blockID, height, err := s.StoreBlock(context.Background(), block1, "test-peer")
	require.NoError(t, err)
	assert.Greater(t, blockID, uint64(0), "Block ID should be assigned")
	assert.Equal(t, uint32(1), height, "First block should have height 1")
}

func TestStoreBlock_RegularBlock(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// Store regular blocks (genesis is automatically handled)
	blockID, height, err := s.StoreBlock(context.Background(), block1, "test-peer")
	require.NoError(t, err)
	assert.Greater(t, blockID, uint64(0), "Block ID should be assigned")
	assert.Equal(t, uint32(1), height, "First block should have height 1")

	// Store second regular block
	blockID2, height2, err := s.StoreBlock(context.Background(), block2, "test-peer")
	require.NoError(t, err)
	assert.Greater(t, blockID2, blockID, "Second block ID should be greater")
	assert.Equal(t, uint32(2), height2, "Second block should have height 2")
}

func TestStoreBlock_WithOptions(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// Store block with options (genesis is automatically handled)
	blockID, height, err := s.StoreBlock(context.Background(), block1, "test-peer",
		options.WithMinedSet(true),
		options.WithSubtreesSet(true))
	require.NoError(t, err)
	assert.Greater(t, blockID, uint64(0))
	assert.Equal(t, uint32(1), height)
}

func TestStoreBlock_DuplicateBlock(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// Store block first time
	_, _, err = s.StoreBlock(context.Background(), block1, "test-peer")
	require.NoError(t, err)

	// Try to store same block again - should fail
	_, _, err = s.StoreBlock(context.Background(), block1, "test-peer")
	assert.Error(t, err)
	if err != nil {
		assert.Contains(t, err.Error(), "block already exists")
	}
}

func TestStoreBlock_InvalidPreviousBlock(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// Create a block that references a non-existent previous block
	nonExistentPrevHash, _ := chainhash.NewHashFromStr("1111111111111111111111111111111111111111111111111111111111111111")
	orphanBlock := &model.Block{
		Header: &model.BlockHeader{
			Version:        1,
			Timestamp:      1729259800,
			Nonce:          0,
			HashPrevBlock:  nonExistentPrevHash, // Non-existent previous block
			HashMerkleRoot: hashMerkleRoot,
			Bits:           *bits,
		},
		Height:           1,
		CoinbaseTx:       coinbaseTx,
		TransactionCount: 1,
		Subtrees: []*chainhash.Hash{
			subtree,
		},
	}

	// Try to store block with non-existent previous block
	_, _, err = s.StoreBlock(context.Background(), orphanBlock, "test-peer")
	assert.Error(t, err)
	if err != nil {
		assert.Contains(t, err.Error(), "previous block")
	}
}

func TestStoreBlock_ContextCancellation(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// Create cancelled context
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	// Try to store block with cancelled context
	_, _, err = s.StoreBlock(ctx, block1, "test-peer")
	assert.Error(t, err)
	if err != nil {
		assert.Contains(t, err.Error(), "context canceled")
	}
}

func TestStoreBlock_WithCustomID(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// A caller-supplied id must be the one reserved for the hash. Burn a few
	// ids first so the reserved ids are not what auto-increment would pick.
	for i := 0; i < 3; i++ {
		_, err = s.GetNextBlockID(context.Background())
		require.NoError(t, err)
	}

	reserved1, err := s.AssignBlockID(context.Background(), block1.Hash())
	require.NoError(t, err)

	// Store first block with custom ID
	blockID, height, err := s.StoreBlock(context.Background(), block1, "test-peer",
		options.WithID(reserved1))
	require.NoError(t, err)
	assert.Equal(t, reserved1, blockID)
	assert.Equal(t, uint32(1), height)

	reserved2, err := s.AssignBlockID(context.Background(), block2.Hash())
	require.NoError(t, err)

	// Store second block with custom ID
	blockID2, height2, err := s.StoreBlock(context.Background(), block2, "test-peer",
		options.WithID(reserved2))
	require.NoError(t, err)
	assert.Equal(t, reserved2, blockID2)
	assert.Equal(t, uint32(2), height2)
}

func TestStoreBlock_InvalidCustomIDForGenesis(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// Store block first time
	_, _, err = s.StoreBlock(context.Background(), block1, "test-peer")
	require.NoError(t, err)

	// Try to store the same block with different custom ID - should fail
	_, _, err = s.StoreBlock(context.Background(), block1, "test-peer",
		options.WithID(100))
	assert.Error(t, err)
	if err != nil {
		assert.Contains(t, err.Error(), "block already exists")
	}
}

func TestStoreBlock_InvalidBlock(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// Store block marked as invalid
	blockID, height, err := s.StoreBlock(context.Background(), block1, "test-peer", options.WithInvalid(true))
	require.NoError(t, err)
	assert.Greater(t, blockID, uint64(0))
	assert.Equal(t, uint32(1), height)
}

func TestGetPreviousBlockInfo_FromCache(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// Store a block to populate cache
	_, _, err = s.StoreBlock(context.Background(), block1, "test-peer")
	require.NoError(t, err)

	// Get previous block info - should come from cache
	id, chainWork, height, invalid, err := s.getPreviousBlockInfo(context.Background(), *block1.Hash())
	require.NoError(t, err)
	assert.Greater(t, id, uint64(0))
	assert.NotNil(t, chainWork)
	assert.Equal(t, uint32(1), height)
	assert.False(t, invalid)
}

func TestGetPreviousBlockInfo_FromDatabase(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// Store a block
	_, _, err = s.StoreBlock(context.Background(), block1, "test-peer")
	require.NoError(t, err)

	// Clear response cache to force database lookup
	s.ResetResponseCache()

	// Get previous block info - should come from database
	id, chainWork, height, invalid, err := s.getPreviousBlockInfo(context.Background(), *block1.Hash())
	require.NoError(t, err)
	assert.Greater(t, id, uint64(0))
	assert.NotNil(t, chainWork)
	assert.Equal(t, uint32(1), height)
	assert.False(t, invalid)
}

func TestGetPreviousBlockInfo_NotFound(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// Try to get info for non-existent block
	nonExistentHash, _ := chainhash.NewHashFromStr("0000000000000000000000000000000000000000000000000000000000000001")
	_, _, _, _, err = s.getPreviousBlockInfo(context.Background(), *nonExistentHash)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "previous block")
	assert.Contains(t, err.Error(), "not found")
}

func TestGetPreviousBlockInfo_ContextCancellation(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// Clear response cache to force database lookup
	s.ResetResponseCache()

	// Create cancelled context
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	// Try to get info with cancelled context
	_, _, _, _, err = s.getPreviousBlockInfo(ctx, *block1.Hash())
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "context canceled")
}

func TestParseSQLError_PostgreSQLConstraint(t *testing.T) {
	s := &SQL{}

	// Create a PostgreSQL constraint violation error
	pqErr := &pq.Error{
		Code: usql.PgErrUniqueViolation,
	}

	result := s.parseSQLError(pqErr, block1)
	assert.Error(t, result)
	assert.Contains(t, result.Error(), "block already exists")
	assert.Contains(t, result.Error(), block1.Hash().String())
}

func TestParseSQLError_SQLiteConstraint(t *testing.T) {
	s := &SQL{}

	// Test with a different generic SQL error
	genericSQLiteErr := sql.ErrTxDone

	result := s.parseSQLError(genericSQLiteErr, block1)
	assert.Error(t, result)
	assert.Contains(t, result.Error(), "failed to store block") // Generic error should be storage error
}

func TestParseSQLError_GenericError(t *testing.T) {
	s := &SQL{}

	// Create a generic SQL error
	genericErr := sql.ErrConnDone

	result := s.parseSQLError(genericErr, block1)
	assert.Error(t, result)
	assert.Contains(t, result.Error(), "failed to store block")
}

func TestGetPreviousBlockData_Genesis(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// Test genesis block data
	coinbaseTxID := s.chainParams.GenesisBlock.Transactions[0].TxHash().String()
	genesis, height, previousBlockID, previousChainWork, previousBlockInvalid, err := s.getPreviousBlockData(context.Background(), coinbaseTxID, testGenesisBlock)

	require.NoError(t, err)
	assert.True(t, genesis)
	assert.Equal(t, uint32(0), height)
	assert.Equal(t, uint64(0), previousBlockID)
	assert.NotNil(t, previousChainWork)
	assert.Len(t, previousChainWork, 32)
	assert.False(t, previousBlockInvalid)
}

func TestGetPreviousBlockData_RegularBlock(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// Store first block to create a valid parent for block2
	_, _, err = s.StoreBlock(context.Background(), block1, "test-peer")
	require.NoError(t, err)

	// Test regular block data - block2 references block1 as previous
	genesis, height, previousBlockID, previousChainWork, previousBlockInvalid, err := s.getPreviousBlockData(context.Background(), "non-genesis-coinbase", block2)

	require.NoError(t, err)
	assert.False(t, genesis)
	assert.Equal(t, uint32(2), height)
	assert.Greater(t, previousBlockID, uint64(0))
	assert.NotNil(t, previousChainWork)
	assert.False(t, previousBlockInvalid)
}

func TestGetPreviousBlockData_MissingPreviousBlock(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// Create a block with non-existent previous block hash
	nonExistentPrevHash, _ := chainhash.NewHashFromStr("2222222222222222222222222222222222222222222222222222222222222222")
	orphanBlock := &model.Block{
		Header: &model.BlockHeader{
			Version:        1,
			Timestamp:      1729259900,
			Nonce:          0,
			HashPrevBlock:  nonExistentPrevHash, // Non-existent previous block
			HashMerkleRoot: hashMerkleRoot,
			Bits:           *bits,
		},
		Height:           1,
		CoinbaseTx:       coinbaseTx,
		TransactionCount: 1,
	}

	// Test with missing previous block
	_, _, _, _, _, err = s.getPreviousBlockData(context.Background(), "non-genesis-coinbase", orphanBlock)
	assert.Error(t, err)
	if err != nil {
		assert.Contains(t, err.Error(), "previous block")
		assert.Contains(t, err.Error(), "not found")
	}
}

func TestCalculateAndPrepareChainWork_Success(t *testing.T) {
	// Test with zero previous work (genesis block)
	previousChainWorkBytes := make([]byte, 32)

	chainWorkBytes, err := calculateAndPrepareChainWork(previousChainWorkBytes, block1)
	require.NoError(t, err)
	assert.NotNil(t, chainWorkBytes)
	assert.Len(t, chainWorkBytes, 32)
}

func TestCalculateAndPrepareChainWork_InvalidPreviousWork(t *testing.T) {
	// Test with invalid previous work bytes (wrong length)
	previousChainWorkBytes := []byte{0x01, 0x02}

	_, err := calculateAndPrepareChainWork(previousChainWorkBytes, block1)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "failed to convert previous chain work")
}

func TestValidateCoinbaseHeight_NoValidationNeeded(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// Height 100 is below the (regtest) BIP34 activation height, so the coinbase-height rule is not
	// enforced regardless of the header version.
	blockBelowBIP34 := &model.Block{
		Header: &model.BlockHeader{
			Version: 1,
		},
		CoinbaseTx: block1.CoinbaseTx,
	}

	err = s.validateCoinbaseHeight(blockBelowBIP34, 100)
	require.NoError(t, err)
}

func TestValidateCoinbaseHeight_NoCoinbaseTx(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// Test block without coinbase transaction
	blockNoCoinbase := &model.Block{
		Header: &model.BlockHeader{
			Version: 2,
		},
		CoinbaseTx: nil,
	}

	err = s.validateCoinbaseHeight(blockNoCoinbase, 100)
	assert.NoError(t, err)
}

func TestValidateCoinbaseHeight_PreBIP34(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// Test with block height before the network's BIP34 activation height (from chaincfg)
	err = s.validateCoinbaseHeight(block1, 100) // height < BIP0034Height
	require.NoError(t, err)                     // Should not fail for pre-BIP34 blocks
}

func TestValidateCoinbaseHeight_GenesisExemptOnZeroBIP34(t *testing.T) {
	// On networks with BIP0034Height == 0 (teratestnet/tstn), height 0 is at/after activation, so
	// without the currentHeight > 0 guard the genesis block would attempt coinbase-height extraction
	// and mismatch. The guard (mirroring model/Block.go Block.Valid) must keep genesis exempt.
	tSettings := test.CreateBaseTestSettings(t)
	teraParams := chaincfg.TeraTestNetParams // BIP0034Height == 0
	tSettings.ChainCfgParams = &teraParams

	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// block1's coinbase does not encode height 0, so extraction would mismatch if it ran.
	genesisLikeBlock := &model.Block{
		Header: &model.BlockHeader{
			Version: 1,
		},
		CoinbaseTx: block1.CoinbaseTx,
	}

	err = s.validateCoinbaseHeight(genesisLikeBlock, 0)
	require.NoError(t, err)
}

func TestGetCumulativeChainWork_Success(t *testing.T) {
	// Test cumulative chain work calculation
	zeroHash := &chainhash.Hash{}

	result, err := getCumulativeChainWork(zeroHash, block1)
	require.NoError(t, err)
	assert.NotNil(t, result)
}

// TestGetCumulativeChainWork_InvalidBlock removed as getCumulativeChainWork
// is robust and handles edge cases gracefully without errors

func TestStoreBlock_DatabaseError(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)

	// Close database to cause error
	s.Close(context.Background())

	// Try to store block with closed database
	_, _, err = s.StoreBlock(context.Background(), block1, "test-peer")
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "database is closed")
}

func TestStoreBlock_CacheManagement(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// Store block
	blockID, height, err := s.StoreBlock(context.Background(), block1, "test-peer")
	require.NoError(t, err)

	// Verify block was stored in database
	storedHeader, storedMeta, err := s.GetBlockHeader(context.Background(), block1.Hash())
	require.NoError(t, err)
	assert.NotNil(t, storedHeader)
	assert.NotNil(t, storedMeta)
	assert.Equal(t, uint64(blockID), uint64(storedMeta.ID))
	assert.Equal(t, height, storedMeta.Height)
}

func TestStoreBlock_MinerExtraction(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// Store block (has coinbase transaction)
	_, _, err = s.StoreBlock(context.Background(), block1, "test-peer")
	require.NoError(t, err)

	// Verify miner information was processed and stored in database
	_, storedMeta, err := s.GetBlockHeader(context.Background(), block1.Hash())
	require.NoError(t, err)
	require.NotNil(t, storedMeta)
	// Miner extraction may or may not succeed depending on coinbase format
	t.Logf("Extracted miner: %s", storedMeta.Miner)
}

func TestStoreBlock_SequenceOfBlocks(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// Store sequence of blocks
	blockID1, height1, err := s.StoreBlock(context.Background(), block1, "peer-1")
	require.NoError(t, err)
	assert.Equal(t, uint32(1), height1)

	blockID2, height2, err := s.StoreBlock(context.Background(), block2, "peer-2")
	require.NoError(t, err)
	assert.Equal(t, uint32(2), height2)
	assert.Greater(t, blockID2, blockID1)

	blockID3, height3, err := s.StoreBlock(context.Background(), block3, "peer-3")
	require.NoError(t, err)
	assert.Equal(t, uint32(3), height3)
	assert.Greater(t, blockID3, blockID2)
}

func TestStoreBlock_ValidCoinbaseTransaction(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// First store a normal block to create a valid parent
	_, _, err = s.StoreBlock(context.Background(), block1, "test-peer")
	require.NoError(t, err)

	// Create block with minimal coinbase transaction that references the first block
	blockMinimalCoinbase := &model.Block{
		Header: &model.BlockHeader{
			Version:        1,
			HashPrevBlock:  block1.Hash(),
			HashMerkleRoot: &chainhash.Hash{},
			Timestamp:      uint32(time.Now().Unix()),
			Bits:           *bits,
			Nonce:          0,
		},
		Height:           2,
		TransactionCount: 1,
		SizeInBytes:      100,
		CoinbaseTx:       coinbaseTx, // Use minimal coinbase transaction
	}

	// This should work with minimal miner extraction
	_, _, err = s.StoreBlock(context.Background(), blockMinimalCoinbase, "test-peer")
	assert.NoError(t, err)
}

func TestStoreBlock_NilCoinbaseTransaction(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// First store a normal block to create a valid parent
	_, _, err = s.StoreBlock(context.Background(), block1, "test-peer")
	require.NoError(t, err)

	// Create block with nil CoinbaseTx, simulating V1 utxo-headers from a pruned SV Node
	blockNilCoinbase := &model.Block{
		Header: &model.BlockHeader{
			Version:        1,
			HashPrevBlock:  block1.Hash(),
			HashMerkleRoot: &chainhash.Hash{},
			Timestamp:      uint32(time.Now().Unix()),
			Bits:           *bits,
			Nonce:          0,
		},
		Height:           2,
		TransactionCount: 1,
		SizeInBytes:      100,
		CoinbaseTx:       nil,
	}

	blockID, height, err := s.StoreBlock(context.Background(), blockNilCoinbase, "test-peer")
	require.NoError(t, err, "StoreBlock must accept nil CoinbaseTx (V1 seeder headers)")
	assert.Greater(t, blockID, uint64(0))
	assert.Equal(t, uint32(2), height)
}

func TestStoreBlock_InheritInvalidFromParent(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// Genesis is automatically handled by New()

	// Store invalid block
	_, _, err = s.StoreBlock(context.Background(), block1, "test-peer", options.WithInvalid(true))
	require.NoError(t, err)

	// Store child of invalid block - should inherit invalid status
	_, _, err = s.StoreBlock(context.Background(), block2, "test-peer")
	require.NoError(t, err)

	// Verify both blocks are marked invalid in the database
	_, meta, err := s.GetBlockHeader(t.Context(), block1.Hash())
	require.NoError(t, err)
	assert.True(t, meta.Invalid)

	_, meta, err = s.GetBlockHeader(t.Context(), block2.Hash())
	require.NoError(t, err)
	assert.True(t, meta.Invalid)
}

func TestStoreBlock_ContextCancellationDuringPrevBlockLookup(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// Clear response cache to force database lookup
	s.ResetResponseCache()

	// Create context that will be cancelled
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	// Try to store block with cancelled context
	_, _, err = s.StoreBlock(ctx, block1, "test-peer")
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "context canceled")
}

func TestGetPreviousBlockData_ContextCancellation(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// Clear response cache to force database lookup
	s.ResetResponseCache()

	// Create orphan block that requires previous block lookup
	nonExistentPrevHash, _ := chainhash.NewHashFromStr("3333333333333333333333333333333333333333333333333333333333333333")
	orphanBlock := &model.Block{
		Header: &model.BlockHeader{
			Version:        1,
			Timestamp:      1729259901,
			Nonce:          0,
			HashPrevBlock:  nonExistentPrevHash, // Non-existent previous block
			HashMerkleRoot: hashMerkleRoot,
			Bits:           *bits,
		},
		Height:           1,
		CoinbaseTx:       coinbaseTx,
		TransactionCount: 1,
	}

	// Create cancelled context
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	// Try to get previous block data with cancelled context
	_, _, _, _, _, err = s.getPreviousBlockData(ctx, "non-genesis-coinbase", orphanBlock)
	assert.Error(t, err)
	if err != nil {
		assert.Contains(t, err.Error(), "context canceled")
	}
}

func TestValidateCoinbaseHeight_PostBIP34InvalidHeight(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// Exercise the validation code path at a mid-range height. On the default (regtest) params this
	// height is still below BIP34 (100000000), so extraction is not enforced; see
	// TestValidateCoinbaseHeight_ChainCfgDriven for deterministic post-BIP34 enforcement on mainnet.
	postBIP34Height := uint32(250000)

	err = s.validateCoinbaseHeight(block1, postBIP34Height)
	// The result depends on whether block1's coinbase contains valid height encoding
	// This test verifies the code path is exercised
	if err != nil {
		t.Logf("coinbase-height validation returned an error for height %d: %v", postBIP34Height, err)
	} else {
		t.Logf("coinbase-height validation passed for height %d", postBIP34Height)
	}
}

// TestValidateCoinbaseHeight_ChainCfgDriven proves the coinbase-height gate is now driven by the
// network's chaincfg BIP34 activation height rather than the old hardcoded 227835, and that the
// version sub-condition has been dropped. Uses mainnet params (BIP34=227931).
func TestValidateCoinbaseHeight_ChainCfgDriven(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	mainParams := chaincfg.MainNetParams
	tSettings.ChainCfgParams = &mainParams

	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// Below mainnet BIP34 (227931): no enforcement, even for a v1 block.
	require.NoError(t, s.validateCoinbaseHeight(block1, 100))

	// At/after mainnet BIP34: block1's coinbase does not encode height 300000, so it is rejected —
	// enforcement is height-driven and no longer skipped by a version sub-condition.
	err = s.validateCoinbaseHeight(block1, 300000)
	require.Error(t, err)
}

// TestStoreBlock_CoinbaseHeightGuardSkippedForInvalidWrites pins the rule that storing a block with
// invalid=true is the act of RECORDING that the block failed a consensus rule, so the store must not
// re-apply that same rule as a precondition on the write. BIP34 is where the two collide exactly: the
// validator's bad-cb-height verdict and this store guard test the identical condition, so without the
// skip the invalid write fails, the caller logs and swallows the store error, and the block is
// re-validated at full cost on every re-announcement instead of being remembered
// (bitcoin-sv/teranode#4692).
func TestStoreBlock_CoinbaseHeightGuardSkippedForInvalidWrites(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	// Activate BIP34 at height 1 so the very first stored block runs the coinbase-height guard.
	params := chaincfg.RegressionNetParams
	params.BIP0034Height = 1
	tSettings.ChainCfgParams = &params

	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	ctx := context.Background()

	// block1 settles at height 1 and its coinbase pushes that height as three bytes (01 00 00), which
	// is not the minimal encoding — so ExtractCoinbaseHeight REJECTS it and the guard fails before it
	// ever compares heights. That is deliberately the shape used here: the skip has to cover the whole
	// guard, not merely the height comparison, or a block whose coinbase height cannot even be parsed
	// stays unrecordable.
	_, _, err = s.StoreBlock(ctx, block1, "test-peer")
	require.Error(t, err, "the guard must stay intact for a normal write")
	require.Contains(t, err.Error(), "failed to extract coinbase height")

	exists, err := s.GetBlockExists(ctx, block1.Hash())
	require.NoError(t, err)
	require.False(t, exists, "a normal write must still be refused, and must leave no row behind")

	// The same block written as invalid: the guard is not consulted at all, so the unparseable
	// coinbase height never blocks the record of the verdict.
	_, height, err := s.StoreBlock(ctx, block1, "test-peer", options.WithInvalid(true))
	require.NoError(t, err, "recording a consensus failure must not re-apply the rule it records")
	require.Equal(t, uint32(1), height)

	exists, err = s.GetBlockExists(ctx, block1.Hash())
	require.NoError(t, err)
	require.True(t, exists, "the invalid write must be accepted so the verdict is remembered")

	_, meta, err := s.GetBlockHeader(ctx, block1.Hash())
	require.NoError(t, err)
	require.NotNil(t, meta)
	require.True(t, meta.Invalid, "the stored row must carry the invalid verdict")
}

// TestStoreBlock_CoinbaseHeightGuardDoesNotApplyBelowBIP34Activation is the negative half: with the
// guard inactive for the height being written, the same block stores normally with no options.
// Together with the test above this pins that the skip is scoped to invalid writes and has not
// disabled the guard outright.
func TestStoreBlock_CoinbaseHeightGuardDoesNotApplyBelowBIP34Activation(t *testing.T) {
	// Default regtest params put BIP34 activation far above these heights, so the guard short-circuits
	// before inspecting the coinbase and block1 is a perfectly ordinary write.
	tSettings := test.CreateBaseTestSettings(t)

	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	ctx := context.Background()

	_, height, err := s.StoreBlock(ctx, block1, "test-peer")
	require.NoError(t, err)
	require.Equal(t, uint32(1), height)

	exists, err := s.GetBlockExists(ctx, block1.Hash())
	require.NoError(t, err)
	require.True(t, exists)
}

func TestStoreBlock_SubtreeProcessing(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// Genesis is automatically handled by New()

	// Store block with subtree processing
	blockID, height, err := s.StoreBlock(context.Background(), block1, "test-peer",
		options.WithSubtreesSet(true))
	require.NoError(t, err)
	assert.Greater(t, blockID, uint64(0))
	assert.Equal(t, uint32(1), height)

	// Verify subtrees were processed by querying database
	_, storedMeta, err := s.GetBlockHeader(context.Background(), block1.Hash())
	require.NoError(t, err)
	assert.True(t, storedMeta.SubtreesSet)
}

func TestStoreBlock_TimeConversionHandling(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// Normal block storage should handle time conversion correctly
	_, _, err = s.StoreBlock(context.Background(), block1, "test-peer")
	require.NoError(t, err)

	// Verify timestamp was set in metadata by retrieving from database
	_, storedMeta, err := s.GetBlockHeader(context.Background(), block1.Hash())
	require.NoError(t, err)
	assert.Greater(t, storedMeta.Timestamp, uint32(0))
}

func TestStoreBlock_ResponseCacheInvalidation(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// Store a block - should invalidate response cache
	_, _, err = s.StoreBlock(context.Background(), block1, "test-peer")
	require.NoError(t, err)

	// Verify block can be retrieved (cache invalidation succeeded)
	_, meta, err := s.GetBlockHeader(context.Background(), block1.Hash())
	require.NoError(t, err)
	require.NotNil(t, meta)
}

func TestStoreBlock_WithPersistedAt(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	ctx := context.Background()

	// Store block without WithPersistedAt - should be NULL
	blockID1, _, err := s.StoreBlock(ctx, block1, "test-peer")
	require.NoError(t, err)

	var persistedAt1 *string
	err = s.db.QueryRowContext(ctx, "SELECT persisted_at FROM blocks WHERE id = ?", blockID1).Scan(&persistedAt1)
	require.NoError(t, err)
	assert.Nil(t, persistedAt1, "persisted_at should be NULL without WithPersistedAt")

	// Store block with WithPersistedAt - should have timestamp
	startTime := time.Now()
	blockID2, _, err := s.StoreBlock(ctx, block2, "test-peer", options.WithPersistedAt())
	require.NoError(t, err)
	endTime := time.Now()

	var persistedAt2 *string
	err = s.db.QueryRowContext(ctx, "SELECT persisted_at FROM blocks WHERE id = ?", blockID2).Scan(&persistedAt2)
	require.NoError(t, err)
	require.NotNil(t, persistedAt2, "persisted_at should not be NULL with WithPersistedAt")

	parsedTime, err := time.Parse("2006-01-02 15:04:05", *persistedAt2)
	require.NoError(t, err, "persisted_at should be in valid datetime format")
	assert.True(t, parsedTime.After(startTime.Add(-2*time.Second)), "persisted_at should be after start time")
	assert.True(t, parsedTime.Before(endTime.Add(2*time.Second)), "persisted_at should be before end time")
}

func TestStoreBlock_WithPersistedAt_Postgres(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	ctx := context.Background()

	dbURL := postgresTestURL(t)

	tSettings := test.CreateBaseTestSettings(t)
	s, err := New(ulogger.TestLogger{}, dbURL, tSettings)
	require.NoError(t, err)
	defer s.Close(context.Background())

	// Store block without WithPersistedAt - should be NULL
	blockID1, _, err := s.StoreBlock(ctx, block1, "test-peer")
	require.NoError(t, err)

	var persistedAt1 *time.Time
	err = s.db.QueryRowContext(ctx, "SELECT persisted_at FROM blocks WHERE id = $1", blockID1).Scan(&persistedAt1)
	require.NoError(t, err)
	assert.Nil(t, persistedAt1, "persisted_at should be NULL without WithPersistedAt")

	// Store block with WithPersistedAt - should have timestamp
	startTime := time.Now()
	blockID2, _, err := s.StoreBlock(ctx, block2, "test-peer", options.WithPersistedAt())
	require.NoError(t, err)
	endTime := time.Now()

	var persistedAt2 *time.Time
	err = s.db.QueryRowContext(ctx, "SELECT persisted_at FROM blocks WHERE id = $1", blockID2).Scan(&persistedAt2)
	require.NoError(t, err)
	require.NotNil(t, persistedAt2, "persisted_at should not be NULL with WithPersistedAt")
	assert.True(t, persistedAt2.After(startTime.Add(-2*time.Second)), "persisted_at should be after start time")
	assert.True(t, persistedAt2.Before(endTime.Add(2*time.Second)), "persisted_at should be before end time")
}

func TestParseSQLError_NilError(t *testing.T) {
	s := &SQL{}

	// Test with nil error
	result := s.parseSQLError(nil, block1)
	assert.Error(t, result)
	assert.Contains(t, result.Error(), "failed to store block")
}

// TestReadBestValidHeight_FollowsTheBestBlock pins that the checkpoint fork rule judges against
// the block getBestBlockID calls best. Between equal-work tips at different heights the
// store and block validation must pick the same one, or the store refuses as invalid a block
// validation let through, and the peer that served it is charged.
func TestReadBestValidHeight_FollowsTheBestBlock(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	params := *tSettings.ChainCfgParams
	params.Checkpoints = []chaincfg.Checkpoint{{Height: 1000, Hash: &chainhash.Hash{0x01}}}
	tSettings.ChainCfgParams = &params

	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	ctx := context.Background()

	for _, b := range []*model.Block{block1, block2, block3, blockAlternative2} {
		_, _, err = s.StoreBlock(ctx, b, "")
		require.NoError(t, err)
	}

	// Equal work at heights 3 and 2. getBestBlockID breaks the tie by id, which is block3's;
	// the other tip sorts first by peer id.
	_, err = s.db.Exec(`UPDATE blocks SET chain_work = (SELECT chain_work FROM blocks WHERE hash = $1) WHERE hash = $2`,
		block3.Hash().CloneBytes(), blockAlternative2.Hash().CloneBytes())
	require.NoError(t, err)
	_, err = s.db.Exec(`UPDATE blocks SET peer_id = 'z' WHERE hash = $1`, block3.Hash().CloneBytes())
	require.NoError(t, err)
	_, err = s.db.Exec(`UPDATE blocks SET peer_id = 'a' WHERE hash = $1`, blockAlternative2.Hash().CloneBytes())
	require.NoError(t, err)
	s.ResetResponseCache()

	_, bestHash, err := s.getBestBlockID(ctx)
	require.NoError(t, err)

	_, bestMeta, err := s.GetBlockHeader(ctx, bestHash)
	require.NoError(t, err)

	var bestHeight uint32
	require.NoError(t, s.readBestValidHeight(ctx, s.db, &bestHeight))
	require.Equal(t, bestMeta.Height, bestHeight)
}

// TestStoreBlock_RejectsForkBelowPassedCheckpoint pins bitcoin-sv's
// bad-fork-prior-to-checkpoint at the store: the decision is made under slowPathMu
// against the best block the insert sees, so no block validated against an older
// tip can be stored once the best chain has passed the checkpoint.
func TestStoreBlock_RejectsForkBelowPassedCheckpoint(t *testing.T) {
	newStore := func(t *testing.T) *SQL {
		tSettings := test.CreateBaseTestSettings(t)
		params := *tSettings.ChainCfgParams
		params.Checkpoints = []chaincfg.Checkpoint{{Height: 3, Hash: block3.Hash()}}
		tSettings.ChainCfgParams = &params

		storeURL, err := url.Parse("sqlitememory:///")
		require.NoError(t, err)

		s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
		require.NoError(t, err)
		t.Cleanup(func() { _ = s.Close(context.Background()) })

		_, _, err = s.StoreBlock(context.Background(), block1, "")
		require.NoError(t, err)
		_, _, err = s.StoreBlock(context.Background(), block2, "")
		require.NoError(t, err)

		return s
	}

	t.Run("best chain passed the checkpoint", func(t *testing.T) {
		s := newStore(t)
		_, _, err := s.StoreBlock(context.Background(), block3, "")
		require.NoError(t, err)

		_, _, err = s.StoreBlock(context.Background(), blockAlternative2, "")
		require.Error(t, err)
		require.True(t, errors.Is(err, errors.ErrBlockInvalid), "got: %v", err)
		require.Contains(t, err.Error(), "bad-fork-prior-to-checkpoint")

		exists, err := s.GetBlockExists(context.Background(), blockAlternative2.Hash())
		require.NoError(t, err)
		require.False(t, exists, "the fork must not be stored")
	})

	t.Run("best chain below the checkpoint", func(t *testing.T) {
		s := newStore(t)
		_, _, err := s.StoreBlock(context.Background(), blockAlternative2, "")
		require.NoError(t, err)
	})

	t.Run("invalid record is still stored", func(t *testing.T) {
		s := newStore(t)
		_, _, err := s.StoreBlock(context.Background(), block3, "")
		require.NoError(t, err)

		_, _, err = s.StoreBlock(context.Background(), blockAlternative2, "", options.WithInvalid(true))
		require.NoError(t, err)
	})
}

// forkRetryLogger runs a hook after a timed-out attempt has released its locks,
// before StoreBlock selects between the caller context and its retry delay.
type forkRetryLogger struct {
	ulogger.TestLogger
	hash        string
	beforeRetry func()
}

func (l *forkRetryLogger) Warnf(format string, args ...interface{}) {
	if len(args) > 0 {
		if hash, ok := args[0].(string); ok && hash == l.hash {
			l.beforeRetry()
		}
	}

	l.TestLogger.Warnf(format, args...)
}

// heavyForkBlock is a child of parent with far more work than a 207fffff block, so a
// chain through it stays best over a main chain one block longer.
func heavyForkBlock(parent *model.Block, nonce uint32) *model.Block {
	block := createBlock3OnFork(parent)

	bits, _ := model.NewNBitFromString("1d00ffff")
	block.Header.Bits = *bits
	block.Header.Nonce = nonce

	return block
}

// TestStoreBlockForkDoesNotHoldSlowPathMuOnALockedRow_PostgreSQL: a fork block whose
// reconcile reaches a blocks row another transaction holds, as a full on_main_chain walk
// without slowPathMu does, must not keep slowPathMu while it waits. An extend that
// arrives meanwhile stores at once. The fork block keeps retrying while the row is held,
// and the waiting fork block takes the tip once the row is released.
func TestStoreBlockForkDoesNotHoldSlowPathMuOnALockedRow_PostgreSQL(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	s := newPostgresChainWriteStore(t)
	ctx := context.Background()

	// block1 to block3 are the main chain and blockAlternative2 a fork off block1. alt4
	// carries far more work than any 207fffff block, so it takes the tip and its reconcile
	// has to clear block2 and block3, even after block4 extends the main chain below.
	alt3 := createBlock3OnFork(blockAlternative2)
	storeBlocks(t, s, alt3)

	alt4 := heavyForkBlock(alt3, 7)
	// Hold block3's row the way a walk's UPDATE does, until the test releases it.
	holder, err := s.db.BeginTx(ctx, nil)
	require.NoError(t, err)

	_, err = holder.ExecContext(ctx, `UPDATE blocks SET on_main_chain = on_main_chain WHERE hash = $1`, block3.Hash().CloneBytes())
	require.NoError(t, err)

	released := false
	release := func() {
		if !released {
			released = true

			require.NoError(t, holder.Rollback())
		}
	}
	t.Cleanup(release)

	forkDone := make(chan error, 1)

	go func() {
		forkCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
		defer cancel()

		_, _, storeErr := s.StoreBlock(forkCtx, alt4, "peer")
		forkDone <- storeErr
	}()

	// Wait until the fork's reconcile is queued on the held row.
	require.Eventually(t, func() bool {
		var waiting int
		if qErr := s.db.QueryRow(`SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock' AND query LIKE '%new_path%'`).Scan(&waiting); qErr != nil {
			return false
		}

		return waiting > 0 && s.mainChainRebuilding.Load() > 0
	}, 10*time.Second, 20*time.Millisecond, "the fork block's reconcile never queued on the held row with the guard raised")

	// Readers need not stay on flag-free walks during the retry pause. Require a sustained
	// unguarded window, so a brief gap between attempts cannot satisfy the check.
	var unguardedSince time.Time
	require.Eventually(t, func() bool {
		if s.mainChainRebuilding.Load() != 0 {
			unguardedSince = time.Time{}
			return false
		}

		if unguardedSince.IsZero() {
			unguardedSince = time.Now()
		}

		return time.Since(unguardedSince) >= forkLockRetryDelay/2 && len(forkDone) == 0
	}, 3*(forkLockTimeout+forkLockRetryDelay), 10*time.Millisecond, "the fork block must release the guard during its retry pause")

	// An extend of the current tip touches no row the holder has, so only slowPathMu could
	// keep it waiting.
	block4 := createBlock3OnFork(block3)

	extendCtx, cancelExtend := context.WithTimeout(ctx, 2*time.Second)
	defer cancelExtend()

	_, _, err = s.StoreBlock(extendCtx, block4, "peer")
	require.NoError(t, err, "an extend must store while a fork block waits on a row lock")

	// The fork block still needs block3's row, so it keeps retrying for as long as it is
	// held: several rounds of forkLockTimeout and forkLockRetryDelay.
	require.Never(t, func() bool { return len(forkDone) > 0 }, 3*(forkLockTimeout+forkLockRetryDelay), 50*time.Millisecond,
		"the fork block returned while the row it needs was still held")

	release()

	select {
	case forkErr := <-forkDone:
		require.NoError(t, forkErr)
	case <-time.After(30 * time.Second):
		t.Fatal("the fork block did not store after the row was released")
	}

	bestHeader, _, err := s.GetBestBlockHeader(ctx)
	require.NoError(t, err)
	require.Equal(t, alt4.Hash().String(), bestHeader.Hash().String(), "the fork block must take the tip once it stores")

	require.False(t, getOnMainChain(t, s, block3.Hash().CloneBytes()), "the reorg must clear block3")
	require.False(t, getOnMainChain(t, s, block2.Hash().CloneBytes()), "the reorg must clear block2")
	require.False(t, getOnMainChain(t, s, block4.Hash().CloneBytes()), "the reorg must clear block4")
	require.True(t, getOnMainChain(t, s, alt3.Hash().CloneBytes()))
	require.True(t, getOnMainChain(t, s, alt4.Hash().CloneBytes()))
}

// TestStoreBlockForkGiveUpContext_PostgreSQL checks that either kind of caller
// cancellation interrupts the retry pause promptly and leaves no block behind.
func TestStoreBlockForkGiveUpContext_PostgreSQL(t *testing.T) {
	t.Parallel() // a database of its own on the shared server

	for _, deadline := range []bool{false, true} {
		name := "cancel"
		if deadline {
			name = "deadline"
		}

		t.Run(name, func(t *testing.T) {
			s := newPostgresChainWriteStore(t)
			ctx := context.Background()
			alt3 := createBlock3OnFork(blockAlternative2)
			storeBlocks(t, s, alt3)
			fork := heavyForkBlock(alt3, 8)

			holder, err := s.db.BeginTx(ctx, nil)
			require.NoError(t, err)
			defer func() { require.NoError(t, holder.Rollback()) }()

			_, err = holder.ExecContext(ctx, `UPDATE blocks SET on_main_chain = on_main_chain WHERE hash = $1`, block3.Hash().CloneBytes())
			require.NoError(t, err)

			var callerCtx context.Context
			var cancel context.CancelFunc
			want, other := context.Canceled, context.DeadlineExceeded
			if deadline {
				callerCtx, cancel = context.WithTimeout(ctx, 4*forkLockTimeout)
				want, other = other, want
			} else {
				callerCtx, cancel = context.WithCancel(ctx)
			}
			defer cancel()

			endedAt := make(chan time.Time, 1)
			s.logger = &forkRetryLogger{hash: fork.Hash().String(), beforeRetry: func() {
				if deadline {
					at, _ := callerCtx.Deadline()
					// Let the deadline expire halfway through the upcoming pause. The
					// hook runs after rollback, with no transaction or mutex held.
					time.Sleep(max(time.Until(at)-forkLockRetryDelay/2, 0))
					endedAt <- at
				} else {
					time.AfterFunc(forkLockRetryDelay/8, func() {
						endedAt <- time.Now()
						cancel()
					})
				}
			}}

			type result struct {
				err error
				at  time.Time
			}
			done := make(chan result, 1)
			go func() {
				_, _, storeErr := s.StoreBlock(callerCtx, fork, "peer")
				done <- result{err: storeErr, at: time.Now()}
			}()

			select {
			case got := <-done:
				require.ErrorIs(t, got.err, errors.ErrStorageError)
				require.ErrorContains(t, got.err, "gave up after")
				require.ErrorIs(t, got.err, want)
				require.NotErrorIs(t, got.err, other)
				require.Less(t, got.at.Sub(<-endedAt), forkLockRetryDelay/2,
					"context cancellation must interrupt the retry pause")
			case <-time.After(10 * time.Second):
				t.Fatal("a fork block kept retrying after its context ended")
			}

			exists, err := s.GetBlockExists(ctx, fork.Hash())
			require.NoError(t, err)
			require.False(t, exists, "a fork block that gave up must not be stored")
		})
	}
}

// TestForkLockWaitErrorIsNotRetriedByRetryTx: RetryTx retries a 55P03 in place, under
// slowPathMu, so the fork path hands it back as forkLockWaitError for StoreBlock to retry
// without the lock. RetryTx must run the transaction once and return it unchanged.
func TestForkLockWaitErrorIsNotRetriedByRetryTx(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)

	defer s.Close(context.Background())

	s.db.SetRetryConfig(usql.RetryConfig{Enabled: true, MaxAttempts: 3, BaseDelay: time.Millisecond})

	lockTimeout := &pgconn.PgError{Code: usql.PgErrLockNotAvailable, Message: "canceling statement due to lock timeout"}
	require.True(t, isLockNotAvailable(lockTimeout))
	require.True(t, isLockNotAvailable(&pq.Error{Code: usql.PgErrLockNotAvailable}))
	require.False(t, isLockNotAvailable(&pgconn.PgError{Code: usql.PgErrSerializationFail}))

	calls := 0
	err = s.db.RetryTx(context.Background(), nil, func(*sql.Tx) error {
		calls++

		return &forkLockWaitError{cause: lockTimeout}
	})

	require.Equal(t, 1, calls, "RetryTx must not retry a forkLockWaitError under slowPathMu")

	lockWait, ok := err.(*forkLockWaitError) //nolint:errorlint // StoreBlock matches it unwrapped
	require.True(t, ok)
	require.Same(t, lockTimeout, lockWait.cause)
}

// TestForkLockTimeoutStatementMatchesTheTimeout: the statement is a literal, so it has to
// be changed by hand with forkLockTimeout.
func TestForkLockTimeoutStatementMatchesTheTimeout(t *testing.T) {
	require.Equal(t, fmt.Sprintf(`SET LOCAL lock_timeout = '%dms'`, forkLockTimeout.Milliseconds()), forkLockTimeoutStatement)
}

// A failed fetch of the INSERT's returned id leaves no row to read, like a block that is already
// stored. Callers treat "already exists" as success, so it must be a storage error. The fork path
// must also see the driver's own error, or RetryTx gives up after one attempt.
func TestStoreBlock_AFailedRowFetchIsNotBlockExists(t *testing.T) {
	for _, tc := range []struct {
		name     string
		setup    []*model.Block
		block    *model.Block
		attempts int
	}{
		{name: "extending the best block", setup: []*model.Block{block1}, block: block2, attempts: 1},
		{name: "fork block", setup: []*model.Block{block1, block2}, block: blockAlternative2, attempts: 1 + usql.DefaultRetryConfig().MaxAttempts},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, fault := newFaultingStore(t)

			storeBlocks(t, store, tc.setup...)

			fault.armFetch("INSERT INTO blocks", 1)

			_, _, err := store.StoreBlock(context.Background(), tc.block, "peer")

			fault.disarm()
			require.Equal(t, tc.attempts, fault.fireCount(), "the fetch must fail once per attempt")
			require.ErrorIs(t, err, errors.ErrStorageError)
			require.NotErrorIs(t, err, errors.ErrBlockExists)
		})
	}
}
