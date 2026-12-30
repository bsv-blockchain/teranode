package httpimpl

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/blockvalidation"
	"github.com/bsv-blockchain/teranode/services/p2p"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/bump"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// MockRepositoryForMerkleProof is a mock implementation of repository.Interface for testing merkle proof
type MockRepositoryForMerkleProof struct {
	mock.Mock
}

func (m *MockRepositoryForMerkleProof) Health(ctx context.Context, checkLiveness bool) (int, string, error) {
	args := m.Called(ctx, checkLiveness)
	return args.Int(0), args.String(1), args.Error(2)
}

func (m *MockRepositoryForMerkleProof) GetTxMeta(ctx context.Context, hash *chainhash.Hash) (*meta.Data, error) {
	args := m.Called(ctx, hash)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*meta.Data), args.Error(1)
}

func (m *MockRepositoryForMerkleProof) GetTxMetaPlaced(ctx context.Context, hash *chainhash.Hash) (*meta.Data, bool, error) {
	args := m.Called(ctx, hash)
	if args.Get(0) == nil {
		return nil, args.Bool(1), args.Error(2)
	}
	return args.Get(0).(*meta.Data), args.Bool(1), args.Error(2)
}

func (m *MockRepositoryForMerkleProof) GetTransaction(ctx context.Context, hash *chainhash.Hash) ([]byte, error) {
	args := m.Called(ctx, hash)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]byte), args.Error(1)
}

func (m *MockRepositoryForMerkleProof) GetBlockStats(ctx context.Context) (*model.BlockStats, error) {
	args := m.Called(ctx)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*model.BlockStats), args.Error(1)
}

func (m *MockRepositoryForMerkleProof) GetBlockGraphData(ctx context.Context, periodMillis uint64) (*model.BlockDataPoints, error) {
	args := m.Called(ctx, periodMillis)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*model.BlockDataPoints), args.Error(1)
}

func (m *MockRepositoryForMerkleProof) GetTransactionMeta(ctx context.Context, hash *chainhash.Hash) (*meta.Data, error) {
	args := m.Called(ctx, hash)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*meta.Data), args.Error(1)
}

func (m *MockRepositoryForMerkleProof) GetBlockByHash(ctx context.Context, hash *chainhash.Hash) (*model.Block, error) {
	args := m.Called(ctx, hash)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*model.Block), args.Error(1)
}

func (m *MockRepositoryForMerkleProof) GetBlockByHeight(ctx context.Context, height uint32) (*model.Block, error) {
	args := m.Called(ctx, height)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*model.Block), args.Error(1)
}

func (m *MockRepositoryForMerkleProof) GetBlockByID(ctx context.Context, id uint64) (*model.Block, error) {
	args := m.Called(ctx, id)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*model.Block), args.Error(1)
}

func (m *MockRepositoryForMerkleProof) GetBlocksByHeight(ctx context.Context, startHeight, endHeight uint32) ([]*model.Block, error) {
	args := m.Called(ctx, startHeight, endHeight)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]*model.Block), args.Error(1)
}

func (m *MockRepositoryForMerkleProof) FindBlocksContainingSubtree(ctx context.Context, subtreeHash *chainhash.Hash) ([]uint32, []uint32, []int, error) {
	args := m.Called(ctx, subtreeHash)
	if args.Error(3) != nil {
		return nil, nil, nil, args.Error(3)
	}
	return args.Get(0).([]uint32), args.Get(1).([]uint32), args.Get(2).([]int), args.Error(3)
}

func (m *MockRepositoryForMerkleProof) GetBlockHeader(ctx context.Context, hash *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	args := m.Called(ctx, hash)
	if args.Get(0) == nil {
		return nil, nil, args.Error(2)
	}
	return args.Get(0).(*model.BlockHeader), args.Get(1).(*model.BlockHeaderMeta), args.Error(2)
}

func (m *MockRepositoryForMerkleProof) GetLastNBlocks(ctx context.Context, n int64, includeOrphans bool, fromHeight uint32) ([]*model.BlockInfo, error) {
	args := m.Called(ctx, n, includeOrphans, fromHeight)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]*model.BlockInfo), args.Error(1)
}

func (m *MockRepositoryForMerkleProof) GetBlocks(ctx context.Context, hash *chainhash.Hash, n uint32) ([]*model.Block, error) {
	args := m.Called(ctx, hash, n)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]*model.Block), args.Error(1)
}

func (m *MockRepositoryForMerkleProof) GetBlockHeaders(ctx context.Context, hash *chainhash.Hash, numberOfHeaders uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	args := m.Called(ctx, hash, numberOfHeaders)
	if args.Get(0) == nil {
		return nil, nil, args.Error(2)
	}
	return args.Get(0).([]*model.BlockHeader), args.Get(1).([]*model.BlockHeaderMeta), args.Error(2)
}

// ... (Additional mock methods would continue here, but I'll skip them for brevity)

func TestGetMerkleProof(t *testing.T) {
	// Initialize Prometheus metrics
	initPrometheusMetrics()

	// Setup
	logger := ulogger.TestLogger{}
	tSettings := &settings.Settings{
		Asset: settings.AssetSettings{},
	}

	t.Run("successful merkle proof generation", func(t *testing.T) {
		// Create mock repository
		mockRepo := new(MockRepositoryForMerkleProof)
		bcMock := &blockchain.Mock{}
		bcMock.On("CheckBlockIsInCurrentChain", mock.Anything, mock.Anything).Return(true, nil)
		h := &HTTP{
			logger:         logger,
			settings:       tSettings,
			repository:     mockRepo,
			mainChainCache: newMainChainCache(bcMock, ulogger.TestLogger{}, 0),
		}

		// Create test data
		txHashStr := "abc1234567890123456789012345678901234567890123456789012345678901"
		txHash, err := chainhash.NewHashFromStr(txHashStr)
		require.NoError(t, err, "Failed to parse txHash")

		subtreeHashStr := "def4567890123456789012345678901234567890123456789012345678901234"
		subtreeHash, err := chainhash.NewHashFromStr(subtreeHashStr)
		require.NoError(t, err, "Failed to parse subtreeHash")

		// Single-subtree block with no coinbase tx: the block's merkle root is the subtree's own
		// root, unmodified, so the header must carry subtreeHash for the reconstructed-root check
		// to pass.
		merkleRoot := subtreeHash

		// Create mock transaction metadata
		txMeta := &meta.Data{
			Tx:           &bt.Tx{},
			BlockIDs:     []uint32{1},
			BlockHeights: []uint32{100},
			SubtreeIdxs:  []int{0},
		}

		// Create mock subtree with proper initialization
		mockSubtree, err := subtree.NewTreeByLeafCount(2)
		require.NoError(t, err, "Failed to create subtree")
		mockSubtree.Nodes = []subtree.Node{
			{Hash: *txHash},
			{Hash: chainhash.Hash{}},
		}

		// Create NBit for difficulty
		bits, _ := model.NewNBitFromString("1d00ffff")

		// Create mock block
		mockBlock := &model.Block{
			Header: &model.BlockHeader{
				HashPrevBlock:  &chainhash.Hash{},
				HashMerkleRoot: merkleRoot,
				Timestamp:      1234567890,
				Bits:           *bits,
				Nonce:          12345,
				Version:        1,
			},
			Subtrees: []*chainhash.Hash{subtreeHash},
			Height:   100,
		}

		// Create mock block header
		mockBlockHeader := &model.BlockHeader{
			HashPrevBlock:  &chainhash.Hash{},
			HashMerkleRoot: merkleRoot,
			Timestamp:      1234567890,
			Bits:           *bits,
			Nonce:          12345,
			Version:        1,
		}

		// Create mock block header metadata
		mockBlockHeaderMeta := &model.BlockHeaderMeta{
			Height: 100,
		}

		// Setup mock expectations
		mockRepo.On("GetTxMeta", mock.Anything, txHash).Return(txMeta, nil)
		mockRepo.On("GetBlockByID", mock.Anything, uint64(1)).Return(mockBlock, nil)
		mockRepo.On("GetSubtree", mock.Anything, subtreeHash).Return(mockSubtree, nil)
		mockRepo.On("GetBlockHeader", mock.Anything, mock.AnythingOfType("*chainhash.Hash")).Return(mockBlockHeader, mockBlockHeaderMeta, nil)
		// Repository's blockchain client is unused when mainChainCache is wired,
		// but Maybe() keeps the mock satisfied if any code path falls through.
		mockRepo.On("GetBlockchainClient").Return(bcMock).Maybe()

		// Create request
		e := echo.New()
		req := httptest.NewRequest(http.MethodGet, "/api/v1/merkle_proof/"+txHashStr+"/json", nil)
		rec := httptest.NewRecorder()
		c := e.NewContext(req, rec)
		c.SetParamNames("hash")
		c.SetParamValues(txHashStr)

		// Execute handler
		handler := h.GetMerkleProof(JSON)
		err = handler(c)

		// Assert
		assert.NoError(t, err)
		assert.Equal(t, http.StatusOK, rec.Code)

		// Parse BUMP response
		var response bump.Format
		assert.NoError(t, json.Unmarshal(rec.Body.Bytes(), &response))
		assert.Equal(t, uint32(100), response.BlockHeight)
		// BUMP format does not include txID, subtreeIndex, or txIndexInSubtree directly
		// These are encoded in the path structure

		mockRepo.AssertExpectations(t)
	})

	t.Run("invalid transaction hash length", func(t *testing.T) {
		mockRepo := new(MockRepositoryForMerkleProof)
		h := &HTTP{
			logger:     logger,
			settings:   tSettings,
			repository: mockRepo,
		}

		// Create request with invalid hash
		e := echo.New()
		req := httptest.NewRequest(http.MethodGet, "/api/v1/merkle_proof/invalidhash/json", nil)
		rec := httptest.NewRecorder()
		c := e.NewContext(req, rec)
		c.SetParamNames("hash")
		c.SetParamValues("invalidhash")

		// Execute handler
		handler := h.GetMerkleProof(JSON)
		err := handler(c)

		// Assert
		httpErr, ok := err.(*echo.HTTPError)
		require.True(t, ok)
		assert.Equal(t, http.StatusBadRequest, httpErr.Code)
		assert.Contains(t, httpErr.Message, "invalid hash length")
	})

	t.Run("invalid transaction hash format", func(t *testing.T) {
		mockRepo := new(MockRepositoryForMerkleProof)
		h := &HTTP{
			logger:     logger,
			settings:   tSettings,
			repository: mockRepo,
		}

		// Create request with invalid hash format (non-hex characters)
		invalidHash := "xyz1234567890123456789012345678901234567890123456789012345678901"
		e := echo.New()
		req := httptest.NewRequest(http.MethodGet, "/api/v1/merkle_proof/"+invalidHash+"/json", nil)
		rec := httptest.NewRecorder()
		c := e.NewContext(req, rec)
		c.SetParamNames("hash")
		c.SetParamValues(invalidHash)

		// Execute handler
		handler := h.GetMerkleProof(JSON)
		err := handler(c)

		// Assert
		httpErr, ok := err.(*echo.HTTPError)
		require.True(t, ok)
		assert.Equal(t, http.StatusBadRequest, httpErr.Code)
		assert.Contains(t, httpErr.Message, "invalid hash string")
	})

	t.Run("transaction not found", func(t *testing.T) {
		mockRepo := new(MockRepositoryForMerkleProof)
		h := &HTTP{
			logger:     logger,
			settings:   tSettings,
			repository: mockRepo,
		}

		// Create test data
		txHashStr := "abc1234567890123456789012345678901234567890123456789012345678901"
		txHash, _ := chainhash.NewHashFromStr(txHashStr)

		// Setup mock to return not found error
		mockRepo.On("GetTxMeta", mock.Anything, txHash).Return(nil, errors.ErrNotFound)

		// Create request
		e := echo.New()
		req := httptest.NewRequest(http.MethodGet, "/api/v1/merkle_proof/"+txHashStr+"/json", nil)
		rec := httptest.NewRecorder()
		c := e.NewContext(req, rec)
		c.SetParamNames("hash")
		c.SetParamValues(txHashStr)

		// Execute handler
		handler := h.GetMerkleProof(JSON)
		err := handler(c)

		// Assert
		httpErr, ok := err.(*echo.HTTPError)
		require.True(t, ok)
		assert.Equal(t, http.StatusNotFound, httpErr.Code)
		require.Equal(t, "mined transaction not found; BUMP proofs require a mined transaction ID", httpErr.Message)

		mockRepo.AssertExpectations(t)
	})

	t.Run("transaction not in any block", func(t *testing.T) {
		mockRepo := new(MockRepositoryForMerkleProof)
		h := &HTTP{
			logger:     logger,
			settings:   tSettings,
			repository: mockRepo,
		}

		// Create test data
		txHashStr := "abc1234567890123456789012345678901234567890123456789012345678901"
		txHash, _ := chainhash.NewHashFromStr(txHashStr)

		// Create mock transaction metadata with no blocks
		txMeta := &meta.Data{
			Tx:           &bt.Tx{},
			BlockIDs:     []uint32{}, // Empty - not in any block
			BlockHeights: []uint32{},
			SubtreeIdxs:  []int{},
		}

		// Setup mock to return transaction with no blocks
		mockRepo.On("GetTxMeta", mock.Anything, txHash).Return(txMeta, nil)

		// Create request
		e := echo.New()
		req := httptest.NewRequest(http.MethodGet, "/api/v1/merkle_proof/"+txHashStr+"/json", nil)
		rec := httptest.NewRecorder()
		c := e.NewContext(req, rec)
		c.SetParamNames("hash")
		c.SetParamValues(txHashStr)

		// Execute handler
		handler := h.GetMerkleProof(JSON)
		err := handler(c)

		// Assert
		httpErr, ok := err.(*echo.HTTPError)
		require.True(t, ok)
		require.Equal(t, http.StatusNotFound, httpErr.Code)
		require.Equal(t, "mined transaction not found; BUMP proofs require a mined transaction ID", httpErr.Message)

		mockRepo.AssertExpectations(t)
	})

	t.Run("binary stream mode", func(t *testing.T) {
		mockRepo := new(MockRepositoryForMerkleProof)
		bcMock := &blockchain.Mock{}
		bcMock.On("CheckBlockIsInCurrentChain", mock.Anything, mock.Anything).Return(true, nil)
		h := &HTTP{
			logger:         logger,
			settings:       tSettings,
			repository:     mockRepo,
			mainChainCache: newMainChainCache(bcMock, ulogger.TestLogger{}, 0),
		}

		// Create request
		txHashStr := "abc1234567890123456789012345678901234567890123456789012345678901"
		e := echo.New()
		req := httptest.NewRequest(http.MethodGet, "/api/v1/merkle_proof/"+txHashStr, nil)
		rec := httptest.NewRecorder()
		c := e.NewContext(req, rec)
		c.SetParamNames("hash")
		c.SetParamValues(txHashStr)

		// Setup mock expectations - all merkle proof mocks
		txHash, _ := chainhash.NewHashFromStr(txHashStr)
		txMeta := &meta.Data{
			Tx:           &bt.Tx{},
			BlockIDs:     []uint32{1},
			BlockHeights: []uint32{100},
			SubtreeIdxs:  []int{0},
		}
		mockRepo.On("GetTxMeta", mock.Anything, txHash).Return(txMeta, nil)

		// We need all the other mocks too since the error happens at the end
		subtreeHashStr := "def4567890123456789012345678901234567890123456789012345678901234"
		subtreeHash, _ := chainhash.NewHashFromStr(subtreeHashStr)

		bits, _ := model.NewNBitFromString("1d00ffff")
		// Single-subtree block with no coinbase tx: the block's merkle root is the subtree's own
		// root, unmodified, so the header must carry subtreeHash for the reconstructed-root check
		// to pass.
		mockBlock := &model.Block{
			Header: &model.BlockHeader{
				HashPrevBlock:  &chainhash.Hash{},
				HashMerkleRoot: subtreeHash,
				Timestamp:      1234567890,
				Bits:           *bits,
				Nonce:          12345,
				Version:        1,
			},
			Subtrees: []*chainhash.Hash{subtreeHash},
			Height:   100,
		}

		mockSubtree, _ := subtree.NewTreeByLeafCount(2)
		mockSubtree.Nodes = []subtree.Node{
			{Hash: *txHash},
			{Hash: chainhash.Hash{}},
		}

		mockBlockHeader := &model.BlockHeader{
			HashPrevBlock:  &chainhash.Hash{},
			HashMerkleRoot: subtreeHash,
			Timestamp:      1234567890,
			Bits:           *bits,
			Nonce:          12345,
			Version:        1,
		}
		mockBlockHeaderMeta := &model.BlockHeaderMeta{Height: 100}

		mockRepo.On("GetBlockByID", mock.Anything, uint64(1)).Return(mockBlock, nil)
		mockRepo.On("GetSubtree", mock.Anything, subtreeHash).Return(mockSubtree, nil)
		mockRepo.On("GetBlockHeader", mock.Anything, mock.AnythingOfType("*chainhash.Hash")).Return(mockBlockHeader, mockBlockHeaderMeta, nil)
		mockRepo.On("GetBlockchainClient").Return(bcMock).Maybe()

		// Execute handler with binary mode
		handler := h.GetMerkleProof(BINARY_STREAM)
		err := handler(c)

		// Assert
		assert.NoError(t, err)
		assert.Equal(t, http.StatusOK, rec.Code)
		assert.Equal(t, "application/octet-stream", rec.Header().Get("Content-Type"))
		assert.NotEmpty(t, rec.Body.Bytes())
	})
}

func TestGetMerkleProof_OrphanOnly_Returns404(t *testing.T) {
	initPrometheusMetrics()
	mockRepo := &MockRepositoryForMerkleProof{}

	// Tx exists, but only in an orphan block (ID=42).
	txHash, _ := chainhash.NewHashFromStr("1111111111111111111111111111111111111111111111111111111111111111")
	mockRepo.On("GetTxMeta", mock.Anything, mock.Anything).Return(&meta.Data{
		BlockIDs:     []uint32{42},
		BlockHeights: []uint32{100},
		SubtreeIdxs:  []int{0},
	}, nil)

	bcMock := &blockchain.Mock{}
	bcMock.On("CheckBlockIsInCurrentChain", mock.Anything, []uint32{42}).Return(false, nil)
	mockRepo.On("GetBlockchainClient").Return(bcMock).Maybe()

	httpServer := &HTTP{
		logger:         ulogger.TestLogger{},
		settings:       &settings.Settings{},
		repository:     mockRepo,
		mainChainCache: newMainChainCache(bcMock, ulogger.TestLogger{}, 0),
	}
	e := echo.New()
	req, _ := http.NewRequest("GET", "/api/v1/merkle_proof/"+txHash.String()+"/json", nil)
	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)
	c.SetPath("/api/v1/merkle_proof/:hash/json")
	c.SetParamNames("hash")
	c.SetParamValues(txHash.String())

	err := httpServer.GetMerkleProof(JSON)(c)
	echoErr := &echo.HTTPError{}
	require.True(t, errors.As(err, &echoErr))
	assert.Equal(t, http.StatusNotFound, echoErr.Code)
	assert.Contains(t, echoErr.Message.(string), "not in main chain")

	mockRepo.AssertNotCalled(t, "FindBlocksContainingSubtree", mock.Anything, mock.Anything)
}

// A known subtree root must never be returned as a successful BUMP (issue 1500).
// Keep the old fallback's data available so this fails with HTTP 200 before the fix.
func TestGetMerkleProof_SubtreeHash_ReturnsNotFound(t *testing.T) {
	initPrometheusMetrics()
	for _, tc := range []struct {
		mode   ReadMode
		suffix string
	}{{JSON, "/json"}, {HEX, "/hex"}, {BINARY_STREAM, ""}} {
		mode := tc.mode
		t.Run(fmt.Sprint(mode), func(t *testing.T) {
			mockRepo := &MockRepositoryForMerkleProof{}

			// The queried hash is actually a subtree hash; the UTXO store has no tx for it.
			queriedHash, _ := chainhash.NewHashFromStr("2222222222222222222222222222222222222222222222222222222222222222")
			otherSubtreeHash, _ := chainhash.NewHashFromStr("3333333333333333333333333333333333333333333333333333333333333333")

			// REAL store behaviour for unknown hashes (stores/utxo/sql, stores/utxo/aerospike).
			mockRepo.On("GetTxMeta", mock.Anything, queriedHash).
				Return(nil, errors.NewTxNotFoundError("transaction not found"))

			// Subtree path: the hash is a genuine subtree in a main-chain block with two
			// subtrees (>=2 so the BUMP path is non-empty and passes bump.Validate).
			mockRepo.On("FindBlocksContainingSubtree", mock.Anything, queriedHash).
				Return([]uint32{1}, []uint32{100}, []int{0}, nil).Maybe()

			bits, _ := model.NewNBitFromString("1d00ffff")
			mockBlock := &model.Block{
				Header: &model.BlockHeader{
					HashPrevBlock:  &chainhash.Hash{},
					HashMerkleRoot: &chainhash.Hash{},
					Timestamp:      1234567890,
					Bits:           *bits,
					Nonce:          12345,
					Version:        1,
				},
				Subtrees: []*chainhash.Hash{queriedHash, otherSubtreeHash},
				Height:   100,
			}
			mockRepo.On("GetBlockByID", mock.Anything, uint64(1)).Return(mockBlock, nil).Maybe()
			mockRepo.On("GetBlockHeader", mock.Anything, mock.AnythingOfType("*chainhash.Hash")).
				Return(mockBlock.Header, &model.BlockHeaderMeta{Height: 100}, nil).Maybe()

			httpServer := &HTTP{
				logger:     ulogger.TestLogger{},
				settings:   &settings.Settings{},
				repository: mockRepo,
			}
			e := echo.New()
			req := httptest.NewRequest(http.MethodGet, "/api/v1/merkle_proof/"+queriedHash.String()+tc.suffix, nil)
			rec := httptest.NewRecorder()
			c := e.NewContext(req, rec)
			c.SetParamNames("hash")
			c.SetParamValues(queriedHash.String())

			err := httpServer.GetMerkleProof(mode)(c)
			require.Error(t, err)
			e.HTTPErrorHandler(err, c)
			require.Equal(t, http.StatusNotFound, rec.Code)
			var response map[string]string
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &response))
			require.Equal(t, "mined transaction not found; BUMP proofs require a mined transaction ID", response["message"])
			mockRepo.AssertNotCalled(t, "FindBlocksContainingSubtree", mock.Anything, mock.Anything)
			mockRepo.AssertExpectations(t)
		})
	}
}

func TestGetMerkleProof_ForkPlusMain_ReturnsMainChainProof(t *testing.T) {
	initPrometheusMetrics()
	mockRepo := &MockRepositoryForMerkleProof{}

	coinbaseHash, _ := chainhash.NewHashFromStr("abc1234567890123456789012345678901234567890123456789012345678901")
	txHash, _ := chainhash.NewHashFromStr("1111111111111111111111111111111111111111111111111111111111111111")

	st, err := subtree.NewTreeByLeafCount(2)
	require.NoError(t, err)
	st.Nodes = []subtree.Node{
		{Hash: *coinbaseHash},
		{Hash: *txHash},
	}
	subtreeRoot := st.RootHash()

	mainBlock := &model.Block{
		Header: &model.BlockHeader{
			HashPrevBlock:  &chainhash.Hash{},
			HashMerkleRoot: subtreeRoot,
		},
		Subtrees: []*chainhash.Hash{subtreeRoot},
	}

	mockRepo.On("GetTxMeta", mock.Anything, mock.Anything).Return(&meta.Data{
		BlockIDs:     []uint32{42, 99}, // BlockIDs[0] is the orphan — must not be picked
		BlockHeights: []uint32{100, 101},
		SubtreeIdxs:  []int{0, 0},
	}, nil)
	mockRepo.On("GetBlockByID", mock.Anything, uint64(99)).Return(mainBlock, nil)
	mockRepo.On("GetSubtree", mock.Anything, mock.Anything).Return(st, nil)
	mockRepo.On("GetBlockHeader", mock.Anything, mock.Anything).Return(mainBlock.Header, &model.BlockHeaderMeta{}, nil)

	bcMock := &blockchain.Mock{}
	bcMock.On("CheckBlockIsInCurrentChain", mock.Anything, []uint32{42}).Return(false, nil)
	bcMock.On("CheckBlockIsInCurrentChain", mock.Anything, []uint32{99}).Return(true, nil)
	mockRepo.On("GetBlockchainClient").Return(bcMock).Maybe()

	httpServer := &HTTP{
		logger:         ulogger.TestLogger{},
		settings:       &settings.Settings{},
		repository:     mockRepo,
		mainChainCache: newMainChainCache(bcMock, ulogger.TestLogger{}, 0),
	}
	e := echo.New()
	req, _ := http.NewRequest("GET", "/api/v1/merkle_proof/"+txHash.String()+"/json", nil)
	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)
	c.SetPath("/api/v1/merkle_proof/:hash/json")
	c.SetParamNames("hash")
	c.SetParamValues(txHash.String())

	err = httpServer.GetMerkleProof(JSON)(c)
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, rec.Code)

	var response map[string]interface{}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &response))
	assert.Equal(t, float64(101), response["blockHeight"], "must return main-chain block height (101), not orphan (100)")

	bcMock.AssertCalled(t, "CheckBlockIsInCurrentChain", mock.Anything, []uint32{42})
	bcMock.AssertCalled(t, "CheckBlockIsInCurrentChain", mock.Anything, []uint32{99})
}

// TestMerkleProofAdapter tests the adapter that allows using merkleproof package with the repository
func TestMerkleProofAdapter(t *testing.T) {
	t.Run("adapter properly converts repository data", func(t *testing.T) {
		ctx := context.Background()
		txHash, _ := chainhash.NewHashFromStr("abc1234567890123456789012345678901234567890123456789012345678901")
		blockHash, _ := chainhash.NewHashFromStr("def1234567890123456789012345678901234567890123456789012345678901")
		subtreeHash, _ := chainhash.NewHashFromStr("fed1234567890123456789012345678901234567890123456789012345678901")

		// Create mock repository
		mockRepo := new(MockRepositoryForMerkleProof)

		// Setup mock expectations
		txMeta := &meta.Data{
			BlockHeights: []uint32{100, 101},
			SubtreeIdxs:  []int{0, 1},
			BlockIDs:     []uint32{100, 101},
		}

		block := &model.Block{
			Subtrees: []*chainhash.Hash{subtreeHash},
		}

		blockHeader := &model.BlockHeader{
			HashMerkleRoot: subtreeHash,
		}

		st := &subtree.Subtree{
			Nodes: []subtree.Node{
				{Hash: *txHash},
			},
		}

		// Setup mock calls
		mockRepo.On("GetTxMeta", ctx, txHash).Return(txMeta, nil)
		mockRepo.On("GetBlockByID", ctx, uint64(100)).Return(block, nil)
		mockRepo.On("GetBlockHeader", ctx, blockHash).Return(blockHeader, (*model.BlockHeaderMeta)(nil), nil)
		mockRepo.On("GetSubtree", ctx, subtreeHash).Return(st, nil)

		// Create adapter (nil cache: adapter falls back to direct gRPC, which keeps
		// this test focused on the data-conversion logic).
		adapter := newMerkleProofAdapter(ctx, mockRepo, nil)

		// At utxostore_laneMigration lanes a transaction mined in a settled block below the lane floor
		// names no block, so there is no merkle proof to build.
		settledHash := chainhash.Hash{0xee}
		mockRepo.On("GetTxMetaPlaced", ctx, &settledHash).Return(&meta.Data{}, true, nil)

		lanesAdapter := newMerkleProofAdapter(ctx, mockRepo, nil)
		lanesAdapter.byLanes = true
		_, err := lanesAdapter.GetTxMeta(&settledHash)
		require.ErrorIs(t, err, errors.ErrNotFound)

		// Test GetTxMeta conversion
		txMetaSimple, err := adapter.GetTxMeta(txHash)
		assert.NoError(t, err)
		assert.NotNil(t, txMetaSimple)
		assert.Equal(t, []uint32{100, 101}, txMetaSimple.BlockIDs)
		assert.Equal(t, []uint32{100, 101}, txMetaSimple.BlockHeights)
		assert.Equal(t, []int{0, 1}, txMetaSimple.SubtreeIdxs)

		// Test GetBlockByID passthrough
		blockResult, err := adapter.GetBlockByID(100)
		assert.NoError(t, err)
		assert.NotNil(t, blockResult)
		assert.Equal(t, block, blockResult)

		// Test GetBlockHeader passthrough
		headerResult, err := adapter.GetBlockHeader(blockHash)
		assert.NoError(t, err)
		assert.NotNil(t, headerResult)
		assert.Equal(t, blockHeader, headerResult)

		// Test GetSubtree passthrough
		stResult, err := adapter.GetSubtree(subtreeHash)
		assert.NoError(t, err)
		assert.NotNil(t, stResult)
		assert.Equal(t, st, stResult)

		// Verify all expectations were met
		mockRepo.AssertExpectations(t)
	})
}

// Implement remaining mock methods to satisfy the interface
func (m *MockRepositoryForMerkleProof) GetBlockHeadersToCommonAncestor(ctx context.Context, hashTarget *chainhash.Hash, blockLocatorHashes []*chainhash.Hash, maxHeaders uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	return nil, nil, nil
}

func (m *MockRepositoryForMerkleProof) GetBlockHeadersFromCommonAncestor(ctx context.Context, hashTarget *chainhash.Hash, blockLocatorHashes []chainhash.Hash, maxHeaders uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	return nil, nil, nil
}

func (m *MockRepositoryForMerkleProof) GetBlockHeadersFromHeight(ctx context.Context, height, limit uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	return nil, nil, nil
}

func (m *MockRepositoryForMerkleProof) GetSubtreeBytes(ctx context.Context, hash *chainhash.Hash) ([]byte, error) {
	return nil, nil
}

func (m *MockRepositoryForMerkleProof) GetSubtreeTxIDsReader(ctx context.Context, hash *chainhash.Hash) (io.ReadCloser, error) {
	return nil, nil
}

func (m *MockRepositoryForMerkleProof) GetSubtreeNodeHashesReader(ctx context.Context, hash *chainhash.Hash) (io.ReadCloser, error) {
	return nil, nil
}

func (m *MockRepositoryForMerkleProof) GetSubtreeNodesPage(ctx context.Context, hash *chainhash.Hash, offset, limit int) ([]subtree.Node, int, error) {
	return nil, 0, nil
}

func (m *MockRepositoryForMerkleProof) GetSubtreeDataReaderFromBlockPersister(ctx context.Context, hash *chainhash.Hash) (io.ReadCloser, error) {
	return nil, nil
}

func (m *MockRepositoryForMerkleProof) GetSubtreeDataReader(ctx context.Context, subtreeHash *chainhash.Hash) (io.ReadCloser, error) {
	return nil, nil
}

func (m *MockRepositoryForMerkleProof) GetSubtree(ctx context.Context, hash *chainhash.Hash) (*subtree.Subtree, error) {
	args := m.Called(ctx, hash)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*subtree.Subtree), args.Error(1)
}

func (m *MockRepositoryForMerkleProof) GetSubtreePage(ctx context.Context, hash *chainhash.Hash, offset, limit int) (*subtree.Subtree, int, int, error) {
	return nil, 0, 0, nil
}

func (m *MockRepositoryForMerkleProof) GetSubtreeData(ctx context.Context, hash *chainhash.Hash) (*subtree.Data, error) {
	return nil, nil
}

func (m *MockRepositoryForMerkleProof) GetSubtreeTransactions(ctx context.Context, hash *chainhash.Hash) (map[chainhash.Hash]*bt.Tx, func(), error) {
	return nil, func() {}, nil
}

func (m *MockRepositoryForMerkleProof) GetSubtreeExists(ctx context.Context, hash *chainhash.Hash) (bool, error) {
	return false, nil
}

func (m *MockRepositoryForMerkleProof) GetSubtreeHead(ctx context.Context, hash *chainhash.Hash) (*subtree.Subtree, int, error) {
	return nil, 0, nil
}

func (m *MockRepositoryForMerkleProof) GetUtxo(ctx context.Context, spend *utxo.Spend) (*utxo.SpendResponse, error) {
	return nil, nil
}

func (m *MockRepositoryForMerkleProof) GetBestBlockHeader(ctx context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	return nil, nil, nil
}

func (m *MockRepositoryForMerkleProof) GetLegacyBlockReader(ctx context.Context, hash *chainhash.Hash, wireBlock ...bool) (*io.PipeReader, error) {
	return nil, nil
}

func (m *MockRepositoryForMerkleProof) GetMiningCandidateLegacyBlockReader(_ context.Context, _ []byte, _ []byte, _ [][]byte, _ uint64) (*io.PipeReader, error) {
	return nil, nil
}

func (m *MockRepositoryForMerkleProof) GetBlockLocator(ctx context.Context, blockHeaderHash *chainhash.Hash, height uint32) ([]*chainhash.Hash, error) {
	return nil, nil
}

func (m *MockRepositoryForMerkleProof) GetBlockchainClient() blockchain.ClientI {
	args := m.Called()
	return args.Get(0).(blockchain.ClientI)
}

func (m *MockRepositoryForMerkleProof) GetBlockvalidationClient() blockvalidation.Interface {
	return nil
}

func (m *MockRepositoryForMerkleProof) GetP2PClient() p2p.ClientI {
	return nil
}

func (m *MockRepositoryForMerkleProof) GetPeerRegistryClient() blockchain.PeerRegistryClientI {
	return nil
}
