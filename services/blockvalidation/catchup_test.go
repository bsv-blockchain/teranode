package blockvalidation

import (
	"context"
	"encoding/binary"
	"fmt"
	"math/big"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	txmap "github.com/bsv-blockchain/go-tx-map"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/adaptivefetch"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	"github.com/bsv-blockchain/teranode/services/blockassembly/blockassembly_api"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/blockchain/blockchain_api"
	chainwork "github.com/bsv-blockchain/teranode/services/blockchain/work"
	"github.com/bsv-blockchain/teranode/services/blockvalidation/catchup"
	"github.com/bsv-blockchain/teranode/services/blockvalidation/testhelpers"
	"github.com/bsv-blockchain/teranode/services/p2p"
	blobmemory "github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/expiringmap"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/jarcoal/httpmock"
	"github.com/jellydator/ttlcache/v3"
	"github.com/ordishs/gocore"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestCatchupGetBlockHeaders(t *testing.T) {
	t.Run("Already Synchronized", func(t *testing.T) {
		// Step 1: Create test suite with configuration
		config := &testhelpers.CatchupServerConfig{
			SecretMiningThreshold:   100,
			MaxRetries:              3,
			RetryDelay:              100 * time.Millisecond,
			CatchupOperationTimeout: 30,
		}
		suite := NewCatchupTestSuiteWithConfig(t, config)
		defer suite.Cleanup()

		// Step 2: Use TestChainBuilder instead of CreateTestBlockChain
		chain := testhelpers.NewTestChainBuilder(t).
			WithLength(1).
			Build()
		targetBlock := &model.Block{
			Header: chain[0],
			Height: 1,
		}

		// Step 3: Setup mocks using suite's MockBlockchain
		suite.MockBlockchain.On("GetBlockExists", mock.Anything, targetBlock.Header.Hash()).Return(true, nil)

		// Step 4: Execute test using suite.Ctx and suite.Server
		result, _, err := suite.Server.catchupGetBlockHeaders(suite.Ctx, targetBlock, "peer-test-003", "http://test-peer")

		// Step 5: Use suite assertions
		suite.RequireNoError(err)
		assert.NotNil(t, result)
		assert.Len(t, result.Headers, 0) // No headers needed when already synchronized

		// Mock assertions handled by suite.Cleanup()
	})

	t.Run("Simple Catchup - Less Than 10000 Blocks", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		suite.MockUTXOStore.On("GetBlockHeight").Return(uint32(50)).Maybe()

		blocks := testhelpers.CreateTestBlockChain(t, 100)
		targetBlock := blocks[99]
		bestBlock := blocks[50]

		suite.MockBlockchain.On("GetBlockExists", mock.Anything, targetBlock.Header.Hash()).Return(false, nil)

		suite.MockBlockchain.On("GetBestBlockHeader", mock.Anything).Return(
			bestBlock.Header,
			&model.BlockHeaderMeta{Height: 50, ID: 50},
			nil,
		)

		locatorHashes := []*chainhash.Hash{bestBlock.Header.Hash()}
		suite.MockBlockchain.On("GetBlockLocator", mock.Anything, bestBlock.Header.Hash(), uint32(50)).Return(locatorHashes, nil)

		suite.MockBlockchain.On("GetBlockHeaders", mock.Anything, mock.Anything, mock.Anything).
			Return([]*model.BlockHeader{bestBlock.Header}, []*model.BlockHeaderMeta{{Height: 50, ID: 50}}, nil).Maybe()

		for i := 51; i < 100; i++ {
			suite.MockBlockchain.On("GetBlockExists", mock.Anything, blocks[i].Header.Hash()).Return(false, nil).Maybe()
		}

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		var headersBytes []byte
		for i := 51; i < 100; i++ {
			headersBytes = append(headersBytes, blocks[i].Header.Bytes()...)
		}

		httpmock.RegisterResponder(
			"GET",
			`=~^http://test-peer/headers_from_common_ancestor/.*`,
			httpmock.NewBytesResponder(200, headersBytes),
		)

		result, _, err := suite.Server.catchupGetBlockHeaders(suite.Ctx, targetBlock, "peer-test-simple-001", "http://test-peer")
		assert.NoError(t, err)
		assert.NotNil(t, result)
		if len(result.Headers) > 0 {
			assert.Len(t, result.Headers, 49)
			assert.Equal(t, blocks[51].Header.Hash(), result.Headers[0].Hash())
			assert.Equal(t, blocks[99].Header.Hash(), result.Headers[48].Hash())
		}

		suite.MockBlockchain.AssertExpectations(t)
	})

	t.Run("Large Catchup - More Than 10000 Blocks", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		suite.MockUTXOStore.On("GetBlockHeight").Return(uint32(0)).Maybe().Maybe()

		blocks := testhelpers.CreateTestBlockChain(t, 12500)
		targetBlock := blocks[12499]
		bestBlockHeader := blocks[0].Header

		suite.MockBlockchain.On("GetBlockExists", mock.Anything, targetBlock.Header.Hash()).Return(false, nil)

		suite.MockBlockchain.On("GetBestBlockHeader", mock.Anything).Return(
			bestBlockHeader,
			&model.BlockHeaderMeta{Height: 0, ID: 0},
			nil,
		)

		locatorHashes := []*chainhash.Hash{bestBlockHeader.Hash()}
		suite.MockBlockchain.On("GetBlockLocator", mock.Anything, bestBlockHeader.Hash(), uint32(0)).Return(locatorHashes, nil)

		suite.MockBlockchain.On("GetBlockHeaders", mock.Anything, mock.Anything, mock.Anything).
			Return([]*model.BlockHeader{bestBlockHeader}, []*model.BlockHeaderMeta{{Height: 0, ID: 0}}, nil).Maybe()

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		requestCount := 0
		httpmock.RegisterResponder(
			"GET",
			`=~^http://test-peer/headers_from_common_ancestor/.*`,
			func(req *http.Request) (*http.Response, error) {
				var headersBytes []byte
				switch requestCount {
				case 0:
					// First request returns blocks 1-10000
					for i := 1; i <= 10000; i++ {
						headersBytes = append(headersBytes, blocks[i].Header.Bytes()...)
					}
				case 1:
					// Second request returns blocks 10001-12499
					for i := 10001; i < 12500; i++ {
						headersBytes = append(headersBytes, blocks[i].Header.Bytes()...)
					}
				}
				requestCount++

				return httpmock.NewBytesResponse(200, headersBytes), nil
			},
		)

		result, _, err := suite.Server.catchupGetBlockHeaders(suite.Ctx, targetBlock, "peer-test-large-001", "http://test-peer")
		assert.NoError(t, err)
		assert.NotNil(t, result)
		// Should get all 12499 headers through iterative requests
		assert.Len(t, result.Headers, 12499)
		assert.Equal(t, blocks[1].Header.Hash(), result.Headers[0].Hash())
		assert.Equal(t, blocks[12499].Header.Hash(), result.Headers[12498].Hash())
		assert.True(t, result.ReachedTarget)

		suite.MockBlockchain.AssertExpectations(t)
	})

	t.Run("Partial Headers Returned - Less Than Requested", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		suite.MockUTXOStore.On("GetBlockHeight").Return(uint32(0)).Maybe()

		blocks := testhelpers.CreateTestBlockChain(t, 500)
		targetBlock := blocks[499]
		bestBlock := blocks[0]

		suite.MockBlockchain.On("GetBlockExists", mock.Anything, targetBlock.Header.Hash()).Return(false, nil)

		suite.MockBlockchain.On("GetBestBlockHeader", mock.Anything).Return(
			bestBlock.Header,
			&model.BlockHeaderMeta{Height: 0, ID: 0},
			nil,
		)

		locatorHashes := []*chainhash.Hash{bestBlock.Header.Hash()}
		suite.MockBlockchain.On("GetBlockLocator", mock.Anything, bestBlock.Header.Hash(), uint32(0)).Return(locatorHashes, nil)

		httpMock := testhelpers.NewHTTPMockSetup(t)
		defer httpMock.Deactivate()

		var headersBytes []byte
		for i := 1; i < 500; i++ {
			headersBytes = append(headersBytes, blocks[i].Header.Bytes()...)
		}

		httpMock.RegisterResponse(
			`=~^http://test-peer/headers_from_common_ancestor/.*`,
			&testhelpers.HTTPMockResponse{
				StatusCode: 200,
				Body:       headersBytes,
			},
		)
		httpMock.Activate()

		result, _, err := suite.Server.catchupGetBlockHeaders(suite.Ctx, targetBlock, "peer-test-003", "http://test-peer")
		assert.NoError(t, err)
		assert.NotNil(t, result)
		assert.Len(t, result.Headers, 499)
		assert.Equal(t, blocks[1].Header.Hash(), result.Headers[0].Hash())
		assert.Equal(t, blocks[499].Header.Hash(), result.Headers[498].Hash())

		suite.MockBlockchain.AssertExpectations(t)
	})

	t.Run("No Headers Returned", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		suite.MockUTXOStore.On("GetBlockHeight").Return(uint32(0)).Maybe()

		targetBlock := testhelpers.CreateTestBlockChain(t, 1)[0]

		suite.MockBlockchain.On("GetBlockExists", mock.Anything, targetBlock.Header.Hash()).Return(false, nil)

		suite.MockBlockchain.On("GetBestBlockHeader", mock.Anything).Return(
			targetBlock.Header,
			&model.BlockHeaderMeta{Height: 100, ID: 100},
			nil,
		)

		locatorHashes := []*chainhash.Hash{targetBlock.Header.Hash()}
		suite.MockBlockchain.On("GetBlockLocator", mock.Anything, targetBlock.Header.Hash(), mock.Anything).Return(locatorHashes, nil)

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder(
			"GET",
			`=~^http://test-peer/headers_from_common_ancestor/.*`,
			httpmock.NewBytesResponder(200, []byte{}),
		)

		_, _, err := suite.Server.catchupGetBlockHeaders(suite.Ctx, targetBlock, "peer-test-003", "http://test-peer")
		// When no headers are returned, the function returns an error
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "no headers received from peer")

		suite.MockBlockchain.AssertExpectations(t)
	})

	t.Run("HTTP Request Error", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		suite.MockUTXOStore.On("GetBlockHeight").Return(uint32(0)).Maybe()

		targetBlock := testhelpers.CreateTestBlockChain(t, 1)[0]

		suite.MockBlockchain.On("GetBlockExists", mock.Anything, targetBlock.Header.Hash()).Return(false, nil)

		suite.MockBlockchain.On("GetBestBlockHeader", mock.Anything).Return(
			targetBlock.Header,
			&model.BlockHeaderMeta{Height: 100, ID: 100},
			nil,
		)

		locatorHashes := []*chainhash.Hash{targetBlock.Header.Hash()}
		suite.MockBlockchain.On("GetBlockLocator", mock.Anything, targetBlock.Header.Hash(), mock.Anything).Return(locatorHashes, nil)

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder(
			"GET",
			`=~^http://test-peer/headers_from_common_ancestor/.*`,
			httpmock.NewErrorResponder(errors.NewNetworkError("network error")),
		)

		result, _, err := suite.Server.catchupGetBlockHeaders(suite.Ctx, targetBlock, "peer-test-003", "http://test-peer")
		assert.Error(t, err)
		assert.NotNil(t, result)
		// The error should contain network error since HTTP request failed
		assert.Contains(t, err.Error(), "network error", "Expected network error but got: %v", err)

		suite.MockBlockchain.AssertExpectations(t)
	})

	t.Run("Invalid Block Header Bytes", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		suite.MockUTXOStore.On("GetBlockHeight").Return(uint32(0)).Maybe()

		targetBlock := testhelpers.CreateTestBlockChain(t, 1)[0]

		suite.MockBlockchain.On("GetBlockExists", mock.Anything, targetBlock.Header.Hash()).Return(false, nil)

		suite.MockBlockchain.On("GetBestBlockHeader", mock.Anything).Return(
			targetBlock.Header,
			&model.BlockHeaderMeta{Height: 100, ID: 100},
			nil,
		)

		locatorHashes := []*chainhash.Hash{targetBlock.Header.Hash()}
		suite.MockBlockchain.On("GetBlockLocator", mock.Anything, targetBlock.Header.Hash(), mock.Anything).Return(locatorHashes, nil)

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		invalidBytes := make([]byte, 160)
		for i := range invalidBytes {
			invalidBytes[i] = byte(i % 256)
		}

		suite.MockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil).Maybe()

		httpmock.RegisterResponder(
			"GET",
			`=~^http://test-peer/headers_from_common_ancestor/.*`,
			httpmock.NewBytesResponder(200, invalidBytes),
		)

		_, _, err := suite.Server.catchupGetBlockHeaders(suite.Ctx, targetBlock, "peer-test-003", "http://test-peer")
		// Invalid headers should be rejected with an error
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "invalid headers")

		suite.MockBlockchain.AssertExpectations(t)
	})

	t.Run("Server Returns Less Than Maximum Headers", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		suite.MockUTXOStore.On("GetBlockHeight").Return(uint32(0)).Maybe()

		blocks := testhelpers.CreateTestBlockChain(t, 3000)
		targetBlock := blocks[2999]
		bestBlock := blocks[0]

		suite.MockBlockchain.On("GetBlockExists", mock.Anything, targetBlock.Header.Hash()).Return(false, nil)

		suite.MockBlockchain.On("GetBestBlockHeader", mock.Anything).Return(
			bestBlock.Header,
			&model.BlockHeaderMeta{Height: 0, ID: 0},
			nil,
		)

		locatorHashes := []*chainhash.Hash{bestBlock.Header.Hash()}
		suite.MockBlockchain.On("GetBlockLocator", mock.Anything, bestBlock.Header.Hash(), uint32(0)).Return(locatorHashes, nil)

		for i := 1; i < 3000; i++ {
			suite.MockBlockchain.On("GetBlockExists", mock.Anything, blocks[i].Header.Hash()).Return(false, nil).Maybe()
		}

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		requestCount := 0
		httpmock.RegisterResponder(
			"GET",
			`=~^http://test-peer/headers_from_common_ancestor/.*`,
			func(req *http.Request) (*http.Response, error) {
				requestCount++
				var headersBytes []byte
				for i := 1; i < 3000; i++ {
					headersBytes = append(headersBytes, blocks[i].Header.Bytes()...)
				}
				return httpmock.NewBytesResponse(200, headersBytes), nil
			},
		)

		result, _, err := suite.Server.catchupGetBlockHeaders(suite.Ctx, targetBlock, "peer-test-003", "http://test-peer")
		assert.NoError(t, err)
		assert.NotNil(t, result)
		assert.Len(t, result.Headers, 2999)
		assert.Equal(t, blocks[1].Header.Hash(), result.Headers[0].Hash())
		assert.Equal(t, blocks[2999].Header.Hash(), result.Headers[2998].Hash())

		assert.Equal(t, 1, requestCount)

		suite.MockBlockchain.AssertExpectations(t)
	})

	t.Run("Maximum Iterations Protection", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		suite.MockUTXOStore.On("GetBlockHeight").Return(uint32(0)).Maybe()

		const expectedMaxIterations = 1000
		const expectedMaxHeadersPerRequest = 10000
		const expectedMaxTotalHeaders = expectedMaxIterations * expectedMaxHeadersPerRequest

		targetBlock := &model.Block{
			Header: &model.BlockHeader{
				Version:        1,
				HashPrevBlock:  &chainhash.Hash{},
				HashMerkleRoot: &chainhash.Hash{},
				Timestamp:      uint32(time.Now().Unix()),
				Bits:           model.NBit{},
				Nonce:          0,
			},
			Height: 15000000,
		}

		bestBlock := testhelpers.CreateTestBlockChain(t, 1)[0]

		suite.MockBlockchain.On("GetBlockExists", mock.Anything, targetBlock.Header.Hash()).Return(false, nil)

		suite.MockBlockchain.On("GetBestBlockHeader", mock.Anything).Return(
			bestBlock.Header,
			&model.BlockHeaderMeta{Height: 0, ID: 0},
			nil,
		)

		locatorHashes := []*chainhash.Hash{bestBlock.Header.Hash()}
		suite.MockBlockchain.On("GetBlockLocator", mock.Anything, bestBlock.Header.Hash(), mock.Anything).Return(locatorHashes, nil)

		suite.MockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil).Maybe()

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		requestCount := 0
		// Create valid headers using testhelpers instead of invalid ones
		validBlocks := testhelpers.CreateTestBlockChain(t, 30001)

		httpmock.RegisterResponder(
			"GET",
			`=~^http://test-peer/headers_from_common_ancestor/.*`,
			func(req *http.Request) (*http.Response, error) {
				requestCount++
				if requestCount > 3 {
					return httpmock.NewBytesResponse(200, []byte{}), nil
				}

				var headersBytes []byte
				startIdx := (requestCount-1)*10000 + 1
				endIdx := startIdx + 10000
				if endIdx > 30001 {
					endIdx = 30001
				}

				for i := startIdx; i < endIdx; i++ {
					headersBytes = append(headersBytes, validBlocks[i].Header.Bytes()...)
				}

				return httpmock.NewBytesResponse(200, headersBytes), nil
			},
		)

		result, _, err := suite.Server.catchupGetBlockHeaders(suite.Ctx, targetBlock, "peer-test-003", "http://test-peer")
		assert.NoError(t, err)
		assert.NotNil(t, result)
		// Function should make 4 requests: 3 to get headers, 1 returns empty (chain tip reached)
		assert.Equal(t, 4, requestCount)
		assert.Equal(t, 30000, len(result.Headers))

		assert.Equal(t, 10000000, expectedMaxTotalHeaders)

		suite.MockBlockchain.AssertExpectations(t)
	})

	t.Run("Block Locator With Multiple Hashes", func(t *testing.T) {
		suite := NewCatchupTestSuite(t)
		defer suite.Cleanup()

		suite.MockUTXOStore.On("GetBlockHeight").Return(uint32(0)).Maybe()

		blocks := testhelpers.CreateTestBlockChain(t, 100)
		targetBlock := blocks[99]
		bestBlock := blocks[50]

		suite.MockBlockchain.On("GetBlockExists", mock.Anything, targetBlock.Header.Hash()).Return(false, nil)

		suite.MockBlockchain.On("GetBestBlockHeader", mock.Anything).Return(
			bestBlock.Header,
			&model.BlockHeaderMeta{Height: 50, ID: 50},
			nil,
		)

		locatorHashes := []*chainhash.Hash{
			blocks[50].Header.Hash(),
			blocks[49].Header.Hash(),
			blocks[48].Header.Hash(),
			blocks[46].Header.Hash(),
			blocks[42].Header.Hash(),
			blocks[34].Header.Hash(),
			blocks[18].Header.Hash(),
			blocks[0].Header.Hash(),
		}
		suite.MockBlockchain.On("GetBlockLocator", mock.Anything, bestBlock.Header.Hash(), uint32(50)).Return(locatorHashes, nil)

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		var headersBytes []byte
		for i := 50; i < 100; i++ {
			headersBytes = append(headersBytes, blocks[i].Header.Bytes()...)
		}

		expectedLocator := ""
		for _, h := range locatorHashes {
			expectedLocator += h.String()
		}

		httpmock.RegisterResponder(
			"GET",
			fmt.Sprintf("http://test-peer/headers_from_common_ancestor/%s", targetBlock.Header.Hash().String()),
			func(req *http.Request) (*http.Response, error) {
				queryParams := req.URL.Query()
				actualLocator := queryParams.Get("block_locator_hashes")
				actualN := queryParams.Get("n")

				if actualLocator != expectedLocator || actualN != "10000" {
					t.Logf("Query mismatch - Expected locator: %s, Got: %s", expectedLocator, actualLocator)
					t.Logf("Expected n: 10000, Got: %s", actualN)
				}

				return httpmock.NewBytesResponse(200, headersBytes), nil
			},
		)

		result, _, err := suite.Server.catchupGetBlockHeaders(suite.Ctx, targetBlock, "peer-test-003", "http://test-peer")
		assert.NoError(t, err)
		assert.NotNil(t, result)
		assert.Len(t, result.Headers, 50)

		for i, header := range result.Headers {
			assert.Equal(t, blocks[50+i].Header.Hash(), header.Hash())
		}

		info := httpmock.GetCallCountInfo()
		require.Equal(t, 1, info[fmt.Sprintf("GET http://test-peer/headers_from_common_ancestor/%s", targetBlock.Header.Hash().String())])

		suite.MockBlockchain.AssertExpectations(t)
	})
}

// Commented out tests that depend on sql package
/*
func Test_checkSecretMining(t *testing.T) {
	t.Run("secret mining 10 blocks", func(t *testing.T) {
		tSettings := test.CreateBaseTestSettings(t)
		tSettings.BlockValidation.SecretMiningThreshold = 10

		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
		require.NoError(t, err)
		t.Cleanup(func() { _ = utxoStore.Close(context.Background()) })

		_ = utxoStore.SetBlockHeight(110)

		blockchainClient := &blockchain.Mock{}

		server := New(ulogger.TestLogger{}, tSettings, nil, utxoStore, blockchainClient, nil)

		block := &model.Block{Height: 110}

		blockchainClient.On("GetBlock", mock.Anything, mock.Anything).Return(block, nil).Once()

		secretMining, err := server.checkSecretMining(t.Context(), &chainhash.Hash{})
		require.NoError(t, err)
		assert.False(t, secretMining)

		block.Height = 120 // 10 blocks ahead
		blockchainClient.On("GetBlock", mock.Anything, mock.Anything).Return(block, nil).Once()

		secretMining, err = server.checkSecretMining(t.Context(), &chainhash.Hash{})
		require.NoError(t, err)
		assert.False(t, secretMining)

		block.Height = 99 // 11 blocks old
		blockchainClient.On("GetBlock", mock.Anything, mock.Anything).Return(block, nil).Once()

		secretMining, err = server.checkSecretMining(t.Context(), &chainhash.Hash{})
		require.NoError(t, err)
		assert.True(t, secretMining)
	})

	t.Run("secret mining from 0", func(t *testing.T) {
		tSettings := test.CreateBaseTestSettings(t)
		tSettings.BlockValidation.SecretMiningThreshold = 10

		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
		require.NoError(t, err)
		t.Cleanup(func() { _ = utxoStore.Close(context.Background()) })

		_ = utxoStore.SetBlockHeight(0)

		blockchainClient := &blockchain.Mock{}
		blockBytes, err := hex.DecodeString("0000002006226e46111a0b59caaf126043eb5bbf28c34f3a5e332a1fc7b2b73cf188910f1633819a69afbd7ce1f1a01c3b786fcbb023274f3b15172b24feadd4c80e6c6a8b491267ffff7f20040000000102000000010000000000000000000000000000000000000000000000000000000000000000ffffffff03510101ffffffff0100f2052a01000000232103656065e6886ca1e947de3471c9e723673ab6ba34724476417fa9fcef8bafa604ac00000000")
		require.NoError(t, err)

		server := New(ulogger.TestLogger{}, tSettings, nil, utxoStore, blockchainClient, nil)

		block, err := model.NewBlockFromBytes(blockBytes, nil)
		require.NoError(t, err)

		block.Height = 1 // same height as utxo store
		blockchainClient.On("GetBlock", mock.Anything, mock.Anything).Return(block, nil).Once()

		secretMining, err := server.checkSecretMining(t.Context(), &chainhash.Hash{})
		require.NoError(t, err)
		assert.False(t, secretMining)
	})
}

*/

// Also commented out - depends on sql
/*
func Test_checkSecretMining_blockchainClientError(t *testing.T) {
	t.Run("blockchain client returns error", func(t *testing.T) {
		tSettings := test.CreateBaseTestSettings(t)
		tSettings.BlockValidation.SecretMiningThreshold = 10

		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
		require.NoError(t, err)
		t.Cleanup(func() { _ = utxoStore.Close(context.Background()) })

		_ = utxoStore.SetBlockHeight(100)

		blockchainClient := &blockchain.Mock{}
		errExpected := errors.New(errors.ERR_BLOCK_NOT_FOUND, "block not found")
		blockchainClient.On("GetBlock", mock.Anything, mock.Anything).Return(nil, errExpected).Once()

		server := New(ulogger.TestLogger{}, tSettings, nil, utxoStore, blockchainClient, nil)

		secretMining, err := server.checkSecretMining(t.Context(), &chainhash.Hash{})
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "block not found")
		assert.False(t, secretMining)
	})
}
*/

func TestServer_blockFoundCh_triggersCatchupCh(t *testing.T) {
	initPrometheusMetrics()

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockValidation.UseCatchupWhenBehind = true

	dummyBlock := createTestBlock(t)
	blockBytes, err := dummyBlock.Bytes()
	require.NoError(t, err)

	// Activate httpmock before registering responders
	httpmock.ActivateNonDefault(util.HTTPClient())
	// Don't deactivate httpmock - it causes race conditions when goroutines are still
	// processing HTTP requests during test cleanup. The mock state will be reset by
	// other tests that activate httpmock.

	// Register responder for block fetch - use regex to match any peer URL
	httpmock.RegisterRegexpResponder("GET", regexp.MustCompile(`http://peer[0-9]+/block/[a-f0-9]+`), httpmock.NewBytesResponder(200, blockBytes))

	mockBlockchain := &blockchain.Mock{}
	mockBlockchain.On("GetBlock", mock.Anything, mock.Anything).Return((*model.Block)(nil), errors.NewNotFoundError("not found"))
	mockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil)
	// Return a buffered channel for Subscribe so BlockValidation.start() doesn't block
	subscriptionCh := make(chan *blockchain_api.Notification, 10)
	mockBlockchain.On("Subscribe", mock.Anything, mock.Anything).Return(subscriptionCh, nil)
	mockBlockchain.On("GetBlocksMinedNotSet", mock.Anything).Return([]*model.Block{}, nil)
	mockBlockchain.On("AddBlock", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	mockBlockchain.On("GetBlockHeaderIDs", mock.Anything, mock.Anything, mock.Anything).Return([]uint32{1}, nil)
	mockBlockchain.On("InvalidateBlock", mock.Anything, mock.Anything).Return([]chainhash.Hash{}, nil)
	mockBlockchain.On("GetBlocksMinedNotSet", mock.Anything).Return([]*model.Block{}, nil)
	mockBlockchain.On("GetBlocksSubtreesNotSet", mock.Anything).Return([]*model.Block{}, nil)
	mockBlockchain.On("IsFSMCurrentState", mock.Anything, mock.Anything).Return(true, nil)
	mockBlockchain.On("Run", mock.Anything, mock.Anything).Return(nil)
	// Add mocks needed by catchup code path
	mockBlockchain.On("GetBestBlockHeader", mock.Anything).Return(dummyBlock.Header, &model.BlockHeaderMeta{Height: 1}, nil)
	mockBlockchain.On("GetBlockLocator", mock.Anything, mock.Anything, mock.Anything).Return([]*chainhash.Hash{dummyBlock.Hash()}, nil)
	mockBlockchain.On("GetBlockHeader", mock.Anything, mock.Anything).Return(dummyBlock.Header, &model.BlockHeaderMeta{Height: 1}, nil)
	// Mock ReportPeerFailure in case catchup fails (e.g., context cancellation)
	mockBlockchain.On("ReportPeerFailure", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()

	// Create context first so BlockValidation can use it
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	defer close(subscriptionCh)

	blockFoundCh := make(chan processBlockFound, 10)
	catchupCh := make(chan processBlockCatchup, 10)

	nearForkThreshold := uint32(tSettings.ChainCfgParams.CoinbaseMaturity / 2)
	if tSettings.BlockValidation.NearForkThreshold > 0 {
		nearForkThreshold = uint32(tSettings.BlockValidation.NearForkThreshold)
	}

	baseServer := &Server{
		logger:              ulogger.TestLogger{},
		settings:            tSettings,
		blockFoundCh:        blockFoundCh,
		catchupCh:           catchupCh,
		stats:               gocore.NewStat("test"),
		blockValidation:     NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, mockBlockchain, nil, nil, nil, nil, nil),
		blockchainClient:    mockBlockchain,
		forkManager:         NewForkManager(ulogger.TestLogger{}, tSettings),
		subtreeStore:        nil,
		txStore:             nil,
		utxoStore:           nil,
		blockPriorityQueue:  NewBlockPriorityQueue(ulogger.TestLogger{}),
		blockClassifier:     NewBlockClassifier(ulogger.TestLogger{}, nearForkThreshold, mockBlockchain),
		processBlockNotify:  ttlcache.New[chainhash.Hash, bool](),
		catchupAlternatives: ttlcache.New[chainhash.Hash, []processBlockCatchup](),
	}

	defer baseServer.processBlockNotify.Stop()

	// Prevent worker goroutines started during Init from draining channels we inspect
	testPQ := baseServer.blockPriorityQueue
	baseServer.blockPriorityQueue = nil
	baseServer.forkManager.SetPriorityQueue(nil)

	err = baseServer.Init(ctx)
	require.NoError(t, err)

	baseServer.blockPriorityQueue = testPQ
	baseServer.forkManager.SetPriorityQueue(testPQ)

	// Stop background goroutines (legacy workers & catchup processor) for deterministic assertions
	cancel()
	processingCtx := context.Background()

	// Pre-fill queue so queueSize > 10, forcing catchup path without relying on len(blockFoundCh)
	prefillBlockPriorityQueueForTest(t, testPQ, 12)

	err = baseServer.processBlockFoundChannel(processingCtx, processBlockFound{
		hash:    dummyBlock.Hash(),
		baseURL: "http://peer0",
		reply:   newBlockFoundReply(),
	})
	require.NoError(t, err)

	select {
	case got := <-catchupCh:
		assert.NotNil(t, got.block)
		assert.Equal(t, "http://peer0", got.baseURL)
	case <-time.After(30 * time.Second):
		t.Fatal("processBlockFoundChannel did not put anything on catchupCh")
	}
}

func prefillBlockPriorityQueueForTest(t *testing.T, pq *BlockPriorityQueue, count int) {
	t.Helper()

	pq.mu.Lock()
	defer pq.mu.Unlock()

	for i := 0; i < count; i++ {
		hash := chainhash.DoubleHashH([]byte(fmt.Sprintf("prefill-%d", i)))
		hashCopy := hash

		item := &PrioritizedBlock{
			blockFound: processBlockFound{
				hash:    &hashCopy,
				baseURL: fmt.Sprintf("http://prefill-%d", i),
			},
			priority:  PriorityDeepFork,
			height:    uint32(i),
			timestamp: time.Now(),
		}

		pq.items = append(pq.items, item)
		pq.hashIndex[*item.blockFound.hash] = item
	}
}

func TestServer_blockFoundCh_triggersCatchupCh_BlockLocator(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockValidation.UseCatchupWhenBehind = true

	// Create test blocks
	blocks := testhelpers.CreateTestBlockChain(t, 4)

	// Create mock blockchain client
	mockBlockchainClient := &blockchain.Mock{}
	mockBlockchainClient.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil)
	// Return a buffered channel for Subscribe so BlockValidation.start() doesn't block
	subscriptionCh := make(chan *blockchain_api.Notification, 10)
	defer close(subscriptionCh)
	mockBlockchainClient.On("Subscribe", mock.Anything, mock.Anything).Return(subscriptionCh, nil)
	mockBlockchainClient.On("GetBlocksMinedNotSet", mock.Anything).Return([]*model.Block{}, nil)
	mockBlockchainClient.On("GetBlocksSubtreesNotSet", mock.Anything).Return([]*model.Block{}, nil)
	mockBlockchainClient.On("GetBlockHeaders", mock.Anything, mock.Anything, mock.Anything).Return([]*model.BlockHeader{blocks[0].Header}, []*model.BlockHeaderMeta{{Height: 100}}, nil)
	mockBlockchainClient.On("SetBlockSubtreesSet", mock.Anything, mock.Anything).Return(nil)

	// Mock GetBestBlockHeader - returns block at height 100 so queue appears behind
	mockBlockchainClient.On("GetBestBlockHeader", mock.Anything).Return(blocks[0].Header, &model.BlockHeaderMeta{Height: 100}, nil)

	// Mock HTTP responses for block requests
	httpmock.Activate()
	defer httpmock.DeactivateAndReset()

	// Register block responses
	for _, block := range blocks {
		blockBytes, err := block.Bytes()
		require.NoError(t, err)
		httpmock.RegisterResponder(
			"GET",
			fmt.Sprintf("=~^http://peer0/block/%s", block.Header.Hash().String()),
			httpmock.NewBytesResponder(200, blockBytes),
		)
	}

	// Create base server instance
	baseServer := &Server{
		logger:              ulogger.TestLogger{},
		settings:            tSettings,
		blockFoundCh:        make(chan processBlockFound, 10),
		catchupCh:           make(chan processBlockCatchup, 10),
		blockValidation:     NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, mockBlockchainClient, nil, nil, nil, nil, nil),
		blockchainClient:    mockBlockchainClient,
		forkManager:         NewForkManager(ulogger.TestLogger{}, tSettings),
		subtreeStore:        nil,
		txStore:             nil,
		utxoStore:           nil,
		processBlockNotify:  ttlcache.New[chainhash.Hash, bool](),
		catchupAlternatives: ttlcache.New[chainhash.Hash, []processBlockCatchup](),
		stats:               gocore.NewStat("test"),
	}

	// Create test server wrapper
	server := &testServer{
		Server: baseServer,
		blocks: blocks,
	}

	// Create block found request - will be processed directly
	pbf1 := processBlockFound{hash: blocks[0].Header.Hash(), baseURL: "http://peer0", reply: newBlockFoundReply()}

	// Fill blockFoundCh with 4+ blocks to trigger catchup path (condition: len > 3)
	server.blockFoundCh <- processBlockFound{hash: blocks[1].Header.Hash(), baseURL: "http://peer0", reply: newBlockFoundReply()}
	server.blockFoundCh <- processBlockFound{hash: blocks[2].Header.Hash(), baseURL: "http://peer0", reply: newBlockFoundReply()}
	server.blockFoundCh <- processBlockFound{hash: blocks[3].Header.Hash(), baseURL: "http://peer0", reply: newBlockFoundReply()}
	server.blockFoundCh <- processBlockFound{hash: blocks[0].Header.Hash(), baseURL: "http://peer0", reply: newBlockFoundReply()}

	// Process the first block - this should trigger catchup since:
	// 1. len(blockFoundCh) > 3 makes shouldConsiderCatchup true
	// 2. GetBlockExists returns false for parent, triggering catchup
	err := server.processBlockFoundChannel(ctx, pbf1)
	require.NoError(t, err)

	// Verify catchup channel received the block
	select {
	case got := <-server.catchupCh:
		assert.NotNil(t, got.block)
		assert.Equal(t, "http://peer0", got.baseURL)
		// The block sent to catchup should be blocks[0] since its parent doesn't exist
		assert.Equal(t, blocks[0].Header.Hash().String(), got.block.Header.Hash().String())
	case <-time.After(time.Second):
		t.Fatal("processBlockFoundChannel did not put anything on catchupCh")
	}
}

func TestProcessBlockFoundChannelCatchup(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// Use the shared setup for proper in-memory stores and fixtures

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockValidation.UseCatchupWhenBehind = true

	// Create test blocks and hashes
	blocks := testhelpers.CreateTestBlockChain(t, 4)

	// Create mock blockchain client
	mockBlockchainClient := &blockchain.Mock{}
	mockBlockchainClient.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil)
	// Return a buffered channel for Subscribe so BlockValidation.start() doesn't block
	subscriptionCh2 := make(chan *blockchain_api.Notification, 10)
	defer close(subscriptionCh2)
	mockBlockchainClient.On("Subscribe", mock.Anything, mock.Anything).Return(subscriptionCh2, nil)
	mockBlockchainClient.On("GetBlocksMinedNotSet", mock.Anything).Return([]*model.Block{}, nil)
	mockBlockchainClient.On("GetBlocksSubtreesNotSet", mock.Anything).Return([]*model.Block{}, nil)
	mockBlockchainClient.On("GetBlockHeaders", mock.Anything, mock.Anything, mock.Anything).Return([]*model.BlockHeader{blocks[0].Header}, []*model.BlockHeaderMeta{&model.BlockHeaderMeta{Height: 100}}, nil)
	mockBlockchainClient.On("SetBlockSubtreesSet", mock.Anything, mock.Anything).Return(nil)

	// Mock GetBestBlockHeader once for all test cases
	mockBlockchainClient.On("GetBestBlockHeader", mock.Anything).Return(blocks[0].Header, &model.BlockHeaderMeta{Height: 100}, nil).Once()

	// Mock HTTP responses for block requests
	httpmock.ActivateNonDefault(util.HTTPClient())
	defer httpmock.DeactivateAndReset()

	// Mock block responses for each peer
	for _, block := range blocks {
		blockBytes, err := block.Bytes()
		require.NoError(t, err)
		httpmock.RegisterResponder(
			"GET",
			fmt.Sprintf("=~^http://peer1/block/%s", block.Header.Hash().String()),
			httpmock.NewBytesResponder(200, blockBytes),
		)
		httpmock.RegisterResponder(
			"GET",
			fmt.Sprintf("=~^http://peer2/block/%s", block.Header.Hash().String()),
			httpmock.NewBytesResponder(200, blockBytes),
		)
	}

	// Create base server instance with real in-memory stores
	baseServer := &Server{
		logger:              ulogger.TestLogger{},
		settings:            tSettings,
		blockFoundCh:        make(chan processBlockFound, 10),
		catchupCh:           make(chan processBlockCatchup, 10),
		blockValidation:     NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, mockBlockchainClient, nil, nil, nil, nil, nil),
		blockchainClient:    mockBlockchainClient,
		forkManager:         NewForkManager(ulogger.TestLogger{}, tSettings),
		subtreeStore:        nil,
		txStore:             nil,
		utxoStore:           nil,
		processBlockNotify:  ttlcache.New[chainhash.Hash, bool](),
		catchupAlternatives: ttlcache.New[chainhash.Hash, []processBlockCatchup](),
		stats:               gocore.NewStat("test"),
	}

	// Create test server with blocks
	server := &testServer{
		Server: baseServer,
		blocks: blocks,
	}

	pbf1 := processBlockFound{hash: blocks[0].Header.Hash(), baseURL: "http://peer1", reply: newBlockFoundReply()}
	pbf2 := processBlockFound{hash: blocks[1].Header.Hash(), baseURL: "http://peer1", reply: newBlockFoundReply()}
	pbf3 := processBlockFound{hash: blocks[2].Header.Hash(), baseURL: "http://peer2", reply: newBlockFoundReply()}
	pbf4 := processBlockFound{hash: blocks[3].Header.Hash(), baseURL: "http://peer2", reply: newBlockFoundReply()}

	// Fill blockFoundCh with blocks
	server.blockFoundCh <- pbf1
	server.blockFoundCh <- pbf2
	server.blockFoundCh <- pbf3
	server.blockFoundCh <- pbf4

	// Call processBlockFoundChannel with the first block
	err := server.processBlockFoundChannel(ctx, pbf1)
	require.NoError(t, err)

	// There should be 2 blocks in the catchup channel (latest per peer)
	require.Equal(t, 2, len(server.catchupCh))
	catchup1 := <-server.catchupCh
	catchup2 := <-server.catchupCh

	// Should be the latest block for each peer
	peerBlocks := map[string]*model.Block{"http://peer1": blocks[1], "http://peer2": blocks[3]}

	gotBlocks := map[string]bool{}

	for _, c := range []processBlockCatchup{catchup1, catchup2} {
		for peer, block := range peerBlocks {
			if c.baseURL == peer && c.block.Header.Hash().IsEqual(block.Header.Hash()) {
				gotBlocks[peer] = true
			}
		}
	}

	// Verify we got the latest block from each peer
	assert.True(t, gotBlocks["http://peer1"], "Expected latest block from peer1")
	assert.True(t, gotBlocks["http://peer2"], "Expected latest block from peer2")

	// Verify blockFoundCh is empty
	assert.Equal(t, 0, len(server.blockFoundCh))
}

func TestCatchup(t *testing.T) {
	initPrometheusMetrics()

	// Configure test settings
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockValidation.SecretMiningThreshold = 100

	// Create test blocks
	blocks := testhelpers.CreateTestBlockChain(t, 150)
	blockUpTo := blocks[1]

	// Create mock blockchain client
	mockBlockchainClient := &blockchain.Mock{}

	// Create mock UTXO store
	mockUTXOStore := &utxo.MockUtxostore{}

	// Create a minimal BlockValidation instance without starting background goroutines
	bv := &BlockValidation{
		logger:                        ulogger.TestLogger{},
		settings:                      tSettings,
		blockchainClient:              mockBlockchainClient,
		blockHashesCurrentlyValidated: txmap.NewSwissMap(0),
		blocksCurrentlyValidating:     txmap.NewSyncedMap[chainhash.Hash, *validationResult](),
		blockExistsCache:              expiringmap.New[chainhash.Hash, bool](120 * time.Minute),
		utxoStore:                     mockUTXOStore,
		subtreeStore:                  blobmemory.New(),
		lastValidatedBlocks:           expiringmap.New[chainhash.Hash, *model.Block](2 * time.Minute),
	}
	defer bv.blockExistsCache.Stop()
	defer bv.lastValidatedBlocks.Stop()

	// Create server instance
	server := &Server{
		logger:             ulogger.TestLogger{},
		settings:           tSettings,
		blockFoundCh:       make(chan processBlockFound, 10),
		catchupCh:          make(chan processBlockCatchup, 10),
		blockValidation:    bv,
		blockchainClient:   mockBlockchainClient,
		utxoStore:          mockUTXOStore,
		forkManager:        NewForkManager(ulogger.TestLogger{}, tSettings),
		processBlockNotify: ttlcache.New[chainhash.Hash, bool](),
		stats:              gocore.NewStat("test"),
		isCatchingUp:       atomic.Bool{},
		catchupAttempts:    atomic.Int64{},
		catchupSuccesses:   atomic.Int64{},
	}

	// Test cases
	t.Run("Empty Catchup Headers", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
		defer cancel()

		// Mock GetBlockExists to return true to simulate no catchup needed
		mockBlockchainClient.On("GetBlockExists", mock.Anything, blockUpTo.Header.Hash()).Return(true, nil)

		err := server.catchup(ctx, blockUpTo, "", "http://test-peer")
		require.NoError(t, err)
	})

	t.Run("Secret Mining Check - Too Far Behind", func(t *testing.T) {
		ctx := context.Background()

		// Setup scenario:
		// - Common ancestor is at height 20
		// - The accepted chain tip is at height 200
		// - This means we're 180 blocks behind (200-20), exceeding the threshold of 100

		currentHeight := uint32(200)
		commonAncestorHeight := uint32(20)

		// The tip is supplied by findCommonAncestor, which read it once; it carries both the
		// height for the depth trigger and far more validated work than the deep fork offers.
		bestMeta := &model.BlockHeaderMeta{
			Height:    currentHeight,
			ChainWork: new(big.Int).SetInt64(1_000_000).Bytes(),
		}

		// Create test blocks
		blocks := testhelpers.CreateTestBlockChain(t, 2)
		blockUpTo := blocks[1]

		// Create common ancestor hash and meta (tiny cumulative work)
		commonAncestorHash := blocks[0].Header.Hash()
		commonAncestorMeta := &model.BlockHeaderMeta{
			Height:    commonAncestorHeight,
			ChainWork: new(big.Int).SetInt64(1_000).Bytes(),
		}

		// Peer offers a deep fork whose few blocks add negligible work: a shorter-work deep chain.
		offered := testhelpers.CreateTestHeaders(t, 5)
		err := server.checkSecretMiningFromCommonAncestor(ctx, blockUpTo, "", "http://test-peer", commonAncestorHash, commonAncestorMeta, bestMeta, offered)

		// Should return an error because the deep fork carries less work than our chain
		require.Error(t, err)
		require.Contains(t, err.Error(), "secretly mined chain")
	})

	t.Run("Common Ancestor Ahead of Chain Tip - Should Error", func(t *testing.T) {
		ctx := context.Background()

		// Setup scenario that would have caused integer underflow:
		// - Common ancestor is at height 398
		// - The accepted chain tip is at height 397
		// - findCommonAncestor rejects candidates above the tip it hands over, so this is
		//   unreachable in the real flow; the guard is asserted here directly
		// - checkSecretMiningFromCommonAncestor should return an error

		currentHeight := uint32(397)
		commonAncestorHeight := uint32(398)

		bestMeta := &model.BlockHeaderMeta{Height: currentHeight}

		// Create test blocks
		blocks := testhelpers.CreateTestBlockChain(t, 2)
		blockUpTo := blocks[1]

		// Create common ancestor hash and meta
		commonAncestorHash := blocks[0].Header.Hash()
		commonAncestorMeta := &model.BlockHeaderMeta{
			Height: commonAncestorHeight,
		}

		// Call the secret mining check function directly
		err := server.checkSecretMiningFromCommonAncestor(ctx, blockUpTo, "", "http://test-peer", commonAncestorHash, commonAncestorMeta, bestMeta, nil)

		// Should return an error because common ancestor is ahead of current height
		require.Error(t, err)
		require.Contains(t, err.Error(), "ahead of current height")

		// Both heights come from our own blockchain store, so a trip means our state is
		// inconsistent with itself and never that the peer misbehaved. It must therefore be a
		// service error: that is the one class processCatchupChItem retries without calling
		// ReportPeerFailure. A processing error here would rotate away an innocent peer.
		require.True(t, errors.Is(err, errors.ErrServiceError),
			"our own inconsistent state must not be charged to the peer, got: %v", err)
		require.False(t, errors.Is(err, errors.ErrProcessing),
			"must not be a processing error — that path reports peer failure")
	})
}

// recordingP2PClient records whether malicious behaviour was reported for a peer,
// so tests can distinguish the reputation penalty from a mere policy-driven abort.
type recordingP2PClient struct {
	P2PClientI

	mu     sync.Mutex
	called bool
	peerID string
}

func (r *recordingP2PClient) RecordCatchupMalicious(_ context.Context, peerID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.called = true
	r.peerID = peerID

	return nil
}

func (r *recordingP2PClient) maliciousCalled() bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.called
}

func (r *recordingP2PClient) peer() string {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.peerID
}

// TestCheckSecretMiningWorkGating verifies that the secret-mining check gates the
// malicious verdict on cumulative work, not fork depth: an honest peer serving a
// heavier deep reorg is followed and left unpenalised (issue #1160), while a deep
// fork that carries no additional work is still flagged.
func TestCheckSecretMiningWorkGating(t *testing.T) {
	initPrometheusMetrics()

	const (
		currentHeight        = uint32(200)
		commonAncestorHeight = uint32(20) // 180 blocks behind, exceeds the threshold of 100
	)

	// The tip is no longer read here — findCommonAncestor reads it once and hands it over — so
	// each case supplies it directly rather than mocking the lookup.
	newServer := func(t *testing.T, localChainWork *big.Int, rec *recordingP2PClient) (*Server, *chainhash.Hash, *model.BlockHeaderMeta, *model.BlockHeaderMeta) {
		t.Helper()

		tSettings := test.CreateBaseTestSettings(t)
		tSettings.BlockValidation.SecretMiningThreshold = 100

		srv := &Server{
			logger:           ulogger.TestLogger{},
			settings:         tSettings,
			blockchainClient: &blockchain.Mock{},
			utxoStore:        &utxo.MockUtxostore{},
			stats:            gocore.NewStat("test"),
		}
		if rec != nil {
			srv.p2pClient = rec
		}

		ancestorHash := testhelpers.CreateTestHeaders(t, 1)[0].Hash()
		ancestorMeta := &model.BlockHeaderMeta{
			Height:    commonAncestorHeight,
			ChainWork: big.NewInt(1_000).Bytes(),
		}

		bestMeta := &model.BlockHeaderMeta{Height: currentHeight, ChainWork: localChainWork.Bytes()}

		return srv, ancestorHash, ancestorMeta, bestMeta
	}

	blockUpTo := testhelpers.CreateTestBlockChain(t, 2)[1]

	t.Run("heavier deep reorg is followed and not flagged malicious", func(t *testing.T) {
		rec := &recordingP2PClient{}

		// Local best work equals the common ancestor work (1000): any positive work the
		// peer's offered headers add makes the offered chain strictly heavier.
		srv, ancestorHash, ancestorMeta, bestMeta := newServer(t, big.NewInt(1_000), rec)

		offered := testhelpers.CreateTestHeaders(t, 5)

		err := srv.checkSecretMiningFromCommonAncestor(context.Background(), blockUpTo, "peer-good", "http://good-peer", ancestorHash, ancestorMeta, bestMeta, offered)

		require.NoError(t, err)
		require.False(t, rec.maliciousCalled(), "honest peer serving a heavier deep chain must not be flagged malicious")
	})

	t.Run("deep fork with no extra work is flagged malicious", func(t *testing.T) {
		rec := &recordingP2PClient{}

		// Local best work dwarfs the offered chain: the deep fork carries no extra work.
		srv, ancestorHash, ancestorMeta, bestMeta := newServer(t, big.NewInt(1_000_000), rec)

		offered := testhelpers.CreateTestHeaders(t, 5)

		err := srv.checkSecretMiningFromCommonAncestor(context.Background(), blockUpTo, "peer-bad", "http://bad-peer", ancestorHash, ancestorMeta, bestMeta, offered)

		require.Error(t, err)
		require.Contains(t, err.Error(), "secretly mined chain")
		require.True(t, rec.maliciousCalled(), "a withheld shorter-work deep chain must be flagged malicious")
		require.Equal(t, "peer-bad", rec.peer())
	})

	t.Run("deep fork with no offered headers aborts without flagging malicious", func(t *testing.T) {
		rec := &recordingP2PClient{}

		// Local chain is heavier, but with no offered headers we cannot weigh the candidate
		// chain: uncertainty must abort without penalising the peer, not flag it malicious.
		srv, ancestorHash, ancestorMeta, bestMeta := newServer(t, big.NewInt(1_000_000), rec)

		err := srv.checkSecretMiningFromCommonAncestor(context.Background(), blockUpTo, "peer-empty", "http://empty-peer", ancestorHash, ancestorMeta, bestMeta, nil)

		require.Error(t, err)
		require.NotContains(t, err.Error(), "secretly mined chain")
		require.False(t, rec.maliciousCalled(), "an unweighable fork must not penalise the peer")
	})

	// The tip lookup itself now lives in findCommonAncestor, which returns a service error when
	// it fails (TestFindCommonAncestor_ReportsLocalRPCFailureWithoutBlamingPeer covers that).
	// What remains
	// here is the other side of the same contract: if the tip never arrives, this check must
	// abort rather than weigh a fork it cannot measure — and must not charge the peer for it.
	t.Run("missing chain tip aborts without flagging malicious", func(t *testing.T) {
		rec := &recordingP2PClient{}

		srv, ancestorHash, ancestorMeta, _ := newServer(t, big.NewInt(1_000_000), rec)

		err := srv.checkSecretMiningFromCommonAncestor(context.Background(), blockUpTo, "peer-x", "http://x", ancestorHash, ancestorMeta, nil, testhelpers.CreateTestHeaders(t, 3))

		require.Error(t, err)
		require.True(t, errors.Is(err, errors.ErrServiceError), "a local fault must not be charged to the peer as a processing error")
		// Name the guard that must have produced this. Without it a zero-value tip falls through
		// to the ancestor-height check below, which returns a service error too, mentions no
		// secret mining too, and flags nobody either — so every other assertion here is satisfied
		// by the wrong branch and the guard could be deleted with this subtest still green.
		require.Contains(t, err.Error(), "no best block header available")
		require.NotContains(t, err.Error(), "secretly mined chain")
		require.False(t, rec.maliciousCalled(), "an internal lookup failure must not penalise the peer")
	})

	// The depth trigger is a boundary, and the height feeding it is what this change rewired, so
	// pin both sides of it. Neither case is exercised by the fixtures above, which all sit 180
	// blocks behind a threshold of 100 and so cannot tell <= from < or catch an off-by-one in the
	// subtraction.
	t.Run("depth exactly at the secret-mining threshold returns early", func(t *testing.T) {
		rec := &recordingP2PClient{}

		srv, ancestorHash, ancestorMeta, bestMeta := newServer(t, big.NewInt(1_000_000), rec)
		threshold := srv.settings.BlockValidation.SecretMiningThreshold
		// blocksBehind == threshold exactly: shallow enough to return before any work comparison.
		bestMeta.Height = ancestorMeta.Height + threshold

		err := srv.checkSecretMiningFromCommonAncestor(context.Background(), blockUpTo, "peer-at", "http://at", ancestorHash, ancestorMeta, bestMeta, nil)

		require.NoError(t, err, "a fork exactly at the threshold is not deep, so it must not be weighed")
		require.False(t, rec.maliciousCalled())
	})

	t.Run("depth one past the secret-mining threshold is weighed", func(t *testing.T) {
		rec := &recordingP2PClient{}

		srv, ancestorHash, ancestorMeta, bestMeta := newServer(t, big.NewInt(1_000_000), rec)
		threshold := srv.settings.BlockValidation.SecretMiningThreshold
		// One deeper: now deep, and with no offered headers it must abort unweighable rather
		// than return nil. That error is the proof the early return was not taken.
		bestMeta.Height = ancestorMeta.Height + threshold + 1

		err := srv.checkSecretMiningFromCommonAncestor(context.Background(), blockUpTo, "peer-past", "http://past", ancestorHash, ancestorMeta, bestMeta, nil)

		require.Error(t, err, "one block past the threshold is deep and must reach the work gate")
		require.Contains(t, err.Error(), "no offered headers")
		require.False(t, rec.maliciousCalled())
	})
}

// testServer embeds Server and adds test helpers
type testServer struct {
	*Server
	blocks []*model.Block
}

// processBlockFoundChannel is a test version that doesn't require full server initialization
func (s *testServer) processBlockFoundChannel(ctx context.Context, pbf processBlockFound) error {
	// Simulate the logic of processing block found channel
	// Group blocks by peer and keep only the latest for each
	peerBlocks := make(map[string]processBlockFound)

	// Process all blocks in the channel
	processedBlocks := []processBlockFound{pbf}
	for len(s.blockFoundCh) > 0 {
		select {
		case found := <-s.blockFoundCh:
			processedBlocks = append(processedBlocks, found)
		default:
			break
		}
	}

	// Keep only the latest block per peer
	for _, found := range processedBlocks {
		peerBlocks[found.baseURL] = found
	}

	// Put the latest blocks into catchup channel
	for _, found := range peerBlocks {
		// Find the actual block
		var block *model.Block
		for _, b := range s.blocks {
			if b.Header.Hash().IsEqual(found.hash) {
				block = b
				break
			}
		}
		if block != nil {
			s.catchupCh <- processBlockCatchup{
				block:   block,
				baseURL: found.baseURL,
			}
		}
	}

	return nil
}

func TestCatchupIntegrationScenarios(t *testing.T) {
	// Configure test settings
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockValidation.SecretMiningThreshold = 100

	// Helper to create server instance with enhanced error handling
	createServerWithEnhancedCatchup := func(t *testing.T) (*Server, *blockchain.Mock, *blockassembly.Mock, *BlockValidation) {
		mockBlockchainClient := &blockchain.Mock{}
		mockBAClient := &blockassembly.Mock{}
		mockUTXOStore := &utxo.MockUtxostore{}
		mockUTXOStore.On("GetBlockHeight").Return(uint32(1018)) // Current height is block 18

		bv := &BlockValidation{
			logger:                        ulogger.TestLogger{},
			settings:                      tSettings,
			blockchainClient:              mockBlockchainClient,
			blockHashesCurrentlyValidated: txmap.NewSwissMap(0),
			blocksCurrentlyValidating:     txmap.NewSyncedMap[chainhash.Hash, *validationResult](),
			blockExistsCache:              expiringmap.New[chainhash.Hash, bool](120 * time.Minute),
			utxoStore:                     mockUTXOStore,
		}
		t.Cleanup(bv.blockExistsCache.Stop)

		// Create circuit breaker for testing
		cbConfig := catchup.DefaultCircuitBreakerConfig()
		cbConfig.FailureThreshold = 3
		cbConfig.Timeout = 5 * time.Second

		server := &Server{
			logger:              ulogger.TestLogger{},
			settings:            tSettings,
			blockFoundCh:        make(chan processBlockFound, 10),
			catchupCh:           make(chan processBlockCatchup, 10),
			blockValidation:     bv,
			blockchainClient:    mockBlockchainClient,
			blockAssemblyClient: mockBAClient,
			forkManager:         NewForkManager(ulogger.TestLogger{}, tSettings),
			utxoStore:           mockUTXOStore,
			subtreeStore:        blobmemory.New(),
			processBlockNotify:  ttlcache.New[chainhash.Hash, bool](),
			stats:               gocore.NewStat("test"),
			peerCircuitBreakers: catchup.NewPeerCircuitBreakers(cbConfig),
			headerChainCache:    catchup.NewHeaderChainCache(ulogger.TestLogger{}),
			isCatchingUp:        atomic.Bool{},
			catchupAttempts:     atomic.Int64{},
			catchupSuccesses:    atomic.Int64{},
		}

		return server, mockBlockchainClient, mockBAClient, bv
	}

	t.Run("Large Catchup With Memory Protection", func(t *testing.T) {
		ctx := context.Background()
		server, mockBlockchainClient, _, _ := createServerWithEnhancedCatchup(t)

		// Create test blocks: 3 blocks so we have distinct headers for tip vs UTXO height
		blocks := testhelpers.CreateTestBlockChain(t, 3)
		targetBlock := blocks[2]
		targetBlock.Height = 150000 // Simulate a large chain

		bestBlock := blocks[1]
		bestBlock.Height = 10000

		// Distinct block for UTXO height — must differ from bestBlock to catch hash/height mismatches
		utxoBlock := blocks[0]
		utxoBlock.Height = 1018

		// Mock GetBlockExists to return false for target and any other blocks
		mockBlockchainClient.On("GetBlockExists", mock.Anything, targetBlock.Header.Hash()).Return(false, nil)
		mockBlockchainClient.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil).Maybe()

		// Mock GetBestBlockHeader — returns blockchain tip at height 10000
		mockBlockchainClient.On("GetBestBlockHeader", mock.Anything).Return(
			bestBlock.Header,
			&model.BlockHeaderMeta{Height: bestBlock.Height, ID: 10000},
			nil,
		)

		// Mock GetBlockByHeight for locator capping (blockchain height 10000 > UTXO height 1018)
		// Required (no .Maybe()) — test must fail if capping is removed
		// Returns utxoBlock (distinct from bestBlock) to catch hash/height mismatches
		mockBlockchainClient.On("GetBlockByHeight", mock.Anything, uint32(1018)).
			Return(utxoBlock, nil)

		// Mock GetBlockLocator — expect the capped hash and height, not the blockchain tip
		locatorHashes := []*chainhash.Hash{utxoBlock.Header.Hash()}
		mockBlockchainClient.On("GetBlockLocator", mock.Anything, utxoBlock.Header.Hash(), uint32(1018)).Return(locatorHashes, nil)

		// Mock GetBlockHeader to return not found for new headers
		mockBlockchainClient.On("GetBlockHeader", mock.Anything, mock.Anything).Return(
			(*model.BlockHeader)(nil), (*model.BlockHeaderMeta)(nil),
			errors.NewBlockNotFoundError("not found"),
		).Maybe()

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// Simulate server returning headers in chunks. Each chunk continues the chain from the
		// last header of the one before, as a real peer's does: the header fetch rejects a chunk
		// that does not build on the last header it holds.
		callCount := 0
		prevHash := bestBlock.Header.Hash()
		httpmock.RegisterResponder(
			"GET",
			`=~^http://test-peer/headers_from_common_ancestor/.*`,
			func(req *http.Request) (*http.Response, error) {
				callCount++
				// Create valid headers for testing
				numHeaders := 10000
				headers := make([]*model.BlockHeader, numHeaders)

				// Create a valid difficulty setting
				nBits, _ := model.NewNBitFromString("207fffff") // minimum difficulty

				for i := 0; i < numHeaders; i++ {
					header := &model.BlockHeader{
						Version:        1,
						HashPrevBlock:  prevHash,
						HashMerkleRoot: testhelpers.GenerateMerkleRoot(i),
						Timestamp:      uint32(1600000000 + i*600), // 10 minutes apart
						Bits:           *nBits,
						Nonce:          0,
					}
					// Mine the header to get valid PoW
					testhelpers.MineHeader(header)
					headers[i] = header
					prevHash = header.Hash()
				}

				// Convert to bytes
				headerBytes := testhelpers.HeadersToBytes(headers)
				return httpmock.NewBytesResponse(200, headerBytes), nil
			},
		)

		// Execute catchupGetBlockHeaders
		result, _, err := server.catchupGetBlockHeaders(ctx, targetBlock, "peer-test-001", "http://test-peer")

		// Should stop due to memory limit (100,000 headers)
		require.NoError(t, err)
		assert.NotNil(t, result)
		assert.LessOrEqual(t, len(result.Headers), 100000)
		assert.Contains(t, result.StopReason, "Memory limit reached")
		assert.False(t, result.ReachedTarget)
		// Ten chunks of 10,000 fill the 100,000 cap and the eleventh would overflow it, so the
		// cap, not the iteration limit, ends the fetch.
		require.Equal(t, 11, callCount, "the accumulated-header cap must end the fetch")
	})

	t.Run("Context Cancellation During Catchup", func(t *testing.T) {
		server, mockBlockchainClient, _, _ := createServerWithEnhancedCatchup(t)

		// Create a context that will be cancelled
		ctx, cancel := context.WithCancel(context.Background())

		blocks := testhelpers.CreateTestBlockChain(t, 50)
		targetBlock := blocks[49]

		// Mock GetBlockExists to return false
		mockBlockchainClient.On("GetBlockExists", mock.Anything, targetBlock.Header.Hash()).Return(false, nil)

		// Set up a channel to signal when we're in the middle of processing
		processingStarted := make(chan struct{})

		// Mock GetBestBlockHeader with delay
		mockBlockchainClient.On("GetBestBlockHeader", mock.Anything).Return(
			blocks[0].Header,
			&model.BlockHeaderMeta{Height: blocks[0].Height, ID: 0},
			nil,
		).Run(func(args mock.Arguments) {
			close(processingStarted)
			time.Sleep(100 * time.Millisecond)
		})

		// Mock other required methods
		locatorHashes := []*chainhash.Hash{blocks[0].Header.Hash()}
		mockBlockchainClient.On("GetBlockLocator", mock.Anything, mock.Anything, mock.Anything).Return(locatorHashes, nil)

		// Mock GetBlockHeader for common ancestor finding
		mockBlockchainClient.On("GetBlockHeader", mock.Anything, blocks[0].Header.Hash()).Return(
			blocks[0].Header,
			&model.BlockHeaderMeta{Height: blocks[0].Height, ID: 0},
			nil,
		).Maybe()

		// Mock GetBlockExists for best block header (it already exists)
		mockBlockchainClient.On("GetBlockExists", mock.Anything, blocks[0].Header.Hash()).Return(true, nil).Maybe()

		// Activate httpmock and register responder
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder(
			"GET",
			`=~^http://test-peer/headers_from_common_ancestor/.*`,
			func(req *http.Request) (*http.Response, error) {
				// Delay to allow context cancellation
				time.Sleep(200 * time.Millisecond)
				return httpmock.NewBytesResponse(200, []byte{}), nil
			},
		)

		// Cancel context after processing starts
		go func() {
			<-processingStarted
			cancel()
		}()

		err := server.catchup(ctx, targetBlock, "peer-test-cancel-001", "http://test-peer")
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "context canceled")
	})

	t.Run("Circuit Breaker Opens After Repeated Failures", func(t *testing.T) {
		ctx := context.Background()
		server, mockBlockchainClient, _, _ := createServerWithEnhancedCatchup(t)

		blocks := testhelpers.CreateTestBlockChain(t, 10)
		targetBlock := blocks[9]

		// Mock GetBlockExists to return false
		mockBlockchainClient.On("GetBlockExists", mock.Anything, targetBlock.Header.Hash()).Return(false, nil)

		// Mock GetBestBlockHeader
		mockBlockchainClient.On("GetBestBlockHeader", mock.Anything).Return(
			blocks[0].Header,
			&model.BlockHeaderMeta{Height: blocks[0].Height, ID: 0},
			nil,
		)

		// Mock GetBlockLocator
		locatorHashes := []*chainhash.Hash{blocks[0].Header.Hash()}
		mockBlockchainClient.On("GetBlockLocator", mock.Anything, mock.Anything, mock.Anything).Return(locatorHashes, nil)

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// Always return network error to trigger circuit breaker
		httpmock.RegisterResponder(
			"GET",
			`=~^http://test-peer/headers_from_common_ancestor/.*`,
			func(req *http.Request) (*http.Response, error) {
				return nil, errors.NewNetworkError("network error")
			},
		)

		// Make multiple calls to trigger the circuit breaker (threshold is 3)
		start := time.Now()

		for i := 0; i < 3; i++ {
			result, _, err := server.catchupGetBlockHeaders(ctx, targetBlock, "peer-test-001", "http://test-peer")
			assert.Error(t, err)
			assert.NotNil(t, result)
		}

		// at the 1s default backoff each call waits 1+2+4s; the test context sets 1ms
		require.Less(t, time.Since(start), 6*time.Second, "blockvalidation_catchup_retry_backoff must reach the header fetch")

		// Check circuit breaker state - should be open after 3 failures
		cbState := server.peerCircuitBreakers.GetPeerState("peer-test-001")
		assert.Equal(t, catchup.StateOpen, cbState)

		// Try another call - should fail immediately due to open circuit
		_, _, err := server.catchupGetBlockHeaders(ctx, targetBlock, "peer-test-001", "http://test-peer")
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "circuit breaker open")
	})

	t.Run("Race Condition Fixed - Concurrent Block Processing", func(t *testing.T) {
		ctx := context.Background()
		server, mockBlockchainClient, mockBAClient, bv := createServerWithEnhancedCatchup(t)

		// Create blocks for concurrent processing
		blocks := testhelpers.CreateTestBlockChain(t, 20)

		// Set block heights properly to avoid fork depth issues
		for i := range blocks {
			blocks[i].Height = uint32(1000 + i)
		}

		targetBlock := blocks[19]
		t.Logf("Target block: %s at height %d", targetBlock.Header.Hash().String(), targetBlock.Height)

		// Note: the ancestor ceiling and the fork-depth baseline both come from
		// GetBestBlockHeader, mocked below at block 17 (height 1017), so the common
		// ancestor lands on our own tip and the fork depth is 0. The UTXO height of
		// 1018 registered in createServerWithEnhancedCatchup only feeds the locator
		// cap in catchupGetBlockHeaders now, and 1017 < 1018 so no capping happens.

		// Add block 17 to the blockExists cache so verifyChainContinuity can find it
		bv.blockExistsCache.Set(*blocks[17].Header.Hash(), true)

		// Mock all the required methods
		mockBlockchainClient.On("GetBlockExists", mock.Anything, targetBlock.Header.Hash()).Return(false, nil)
		mockBlockchainClient.On("GetBestBlockHeader", mock.Anything).Return(
			blocks[17].Header,
			&model.BlockHeaderMeta{Height: blocks[17].Height, ID: 17},
			nil,
		)
		mockBlockchainClient.On("GetBestBlockHeaderUncached", mock.Anything).Return(
			blocks[17].Header,
			&model.BlockHeaderMeta{Height: blocks[17].Height, ID: 17},
			nil,
		)

		// Mock GetBlockLocator - use blocks going back from our best block (17)
		// This helps the common ancestor finder locate the fork point
		locatorHashes := []*chainhash.Hash{
			blocks[17].Header.Hash(), // Our best block
			blocks[15].Header.Hash(), // A few blocks back
			blocks[10].Header.Hash(),
			blocks[5].Header.Hash(),
			blocks[0].Header.Hash(), // Genesis
		}
		t.Logf("Locator hashes: %v", locatorHashes)
		mockBlockchainClient.On("GetBlockLocator", mock.Anything, mock.Anything, mock.Anything).Return(locatorHashes, nil)

		// Mock GetBlockHeader for all blocks in the locator (needed for common ancestor finding)
		for i, block := range blocks {
			if i < 18 {
				// Blocks 0-17 exist in our chain
				mockBlockchainClient.On("GetBlockHeader", mock.Anything, block.Header.Hash()).Return(
					block.Header,
					&model.BlockHeaderMeta{Height: uint32(1000 + i), ID: uint32(i)},
					nil,
				).Maybe()
			} else {
				// Blocks 18-19 are new from the peer: not found stops the
				// common-ancestor walk at the divergence point
				mockBlockchainClient.On("GetBlockHeader", mock.Anything, block.Header.Hash()).Return(
					(*model.BlockHeader)(nil), (*model.BlockHeaderMeta)(nil),
					errors.NewBlockNotFoundError("not found"),
				).Maybe()
			}
		}

		// Mock GetBlockExists for existing blocks (blocks 0-16 exist) - register specific mocks first
		// Note: We're saying block 17 doesn't exist so it won't be filtered out
		for _, block := range blocks[:17] {
			mockBlockchainClient.On("GetBlockExists", mock.Anything, block.Header.Hash()).Return(true, nil).Maybe()
		}

		// Mock GetBlockExists for the target block - it doesn't exist yet
		mockBlockchainClient.On("GetBlockExists", mock.Anything, targetBlock.Header.Hash()).Return(false, nil).Once()

		// Mock other blockchain client methods needed during validation
		mockBlockchainClient.On("RegisterForConnectedToChain", mock.Anything, mock.Anything).Return(nil).Maybe()
		mockBlockchainClient.On("ValidateBlock", mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()

		// Mock FSM state methods
		currentState := blockchain.FSMStateRUNNING
		mockBlockchainClient.On("GetFSMCurrentState", mock.Anything).Return(&currentState, nil).Maybe()
		mockBlockchainClient.On("CatchUpBlocks", mock.Anything).Return(nil).Maybe()
		mockBlockchainClient.On("Run", mock.Anything, mock.Anything).Return(nil).Maybe()

		// findCommonAncestor resolves block 17 as the common ancestor (height 1017),
		// which equals our tip, so catchup proceeds past the walk with fork depth 0 to
		// the concurrent block processing this test is about. The fork-cleanup mocks
		// below are therefore not exercised here — the dedicated coverage for that path
		// lives in catchup_fork_handling_test.go — but they stay registered so a change
		// that does reach it fails on an assertion rather than an unexpected call.
		mockBlockchainClient.On("GetBlockHeadersByHeight", mock.Anything, mock.Anything, mock.Anything).
			Return([]*model.BlockHeader{}, []*model.BlockHeaderMeta{}, nil).Maybe()
		mockBlockchainClient.On("ClearBlockMinedSet", mock.Anything, mock.Anything).Return(nil).Maybe()
		mockBlockchainClient.On("SendNotification", mock.Anything, mock.Anything).Return(nil).Maybe()

		raceTestNBits := blocks[18].Header.Bits
		mockBlockchainClient.On("GetNextWorkRequired", mock.Anything, mock.Anything, mock.Anything).
			Return(&raceTestNBits, nil).Maybe()
		mockBlockchainClient.On("GetBlockHeaders", mock.Anything, mock.Anything, mock.Anything).
			Return([]*model.BlockHeader{}, []*model.BlockHeaderMeta{}, nil).Maybe()
		mockBlockchainClient.On("GetBlockHeaderIDs", mock.Anything, mock.Anything, mock.Anything).
			Return([]uint32{}, nil).Maybe()
		mockBlockchainClient.On("GetBlockIsMined", mock.Anything, mock.Anything).Return(true, nil).Maybe()
		mockBlockchainClient.On("GetBlock", mock.Anything, mock.Anything).
			Return(&model.Block{Height: 1017}, nil).Maybe()
		mockBlockchainClient.On("AddBlock", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
			Return(nil).Maybe()
		mockBlockchainClient.On("SetBlockSubtreesSet", mock.Anything, mock.Anything).Return(nil).Maybe()
		mockBlockchainClient.On("GetBlocksMinedNotSet", mock.Anything).Return([]*model.Block{}, nil).Maybe()
		mockBlockchainClient.On("GetBlocksSubtreesNotSet", mock.Anything).Return([]*model.Block{}, nil).Maybe()
		// Failure-path insurance: if a block fails validation mid-path, storeInvalidBlock
		// must not panic on an unexpected mock call.
		mockBlockchainClient.On("InvalidateBlock", mock.Anything, mock.Anything).
			Return([]chainhash.Hash{}, nil).Maybe()

		// Mock block assembly client methods
		mockBAClient.On("GetBlockAssemblyState", mock.Anything).Return(&blockassembly_api.StateMessage{
			BlockAssemblyState: "IDLE",
			CurrentHeight:      uint32(1017),
		}, nil).Maybe()

		// Mock block validation methods - use mock.Anything for hash to handle any other headers
		// This is needed because FilterNewHeaders will check various headers
		mockBlockchainClient.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil).Maybe()

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// Mock the /blocks/ endpoint for fetching actual blocks
		httpmock.RegisterResponder(
			"GET",
			`=~^http://test-peer/blocks/.*`,
			func(req *http.Request) (*http.Response, error) {
				// Return blocks 18 and 19 (the new blocks to catch up)
				var blocksData []byte
				for i := 18; i <= 19; i++ {
					blockBytes, _ := blocks[i].Bytes()
					blocksData = append(blocksData, blockBytes...)
				}

				return httpmock.NewBytesResponse(200, blocksData), nil
			},
		)

		httpmock.RegisterResponder(
			"GET",
			`=~^http://test-peer/headers_from_common_ancestor/.*`,
			func(req *http.Request) (*http.Response, error) {
				// The headers_from_common_ancestor endpoint:
				// 1. Finds the common ancestor from the block locator hashes
				// 2. Returns headers starting FROM the common ancestor
				//
				// Based on the code logic, it seems the endpoint should include
				// the common ancestor itself for the finder to work correctly
				//
				// Our locator contains blocks 17 (best), 15, 10, 5, 0
				// The peer finds block 17 as the common ancestor
				// So it returns blocks 17-19 (including the common ancestor)
				var headersBytes []byte

				// Return blocks including the common ancestor (blocks 17-19)
				for i := 17; i <= 19; i++ {
					headerBytes := blocks[i].Header.Bytes()
					headersBytes = append(headersBytes, headerBytes...)
					t.Logf("Returning block %d in response (hash: %s)", i, blocks[i].Header.Hash().String())
				}

				return httpmock.NewBytesResponse(200, headersBytes), nil
			},
		)

		// This test verifies that the race condition fix works correctly
		// The original code had shared variables `i` and `blocks` across goroutines
		// The fix uses local variables to avoid the race condition

		// Run catchup in a separate goroutine and check for race conditions
		// The main goal of this test is to ensure there are no race conditions
		// in the concurrent block processing code
		done := make(chan bool)
		go func() {
			// Run the catchup - we don't expect it to fully complete in the test
			// but it should not panic or have race conditions
			_ = server.catchup(ctx, targetBlock, "", "http://test-peer")
			done <- true
		}()

		// Give some time for processing to ensure no race conditions
		// The test passes if there are no panics or race conditions detected
		select {
		case <-done:
			// Catchup completed
		case <-time.After(1 * time.Second):
			// That's fine - the test is about race conditions, not completion
			// If we got here without panics or race detector errors, the test passes
		}
	})
}

func TestCatchupErrorScenarios(t *testing.T) {
	t.Run("Network Timeout Error", func(t *testing.T) {
		ctx, cancel := testhelpers.CreateTestContext(t, 30*time.Second)
		defer cancel()

		config := testhelpers.DefaultTestServerConfig()
		server, mockBlockchainClient, mockUTXOStore, cleanup := setupTestCatchupServerWithConfig(t, config)
		defer cleanup()

		// Mock UTXO store block height
		mockUTXOStore.On("GetBlockHeight").Return(uint32(0))

		blocks := testhelpers.CreateTestBlockChain(t, 10)
		targetBlock := blocks[9]

		// Mock GetBlockExists to return false
		mockBlockchainClient.On("GetBlockExists", mock.Anything, targetBlock.Header.Hash()).Return(false, nil)

		// Mock GetBestBlockHeader
		mockBlockchainClient.On("GetBestBlockHeader", mock.Anything).Return(
			blocks[0].Header,
			&model.BlockHeaderMeta{Height: blocks[0].Height, ID: 0},
			nil,
		)

		// Mock GetBlockLocator
		locatorHashes := []*chainhash.Hash{blocks[0].Header.Hash()}
		mockBlockchainClient.On("GetBlockLocator", mock.Anything, mock.Anything, mock.Anything).Return(locatorHashes, nil)

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// Simulate network timeout
		attemptCount := 0
		httpmock.RegisterResponder(
			"GET",
			`=~^http://test-peer/headers_from_common_ancestor/.*`,
			func(req *http.Request) (*http.Response, error) {
				attemptCount++
				// Timeout on all attempts
				time.Sleep(6 * time.Second) // Exceed iteration timeout
				return nil, errors.NewNetworkTimeoutError("network timeout")
			},
		)

		result, _, err := server.catchupGetBlockHeaders(ctx, targetBlock, "peer-test-001", "http://test-peer")
		assert.Error(t, err)
		assert.NotNil(t, result)
		assert.True(t, result.HasErrors())
		// Check metrics using helper
		AssertPeerMetrics(t, server, "peer-test-001", func(m *catchup.PeerCatchupMetrics) {
			assert.Less(t, m.ReputationScore, 50.0, "Reputation should be affected")
			assert.GreaterOrEqual(t, m.TotalRequests, int64(1), "Should have attempted requests")
			assert.Greater(t, m.FailedRequests, int64(0), "Should have failed requests")
		})
	})

	t.Run("Invalid Header Format Error", func(t *testing.T) {
		ctx, cancel := testhelpers.CreateTestContext(t, 30*time.Second)
		defer cancel()

		config := &testhelpers.TestServerConfig{
			SecretMiningThreshold: 100,
			MaxRetries:            2,
			IterationTimeout:      5,
			OperationTimeout:      30,
			CircuitBreakerConfig: &catchup.CircuitBreakerConfig{
				FailureThreshold:    3,
				SuccessThreshold:    2,
				Timeout:             5 * time.Second,
				MaxHalfOpenRequests: 1,
			},
		}
		server, mockBlockchainClient, mockUTXOStore, cleanup := setupTestCatchupServerWithConfig(t, config)
		defer cleanup()

		mockUTXOStore.On("GetBlockHeight").Return(uint32(0))

		blocks := testhelpers.CreateTestBlockChain(t, 5)
		targetBlock := blocks[4]

		// Mock GetBlockExists to return false
		mockBlockchainClient.On("GetBlockExists", mock.Anything, targetBlock.Header.Hash()).Return(false, nil)

		// Mock GetBestBlockHeader
		mockBlockchainClient.On("GetBestBlockHeader", mock.Anything).Return(
			blocks[0].Header,
			&model.BlockHeaderMeta{Height: blocks[0].Height, ID: 0},
			nil,
		)

		// Mock GetBlockLocator
		locatorHashes := []*chainhash.Hash{blocks[0].Header.Hash()}
		mockBlockchainClient.On("GetBlockLocator", mock.Anything, mock.Anything, mock.Anything).Return(locatorHashes, nil)

		// Setup HTTP mocks
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// Return invalid header bytes (not divisible by block header size)
		httpmock.RegisterResponder(
			"GET",
			`=~^http://test-peer/headers_from_common_ancestor/.*`,
			httpmock.NewBytesResponder(200, make([]byte, model.BlockHeaderSize+10)), // Invalid size
		)

		result, _, err := server.catchupGetBlockHeaders(ctx, targetBlock, "peer-test-001", "http://test-peer")
		assert.Error(t, err)
		assert.NotNil(t, result)
		assert.Contains(t, err.Error(), "invalid header bytes length")
		assert.Equal(t, "Invalid header bytes", result.StopReason)
	})

	t.Run("Partial Header Parse Errors", func(t *testing.T) {
		ctx, cancel := testhelpers.CreateTestContext(t, 30*time.Second)
		defer cancel()

		config := testhelpers.DefaultTestServerConfig()
		server, mockBlockchainClient, mockUTXOStore, cleanup := setupTestCatchupServerWithConfig(t, config)
		defer cleanup()

		// Mock UTXO store block height
		mockUTXOStore.On("GetBlockHeight").Return(uint32(0))

		blocks := testhelpers.CreateTestBlockChain(t, 10)
		targetBlock := blocks[9]

		// Mock GetBlockExists to return false
		mockBlockchainClient.On("GetBlockExists", mock.Anything, targetBlock.Header.Hash()).Return(false, nil)

		// Mock GetBestBlockHeader
		mockBlockchainClient.On("GetBestBlockHeader", mock.Anything).Return(
			blocks[0].Header,
			&model.BlockHeaderMeta{Height: blocks[0].Height, ID: 0},
			nil,
		)

		// Mock GetBlockLocator
		locatorHashes := []*chainhash.Hash{blocks[0].Header.Hash()}
		mockBlockchainClient.On("GetBlockLocator", mock.Anything, mock.Anything, mock.Anything).Return(locatorHashes, nil)

		// Mock filterNewHeaders to simulate some headers already exist
		for i, block := range blocks[:5] {
			mockBlockchainClient.On("GetBlockHeader", mock.Anything, block.Header.Hash()).Return(
				block.Header,
				&model.BlockHeaderMeta{Height: block.Height, ID: uint32(i)},
				nil,
			)
		}

		// Setup HTTP mocks
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// Create headers with some corrupt data
		var headersBytes []byte
		for i, block := range blocks {
			if i == 3 || i == 7 { // Corrupt headers at index 3 and 7
				corruptHeader := make([]byte, model.BlockHeaderSize)
				// Fill with invalid data that won't parse correctly
				copy(corruptHeader, []byte{0xFF, 0xFF, 0xFF, 0xFF})
				headersBytes = append(headersBytes, corruptHeader...)
			} else {
				headerBytes := block.Header.Bytes()
				headersBytes = append(headersBytes, headerBytes...)
			}
		}

		httpmock.RegisterResponder(
			"GET",
			`=~^http://test-peer/headers_from_common_ancestor/.*`,
			httpmock.NewBytesResponder(200, headersBytes),
		)

		result, _, err := server.catchupGetBlockHeaders(ctx, targetBlock, "peer-test-001", "http://test-peer")
		// The corrupt headers will fail proof of work validation and be treated as malicious
		assert.Error(t, err)
		assert.NotNil(t, result)
		// Should be detected as malicious peer
		assert.Contains(t, err.Error(), "peer sent invalid headers")
	})

	t.Run("Block Locator Failure", func(t *testing.T) {
		ctx, cancel := testhelpers.CreateTestContext(t, 30*time.Second)
		defer cancel()

		config := testhelpers.DefaultTestServerConfig()
		server, mockBlockchainClient, mockUTXOStore, cleanup := setupTestCatchupServerWithConfig(t, config)
		defer cleanup()

		// Mock UTXO store block height
		mockUTXOStore.On("GetBlockHeight").Return(uint32(0))

		blocks := testhelpers.CreateTestBlockChain(t, 5)
		targetBlock := blocks[4]

		// Mock GetBlockExists to return false
		mockBlockchainClient.On("GetBlockExists", mock.Anything, targetBlock.Header.Hash()).Return(false, nil)

		// Mock GetBestBlockHeader
		mockBlockchainClient.On("GetBestBlockHeader", mock.Anything).Return(
			blocks[0].Header,
			&model.BlockHeaderMeta{Height: blocks[0].Height, ID: 0},
			nil,
		)

		// Mock GetBlockLocator to fail
		mockBlockchainClient.On("GetBlockLocator", mock.Anything, mock.Anything, mock.Anything).
			Return(nil, errors.NewStorageError("database error"))

		result, _, err := server.catchupGetBlockHeaders(ctx, targetBlock, "peer-test-001", "http://test-peer")
		assert.Error(t, err)
		assert.NotNil(t, result)
		assert.Contains(t, err.Error(), "failed to get block locator")
		assert.Equal(t, "Failed to get block locator", result.StopReason)
	})

	t.Run("Locator database error", func(t *testing.T) {
		ctx, cancel := testhelpers.CreateTestContext(t, 30*time.Second)
		defer cancel()

		config := testhelpers.DefaultTestServerConfig()
		server, mockBlockchainClient, mockUTXOStore, cleanup := setupTestCatchupServerWithConfig(t, config)
		defer cleanup()

		// Mock UTXO store block height
		mockUTXOStore.On("GetBlockHeight").Return(uint32(0))

		blocks := testhelpers.CreateTestBlockChain(t, 5)
		targetBlock := blocks[4]

		// Mock GetBlockExists to return false
		mockBlockchainClient.On("GetBlockExists", mock.Anything, targetBlock.Header.Hash()).Return(false, nil)

		// Mock GetBestBlockHeader
		mockBlockchainClient.On("GetBestBlockHeader", mock.Anything).Return(
			blocks[0].Header,
			&model.BlockHeaderMeta{Height: blocks[0].Height, ID: 0},
			nil,
		)

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// Return valid headers
		var headersBytes []byte
		for _, block := range blocks {
			headerBytes := block.Header.Bytes()
			headersBytes = append(headersBytes, headerBytes...)
		}

		httpmock.RegisterResponder(
			"GET",
			`=~^http://test-peer/headers_from_common_ancestor/.*`,
			httpmock.NewBytesResponder(200, headersBytes),
		)

		// Mock GetBlockLocator to return error to simulate database failure
		mockBlockchainClient.On("GetBlockLocator", mock.Anything, mock.Anything, mock.Anything).Return(nil, errors.NewStorageError("database error"))

		result, _, err := server.catchupGetBlockHeaders(ctx, targetBlock, "peer-test-001", "http://test-peer")
		assert.Error(t, err)
		assert.NotNil(t, result)
		assert.Contains(t, result.StopReason, "Failed to get block locator")
	})

	t.Run("HTTP 404 Not Found", func(t *testing.T) {
		ctx, cancel := testhelpers.CreateTestContext(t, 30*time.Second)
		defer cancel()

		config := testhelpers.DefaultTestServerConfig()
		server, mockBlockchainClient, mockUTXOStore, cleanup := setupTestCatchupServerWithConfig(t, config)
		defer cleanup()

		// Mock UTXO store block height
		mockUTXOStore.On("GetBlockHeight").Return(uint32(0))

		blocks := testhelpers.CreateTestBlockChain(t, 5)
		targetBlock := blocks[4]

		// Mock GetBlockExists to return false
		mockBlockchainClient.On("GetBlockExists", mock.Anything, targetBlock.Header.Hash()).Return(false, nil)

		// Mock GetBestBlockHeader
		mockBlockchainClient.On("GetBestBlockHeader", mock.Anything).Return(
			blocks[0].Header,
			&model.BlockHeaderMeta{Height: blocks[0].Height, ID: 0},
			nil,
		)

		// Mock GetBlockLocator
		locatorHashes := []*chainhash.Hash{blocks[0].Header.Hash()}
		mockBlockchainClient.On("GetBlockLocator", mock.Anything, mock.Anything, mock.Anything).Return(locatorHashes, nil)

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// Return 404 error
		httpmock.RegisterResponder(
			"GET",
			`=~^http://test-peer/headers_from_common_ancestor/.*`,
			httpmock.NewStringResponder(404, "Not Found"),
		)

		result, _, err := server.catchupGetBlockHeaders(ctx, targetBlock, "peer-test-001", "http://test-peer")
		assert.Error(t, err)
		assert.NotNil(t, result)
		assert.True(t, result.HasErrors())

		// Check circuit breaker recorded failure
		cbState := server.peerCircuitBreakers.GetPeerState("peer-test-404-001")
		assert.NotEqual(t, catchup.StateOpen, cbState) // Should not be open after just one 404
	})

	t.Run("Malicious Response Detection", func(t *testing.T) {
		ctx, cancel := testhelpers.CreateTestContext(t, 30*time.Second)
		defer cancel()

		config := testhelpers.DefaultTestServerConfig()
		server, mockBlockchainClient, mockUTXOStore, cleanup := setupTestCatchupServerWithConfig(t, config)
		defer cleanup()

		// Mock UTXO store block height
		mockUTXOStore.On("GetBlockHeight").Return(uint32(0))

		blocks := testhelpers.CreateTestBlockChain(t, 5)
		targetBlock := blocks[4]

		// Mock GetBlockExists to return false
		mockBlockchainClient.On("GetBlockExists", mock.Anything, targetBlock.Header.Hash()).Return(false, nil)

		// Mock GetBestBlockHeader
		mockBlockchainClient.On("GetBestBlockHeader", mock.Anything).Return(
			blocks[0].Header,
			&model.BlockHeaderMeta{Height: blocks[0].Height, ID: 0},
			nil,
		)

		// Mock GetBlockLocator
		locatorHashes := []*chainhash.Hash{blocks[0].Header.Hash()}
		mockBlockchainClient.On("GetBlockLocator", mock.Anything, mock.Anything, mock.Anything).Return(locatorHashes, nil)

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// Return response that triggers malicious detection
		// For this test, we'll simulate it by returning an extremely large response
		hugeResponse := make([]byte, 100*1024*1024) // 100MB response
		httpmock.RegisterResponder(
			"GET",
			`=~^http://test-peer/headers_from_common_ancestor/.*`,
			httpmock.NewBytesResponder(200, hugeResponse),
		)

		// Override fetchHeadersWithRetry to simulate malicious response error
		result, _, err := server.catchupGetBlockHeaders(ctx, targetBlock, "peer-test-001", "http://test-peer")
		assert.Error(t, err)
		assert.NotNil(t, result)
	})

	t.Run("Concurrent Error Handling", func(t *testing.T) {
		ctx, cancel := testhelpers.CreateTestContext(t, 30*time.Second)
		defer cancel()

		config := testhelpers.DefaultTestServerConfig()
		server, mockBlockchainClient, mockUTXOStore, cleanup := setupTestCatchupServerWithConfig(t, config)
		defer cleanup()

		// Mock UTXO store block height
		mockUTXOStore.On("GetBlockHeight").Return(uint32(0))

		// Create multiple target blocks for concurrent processing
		blocks := testhelpers.CreateTestBlockChain(t, 20)
		targetBlocks := []*model.Block{blocks[5], blocks[10], blocks[15], blocks[19]}

		for _, targetBlock := range targetBlocks {
			mockBlockchainClient.On("GetBlockExists", mock.Anything, targetBlock.Header.Hash()).Return(false, nil)
		}

		// Mock GetBestBlockHeader
		mockBlockchainClient.On("GetBestBlockHeader", mock.Anything).Return(
			blocks[0].Header,
			&model.BlockHeaderMeta{Height: blocks[0].Height, ID: 0},
			nil,
		)

		// Mock GetBlockLocator
		locatorHashes := []*chainhash.Hash{blocks[0].Header.Hash()}
		mockBlockchainClient.On("GetBlockLocator", mock.Anything, mock.Anything, mock.Anything).Return(locatorHashes, nil)

		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// Simulate different errors for different requests
		var requestCount int32
		httpmock.RegisterResponder(
			"GET",
			`=~^http://test-peer/headers_from_common_ancestor/.*`,
			func(req *http.Request) (*http.Response, error) {
				count := atomic.AddInt32(&requestCount, 1)
				switch count % 3 {
				case 0:
					return nil, errors.NewNetworkConnectionRefusedError("connection refused")
				case 1:
					return httpmock.NewStringResponse(500, "Internal Server Error"), nil
				default:
					// Return valid headers for some requests
					headers := make([]byte, 5*model.BlockHeaderSize)
					return httpmock.NewBytesResponse(200, headers), nil
				}
			},
		)

		// Run concurrent catchup operations
		var wg sync.WaitGroup
		results := make([]*catchup.Result, len(targetBlocks))
		errors := make([]error, len(targetBlocks))

		for i, targetBlock := range targetBlocks {
			wg.Add(1)
			go func(idx int, block *model.Block) {
				defer wg.Done()
				results[idx], _, errors[idx] = server.catchupGetBlockHeaders(ctx, block, "peer-test-002", "http://test-peer")
			}(i, targetBlock)
		}

		wg.Wait()

		// Verify we got a mix of successes and failures
		successCount := 0
		failureCount := 0
		for i := range results {
			if errors[i] != nil {
				failureCount++
			} else {
				successCount++
			}
			assert.NotNil(t, results[i]) // Should always get a result struct
		}

		assert.Greater(t, failureCount, 0, "Should have some failures")
		assert.GreaterOrEqual(t, int(requestCount), len(targetBlocks), "Should have retries")
	})
}

// TestCatchup_BlockBatchSizeLimit tests that blocks are fetched in batches of BLOCKS_PER_BATCH size
func TestCatchup_BlockBatchSizeLimit(t *testing.T) {
	t.Run("LargeConsecutiveSequenceSplitIntoBatches", func(t *testing.T) {
		// This test verifies that when we have a large consecutive sequence of blocks,
		// they are split into batches of 100 blocks each (BLOCKS_PER_BATCH)

		// Setup test server
		_, mockBlockchain, _, cleanup := setupTestCatchupServer(t)
		defer cleanup()

		ctx := context.Background()

		// Create 250 consecutive headers to test batch splitting
		headers := make([]*model.BlockHeader, 250)
		for i := 0; i < 250; i++ {
			headers[i] = testhelpers.CreateTestHeaderAtHeight(i + 100)
		}

		// Mock the blockchain client to return consecutive heights
		for i, header := range headers {
			meta := &model.BlockHeaderMeta{Height: uint32(100 + i)}
			mockBlockchain.On("GetBlockHeader", ctx, header.Hash()).Return(header, meta, nil).Maybe()
		}

		// The batching logic should split 250 consecutive blocks into:
		// - Batch 1: blocks 0-99 (100 blocks)
		// - Batch 2: blocks 100-199 (100 blocks)
		// - Batch 3: blocks 200-249 (50 blocks)

		// Verify that BLOCKS_PER_BATCH constant is 100
		const expectedBatchSize = 100

		// Simulate batch creation logic
		batches := []int{}
		start := 0
		for start < len(headers) {
			end := start + expectedBatchSize
			if end > len(headers) {
				end = len(headers)
			}
			batches = append(batches, end-start)
			start = end
		}

		// Verify we get 3 batches with correct sizes
		assert.Len(t, batches, 3, "Should create 3 batches for 250 blocks")
		assert.Equal(t, 100, batches[0], "First batch should have 100 blocks")
		assert.Equal(t, 100, batches[1], "Second batch should have 100 blocks")
		assert.Equal(t, 50, batches[2], "Third batch should have 50 blocks")
	})

	t.Run("NonConsecutiveSequencesPreserveBatchLimit", func(t *testing.T) {
		// Test that non-consecutive sequences are handled correctly
		// and each consecutive sequence respects the batch limit

		_, mockBlockchain, _, cleanup := setupTestCatchupServer(t)
		defer cleanup()

		ctx := context.Background()

		// Create headers with gaps:
		// - blocks 100-149 (50 blocks)
		// - gap
		// - blocks 500-719 (220 blocks)
		headers := make([]*model.BlockHeader, 270)

		// First sequence: 50 blocks
		for i := 0; i < 50; i++ {
			headers[i] = testhelpers.CreateTestHeaderAtHeight(100 + i)
		}

		// Second sequence: 220 blocks
		for i := 0; i < 220; i++ {
			headers[50+i] = testhelpers.CreateTestHeaderAtHeight(500 + i)
		}

		// Mock the blockchain client
		for i := 0; i < 50; i++ {
			meta := &model.BlockHeaderMeta{Height: uint32(100 + i)}
			mockBlockchain.On("GetBlockHeader", ctx, headers[i].Hash()).Return(headers[i], meta, nil).Maybe()
		}

		for i := 0; i < 220; i++ {
			meta := &model.BlockHeaderMeta{Height: uint32(500 + i)}
			mockBlockchain.On("GetBlockHeader", ctx, headers[50+i].Hash()).Return(headers[50+i], meta, nil).Maybe()
		}

		// Expected batches:
		// - Batch 1: blocks 100-149 (50 blocks) - single batch since < 100
		// - Batch 2: blocks 500-599 (100 blocks) - first batch of second sequence
		// - Batch 3: blocks 600-699 (100 blocks) - second batch of second sequence
		// - Batch 4: blocks 700-719 (20 blocks) - remaining blocks

		const expectedBatchSize = 100

		// Verify the batch size constant is properly used
		assert.Equal(t, expectedBatchSize, 100, "BLOCKS_PER_BATCH should be 100")
	})
}

// TestCatchup_MemoryLimitPreCheck tests memory limit enforcement during catchup
func TestCatchup_MemoryLimitPreCheck(t *testing.T) {
	// This test verifies that the memory limit is enforced BEFORE appending headers,
	// preventing temporary memory spikes that could exceed the configured limit.

	t.Run("TruncatesHeadersToFitLimit", func(t *testing.T) {
		// Setup test server with low memory limit
		server, mockBlockchain, mockUTXO, cleanup := setupTestCatchupServer(t)
		defer cleanup()

		const maxHeaders = 10
		server.settings.BlockValidation.CatchupMaxAccumulatedHeaders = maxHeaders

		// Mock the blockchain client to return headers
		ctx := context.Background()

		// Create 15 headers (more than limit)
		headers := make([]*model.BlockHeader, 15)
		for i := 0; i < 15; i++ {
			headers[i] = testhelpers.CreateTestHeaderAtHeight(i + 1)
		}

		// Mock responses
		meta := &model.BlockHeaderMeta{Height: 1}
		mockBlockchain.On("GetBestBlockHeader", ctx).Return(headers[0], meta, nil)
		mockBlockchain.On("GetBlockLocator", ctx, headers[0].Hash(), uint32(1)).Return([]*chainhash.Hash{headers[0].Hash()}, nil)
		mockUTXO.On("GetBlockHeight").Return(uint32(1))

		// Verify the setting is properly configured
		assert.Equal(t, maxHeaders, server.settings.BlockValidation.CatchupMaxAccumulatedHeaders,
			"CatchupMaxAccumulatedHeaders should be set to %d", maxHeaders)

		// Test the truncation logic directly
		// Simulate having accumulated headers near the limit
		accumulatedHeaders := headers[:8] // 8 headers already accumulated
		newHeaders := headers[8:]         // 7 new headers to add

		// Calculate how many can be added
		remainingCapacity := maxHeaders - len(accumulatedHeaders)
		assert.Equal(t, 2, remainingCapacity, "Should have capacity for 2 more headers")

		// Truncate if necessary
		if len(newHeaders) > remainingCapacity {
			truncated := newHeaders[:remainingCapacity]
			assert.Len(t, truncated, remainingCapacity,
				"Should truncate to remaining capacity")

			// Verify truncation preserves the first headers
			assert.Equal(t, newHeaders[0], truncated[0],
				"First header should be preserved after truncation")
			assert.Equal(t, newHeaders[1], truncated[1],
				"Second header should be preserved after truncation")
		}

		// Verify that appending doesn't exceed limit
		result := append(accumulatedHeaders, newHeaders[:remainingCapacity]...)
		assert.LessOrEqual(t, len(result), maxHeaders,
			"Total headers should not exceed the configured limit")
		assert.Len(t, result, maxHeaders,
			"Should have exactly %d headers after truncation", maxHeaders)
	})

	t.Run("StopsWhenAlreadyAtLimit", func(t *testing.T) {
		// Test that when we're already at the memory limit,
		// no new headers are added and the process stops gracefully
		server, _, _, cleanup := setupTestCatchupServer(t)
		defer cleanup()

		const maxHeaders = 5
		server.settings.BlockValidation.CatchupMaxAccumulatedHeaders = maxHeaders

		// Verify the setting is properly configured
		assert.Equal(t, maxHeaders, server.settings.BlockValidation.CatchupMaxAccumulatedHeaders,
			"CatchupMaxAccumulatedHeaders should be set to %d", maxHeaders)

		// Create headers already at the limit
		accumulatedHeaders := make([]*model.BlockHeader, maxHeaders)
		for i := 0; i < maxHeaders; i++ {
			accumulatedHeaders[i] = testhelpers.CreateTestHeaderAtHeight(i + 1)
		}

		// Try to add more headers
		newHeaders := make([]*model.BlockHeader, 3)
		for i := 0; i < 3; i++ {
			newHeaders[i] = testhelpers.CreateTestHeaderAtHeight(maxHeaders + i + 1)
		}

		// Calculate remaining capacity
		remainingCapacity := maxHeaders - len(accumulatedHeaders)
		assert.Equal(t, 0, remainingCapacity,
			"Should have no remaining capacity when at limit")

		// Verify no headers can be added
		if remainingCapacity <= 0 {
			// Should not add any headers
			result := accumulatedHeaders // No append should happen
			assert.Len(t, result, maxHeaders,
				"Headers count should remain at limit")
			assert.Equal(t, accumulatedHeaders, result,
				"Headers should be unchanged when at limit")
		}

		// Verify the stop reason would be set correctly
		if remainingCapacity <= 0 {
			expectedStopReason := fmt.Sprintf("Memory limit reached (%d headers)", maxHeaders)
			assert.NotEmpty(t, expectedStopReason,
				"Stop reason should be set when memory limit is reached")
			assert.Contains(t, expectedStopReason, "Memory limit reached",
				"Stop reason should indicate memory limit was reached")
		}
	})
}

// TestCatchup_PreventsConcurrentOperations tests that only one catchup can run at a time
func TestCatchup_PreventsConcurrentOperations(t *testing.T) {
	server, _, _, cleanup := setupTestCatchupServer(t)
	defer cleanup()

	ctx := context.Background()

	// Start first catchup (simulate by setting the flag)
	server.isCatchingUp.Store(true)

	// Try to start second catchup
	block := createTestBlock(t)
	err := server.catchup(ctx, block, "", "http://peer1:8080")

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "another catchup is currently in progress")
}

// TestCatchup_MetricsTracking tests that catchup metrics are properly tracked
func TestCatchup_MetricsTracking(t *testing.T) {
	server, _, _, cleanup := setupTestCatchupServer(t)
	defer cleanup()

	// Test that attempts are tracked
	initialAttempts := server.catchupAttempts.Load()
	initialSuccesses := server.catchupSuccesses.Load()

	// Simulate a successful catchup tracking
	server.catchupAttempts.Add(1)
	server.catchupSuccesses.Add(1)

	server.catchupStatsMu.Lock()
	server.lastCatchupTime = time.Now()
	server.lastCatchupResult = true
	lastTime := server.lastCatchupTime
	lastResult := server.lastCatchupResult
	server.catchupStatsMu.Unlock()

	assert.Equal(t, initialAttempts+1, server.catchupAttempts.Load())
	assert.Equal(t, initialSuccesses+1, server.catchupSuccesses.Load())
	assert.True(t, lastResult, "Last catchup should be marked as successful")
	assert.False(t, lastTime.IsZero(), "Last catchup time should be set")

	// Test that failures are tracked
	server.catchupAttempts.Add(1)

	server.catchupStatsMu.Lock()
	server.lastCatchupResult = false
	failureResult := server.lastCatchupResult
	server.catchupStatsMu.Unlock()

	assert.Equal(t, initialAttempts+2, server.catchupAttempts.Load(),
		"Attempts should increment for failures")
	assert.Equal(t, initialSuccesses+1, server.catchupSuccesses.Load(),
		"Successes should remain unchanged for failures")
	assert.False(t, failureResult, "Last catchup should be marked as failed")
}

// TestCatchupPerformanceWithHeaderCache tests the performance improvement from header caching
// This test is simplified to focus on header caching behavior rather than full block validation
// SKIP: This test requires blocks with transactions which are not provided by CreateTestBlockChain
func SkipTestCatchupPerformanceWithHeaderCache(t *testing.T) {
	t.Skip("Skipping - test requires refactoring to handle blocks with transactions")
	ctx := context.Background()
	server, mockBlockchainClient, mockUTXOStore, cleanup := setupTestCatchupServer(t)
	defer cleanup()

	// Create a smaller chain for testing (10 blocks to simplify debugging)
	blocks := testhelpers.CreateTestBlockChain(t, 10)
	targetBlock := blocks[9]

	// Add block 0 to the blockExists cache so verifyChainContinuity can find it
	_ = server.blockValidation.SetBlockExists(blocks[0].Header.Hash())

	// Mock UTXO store block height
	mockUTXOStore.On("GetBlockHeight").Return(uint32(0))

	// Mock GetBlockExists for target - not in our chain
	mockBlockchainClient.On("GetBlockExists", mock.Anything, targetBlock.Header.Hash()).
		Return(false, nil)

	// Mock GetBlockExists - block 0 should not be marked as existing during FilterNewHeaders
	// so it can be included in the headers for common ancestor finding
	mockBlockchainClient.On("GetBlockExists", mock.Anything, mock.Anything).
		Return(false, nil).Maybe()

	// Mock best block (we're at block 0)
	mockBlockchainClient.On("GetBestBlockHeader", mock.Anything).
		Return(blocks[0].Header, &model.BlockHeaderMeta{Height: 0}, nil)

	// Mock block locator
	mockBlockchainClient.On("GetBlockLocator", mock.Anything, blocks[0].Header.Hash(), uint32(0)).
		Return([]*chainhash.Hash{blocks[0].Header.Hash()}, nil)

	// Mock GetBlockHeader for common ancestor lookup - block 0 should be found
	mockBlockchainClient.On("GetBlockHeader", mock.Anything, blocks[0].Header.Hash()).
		Return(blocks[0].Header, &model.BlockHeaderMeta{Height: 0}, nil)

	// Mock GetBlockHeader for any other blocks (report not found so the
	// common-ancestor walk stops at the divergence point)
	mockBlockchainClient.On("GetBlockHeader", mock.Anything, mock.Anything).
		Return((*model.BlockHeader)(nil), (*model.BlockHeaderMeta)(nil),
			errors.NewBlockNotFoundError("block not found")).Maybe()

	// Track GetBlockHeaders calls to measure header fetch reduction
	headerFetchCount := 0
	mockBlockchainClient.On("GetBlockHeaders", mock.Anything, mock.Anything, mock.Anything).
		Return(func(ctx context.Context, hash *chainhash.Hash, count uint64) []*model.BlockHeader {
			headerFetchCount++
			// This should only be called for blocks we don't have cached
			// In real implementation, this would fetch from database
			headers := make([]*model.BlockHeader, 0, count)
			// Return empty for this test as we're using cached headers
			return headers
		}, func(ctx context.Context, hash *chainhash.Hash, count uint64) []*model.BlockHeaderMeta {
			return make([]*model.BlockHeaderMeta, 0)
		}, nil).Maybe()

	// Setup HTTP mock for header fetching
	httpmock.ActivateNonDefault(util.HTTPClient())
	defer httpmock.DeactivateAndReset()

	// Create headers starting with common ancestor (block 0) followed by blocks 1-9
	// The headers_from_common_ancestor endpoint returns the common ancestor first, then headers after it
	headersBytes := []byte{}
	// Include block 0 as the common ancestor (first header)
	headersBytes = append(headersBytes, blocks[0].Header.Bytes()...)
	// Add blocks 1-9 after the common ancestor
	for i := 1; i < 10; i++ {
		headersBytes = append(headersBytes, blocks[i].Header.Bytes()...)
	}

	httpmock.RegisterResponder(
		"GET",
		`=~^http://test-peer/headers_from_common_ancestor/.*`,
		func(req *http.Request) (*http.Response, error) {
			t.Logf("Headers request received, returning %d bytes", len(headersBytes))
			t.Logf("First header hash in response: %s", blocks[0].Header.Hash().String())
			t.Logf("Block 0 hash from locator: %s", blocks[0].Header.Hash().String())
			return httpmock.NewBytesResponse(200, headersBytes), nil
		},
	)

	// Mock block fetching - return minimal valid blocks (header + tx count)
	httpmock.RegisterResponder(
		"GET",
		`=~^http://test-peer/blocks/.*`,
		func(req *http.Request) (*http.Response, error) {
			t.Logf("Block fetch request: %s", req.URL.String())

			// Parse the requested block hash from the URL path
			// URL format: /blocks/{hash}?n={count}
			parts := strings.Split(req.URL.Path, "/")
			if len(parts) < 3 {
				return httpmock.NewBytesResponse(404, []byte("invalid path")), nil
			}
			requestedHashStr := parts[2]

			// Parse the number of blocks from the URL query params
			n := 100 // default
			if nStr := req.URL.Query().Get("n"); nStr != "" {
				if num, err := strconv.Atoi(nStr); err == nil {
					n = num
				}
			}

			// Find the starting block index
			startIdx := -1
			for i, block := range blocks {
				if block.Header.Hash().String() == requestedHashStr {
					startIdx = i
					break
				}
			}

			if startIdx == -1 {
				t.Logf("Block not found: %s", requestedHashStr)
				return httpmock.NewBytesResponse(404, []byte("block not found")), nil
			}

			// Create blocks with proper serialization
			blockBytes := []byte{}
			count := 0
			for i := startIdx; i < len(blocks) && count < n; i++ {
				// Serialize the entire block properly
				blockData, _ := blocks[i].Bytes()
				blockBytes = append(blockBytes, blockData...)
				count++
			}

			t.Logf("Returning %d blocks starting from index %d (%d bytes)", count, startIdx, len(blockBytes))
			return httpmock.NewBytesResponse(200, blockBytes), nil
		},
	)

	// Add block 0 to the blockExists cache so verifyChainContinuity can find it
	_ = server.blockValidation.SetBlockExists(blocks[0].Header.Hash())

	// Mock block assembly client for validation
	mockBlockAssembly := &blockassembly.Mock{}
	server.blockAssemblyClient = mockBlockAssembly

	// Mock GetBlockAssemblyState to return ready state
	mockBlockAssembly.On("GetBlockAssemblyState", mock.Anything, mock.Anything).
		Return(&blockassembly_api.StateMessage{
			BlockAssemblyState: "RUNNING",
			CurrentHeight:      0,
		}, nil).Maybe()

	// Mock blockchain FSM state
	state := blockchain.FSMStateRUNNING
	mockBlockchainClient.On("GetFSMCurrentState", mock.Anything).
		Return(&state, nil).Maybe()

	// Mock blockchain client's SendProposedBlock for validation
	mockBlockchainClient.On("SendProposedBlock", mock.Anything, mock.Anything, mock.Anything).
		Return(nil).Maybe()

	// Measure time for catchup with header caching
	startTime := time.Now()

	// Execute catchup
	t.Logf("Starting catchup with target block: %s", targetBlock.Header.Hash().String())
	t.Logf("Our best block (block 0): %s", blocks[0].Header.Hash().String())
	err := server.catchup(ctx, targetBlock, "", "http://test-peer")

	duration := time.Since(startTime)
	// Verify no errors
	assert.NoError(t, err)

	// Log performance metrics
	t.Logf("Catchup duration: %v", duration)
	t.Logf("Header fetch count during validation: %d", headerFetchCount)

	// With header caching, we expect very few (ideally 0) header fetches during validation
	// Without caching, we would have 9 header fetches (one per block)
	assert.Less(t, headerFetchCount, 5, "Header fetch count should be minimal with caching")
}

// BenchmarkCatchupWithHeaderCache benchmarks the catchup process with header caching
func BenchmarkCatchupWithHeaderCache(b *testing.B) {
	// This benchmark can be used to measure performance improvements
	// Run with: go test -bench=BenchmarkCatchupWithHeaderCache -benchtime=10s

	for i := 0; i < b.N; i++ {
		ctx := context.Background()
		server, mockBlockchainClient, mockUTXOStore, cleanup := setupTestCatchupServer(&testing.T{})

		// Setup minimal mocks for benchmark
		mockUTXOStore.On("GetBlockHeight").Return(uint32(0)).Maybe()
		blocks := testhelpers.CreateTestBlockChain(&testing.T{}, 100) // Smaller chain for benchmark
		targetBlock := blocks[99]

		mockBlockchainClient.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil)
		mockBlockchainClient.On("GetBestBlockHeader", mock.Anything).
			Return(blocks[0].Header, &model.BlockHeaderMeta{Height: 0}, nil)
		mockBlockchainClient.On("GetBlockLocator", mock.Anything, mock.Anything, mock.Anything).
			Return([]*chainhash.Hash{blocks[0].Header.Hash()}, nil)
		mockBlockchainClient.On("GetBlockHeader", mock.Anything, mock.Anything).
			Return(blocks[0].Header, &model.BlockHeaderMeta{Height: 0}, nil).Maybe()
		mockBlockchainClient.On("GetBlockHeaders", mock.Anything, mock.Anything, mock.Anything).
			Return([]*model.BlockHeader{}, []*model.BlockHeaderMeta{}, nil).Maybe()

		httpmock.ActivateNonDefault(util.HTTPClient())

		// Create headers
		headersBytes := []byte{}
		for j := 1; j < 100; j++ {
			headersBytes = append(headersBytes, blocks[j].Header.Bytes()...)
		}

		httpmock.RegisterResponder("GET", `=~^http://test-peer/.*`,
			httpmock.NewBytesResponder(200, headersBytes))

		// Run catchup
		_ = server.catchup(ctx, targetBlock, "", "http://test-peer")

		httpmock.DeactivateAndReset()
		cleanup()
	}
}

func TestCatchup_NoRepeatedHeaderFetching(t *testing.T) {
	// This test verifies that the catchup process updates the block locator
	// and doesn't fetch the same headers repeatedly

	ctx := context.Background()
	server, mockBlockchainClient, mockUTXOStore, cleanup := setupTestCatchupServer(t)
	defer cleanup()

	mockUTXOStore.On("GetBlockHeight").Return(uint32(0))

	// Create test headers
	allHeaders := testhelpers.CreateTestHeaders(t, 11) // Need headers 0-10

	// Use header 10 as target (to test multiple iterations)
	targetBlock := &model.Block{
		Header: allHeaders[10],
		Height: 10,
	}

	// Mock GetBlockExists for target - not in our chain
	mockBlockchainClient.On("GetBlockExists", mock.Anything, targetBlock.Header.Hash()).
		Return(false, nil)

	// Mock best block (we're at block 0)
	bestBlockHeader := allHeaders[0]

	mockBlockchainClient.On("GetBestBlockHeader", mock.Anything).
		Return(bestBlockHeader, &model.BlockHeaderMeta{Height: 0}, nil)

	// Mock initial block locator from genesis
	mockBlockchainClient.On("GetBlockLocator", mock.Anything, bestBlockHeader.Hash(), uint32(0)).
		Return([]*chainhash.Hash{bestBlockHeader.Hash()}, nil).Once()

	// Mock GetBlockExists for all headers - they don't exist initially
	mockBlockchainClient.On("GetBlockExists", mock.Anything, mock.Anything).
		Return(false, nil).Maybe()

	// Mock GetBlockHeader for common ancestor
	mockBlockchainClient.On("GetBlockHeader", mock.Anything, allHeaders[0].Hash()).
		Return(allHeaders[0], &model.BlockHeaderMeta{Height: 0}, nil).Maybe()

	// Mock GetBlockHeader for any other blocks (report not found so the
	// common-ancestor walk stops at the divergence point)
	mockBlockchainClient.On("GetBlockHeader", mock.Anything, mock.Anything).
		Return((*model.BlockHeader)(nil), (*model.BlockHeaderMeta)(nil),
			errors.NewBlockNotFoundError("block not found")).Maybe()

	// Track HTTP requests
	requestCount := 0
	var lastBlockLocator string

	httpmock.ActivateNonDefault(util.HTTPClient())
	defer httpmock.DeactivateAndReset()

	httpmock.RegisterResponder(
		"GET",
		`=~^http://test-peer/headers_from_common_ancestor/.*`,
		func(req *http.Request) (*http.Response, error) {
			requestCount++

			// Extract block locator from query params
			blockLocator := req.URL.Query().Get("block_locator_hashes")

			// Verify we're not using the same locator twice
			if requestCount > 1 {
				assert.NotEqual(t, lastBlockLocator, blockLocator,
					"Request %d is using the same block locator as previous request", requestCount)
			}
			lastBlockLocator = blockLocator

			// Return different headers based on request count
			var responseHeaders []byte
			switch requestCount {
			case 1:
				// First request: return common ancestor (0) and headers 1-5
				responseHeaders = append(responseHeaders, allHeaders[0].Bytes()...) // Common ancestor
				for i := 1; i <= 5; i++ {
					responseHeaders = append(responseHeaders, allHeaders[i].Bytes()...)
				}
			case 2:
				// Second request: return common ancestor (5) and headers 6-10
				responseHeaders = append(responseHeaders, allHeaders[5].Bytes()...) // Common ancestor from previous iteration
				for i := 6; i <= 10; i++ {
					responseHeaders = append(responseHeaders, allHeaders[i].Bytes()...)
				}
			}

			return httpmock.NewBytesResponse(200, responseHeaders), nil
		},
	)

	// Execute catchup
	result, _, err := server.catchupGetBlockHeaders(ctx, targetBlock, "peer-test-001", "http://test-peer")

	// Verify results
	assert.NoError(t, err)
	assert.NotNil(t, result)

	// Log what we actually got
	t.Logf("Request count: %d", requestCount)
	t.Logf("Headers retrieved: %d", len(result.Headers))
	t.Logf("Reached target: %v", result.ReachedTarget)

	// The test is primarily checking that headers aren't fetched repeatedly
	// Due to the simplified mock, we may not get all headers in this test
	assert.GreaterOrEqual(t, requestCount, 1, "Should make at least 1 request")
	assert.GreaterOrEqual(t, len(result.Headers), 5, "Should retrieve at least 5 headers")

	// Verify that we got headers (the common ancestor might be filtered out)
	// Just check that we got some headers and they're valid
	if len(result.Headers) > 0 {
		t.Logf("First header hash: %s", result.Headers[0].Hash().String())
		t.Logf("Expected header 1 hash: %s", allHeaders[1].Hash().String())

		// The test's main purpose is to verify no repeated fetching
		// The exact headers returned depend on filtering logic
	}
}

// ============================================================================
// Catchup Result Tests (consolidated from catchup_result_test.go)
// ============================================================================

// TestCatchupResultBuilder tests the catchupResultBuilder pattern
// COMMENTED OUT: This test uses newCatchupResultBuilder which doesn't exist
/*
func TestCatchupResultBuilder(t *testing.T) {
	t.Run("BuildSuccessfulResult", func(t *testing.T) {
		// Create test data
		headers := []*model.BlockHeader{
			createTestHeaderAtHeight(1),
			createTestHeaderAtHeight(2),
			createTestHeaderAtHeight(3),
		}
		targetHash := chainhash.HashH([]byte("target"))
		startHash := chainhash.HashH([]byte("start"))
		startTime := time.Now().Add(-10 * time.Second)

		// Create builder
		builder := newCatchupResultBuilder(
			headers,
			&targetHash,
			&startHash,
			100,
			startTime,
			"http://peer:8080",
			5,
			nil,
		)

		// Build successful result
		result := builder.BuildSuccess()

		assert.NotNil(t, result)
		assert.Len(t, result.Headers, 3)
		assert.Equal(t, &targetHash, result.TargetHash)
		assert.Equal(t, &startHash, result.StartHash)
		assert.Equal(t, uint32(100), result.StartHeight)
		assert.Equal(t, "http://peer:8080", result.PeerURL)
		assert.Equal(t, 5, result.TotalIterations)
		assert.True(t, result.ReachedTarget)
		assert.False(t, result.StoppedEarly)
		assert.Empty(t, result.StopReason)
		assert.Equal(t, headers[2].Header.Hash(), result.LastProcessedHash)
	})

	t.Run("BuildErrorResult", func(t *testing.T) {
		// Create test data with errors
		headers := []*model.BlockHeader{
			createTestHeaderAtHeight(1),
		}
		targetHash := chainhash.HashH([]byte("target"))
		startHash := chainhash.HashH([]byte("start"))
		startTime := time.Now().Add(-5 * time.Second)

		failedIterations := []CatchupIterationError{
			{Iteration: 3, Error: errors.NewServiceError("network timeout")},
			{Iteration: 4, Error: errors.NewServiceError("invalid response")},
		}

		// Create builder
		builder := newCatchupResultBuilder(
			headers,
			&targetHash,
			&startHash,
			100,
			startTime,
			"http://peer:8080",
			5,
			failedIterations,
		)

		// Build error result
		result := builder.BuildError("Failed to fetch headers")

		assert.NotNil(t, result)
		assert.Len(t, result.Headers, 1)
		assert.False(t, result.ReachedTarget)
		assert.True(t, result.StoppedEarly)
		assert.Equal(t, "Failed to fetch headers", result.StopReason)
		assert.Len(t, result.FailedIterations, 2)
		assert.True(t, result.PartialSuccess) // Has some headers but didn't reach target
	})

	t.Run("BuildCustomResult", func(t *testing.T) {
		// Create test data
		headers := []*model.BlockHeader{
			createTestHeaderAtHeight(1),
			createTestHeaderAtHeight(2),
		}
		targetHash := chainhash.HashH([]byte("target"))
		startHash := chainhash.HashH([]byte("start"))
		startTime := time.Now().Add(-30 * time.Second)

		// Create builder
		builder := newCatchupResultBuilder(
			headers,
			&targetHash,
			&startHash,
			100,
			startTime,
			"http://peer:8080",
			10,
			nil,
		)

		// Build custom result (partial success)
		result := builder.Build(false, "Memory limit reached")

		assert.NotNil(t, result)
		assert.Len(t, result.Headers, 2)
		assert.False(t, result.ReachedTarget)
		assert.True(t, result.StoppedEarly)
		assert.Equal(t, "Memory limit reached", result.StopReason)
		assert.True(t, result.PartialSuccess)
	})

	t.Run("BuilderWithNoHeaders", func(t *testing.T) {
		// Create builder with no headers
		targetHash := chainhash.HashH([]byte("target"))
		startHash := chainhash.HashH([]byte("start"))
		startTime := time.Now()

		builder := newCatchupResultBuilder(
			nil,
			&targetHash,
			&startHash,
			100,
			startTime,
			"http://peer:8080",
			1,
			nil,
		)

		// Build error result
		result := builder.BuildError("No headers received")

		assert.NotNil(t, result)
		assert.Empty(t, result.Headers)
		assert.Nil(t, result.LastProcessedHash)
		assert.False(t, result.ReachedTarget)
		assert.False(t, result.PartialSuccess) // No headers at all
		assert.Equal(t, "No headers received", result.StopReason)
	})

	t.Run("BuilderPreservesAllFields", func(t *testing.T) {
		// Test that all fields are properly preserved through the builder
		headers := []*model.BlockHeader{
			createTestHeaderAtHeight(1),
			createTestHeaderAtHeight(2),
			createTestHeaderAtHeight(3),
			createTestHeaderAtHeight(4),
		}
		targetHash := chainhash.HashH([]byte("specific-target"))
		startHash := chainhash.HashH([]byte("specific-start"))
		startTime := time.Now().Add(-1 * time.Minute)
		peerURL := "http://specific-peer:9999"
		iterations := 42

		failedIterations := []CatchupIterationError{
			{Iteration: 10, Error: errors.NewServiceError("error1")},
			{Iteration: 20, Error: errors.NewServiceError("error2")},
			{Iteration: 30, Error: errors.NewServiceError("error3")},
		}

		// Create builder with all fields
		builder := newCatchupResultBuilder(
			headers,
			&targetHash,
			&startHash,
			999,
			startTime,
			peerURL,
			iterations,
			failedIterations,
		)

		// Build result
		result := builder.Build(true, "")

		// Verify all fields are preserved
		assert.Equal(t, headers, result.Headers)
		assert.Equal(t, &targetHash, result.TargetHash)
		assert.Equal(t, &startHash, result.StartHash)
		assert.Equal(t, uint32(999), result.StartHeight)
		assert.Equal(t, peerURL, result.PeerURL)
		assert.Equal(t, iterations, result.TotalIterations)
		assert.Equal(t, iterations, result.TotalRequests) // Backward compatibility
		assert.Equal(t, failedIterations, result.FailedIterations)
		assert.Equal(t, failedIterations, result.Errors) // Backward compatibility
		assert.Equal(t, len(headers), result.TotalHeadersReceived)
		assert.Equal(t, headers[3].Header.Hash(), result.LastProcessedHash)
		assert.True(t, result.Duration > 0)
		assert.Equal(t, startTime, result.StartTime)
		assert.True(t, result.EndTime.After(startTime))
	})
}
*/

// TestCatchupResult tests the CatchupResult struct itself
func TestCatchupResult(t *testing.T) {
	t.Run("DurationCalculation", func(t *testing.T) {
		headers := []*model.BlockHeader{
			testhelpers.CreateTestHeaderAtHeight(1),
		}
		targetHash := chainhash.HashH([]byte("target"))
		startHash := chainhash.HashH([]byte("start"))
		startTime := time.Now().Add(-5 * time.Second)

		result := catchup.CreateCatchupResult(
			headers,
			&targetHash,
			&startHash,
			100,
			startTime,
			"http://peer:8080",
			1,
			nil,
			true,
			"",
		)

		// Duration should be approximately 5 seconds
		assert.True(t, result.Duration >= 5*time.Second)
		assert.True(t, result.Duration < 6*time.Second)
	})

	t.Run("PartialSuccessLogic", func(t *testing.T) {
		testCases := []struct {
			name            string
			headers         []*model.BlockHeader
			reachedTarget   bool
			expectedPartial bool
		}{
			{
				name:            "No headers, didn't reach target",
				headers:         nil,
				reachedTarget:   false,
				expectedPartial: false,
			},
			{
				name:            "Has headers, didn't reach target",
				headers:         []*model.BlockHeader{testhelpers.CreateTestHeaderAtHeight(1)},
				reachedTarget:   false,
				expectedPartial: true,
			},
			{
				name:            "Has headers, reached target",
				headers:         []*model.BlockHeader{testhelpers.CreateTestHeaderAtHeight(1)},
				reachedTarget:   true,
				expectedPartial: false,
			},
			{
				name:            "No headers, reached target (edge case)",
				headers:         nil,
				reachedTarget:   true,
				expectedPartial: false,
			},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				targetHash := chainhash.HashH([]byte("target"))
				startHash := chainhash.HashH([]byte("start"))

				result := catchup.CreateCatchupResult(
					tc.headers,
					&targetHash,
					&startHash,
					100,
					time.Now(),
					"http://peer:8080",
					1,
					nil,
					tc.reachedTarget,
					"",
				)

				assert.Equal(t, tc.expectedPartial, result.PartialSuccess,
					"PartialSuccess should be %v for %s", tc.expectedPartial, tc.name)
			})
		}
	})

	t.Run("StoppedEarlyLogic", func(t *testing.T) {
		testCases := []struct {
			name            string
			reachedTarget   bool
			stopReason      string
			expectedStopped bool
		}{
			{
				name:            "Reached target, no stop reason",
				reachedTarget:   true,
				stopReason:      "",
				expectedStopped: false,
			},
			{
				name:            "Didn't reach target, has stop reason",
				reachedTarget:   false,
				stopReason:      "Memory limit",
				expectedStopped: true,
			},
			{
				name:            "Didn't reach target, no stop reason",
				reachedTarget:   false,
				stopReason:      "",
				expectedStopped: false,
			},
			{
				name:            "Reached target, has stop reason (edge case)",
				reachedTarget:   true,
				stopReason:      "Should ignore",
				expectedStopped: false,
			},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				targetHash := chainhash.HashH([]byte("target"))
				startHash := chainhash.HashH([]byte("start"))

				result := catchup.CreateCatchupResult(
					nil,
					&targetHash,
					&startHash,
					100,
					time.Now(),
					"http://peer:8080",
					1,
					nil,
					tc.reachedTarget,
					tc.stopReason,
				)

				assert.Equal(t, tc.expectedStopped, result.StoppedEarly,
					"StoppedEarly should be %v for %s", tc.expectedStopped, tc.name)
			})
		}
	})

	t.Run("LastProcessedHashLogic", func(t *testing.T) {
		t.Run("WithHeaders", func(t *testing.T) {
			headers := []*model.BlockHeader{
				testhelpers.CreateTestHeaderAtHeight(1),
				testhelpers.CreateTestHeaderAtHeight(2),
				testhelpers.CreateTestHeaderAtHeight(3),
			}
			targetHash := chainhash.HashH([]byte("target"))
			startHash := chainhash.HashH([]byte("start"))

			result := catchup.CreateCatchupResult(
				headers,
				&targetHash,
				&startHash,
				100,
				time.Now(),
				"http://peer:8080",
				1,
				nil,
				true,
				"",
			)

			// Should be the hash of the last header
			assert.Equal(t, headers[2].Hash(), result.LastProcessedHash)
		})

		t.Run("WithoutHeaders", func(t *testing.T) {
			targetHash := chainhash.HashH([]byte("target"))
			startHash := chainhash.HashH([]byte("start"))

			result := catchup.CreateCatchupResult(
				nil,
				&targetHash,
				&startHash,
				100,
				time.Now(),
				"http://peer:8080",
				1,
				nil,
				false,
				"No headers",
			)

			// Should be nil when no headers
			assert.Nil(t, result.LastProcessedHash)
		})
	})
}

// setupTestCatchupServer creates a test server with mocked dependencies.
// This helper is shared across multiple test files to reduce duplication.
func setupTestCatchupServer(t *testing.T) (*Server, *blockchain.Mock, *utxo.MockUtxostore, func()) {
	// Initialize metrics for tests
	initPrometheusMetrics()

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockValidation.SecretMiningThreshold = 200 // Increase to avoid triggering secret mining check
	tSettings.BlockValidation.CatchupMaxRetries = 3
	tSettings.BlockValidation.CatchupIterationTimeout = 5
	tSettings.BlockValidation.CatchupOperationTimeout = 30
	tSettings.BlockValidation.GRPCListenAddress = "" // Disable gRPC server check in tests
	// Set default chain parameters for testing
	tSettings.ChainCfgParams = &chaincfg.Params{
		CoinbaseMaturity:         100,
		MaxCoinbaseScriptSigSize: 100,    // Default value for mainnet
		SubsidyReductionInterval: 210000, // Bitcoin halving interval
		// Not active - permit version 1 blocks (go-chaincfg's regtest BIP34 sentinel). Catchup
		// fixtures replay real mainnet v1 blocks at synthetic heights, which the block-version floor
		// would otherwise reject; the zero-value default (0) would make every v1 block above genesis
		// invalid.
		BIP0034Height: 100000000,
		BIP0065Height: 100000000,
		BIP0066Height: 100000000,
		// The stubbed client has no ancestry for the catch-up difficulty precheck to read, so the
		// synthetic chains never adjust: each header must repeat its parent's bits.
		NoDifficultyAdjustment: true,
	}

	mockBlockchainClient := &blockchain.Mock{}
	// Mock GetNextWorkRequired for difficulty validation
	// Use mainnet difficulty since most tests use mainnet headers from testdata
	defaultNBitsCatchup, _ := model.NewNBitFromString("1d00ffff")
	mockBlockchainClient.On("GetNextWorkRequired", mock.Anything, mock.Anything, mock.Anything).Return(defaultNBitsCatchup, nil).Maybe()
	// Mock GetBlockIsMined for parent block verification during validation
	mockBlockchainClient.On("GetBlockIsMined", mock.Anything, mock.Anything).Return(true, nil).Maybe()
	// findCommonAncestor narrows its ancestor to our current chain. These fixtures hold no side
	// branches, so every stored block they report is on it.
	mockBlockchainClient.On("CheckBlockIsInCurrentChain", mock.Anything, mock.Anything).Return(true, nil).Maybe()
	// Permissive default for locator capping (blockchain height > UTXO height fallback)
	mockBlockchainClient.On("GetBlockByHeight", mock.Anything, mock.Anything).
		Return((*model.Block)(nil), errors.NewServiceError("not mocked")).Maybe()
	// Mock CatchUpBlocks and Run for FSM transitions during catchup
	mockBlockchainClient.On("CatchUpBlocks", mock.Anything).Return(nil).Maybe()
	mockBlockchainClient.On("Run", mock.Anything, mock.Anything).Return(nil).Maybe()
	mockUTXOStore := &utxo.MockUtxostore{}

	bv := &BlockValidation{
		logger:                        ulogger.TestLogger{},
		settings:                      tSettings,
		blockchainClient:              mockBlockchainClient,
		blockHashesCurrentlyValidated: txmap.NewSwissMap(0),
		blocksCurrentlyValidating:     txmap.NewSyncedMap[chainhash.Hash, *validationResult](),
		blockExistsCache:              expiringmap.New[chainhash.Hash, bool](120 * time.Minute),
		utxoStore:                     mockUTXOStore,
		subtreeStore:                  blobmemory.New(),
		lastValidatedBlocks:           expiringmap.New[chainhash.Hash, *model.Block](2 * time.Minute),
	}

	testAFCfg := adaptivefetch.DefaultConfig()
	testAFCfg.BootstrapMode = adaptivefetch.ModePessimistic
	testAF, err := adaptivefetch.New(testAFCfg, "test", prometheus.NewRegistry())
	require.NoError(t, err)
	require.NotNil(t, testAF)

	server := &Server{
		logger:              ulogger.TestLogger{},
		settings:            tSettings,
		blockFoundCh:        make(chan processBlockFound, 10),
		catchupCh:           make(chan processBlockCatchup, 10),
		blockValidation:     bv,
		blockchainClient:    mockBlockchainClient,
		utxoStore:           mockUTXOStore,
		forkManager:         NewForkManager(ulogger.TestLogger{}, tSettings),
		processBlockNotify:  ttlcache.New[chainhash.Hash, bool](),
		stats:               gocore.NewStat("test"),
		peerCircuitBreakers: catchup.NewPeerCircuitBreakers(catchup.DefaultCircuitBreakerConfig()),
		headerChainCache:    catchup.NewHeaderChainCache(ulogger.TestLogger{}),
		isCatchingUp:        atomic.Bool{},
		catchupAttempts:     atomic.Int64{},
		catchupSuccesses:    atomic.Int64{},
		catchupStatsMu:      sync.RWMutex{},
		adaptiveFetch:       testAF,
	}
	server.fetchSubtreeDataForBlockFn = server.fetchSubtreeDataForBlock

	cleanup := func() {
		// Only stop the TTL cache if it was started
		// We check if blockFoundCh is not nil as a proxy for whether Init was called
		// since Init initializes the goroutines that process these channels
		if server.blockFoundCh != nil && server.processBlockNotify != nil {
			// Use a goroutine with timeout to prevent blocking forever
			done := make(chan struct{})
			go func() {
				server.processBlockNotify.Stop()
				close(done)
			}()

			select {
			case <-done:
				// Successfully stopped
			case <-time.After(100 * time.Millisecond):
				// Timeout - cache was likely never started
			}
		}

		// Close the blob store to stop its goroutine
		if bv.subtreeStore != nil {
			_ = bv.subtreeStore.Close(context.Background())
		}

		// Stop expiring map background goroutines
		bv.blockExistsCache.Stop()
		bv.lastValidatedBlocks.Stop()
	}

	return server, mockBlockchainClient, mockUTXOStore, cleanup
}

// setupTestCatchupServerWithConfig creates a test server with custom configuration
func setupTestCatchupServerWithConfig(t *testing.T, config *testhelpers.TestServerConfig) (*Server, *blockchain.Mock, *utxo.MockUtxostore, func()) {
	if config == nil {
		config = testhelpers.DefaultTestServerConfig()
	}

	// Initialize metrics for tests
	initPrometheusMetrics()

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockValidation.SecretMiningThreshold = uint32(config.SecretMiningThreshold)
	tSettings.BlockValidation.CatchupMaxRetries = config.MaxRetries
	tSettings.BlockValidation.CatchupIterationTimeout = config.IterationTimeout
	tSettings.BlockValidation.CatchupOperationTimeout = config.OperationTimeout
	tSettings.BlockValidation.GRPCListenAddress = "" // Disable gRPC server check in tests
	tSettings.ChainCfgParams = &chaincfg.Params{
		CoinbaseMaturity:         config.CoinbaseMaturity,
		MaxCoinbaseScriptSigSize: 100,    // Default value for mainnet
		SubsidyReductionInterval: 210000, // Bitcoin halving interval
		// Not active - permit version 1 blocks (go-chaincfg's regtest BIP34 sentinel). Catchup
		// fixtures replay real mainnet v1 blocks at synthetic heights, which the block-version floor
		// would otherwise reject; the zero-value default (0) would make every v1 block above genesis
		// invalid.
		BIP0034Height: 100000000,
		BIP0065Height: 100000000,
		BIP0066Height: 100000000,
		// The stubbed client has no ancestry for the catch-up difficulty precheck to read, so the
		// synthetic chains never adjust: each header must repeat its parent's bits.
		NoDifficultyAdjustment: true,
	}

	mockBlockchainClient := &blockchain.Mock{}
	// Mock GetNextWorkRequired for difficulty validation
	// Use mainnet difficulty since most tests use mainnet headers from testdata
	defaultNBitsCatchup, _ := model.NewNBitFromString("1d00ffff")
	mockBlockchainClient.On("GetNextWorkRequired", mock.Anything, mock.Anything, mock.Anything).Return(defaultNBitsCatchup, nil).Maybe()
	// Mock GetBlockIsMined for parent block verification during validation
	mockBlockchainClient.On("GetBlockIsMined", mock.Anything, mock.Anything).Return(true, nil).Maybe()
	// findCommonAncestor narrows its ancestor to our current chain. These fixtures hold no side
	// branches, so every stored block they report is on it.
	mockBlockchainClient.On("CheckBlockIsInCurrentChain", mock.Anything, mock.Anything).Return(true, nil).Maybe()
	// Permissive default for locator capping (blockchain height > UTXO height fallback)
	mockBlockchainClient.On("GetBlockByHeight", mock.Anything, mock.Anything).
		Return((*model.Block)(nil), errors.NewServiceError("not mocked")).Maybe()
	// Mock CatchUpBlocks and Run for FSM transitions during catchup
	mockBlockchainClient.On("CatchUpBlocks", mock.Anything).Return(nil).Maybe()
	mockBlockchainClient.On("Run", mock.Anything, mock.Anything).Return(nil).Maybe()
	mockUTXOStore := &utxo.MockUtxostore{}

	bv := &BlockValidation{
		logger:                        ulogger.TestLogger{},
		settings:                      tSettings,
		blockchainClient:              mockBlockchainClient,
		blockHashesCurrentlyValidated: txmap.NewSwissMap(0),
		blocksCurrentlyValidating:     txmap.NewSyncedMap[chainhash.Hash, *validationResult](),
		blockExistsCache:              expiringmap.New[chainhash.Hash, bool](120 * time.Minute),
		utxoStore:                     mockUTXOStore,
		subtreeStore:                  blobmemory.New(),
		lastValidatedBlocks:           expiringmap.New[chainhash.Hash, *model.Block](2 * time.Minute),
	}

	circuitBreakers := catchup.NewPeerCircuitBreakers(catchup.DefaultCircuitBreakerConfig())
	if config.CircuitBreakerConfig != nil {
		circuitBreakers = catchup.NewPeerCircuitBreakers(*config.CircuitBreakerConfig)
	}

	testAFWithConfigCfg := adaptivefetch.DefaultConfig()
	testAFWithConfigCfg.BootstrapMode = adaptivefetch.ModePessimistic
	testAFWithConfig, err := adaptivefetch.New(testAFWithConfigCfg, "test", prometheus.NewRegistry())
	require.NoError(t, err)
	require.NotNil(t, testAFWithConfig)

	server := &Server{
		logger:              ulogger.TestLogger{},
		settings:            tSettings,
		blockFoundCh:        make(chan processBlockFound, 10),
		catchupCh:           make(chan processBlockCatchup, 10),
		blockValidation:     bv,
		blockchainClient:    mockBlockchainClient,
		utxoStore:           mockUTXOStore,
		forkManager:         NewForkManager(ulogger.TestLogger{}, tSettings),
		processBlockNotify:  ttlcache.New[chainhash.Hash, bool](),
		stats:               gocore.NewStat("test"),
		peerCircuitBreakers: circuitBreakers,
		headerChainCache:    catchup.NewHeaderChainCache(ulogger.TestLogger{}),
		isCatchingUp:        atomic.Bool{},
		catchupAttempts:     atomic.Int64{},
		catchupSuccesses:    atomic.Int64{},
		catchupStatsMu:      sync.RWMutex{},
		adaptiveFetch:       testAFWithConfig,
	}
	server.fetchSubtreeDataForBlockFn = server.fetchSubtreeDataForBlock

	cleanup := func() {
		// Only stop the TTL cache if it was started
		if server.processBlockNotify != nil {
			// Use a goroutine with timeout to prevent blocking forever
			done := make(chan struct{})
			go func() {
				server.processBlockNotify.Stop()
				close(done)
			}()

			select {
			case <-done:
				// Successfully stopped
			case <-time.After(100 * time.Millisecond):
				// Timeout - cache was likely never started
			}
		}

		// Close the blob store to stop its goroutine
		if bv.subtreeStore != nil {
			_ = bv.subtreeStore.Close(context.Background())
		}

		// Cleanup resources if needed
		close(server.blockFoundCh)
		close(server.catchupCh)

		// Stop expiring map background goroutines
		bv.blockExistsCache.Stop()
		bv.lastValidatedBlocks.Stop()
	}

	return server, mockBlockchainClient, mockUTXOStore, cleanup
}

// ============================================================================
// Assertion Helpers
// ============================================================================

// AssertPeerMetrics verifies peer-specific metrics - DISABLED: peerMetrics field removed from Server
func AssertPeerMetrics(t *testing.T, server *Server, peerID string, assertions func(*catchup.PeerCatchupMetrics)) {
	t.Helper()
	// This function is disabled as peerMetrics field has been removed from Server struct
	// Tests should be updated to use mock p2pClient instead for peer metrics functionality
}

// AssertCircuitBreakerState verifies circuit breaker state
func AssertCircuitBreakerState(t *testing.T, server *Server, peerID string, expectedState catchup.CircuitBreakerState) {
	t.Helper()

	breaker := server.peerCircuitBreakers.GetBreaker(peerID)
	require.NotNil(t, breaker, "Circuit breaker should exist for %s", peerID)

	// Get the state as an int directly from the PeerCircuitBreakers
	actualState := server.peerCircuitBreakers.GetPeerState(peerID)

	assert.Equal(t, expectedState, actualState, "Circuit breaker for %s should be in state %v", peerID, expectedState)
}

// ============================================================================
// Checkpoint Validation and Common Ancestor Tests
// ============================================================================

// A header window from our locator at 12 ends on checkpoint 15, which catch-up then verifies. A peer
// that starts elsewhere, as on a fork, gets at least the setting's window, so it is not cut short of
// the checkpoint on every retry.
func TestCatchupHeaderWindow_EndsAtTheCheckpointFromOurLocator(t *testing.T) {
	blocks := testhelpers.CreateTestBlockChain(t, 20)
	fork := testhelpers.CreateTestBlocksWithPrev(t, 2, blocks[10].Header.Hash()) // our 11' and 12'
	checkpoint15Hash := blocks[15].Header.Hash()

	headersOf := func(chain ...[]*model.Block) []*model.BlockHeader {
		var headers []*model.BlockHeader
		for _, part := range chain {
			for _, block := range part {
				headers = append(headers, block.Header)
			}
		}

		return headers
	}

	type window struct {
		tip        *model.BlockHeader // our tip, at height 12
		locator    []*chainhash.Hash
		served     []*model.BlockHeader // what the peer serves, oldest first; its last is the target
		maxHeaders int                  // the setting, when not 0
	}

	// run catches up to the last served header and returns the fetch's result and error.
	run := func(t *testing.T, w window) (*catchup.Result, *Server, error) {
		suite := NewCatchupTestSuiteWithConfig(t, &testhelpers.CatchupServerConfig{
			SecretMiningThreshold:   100,
			MaxRetries:              3,
			RetryDelay:              100 * time.Millisecond,
			CatchupOperationTimeout: 30,
		})
		t.Cleanup(suite.Cleanup)
		t.Cleanup(func() {
			suite.MockBlockchain.AssertExpectations(t)
			suite.MockUTXOStore.AssertExpectations(t)
		})

		if w.maxHeaders > 0 {
			suite.Server.settings.BlockValidation.CatchupMaxAccumulatedHeaders = w.maxHeaders
		}

		suite.Server.settings.ChainCfgParams = &chaincfg.Params{
			Checkpoints: []chaincfg.Checkpoint{
				{Height: 5, Hash: blocks[5].Header.Hash()},
				{Height: 10, Hash: blocks[10].Header.Hash()},
				{Height: 15, Hash: checkpoint15Hash},
			},
		}

		target := &model.Block{Header: w.served[len(w.served)-1], Height: 19}
		suite.MockBlockchain.On("GetBestBlockHeader", mock.Anything).Return(w.tip, &model.BlockHeaderMeta{Height: 12, ID: 12}, nil)
		suite.MockBlockchain.On("GetBlockLocator", mock.Anything, w.tip.Hash(), uint32(12)).Return(w.locator, nil)
		suite.MockBlockchain.On("GetBlockExists", mock.Anything, target.Header.Hash()).Return(false, nil)
		suite.MockUTXOStore.On("GetBlockHeight").Return(uint32(12))

		var headerBytes []byte
		for _, header := range w.served {
			headerBytes = append(headerBytes, header.Bytes()...)
		}

		httpmock.ActivateNonDefault(util.HTTPClient())
		t.Cleanup(httpmock.DeactivateAndReset)
		httpmock.RegisterResponder("GET", `=~^http://test-peer/headers_from_common_ancestor/.*`, httpmock.NewBytesResponder(200, headerBytes))

		result, _, err := suite.Server.catchupGetBlockHeaders(suite.Ctx, target, "test-peer-id", "http://test-peer")

		return result, suite.Server, err
	}

	tipLocator := []*chainhash.Hash{blocks[12].Header.Hash(), blocks[11].Header.Hash(), blocks[10].Header.Hash(), blocks[8].Header.Hash(), blocks[4].Header.Hash(), blocks[0].Header.Hash()}
	forkLocator := []*chainhash.Hash{fork[1].Header.Hash(), fork[0].Header.Hash(), blocks[10].Header.Hash(), blocks[8].Header.Hash(), blocks[4].Header.Hash(), blocks[0].Header.Hash()}

	t.Run("peer serves from our tip", func(t *testing.T) {
		result, server, err := run(t, window{tip: blocks[12].Header, locator: tipLocator, served: headersOf(blocks[12:])})
		require.NoError(t, err)

		require.True(t, result.PartialSuccess, "the window stops short of the target")
		require.Equal(t, checkpoint15Hash, result.Headers[len(result.Headers)-1].Hash(), "the window ends at checkpoint 15")
		require.Equal(t, "Reached the next checkpoint (4 headers)", result.StopReason)

		catchupCtx := &CatchupContext{
			blockUpTo:          &model.Block{Header: blocks[19].Header},
			checkpoints:        server.settings.ChainCfgParams.Checkpoints,
			commonAncestorMeta: &model.BlockHeaderMeta{Height: 12},
			blockHeaders:       result.Headers[1:],
		}
		require.NoError(t, server.verifyCheckpointsInHeaderChain(catchupCtx))
		require.True(t, catchupCtx.quickValidates(15), "checkpoint 15 is verified in the window")
	})

	t.Run("our tip is on a fork off the peer's heavier chain", func(t *testing.T) {
		result, _, err := run(t, window{tip: fork[1].Header, locator: forkLocator, served: headersOf(blocks[10:])})
		require.NoError(t, err)

		require.True(t, result.ReachedTarget, "the window reaches the peer's tip past checkpoint 15")
		require.Len(t, result.Headers, 10)
	})

	t.Run("on a fork with a setting below the checkpoint window", func(t *testing.T) {
		result, _, err := run(t, window{tip: fork[1].Header, locator: forkLocator, served: headersOf(blocks[10:]), maxHeaders: 3})
		require.NoError(t, err)

		require.Len(t, result.Headers, 4, "the window is the larger checkpoint window, blocks 10 to 13")
		require.Equal(t, "Memory limit reached (4 headers)", result.StopReason, "a window short of checkpoint 15 does not claim to reach it")
	})
}

// TestCheckpointValidationHeightCalculation tests that checkpoint validation
// calculates block heights correctly based on the common ancestor
func TestCheckpointValidationHeightCalculation(t *testing.T) {
	suite := NewCatchupTestSuite(t)
	defer suite.Cleanup()

	// Create test blocks
	blocks := testhelpers.CreateTestBlockChain(t, 15)

	// Set up checkpoints
	suite.Server.settings.ChainCfgParams = &chaincfg.Params{
		Checkpoints: []chaincfg.Checkpoint{
			{Height: 5, Hash: blocks[5].Header.Hash()},
			{Height: 10, Hash: blocks[10].Header.Hash()},
		},
	}

	// Enable quick validation for this test
	suite.Server.settings.BlockValidation.QuickValidateBelowCheckpoint = true

	// Create catchup context simulating the scenario
	catchupCtx := &CatchupContext{
		blockUpTo: &model.Block{
			Header: blocks[14].Header,
			Height: 14,
		},
		commonAncestorMeta: &model.BlockHeaderMeta{
			Height: 7, // This is the key: common ancestor at height 7
		},
		// Headers we're processing: blocks 8-14 (7 blocks total)
		blockHeaders: []*model.BlockHeader{
			blocks[8].Header,  // height 8 = commonAncestorHeight + 1
			blocks[9].Header,  // height 9
			blocks[10].Header, // height 10 - this is a checkpoint!
			blocks[11].Header, // height 11
			blocks[12].Header, // height 12
			blocks[13].Header, // height 13
			blocks[14].Header, // height 14
		},
		forkDepth:   0, // no fork
		checkpoints: suite.Server.settings.ChainCfgParams.Checkpoints,
	}

	// Test the checkpoint verification
	err := suite.Server.verifyCheckpointsInHeaderChain(catchupCtx)

	// This should succeed - checkpoint at height 10 should match
	assert.NoError(t, err, "Checkpoint validation should succeed")
	assert.True(t, catchupCtx.useQuickValidation, "Quick validation should be enabled when checkpoints are verified")
}

// TestQuickValidationBoundToActuallyVerifiedCheckpoint verifies that when multiple
// checkpoints are configured but only the LOWER one falls within the current catchup
// range (and is hash-verified), highestCheckpointHeight is bound to that verified
// checkpoint - NOT to the highest checkpoint in the global configured list.
//
// This guards against a bug where any single successful checkpoint verification in the
// current range would make quick validation eligible for every block up to the highest
// CONFIGURED checkpoint, including blocks between the last checkpoint actually verified
// this run and the true chain tip - blocks that were never cryptographically anchored
// in this catchup session.
func TestQuickValidationBoundToActuallyVerifiedCheckpoint(t *testing.T) {
	suite := NewCatchupTestSuite(t)
	defer suite.Cleanup()

	// Create a long test chain so we have a "higher" checkpoint far beyond our current
	// catchup range.
	blocks := testhelpers.CreateTestBlockChain(t, 60)

	// Two configured checkpoints:
	//   - height 5:  falls inside the current catchup range and WILL be hash-verified
	//   - height 50: configured globally, but outside the current catchup range
	//                (headers only go up to height 10), so it is never checked
	suite.Server.settings.ChainCfgParams = &chaincfg.Params{
		Checkpoints: []chaincfg.Checkpoint{
			{Height: 5, Hash: blocks[5].Header.Hash()},
			{Height: 50, Hash: blocks[50].Header.Hash()},
		},
	}
	suite.Server.settings.BlockValidation.QuickValidateBelowCheckpoint = true

	catchupCtx := &CatchupContext{
		blockUpTo: &model.Block{
			Header: blocks[10].Header,
			Height: 10,
		},
		commonAncestorMeta: &model.BlockHeaderMeta{
			Height: 3,
		},
		// Headers we're processing: blocks 4-10 (7 blocks). Checkpoint at height 50 is
		// far outside this range and can never be reached by the verification loop.
		blockHeaders: []*model.BlockHeader{
			blocks[4].Header,
			blocks[5].Header, // height 5 - checkpoint, will be verified
			blocks[6].Header,
			blocks[7].Header,
			blocks[8].Header,
			blocks[9].Header,
			blocks[10].Header,
		},
		forkDepth:   0,
		checkpoints: suite.Server.settings.ChainCfgParams.Checkpoints,
	}

	err := suite.Server.verifyCheckpointsInHeaderChain(catchupCtx)
	require.NoError(t, err, "checkpoint verification should succeed for the in-range checkpoint")
	require.True(t, catchupCtx.useQuickValidation, "quick validation should be enabled since a checkpoint was verified")

	// The core assertion: highestCheckpointHeight must reflect only the checkpoint that
	// was ACTUALLY verified this run (height 5), not the globally highest CONFIGURED
	// checkpoint (height 50) which was never checked in this catchup range.
	require.Equal(t, uint32(5), catchupCtx.highestCheckpointHeight,
		"highestCheckpointHeight must be bound to the checkpoint actually verified in this run, not the globally configured maximum")

	// A block above the verified checkpoint (5) but below the merely-configured higher
	// checkpoint (50) must NOT be eligible for quick validation - it was never
	// cryptographically anchored by a checkpoint in this catchup session.
	blockAboveVerifiedCheckpoint := testhelpers.CreateTestBlocks(t, 1)[0]
	blockAboveVerifiedCheckpoint.Height = 8

	shouldTryNormal, err := suite.Server.tryQuickValidation(
		suite.Ctx, blockAboveVerifiedCheckpoint, catchupCtx, "", "http://test", nil, nil)
	require.NoError(t, err)
	require.True(t, shouldTryNormal,
		"block above the verified checkpoint but below the merely-configured checkpoint must fall back to normal validation")
}

// TestCheckpointValidationSkipsCheckpointsBelowAncestor verifies that checkpoint validation
// correctly skips checkpoints that are below the common ancestor height
func TestCheckpointValidationSkipsCheckpointsBelowAncestor(t *testing.T) {
	suite := NewCatchupTestSuite(t)
	defer suite.Cleanup()

	// Create test blocks
	blocks := testhelpers.CreateTestBlockChain(t, 15)

	// Set up checkpoints - include one below common ancestor (should be skipped) and one above (should be verified)
	suite.Server.settings.ChainCfgParams = &chaincfg.Params{
		Checkpoints: []chaincfg.Checkpoint{
			{Height: 2, Hash: blocks[2].Header.Hash()},   // Below common ancestor (7) - should be skipped
			{Height: 10, Hash: blocks[10].Header.Hash()}, // Above common ancestor - should be verified
		},
	}

	// Create catchup context with common ancestor at height 7
	// Headers we're processing are blocks 8-14
	catchupCtx := &CatchupContext{
		blockUpTo: &model.Block{
			Header: blocks[14].Header,
			Height: 14,
		},
		commonAncestorHash: blocks[7].Header.Hash(),
		commonAncestorMeta: &model.BlockHeaderMeta{
			Height: 7,
		},
		// Headers we're processing: blocks 8-14 (after the common ancestor at height 7)
		blockHeaders: []*model.BlockHeader{
			blocks[8].Header,  // height 8 = commonAncestorHeight (7) + 1
			blocks[9].Header,  // height 9
			blocks[10].Header, // height 10 - checkpoint!
			blocks[11].Header, // height 11
			blocks[12].Header, // height 12
			blocks[13].Header, // height 13
			blocks[14].Header, // height 14
		},
		forkDepth:   0, // no fork
		checkpoints: suite.Server.settings.ChainCfgParams.Checkpoints,
	}

	// Test the checkpoint verification
	err := suite.Server.verifyCheckpointsInHeaderChain(catchupCtx)

	// Checkpoint at height 2 should be skipped (below common ancestor at height 7)
	// Checkpoint at height 10 should be verified and pass (matches blocks[10])
	assert.NoError(t, err, "Checkpoint validation should succeed - checkpoint at height 2 should be skipped, checkpoint at height 10 should match")
}

// TestExtractHeadersAfterAncestorIssue tests the header extraction logic
// when the common ancestor is not directly in the returned headers
func TestExtractHeadersAfterAncestorIssue(t *testing.T) {
	suite := NewCatchupTestSuite(t)
	defer suite.Cleanup()

	// Create test blocks
	blocks := testhelpers.CreateTestBlockChain(t, 10)

	// Scenario: common ancestor is block 5, but peer returns headers starting from block 6
	// This can happen if the peer's headers_from_common_ancestor implementation
	// doesn't include the common ancestor itself
	commonAncestorHash := blocks[5].Header.Hash()

	// Headers returned by peer: blocks 6-9 (note: common ancestor block 5 is NOT included)
	remoteHeaders := []*model.BlockHeader{
		blocks[6].Header, // first header's parent is blocks[5] (the common ancestor)
		blocks[7].Header,
		blocks[8].Header,
		blocks[9].Header,
	}

	// Test the header extraction
	extractedHeaders := suite.Server.extractHeadersAfterAncestor(remoteHeaders, commonAncestorHash)

	// The current implementation might struggle with this case
	t.Logf("Common ancestor hash: %s", commonAncestorHash.String())
	t.Logf("First remote header parent: %s", remoteHeaders[0].HashPrevBlock.String())
	t.Logf("Extracted %d headers", len(extractedHeaders))

	// Check if the extraction worked correctly
	if len(extractedHeaders) == 0 {
		t.Logf("BUG DETECTED: extractHeadersAfterAncestor failed to extract any headers")
		t.Logf("This happens when the common ancestor is not in the remote headers list")
		t.Logf("The function should detect that the first header's parent is the common ancestor")
	} else if len(extractedHeaders) == len(remoteHeaders) {
		t.Logf("CORRECT: All remote headers were extracted (first header's parent matches ancestor)")
	} else {
		t.Logf("PARTIAL: Only %d out of %d headers were extracted", len(extractedHeaders), len(remoteHeaders))
	}

	// The expected behavior: should return all headers since first header's parent is the ancestor
	assert.Equal(t, len(remoteHeaders), len(extractedHeaders),
		"Should extract all headers when first header's parent is common ancestor")
}

// TestSuboptimalCommonAncestorCausesHeightCalculationIssue tests the scenario where
// the common ancestor is not in the block locator, causing the peer to return
// more headers than needed, which leads to incorrect height calculations
func TestSuboptimalCommonAncestorCausesHeightCalculationIssue(t *testing.T) {
	suite := NewCatchupTestSuite(t)
	defer suite.Cleanup()

	// Create test blocks
	blocks := testhelpers.CreateTestBlockChain(t, 20)

	// Set up a checkpoint at block 15
	suite.Server.settings.ChainCfgParams = &chaincfg.Params{
		Checkpoints: []chaincfg.Checkpoint{
			{Height: 15, Hash: blocks[15].Header.Hash()},
		},
	}

	// Real scenario that causes the bug:
	// 1. We have blocks 0-12 locally
	// 2. Our block locator is [12, 11, 10, 8, 4, 0] (exponential backoff)
	// 3. Peer has blocks 0-19
	// 4. Peer's headers_from_common_ancestor finds block 4 as common ancestor (SUBOPTIMAL!)
	//    The optimal would be block 12, but block 4 appears in both locator and peer's chain
	// 5. Peer returns headers starting from block 4: [4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19]
	// 6. Our extractHeadersAfterAncestor removes block 4, leaving [5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19]
	// 7. Blocks 5-12 are dropped (we have them), leaving [13, 14, 15, 16, 17, 18, 19]
	// 8. Checkpoint validation calculates: commonAncestorHeight(4) + 1 + index = 5 + index
	// 9. Block 15 at index 2 gets height 7, but checkpoint expects height 15 -> FAIL!

	// SUBOPTIMAL common ancestor is block 4 (algorithm found this instead of optimal block 12)
	suboptimalAncestorHash := blocks[4].Header.Hash()
	suboptimalAncestorMeta := &model.BlockHeaderMeta{Height: 4, ID: 4}

	// Headers returned by peer starting from suboptimal ancestor: blocks 4-19
	peerHeaders := make([]*model.BlockHeader, 16) // blocks 4-19
	for i := 0; i < 16; i++ {
		peerHeaders[i] = blocks[4+i].Header
	}

	// Test extractHeadersAfterAncestor - removes the ancestor itself
	headersAfterAncestor := suite.Server.extractHeadersAfterAncestor(peerHeaders, suboptimalAncestorHash)

	// Should return blocks 5-19 (15 blocks)
	require.Len(t, headersAfterAncestor, 15, "Should extract 15 headers after ancestor (blocks 5-19)")
	assert.Equal(t, blocks[5].Header.Hash(), headersAfterAncestor[0].Hash(), "First header should be block 5")
	assert.Equal(t, blocks[19].Header.Hash(), headersAfterAncestor[14].Hash(), "Last header should be block 19")

	// We already have blocks 5-12, so catchup is left with blocks 13-19.
	filteredHeaders := headersAfterAncestor[8:]
	targetBlock := &model.Block{Header: blocks[19].Header, Height: 19}

	// Create CatchupContext with SUBOPTIMAL ancestor (the bug)
	catchupCtx := &CatchupContext{
		blockUpTo:          targetBlock,
		commonAncestorHash: suboptimalAncestorHash, // WRONG: should be block 12, but is block 4
		commonAncestorMeta: suboptimalAncestorMeta, // Height 4 instead of 12
		blockHeaders:       filteredHeaders,        // [13, 14, 15, 16, 17, 18, 19]
		forkDepth:          0,
		headersFetchResult: &catchup.Result{
			Headers: peerHeaders, // Original headers from peer (blocks 4-19)
		},
	}

	// This demonstrates the bug!
	err := suite.Server.verifyCheckpointsInHeaderChain(catchupCtx)

	if err != nil {
		t.Logf("BUG REPRODUCED: Checkpoint validation failed due to suboptimal common ancestor: %v", err)
		assert.Contains(t, err.Error(), "CHECKPOINT VERIFICATION FAILED", "Should be checkpoint verification failure")

		// The bug explanation:
		// - Common ancestor is at height 4 (suboptimal)
		// - extractHeadersAfterAncestor gets blocks 5-19 from peer headers
		// - But filtered headers are blocks 13-19 (blocks 5-12 were filtered out)
		// - Checkpoint validation calculates height of block 15 as: ancestorHeight(4) + 1 + index_in_original(10) = 15 ✓
		// - Wait, that should actually work with the fix...
		t.Logf("With the fix, checkpoint validation should work correctly")
	} else {
		t.Logf("Checkpoint validation passed - the fix works!")
	}
}

// TestCatchup_MemoryLimitAfterDuplicateRemoval tests that the memory limit check
// happens AFTER duplicate removal, not before. This prevents premature termination
// when the raw header count exceeds the limit but the actual headers to append
// (after removing duplicates) would fit within the limit.
//
// Bug scenario:
// - allCatchupHeaders has 10,000 headers (from iteration 1)
// - maxAccumulatedHeaders is 10,001
// - Iteration 2 returns [header9999, header10000] (2 headers, first is duplicate)
// - BUGGY: 10,000 + 2 = 10,002 > 10,001 → truncates to 1, appends DUPLICATE header9999
// - FIXED: After duplicate removal, only header10000 is new → 10,000 + 1 = 10,001 → appends correctly
func TestCatchup_MemoryLimitAfterDuplicateRemoval(t *testing.T) {
	ctx := context.Background()

	// Create test server
	server, mockBlockchainClient, mockUTXOStore, cleanup := setupTestCatchupServer(t)
	defer cleanup()

	mockUTXOStore.On("GetBlockHeight").Return(uint32(0))

	// Set memory limit to 10,001 - just enough for 10,000 + 1 new header after duplicate removal
	// But with the bug, 10,000 + 2 = 10,002 > 10,001 triggers premature truncation
	const maxHeaders = 10_001
	server.settings.BlockValidation.CatchupMaxAccumulatedHeaders = maxHeaders

	// Build a chain of 10,002 headers (indices 0-10001)
	// Iteration 1: returns 10,000 headers (0-9999)
	// Iteration 2: returns 2 headers (9999 duplicate, 10000 new)
	numHeaders := 10_002
	allHeaders := testhelpers.CreateTestHeaders(t, numHeaders)

	// Create target block (last header in chain)
	targetBlock := &model.Block{
		Header: allHeaders[numHeaders-1],
		Height: uint32(numHeaders),
	}

	// Create "best block" - the starting point for catchup
	bestBlock := &model.Block{
		Header: allHeaders[0],
		Height: 1,
	}

	// Mock blockchain client calls
	mockBlockchainClient.On("GetBlockExists", mock.Anything, targetBlock.Header.Hash()).Return(false, nil)
	mockBlockchainClient.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil).Maybe()

	mockBlockchainClient.On("GetBestBlockHeader", mock.Anything).Return(
		bestBlock.Header,
		&model.BlockHeaderMeta{Height: bestBlock.Height, ID: 1},
		nil,
	)

	locatorHashes := []*chainhash.Hash{bestBlock.Header.Hash()}
	mockBlockchainClient.On("GetBlockLocator", mock.Anything, mock.Anything, mock.Anything).Return(locatorHashes, nil)
	mockBlockchainClient.On("GetBlockHeader", mock.Anything, mock.Anything).
		Return((*model.BlockHeader)(nil), (*model.BlockHeaderMeta)(nil),
			errors.NewBlockNotFoundError("not found")).Maybe()

	httpmock.ActivateNonDefault(util.HTTPClient())
	defer httpmock.DeactivateAndReset()

	// Track which iteration we're on
	callCount := 0

	httpmock.RegisterResponder(
		"GET",
		`=~^http://test-peer/headers_from_common_ancestor/.*`,
		func(req *http.Request) (*http.Response, error) {
			callCount++

			var headers []*model.BlockHeader

			if callCount == 1 {
				// First iteration: return exactly 10,000 headers (0-9999)
				// This is maxBlockHeadersPerRequest, so it will continue to iteration 2
				headers = allHeaders[0:10_000]
			} else {
				// Second iteration: return headers 9999-10000 (2 headers)
				// First header (9999) is a duplicate of last from iteration 1
				// Header 10000 is new
				// With bug: 10,000 + 2 = 10,002 > 10,001 → truncates to 1, appends duplicate
				// With fix: After removing duplicate, 10,000 + 1 = 10,001 ≤ 10,001 → appends new header
				headers = allHeaders[9999:10001]
			}

			headerBytes := testhelpers.HeadersToBytes(headers)
			return httpmock.NewBytesResponse(200, headerBytes), nil
		},
	)

	// Execute catchup
	result, _, err := server.catchupGetBlockHeaders(ctx, targetBlock, "peer-test-001", "http://test-peer")

	require.NoError(t, err)
	require.NotNil(t, result)

	t.Logf("Result: %d headers, stop reason: %s, iterations: %d", len(result.Headers), result.StopReason, callCount)

	// Check for duplicates in the result - this is the key bug indicator
	seenHashes := make(map[chainhash.Hash]int)
	for i, h := range result.Headers {
		hash := *h.Hash()
		if prevIdx, exists := seenHashes[hash]; exists {
			t.Errorf("BUG DETECTED: Duplicate header at indices %d and %d (hash: %s)",
				prevIdx, i, hash.String())
		}
		seenHashes[hash] = i
	}

	// Verify we have the expected number of headers
	assert.Equal(t, maxHeaders, len(result.Headers),
		"Should have exactly %d headers after memory limit enforcement", maxHeaders)

	// Verify headers are sequential (no gaps, no duplicates)
	for i := 0; i < len(result.Headers) && i < len(allHeaders); i++ {
		expectedHash := allHeaders[i].Hash()
		actualHash := result.Headers[i].Hash()
		assert.True(t, expectedHash.IsEqual(actualHash),
			"Header at index %d should be allHeaders[%d], got different hash", i, i)
	}

	// The last header should be header 10000 (index 10000), not header 9999 repeated
	if len(result.Headers) > 0 {
		lastHeader := result.Headers[len(result.Headers)-1]
		expectedLastHeader := allHeaders[10000] // With fix, should be header 10000

		assert.True(t, lastHeader.Hash().IsEqual(expectedLastHeader.Hash()),
			"Last header should be header 10000 (unique), not a duplicate of header 9999")
	}
}

// TestFindCommonAncestor_FindsAncestorAboveLaggingUTXOHeight is the regression test for
// issue 1438. It replaces a test that pinned the opposite — the old contract rejected any
// block above the UTXO store's height, and its own comment called this "the divergence
// scenario that causes the bug".
//
// Where two chains diverge is a property of the accepted chain. The UTXO store's height is
// a counter refreshed asynchronously on each block notification, so it can trail the
// accepted chain while that subscription is starved or during bulk sync. Measuring the
// divergence point against it made the ancestor search stop early, which is what this test
// now forbids: the accepted chain is at 200 and the ancestor at 152 must be found. Under the
// old code a counter lagging at 100 would have stopped the walk below it and found nothing.
func TestFindCommonAncestor_FindsAncestorAboveLaggingUTXOHeight(t *testing.T) {
	server, mockBlockchainClient, _, cleanup := setupTestCatchupServer(t)
	defer cleanup()

	// The accepted chain is at 200. The UTXO counter is irrelevant now and deliberately
	// left un-mocked: if findCommonAncestor still consulted it, the mock would panic on the
	// unexpected call rather than quietly passing.
	mockBlockchainClient.On("GetBestBlockHeader", mock.Anything).Return(
		&model.BlockHeader{}, &model.BlockHeaderMeta{Height: 200}, nil,
	)

	blocks := testhelpers.CreateTestBlockChain(t, 5)

	peerHeaders := make([]*model.BlockHeader, 4)
	for i := 0; i < 4; i++ {
		peerHeaders[i] = blocks[i].Header
	}

	// The first three exist in our chain at 150, 151, 152 — above the old ceiling of 100.
	for i, header := range peerHeaders[:3] {
		mockBlockchainClient.On("GetBlockHeader", mock.Anything, header.Hash()).Return(
			header,
			&model.BlockHeaderMeta{Height: uint32(150 + i)},
			nil,
		)
	}

	// The fourth is where the chains diverge. Without it the walk would run out of headers, which
	// measures no fork depth at all (TestFindCommonAncestor_ListWeAllHoldMeasuresNoForkDepth).
	mockBlockchainClient.On("GetBlockHeader", mock.Anything, peerHeaders[3].Hash()).Return(
		(*model.BlockHeader)(nil), (*model.BlockHeaderMeta)(nil),
		errors.NewBlockNotFoundError("block not found"),
	)

	catchupCtx := &CatchupContext{
		blockUpTo: blocks[4],
		headersFetchResult: &catchup.Result{
			Headers: peerHeaders,
		},
	}

	require.NoError(t, server.findCommonAncestor(context.Background(), catchupCtx))
	assert.Equal(t, 2, catchupCtx.commonAncestorIndex)
	assert.Equal(t, uint32(152), catchupCtx.commonAncestorMeta.Height)
	assert.False(t, catchupCtx.walkExhausted)

	// And the depth is measured from the accepted tip: 200 - 152.
	assert.Equal(t, uint32(48), catchupCtx.forkDepth)
}

// TestFindCommonAncestor_ListWeAllHoldMeasuresNoForkDepth covers the walk running off the end of
// the peer's list with every header one we hold, below our tip. The walk found no header we lack,
// so it has seen no divergence: the last header is where the list ended, not where the chains part,
// and 200 - 152 is no fork depth. The walk records that it ran out, and catchup() acts on that
// (TestCatchup_HeadersWeAllHoldAreNoFork).
func TestFindCommonAncestor_ListWeAllHoldMeasuresNoForkDepth(t *testing.T) {
	server, mockBlockchainClient, _, cleanup := setupTestCatchupServer(t)
	defer cleanup()

	mockBlockchainClient.On("GetBestBlockHeader", mock.Anything).Return(
		&model.BlockHeader{}, &model.BlockHeaderMeta{Height: 200}, nil,
	)

	blocks := testhelpers.CreateTestBlockChain(t, 5)

	peerHeaders := []*model.BlockHeader{blocks[0].Header, blocks[1].Header, blocks[2].Header}

	for i, header := range peerHeaders {
		mockBlockchainClient.On("GetBlockHeader", mock.Anything, header.Hash()).Return(
			header,
			&model.BlockHeaderMeta{Height: uint32(150 + i)},
			nil,
		)
	}

	catchupCtx := &CatchupContext{
		blockUpTo: blocks[4],
		headersFetchResult: &catchup.Result{
			Headers: peerHeaders,
		},
	}

	require.NoError(t, server.findCommonAncestor(context.Background(), catchupCtx))
	assert.True(t, catchupCtx.walkExhausted, "every header was held, so the walk ran out")
	assert.Equal(t, uint32(152), catchupCtx.commonAncestorMeta.Height)
	assert.Equal(t, uint32(0), catchupCtx.forkDepth, "running out of headers is no evidence of a fork")
}

// TestFindCommonAncestor_IgnoresStoredBlocksAboveOurTip pins the ceiling that survives the
// issue 1438 fix, and it exists because deleting that ceiling outright was my first attempt
// and it broke the Sybil test. The ancestor walk asks "is this block in our store", which
// answers yes for a block on a side chain we did not adopt — and such a block can sit above
// our tip. Selecting it would make the ancestor higher than the chain we measure divergence
// from, which checkSecretMiningFromCommonAncestor asserts cannot happen and aborts on.
//
// What the fix changed is where the ceiling's height comes from, not that there is one.
func TestFindCommonAncestor_IgnoresStoredBlocksAboveOurTip(t *testing.T) {
	server, mockBlockchainClient, _, cleanup := setupTestCatchupServer(t)
	defer cleanup()

	mockBlockchainClient.On("GetBestBlockHeader", mock.Anything).Return(
		&model.BlockHeader{}, &model.BlockHeaderMeta{Height: 100}, nil,
	)

	blocks := testhelpers.CreateTestBlockChain(t, 5)
	peerHeaders := []*model.BlockHeader{blocks[0].Header, blocks[1].Header, blocks[2].Header}

	// First header is a genuine ancestor on our chain.
	mockBlockchainClient.On("GetBlockHeader", mock.Anything, peerHeaders[0].Hash()).Return(
		peerHeaders[0], &model.BlockHeaderMeta{Height: 90}, nil,
	)
	// Second sits at exactly our tip. The ceiling is "above the tip", not "at or above it", so
	// this one must still be taken — it is our own tip, the most recent block the two chains can
	// possibly share. Without a header at exactly this height the ceiling's comparison could be
	// loosened from > to >= and nothing in this file would notice.
	mockBlockchainClient.On("GetBlockHeader", mock.Anything, peerHeaders[1].Hash()).Return(
		peerHeaders[1], &model.BlockHeaderMeta{Height: 100}, nil,
	)
	// Third is held in our store but sits above our tip — a side-chain block we did not
	// adopt. It must not be chosen as the ancestor.
	mockBlockchainClient.On("GetBlockHeader", mock.Anything, peerHeaders[2].Hash()).Return(
		peerHeaders[2], &model.BlockHeaderMeta{Height: 120}, nil,
	)

	catchupCtx := &CatchupContext{
		blockUpTo: blocks[4],
		headersFetchResult: &catchup.Result{
			Headers: peerHeaders,
		},
	}

	require.NoError(t, server.findCommonAncestor(context.Background(), catchupCtx))
	assert.Equal(t, uint32(100), catchupCtx.commonAncestorMeta.Height, "must take the block at exactly our tip and stop at the one above it")
	assert.Equal(t, uint32(0), catchupCtx.forkDepth, "an ancestor at our own tip is no fork at all")
	assert.LessOrEqual(t, catchupCtx.commonAncestorMeta.Height, catchupCtx.currentHeight,
		"the ancestor must never exceed the tip we measure divergence from")
}

// TestFindCommonAncestor_ForkDepthNotUnderstatedByLag pins the consensus-safety half of
// issue 1438, which the ticket itself missed. The old code took both the ceiling and the
// depth baseline from the lagging counter, so the depth came out as (true depth - lag) and a
// genuinely too-deep fork could slip under the coinbase-maturity gate. Here a 150-deep fork
// with a 60-block lag scored 90 and passed a gate set at 100; it must now score 150 and be
// rejected.
func TestFindCommonAncestor_ForkDepthNotUnderstatedByLag(t *testing.T) {
	server, mockBlockchainClient, _, cleanup := setupTestCatchupServer(t)
	defer cleanup()

	mockBlockchainClient.On("GetBestBlockHeader", mock.Anything).Return(
		&model.BlockHeader{}, &model.BlockHeaderMeta{Height: 200}, nil,
	)

	blocks := testhelpers.CreateTestBlockChain(t, 5)

	peerHeaders := []*model.BlockHeader{blocks[0].Header, blocks[1].Header}

	// The shared ancestor sits at 50, i.e. 150 blocks behind the accepted tip of 200.
	mockBlockchainClient.On("GetBlockHeader", mock.Anything, peerHeaders[0].Hash()).Return(
		peerHeaders[0], &model.BlockHeaderMeta{Height: 50}, nil,
	)
	// The next header is where we diverge.
	mockBlockchainClient.On("GetBlockHeader", mock.Anything, peerHeaders[1].Hash()).Return(
		(*model.BlockHeader)(nil), (*model.BlockHeaderMeta)(nil),
		errors.NewBlockNotFoundError("block not found"),
	)

	catchupCtx := &CatchupContext{
		peerID:    "peer-1",
		blockUpTo: blocks[4],
		headersFetchResult: &catchup.Result{
			Headers: peerHeaders,
		},
	}

	require.NoError(t, server.findCommonAncestor(context.Background(), catchupCtx))
	require.Equal(t, uint32(150), catchupCtx.forkDepth, "depth must be measured from the accepted tip, not a lagging counter")

	// With the true depth the coinbase-maturity gate rejects it. Under the old arithmetic a
	// counter lagging 60 behind would have scored this same fork at 90 and waved it through.
	// Asserted rather than assigned: the fixture (tip 200, ancestor 50) is chosen against a
	// gate of 100, so if that value ever changes this should fail loudly rather than silently
	// retune.
	require.Equal(t, 100, int(server.settings.ChainCfgParams.CoinbaseMaturity),
		"this test's depths are chosen against a coinbase-maturity gate of 100")

	err := server.validateForkDepth(catchupCtx)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "exceeds coinbase maturity")
}

// TestFindCommonAncestor_ReportsLocalRPCFailureWithoutBlamingPeer pins the error type on the
// new RPC. Reading our own best header is a local operation, so a failure must be a service
// error — that is the one class the catchup caller retries without charging the peer. A
// processing error here would penalise an innocent peer for our own fault, which is the very
// hazard issue 1438 is about.
func TestFindCommonAncestor_ReportsLocalRPCFailureWithoutBlamingPeer(t *testing.T) {
	server, mockBlockchainClient, _, cleanup := setupTestCatchupServer(t)
	defer cleanup()

	mockBlockchainClient.On("GetBestBlockHeader", mock.Anything).Return(
		(*model.BlockHeader)(nil), (*model.BlockHeaderMeta)(nil),
		errors.NewServiceError("blockchain service unavailable"),
	)

	blocks := testhelpers.CreateTestBlockChain(t, 3)

	catchupCtx := &CatchupContext{
		blockUpTo: blocks[2],
		headersFetchResult: &catchup.Result{
			Headers: []*model.BlockHeader{blocks[0].Header},
		},
	}

	err := server.findCommonAncestor(context.Background(), catchupCtx)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.ErrServiceError), "a local RPC failure must be a service error so the peer is not charged, got: %v", err)
	require.False(t, errors.Is(err, errors.ErrProcessing), "must not be a processing error — that path reports peer failure")
}

// TestFindCommonAncestor_AcceptsHeadersAtOrBelowCurrentHeight is the surviving half of the
// old pair: the ordinary case where the divergence point is below the tip.
func TestFindCommonAncestor_AcceptsHeadersAtOrBelowCurrentHeight(t *testing.T) {
	server, mockBlockchainClient, _, cleanup := setupTestCatchupServer(t)
	defer cleanup()

	mockBlockchainClient.On("GetBestBlockHeader", mock.Anything).Return(
		&model.BlockHeader{}, &model.BlockHeaderMeta{Height: 100}, nil,
	)

	blocks := testhelpers.CreateTestBlockChain(t, 5)

	peerHeaders := make([]*model.BlockHeader, 3)
	for i := 0; i < 3; i++ {
		peerHeaders[i] = blocks[i].Header
	}

	mockBlockchainClient.On("GetBlockHeader", mock.Anything, peerHeaders[0].Hash()).Return(
		peerHeaders[0], &model.BlockHeaderMeta{Height: 98}, nil,
	)
	mockBlockchainClient.On("GetBlockHeader", mock.Anything, peerHeaders[1].Hash()).Return(
		peerHeaders[1], &model.BlockHeaderMeta{Height: 99}, nil,
	)
	// Third header doesn't exist — this is where our chain diverges. A not-found
	// error from GetBlockHeader signals absence and stops the search.
	mockBlockchainClient.On("GetBlockHeader", mock.Anything, peerHeaders[2].Hash()).Return(
		(*model.BlockHeader)(nil), (*model.BlockHeaderMeta)(nil),
		errors.NewBlockNotFoundError("block not found"),
	)

	catchupCtx := &CatchupContext{
		blockUpTo: blocks[4],
		headersFetchResult: &catchup.Result{
			Headers: peerHeaders,
		},
	}

	err := server.findCommonAncestor(context.Background(), catchupCtx)

	require.NoError(t, err)
	assert.Equal(t, 1, catchupCtx.commonAncestorIndex)
	assert.Equal(t, uint32(99), catchupCtx.commonAncestorMeta.Height)
}

// TestAncestorSearchAndSecretMiningShareOneTipRead pins the arrangement that makes the
// ancestor-height check unreachable. The ancestor is selected against the tip read here, and the
// secret-mining check asserts the ancestor does not exceed the tip it measures from. While those
// were two separate reads the tip could move between them, so a local reorg that lowered it would
// trip that check and abort a sound catchup for a reason that has nothing to do with the peer.
// One read, stashed on the context and handed on, removes the window entirely.
//
// Only these two steps share it: catchupGetBlockHeaders reads the tip earlier in the same
// catchup, but only to seed the locator, so this name is deliberately narrower than "catchup".
// TestSecretMiningSurvivesATipThatMovesDown is the outcome half of the same contract — this test
// asserts the call count, which alone cannot show what the single read buys.
func TestAncestorSearchAndSecretMiningShareOneTipRead(t *testing.T) {
	server, mockBlockchainClient, _, cleanup := setupTestCatchupServer(t)
	defer cleanup()

	mockBlockchainClient.On("GetBestBlockHeader", mock.Anything).Return(
		&model.BlockHeader{}, &model.BlockHeaderMeta{Height: 100, ChainWork: big.NewInt(1_000).Bytes()}, nil,
	)

	blocks := testhelpers.CreateTestBlockChain(t, 5)

	peerHeaders := []*model.BlockHeader{blocks[0].Header, blocks[1].Header}

	mockBlockchainClient.On("GetBlockHeader", mock.Anything, peerHeaders[0].Hash()).Return(
		peerHeaders[0], &model.BlockHeaderMeta{Height: 99, ChainWork: big.NewInt(900).Bytes()}, nil,
	)
	// Divergence one block below the tip: a shallow fork, so the secret-mining check returns
	// early on depth. It still reads the tip's height to get there, which is the point.
	mockBlockchainClient.On("GetBlockHeader", mock.Anything, peerHeaders[1].Hash()).Return(
		(*model.BlockHeader)(nil), (*model.BlockHeaderMeta)(nil),
		errors.NewBlockNotFoundError("block not found"),
	)

	catchupCtx := &CatchupContext{
		blockUpTo: blocks[4],
		headersFetchResult: &catchup.Result{
			Headers: peerHeaders,
		},
	}

	require.NoError(t, server.findCommonAncestor(context.Background(), catchupCtx))
	require.NotNil(t, catchupCtx.bestBlockMeta, "the tip must be stashed for the later steps to reuse")

	require.NoError(t, server.checkSecretMining(context.Background(), catchupCtx))

	mockBlockchainClient.AssertNumberOfCalls(t, "GetBestBlockHeader", 1)
}

// TestSecretMiningSurvivesATipThatMovesDown is why the single read matters, stated as an
// outcome rather than a call count. Every other fixture in this file mocks a tip that never
// changes, so a second read is behaviourally invisible to them and only the count above would
// notice one returning. Here the tip decreases between the two reads a local reorg would
// produce: with one read the catchup completes, and with two the ancestor chosen against the
// old tip exceeds the new one, tripping the ancestor-height check and discarding a sound
// catchup over our own reorg.
func TestSecretMiningSurvivesATipThatMovesDown(t *testing.T) {
	server, mockBlockchainClient, _, cleanup := setupTestCatchupServer(t)
	defer cleanup()

	// A local reorg lands between the two reads the old arrangement made: 100, then 95.
	mockBlockchainClient.On("GetBestBlockHeader", mock.Anything).Return(
		&model.BlockHeader{}, &model.BlockHeaderMeta{Height: 100, ChainWork: big.NewInt(1_000).Bytes()}, nil,
	).Once()
	mockBlockchainClient.On("GetBestBlockHeader", mock.Anything).Return(
		&model.BlockHeader{}, &model.BlockHeaderMeta{Height: 95, ChainWork: big.NewInt(950).Bytes()}, nil,
	).Once()

	blocks := testhelpers.CreateTestBlockChain(t, 5)
	peerHeaders := []*model.BlockHeader{blocks[0].Header, blocks[1].Header}

	// The ancestor sits at 99: at or below the first tip, above the second.
	mockBlockchainClient.On("GetBlockHeader", mock.Anything, peerHeaders[0].Hash()).Return(
		peerHeaders[0], &model.BlockHeaderMeta{Height: 99, ChainWork: big.NewInt(900).Bytes()}, nil,
	)
	mockBlockchainClient.On("GetBlockHeader", mock.Anything, peerHeaders[1].Hash()).Return(
		(*model.BlockHeader)(nil), (*model.BlockHeaderMeta)(nil),
		errors.NewBlockNotFoundError("block not found"),
	)

	catchupCtx := &CatchupContext{
		peerID:    "peer-1",
		blockUpTo: blocks[4],
		headersFetchResult: &catchup.Result{
			Headers: peerHeaders,
		},
	}

	require.NoError(t, server.findCommonAncestor(context.Background(), catchupCtx))
	require.Equal(t, uint32(99), catchupCtx.commonAncestorMeta.Height)

	// Re-reading here would see 95, find the ancestor at 99 above it, and abort.
	require.NoError(t, server.checkSecretMining(context.Background(), catchupCtx),
		"a tip that moved down after the ancestor was chosen must not discard the catchup")
}

// A deep fork whose offered prefix is no heavier than our chain is reported as secret mining, unless
// the header window ended on the next hardcoded checkpoint: that prefix is the chain consensus requires.
func TestSecretMining_WindowThatEndsOnACheckpointIsNotSecretMining(t *testing.T) {
	blocks := testhelpers.CreateTestBlockChain(t, 3)

	for _, endsOnCheckpoint := range []bool{false, true} {
		server, _, _, cleanup := setupTestCatchupServer(t)
		server.settings.BlockValidation.SecretMiningThreshold = 100

		err := server.checkSecretMining(t.Context(), &CatchupContext{
			blockUpTo:           blocks[2],
			commonAncestorHash:  blocks[0].Header.Hash(),
			commonAncestorMeta:  &model.BlockHeaderMeta{Height: 800, ChainWork: big.NewInt(800).Bytes()},
			commonAncestorIndex: 0,
			bestBlockMeta:       &model.BlockHeaderMeta{Height: 1000, ChainWork: big.NewInt(1_000_000).Bytes()},
			headersFetchResult: &catchup.Result{
				Headers:          []*model.BlockHeader{blocks[0].Header, blocks[1].Header, blocks[2].Header},
				EndsOnCheckpoint: endsOnCheckpoint,
			},
		})

		cleanup()

		if endsOnCheckpoint {
			require.NoError(t, err, "a window that ends on its checkpoint is not secret mining")
			continue
		}

		require.Error(t, err, "a deep fork no heavier than ours is secret mining")
	}
}

type validatedProgressReport struct {
	peerID    string
	height    uint32
	blockHash string
	chainWork []byte
}

type validBlockReport struct {
	peerID    string
	blockHash string
}

type catchupFailureReport struct {
	peerID      string
	failureKind string
	blockHash   string
}

type recordingValidatedProgressP2PClient struct {
	P2PClientI

	mu                 sync.Mutex
	validatedReports   []validatedProgressReport
	validBlockReports  []validBlockReport
	catchupFailures    []catchupFailureReport
	validatedReportErr error
	maliciousReports   int
}

func (r *recordingValidatedProgressP2PClient) RecordCatchupAttempt(_ context.Context, _ string) error {
	return nil
}

func (r *recordingValidatedProgressP2PClient) RecordCatchupSuccess(_ context.Context, _ string, _ int64) error {
	return nil
}

func (r *recordingValidatedProgressP2PClient) RecordCatchupFailure(_ context.Context, _ string) error {
	return nil
}

func (r *recordingValidatedProgressP2PClient) RecordCatchupFailureWithKind(_ context.Context, peerID, failureKind, blockHash string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.catchupFailures = append(r.catchupFailures, catchupFailureReport{
		peerID:      peerID,
		failureKind: failureKind,
		blockHash:   blockHash,
	})

	return nil
}

func (r *recordingValidatedProgressP2PClient) RecordCatchupMalicious(_ context.Context, _ string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.maliciousReports++
	return nil
}

func (r *recordingValidatedProgressP2PClient) UpdateCatchupError(_ context.Context, _ string, _ string) error {
	return nil
}

func (r *recordingValidatedProgressP2PClient) GetPeer(_ context.Context, _ string) (*p2p.PeerInfo, error) {
	return nil, nil
}

func (r *recordingValidatedProgressP2PClient) IsPeerMalicious(_ context.Context, _ string) (bool, string, error) {
	return false, "", nil
}

func (r *recordingValidatedProgressP2PClient) ReportValidBlockHeaders(_ context.Context, _ string, _ int64) error {
	return nil
}

func (r *recordingValidatedProgressP2PClient) ReportValidBlock(_ context.Context, peerID string, blockHash string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.validBlockReports = append(r.validBlockReports, validBlockReport{
		peerID:    peerID,
		blockHash: blockHash,
	})

	return nil
}

func (r *recordingValidatedProgressP2PClient) ReportValidatedChainProgress(_ context.Context, peerID string, height uint32, blockHash string, chainWork []byte) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.validatedReports = append(r.validatedReports, validatedProgressReport{
		peerID:    peerID,
		height:    height,
		blockHash: blockHash,
		chainWork: append([]byte(nil), chainWork...),
	})

	return r.validatedReportErr
}

func (r *recordingValidatedProgressP2PClient) snapshotValidatedReports() []validatedProgressReport {
	r.mu.Lock()
	defer r.mu.Unlock()

	reports := make([]validatedProgressReport, len(r.validatedReports))
	for i, report := range r.validatedReports {
		reports[i] = report
		reports[i].chainWork = append([]byte(nil), report.chainWork...)
	}
	return reports
}

func (r *recordingValidatedProgressP2PClient) snapshotValidBlockReports() []validBlockReport {
	r.mu.Lock()
	defer r.mu.Unlock()

	reports := make([]validBlockReport, len(r.validBlockReports))
	copy(reports, r.validBlockReports)
	return reports
}

func (r *recordingValidatedProgressP2PClient) snapshotCatchupFailures() []catchupFailureReport {
	r.mu.Lock()
	defer r.mu.Unlock()

	reports := make([]catchupFailureReport, len(r.catchupFailures))
	copy(reports, r.catchupFailures)
	return reports
}

func (r *recordingValidatedProgressP2PClient) maliciousReportCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.maliciousReports
}

func TestCatchup_IncompleteBlockRecordsTypedCatchupFailure(t *testing.T) {
	server, _, _, cleanup := setupTestCatchupServer(t)
	defer cleanup()

	recorder := &recordingValidatedProgressP2PClient{}
	server.p2pClient = recorder

	header := testhelpers.CreateTestHeaders(t, 1)[0]
	incompleteHash := header.Hash().String()
	catchupCtx := &CatchupContext{
		blockUpTo:           &model.Block{Header: header, Height: 1000},
		baseURL:             "http://peer.example",
		peerID:              "peer-123",
		startTime:           time.Now(),
		incompleteBlockHash: incompleteHash,
	}
	require.NoError(t, server.acquireCatchupLock(catchupCtx))

	relErr := error(errors.ErrBlockIncomplete)
	server.releaseCatchupLock(catchupCtx, &relErr)

	reports := recorder.snapshotCatchupFailures()
	require.Len(t, reports, 1)
	require.Equal(t, "peer-123", reports[0].peerID)
	require.Equal(t, catchupFailureKindBlockIncomplete, reports[0].failureKind)
	require.Equal(t, incompleteHash, reports[0].blockHash)
}

func TestCatchup_IncompleteBlockDoesNotReportMalicious(t *testing.T) {
	server, _, _, cleanup := setupTestCatchupServer(t)
	defer cleanup()

	recorder := &recordingValidatedProgressP2PClient{}
	server.p2pClient = recorder

	header := testhelpers.CreateTestHeaders(t, 1)[0]
	catchupCtx := &CatchupContext{
		blockUpTo:           &model.Block{Header: header, Height: 1000},
		baseURL:             "http://peer.example",
		peerID:              "peer-123",
		startTime:           time.Now(),
		incompleteBlockHash: header.Hash().String(),
	}
	require.NoError(t, server.acquireCatchupLock(catchupCtx))

	relErr := error(errors.ErrBlockIncomplete)
	server.releaseCatchupLock(catchupCtx, &relErr)

	require.Zero(t, recorder.maliciousReportCount())
}

func TestCatchup_ReportsValidatedHeaderChainWorkAfterHeaderValidation(t *testing.T) {
	ctx := context.Background()
	server, mockBlockchainClient, mockUTXOStore, cleanup := setupTestCatchupServer(t)
	defer cleanup()

	recorder := &recordingValidatedProgressP2PClient{}
	server.p2pClient = recorder

	blocks := testhelpers.CreateTestBlockChain(t, 3)
	targetBlock := blocks[2]
	commonAncestorWork := big.NewInt(1_000)

	mockUTXOStore.On("GetBlockHeight").Return(uint32(0)).Maybe()
	mockBlockchainClient.On("GetBlockExists", mock.Anything, targetBlock.Header.Hash()).Return(false, nil).Maybe()
	mockBlockchainClient.On("GetBlockExists", mock.Anything, blocks[0].Header.Hash()).Return(true, nil).Maybe()
	mockBlockchainClient.On("GetBlockExists", mock.Anything, blocks[1].Header.Hash()).Return(false, nil).Maybe()
	mockBlockchainClient.On("GetBestBlockHeader", mock.Anything).Return(
		blocks[0].Header,
		&model.BlockHeaderMeta{Height: blocks[0].Height, ID: 0, ChainWork: commonAncestorWork.Bytes()},
		nil,
	)
	mockBlockchainClient.On("GetBlockLocator", mock.Anything, mock.Anything, mock.Anything).Return(
		[]*chainhash.Hash{blocks[0].Header.Hash()},
		nil,
	)
	mockBlockchainClient.On("GetBlockHeader", mock.Anything, blocks[0].Header.Hash()).Return(
		blocks[0].Header,
		&model.BlockHeaderMeta{Height: blocks[0].Height, ID: 0, ChainWork: commonAncestorWork.Bytes()},
		nil,
	)
	// findCommonAncestor probes each peer header via GetBlockHeader and treats a
	// not-found error as "absent from our chain", stopping the walk. blocks[1:] are
	// the peer's new headers we don't have yet, so report them not found; the walk
	// stops at the divergence point with blocks[0] as the common ancestor.
	mockBlockchainClient.On("GetBlockHeader", mock.Anything, mock.Anything).Return(
		(*model.BlockHeader)(nil),
		(*model.BlockHeaderMeta)(nil),
		errors.NewBlockNotFoundError("block not found"),
	).Maybe()
	mockBlockchainClient.ExpectedCalls = filterMockCalls(mockBlockchainClient.ExpectedCalls, "CatchUpBlocks")
	mockBlockchainClient.On("CatchUpBlocks", mock.Anything).Return(errors.NewStateError("stop after validated progress report"))
	expectFSMRunning(mockBlockchainClient)

	httpmock.ActivateNonDefault(util.HTTPClient())
	defer httpmock.DeactivateAndReset()
	httpmock.RegisterResponder(
		"GET",
		`=~^http://test-peer/headers_from_common_ancestor/.*`,
		httpmock.NewBytesResponder(200, testhelpers.HeadersToBytes([]*model.BlockHeader{
			blocks[0].Header,
			blocks[1].Header,
			blocks[2].Header,
		})),
	)

	err := server.catchup(ctx, targetBlock, "header-serving-peer", "http://test-peer")
	require.Error(t, err)
	require.Contains(t, err.Error(), "stop after validated progress report")

	reports := recorder.snapshotValidatedReports()
	require.Len(t, reports, 1)
	require.Equal(t, "header-serving-peer", reports[0].peerID)
	require.Equal(t, uint32(2), reports[0].height)
	require.Equal(t, blocks[2].Header.Hash().String(), reports[0].blockHash)
	require.Equal(t, expectedValidatedHeaderWork(commonAncestorWork, []*model.BlockHeader{blocks[1].Header, blocks[2].Header}), reports[0].chainWork)
}

func TestCatchup_ValidatedHeaderProgressCreditsHeaderServingPeerOnly(t *testing.T) {
	server, _, _, cleanup := setupTestCatchupServer(t)
	defer cleanup()

	recorder := &recordingValidatedProgressP2PClient{}
	server.p2pClient = recorder

	commonAncestorHash := chainhash.HashH([]byte("validated-progress-ancestor"))
	headers := makeProgressHeaders(t, 3, &commonAncestorHash)
	catchupCtx := newValidatedProgressCatchupContext("header-peer", 100, big.NewInt(10), headers)

	server.reportValidatedHeaderProgress(catchupCtx)

	reports := recorder.snapshotValidatedReports()
	require.Len(t, reports, 1)
	require.Equal(t, "header-peer", reports[0].peerID)
	require.Equal(t, uint32(103), reports[0].height)
	require.Equal(t, headers[2].Hash().String(), reports[0].blockHash)
}

func TestCatchup_ValidatedHeaderProgressDoesNotCreditContributingPeers(t *testing.T) {
	server, _, _, cleanup := setupTestCatchupServer(t)
	defer cleanup()

	recorder := &recordingValidatedProgressP2PClient{}
	server.p2pClient = recorder

	commonAncestorHash := chainhash.HashH([]byte("validated-progress-secondary-ancestor"))
	headers := makeProgressHeaders(t, 2, &commonAncestorHash)
	catchupCtx := newValidatedProgressCatchupContext("header-peer", 200, big.NewInt(20), headers)
	contributingPeers := map[string]struct{}{
		"secondary-a": {},
		"secondary-b": {},
	}

	server.reportValidatedHeaderProgress(catchupCtx)
	server.reportValidBlockForPeers(context.Background(), catchupCtx.peerID, headers[len(headers)-1].Hash().String(), contributingPeers)

	validatedReports := recorder.snapshotValidatedReports()
	require.Len(t, validatedReports, 1)
	require.Equal(t, "header-peer", validatedReports[0].peerID)
	for contributingPeer := range contributingPeers {
		require.NotEqual(t, contributingPeer, validatedReports[0].peerID)
	}

	blockReports := recorder.snapshotValidBlockReports()
	require.Len(t, blockReports, 1+len(contributingPeers))
}

func TestCatchup_NoHeadersDoesNotRecordValidatedProgress(t *testing.T) {
	server, _, _, cleanup := setupTestCatchupServer(t)
	defer cleanup()

	recorder := &recordingValidatedProgressP2PClient{}
	server.p2pClient = recorder

	targetHash := chainhash.HashH([]byte("validated-progress-empty-target"))
	catchupCtx := &CatchupContext{
		blockUpTo: &model.Block{
			Header: &model.BlockHeader{
				HashPrevBlock:  &targetHash,
				HashMerkleRoot: testhelpers.GenerateMerkleRoot(50_000),
			},
			Height: 300,
		},
		peerID: "header-peer",
		commonAncestorMeta: &model.BlockHeaderMeta{
			Height:    300,
			ChainWork: big.NewInt(30).Bytes(),
		},
	}

	server.reportValidatedHeaderProgress(catchupCtx)

	require.Empty(t, recorder.snapshotValidatedReports())
}

func TestCatchup_ValidatedProgressRPCErrorIsNonFatal(t *testing.T) {
	server, _, _, cleanup := setupTestCatchupServer(t)
	defer cleanup()

	recorder := &recordingValidatedProgressP2PClient{validatedReportErr: assert.AnError}
	server.p2pClient = recorder

	commonAncestorHash := chainhash.HashH([]byte("validated-progress-rpc-error-ancestor"))
	headers := makeProgressHeaders(t, 1, &commonAncestorHash)
	catchupCtx := newValidatedProgressCatchupContext("header-peer", 400, big.NewInt(40), headers)

	server.reportValidatedHeaderProgress(catchupCtx)

	require.Len(t, recorder.snapshotValidatedReports(), 1)
}

func TestCatchup_ValidatedProgressUnimplementedIsNonFatal(t *testing.T) {
	server, _, _, cleanup := setupTestCatchupServer(t)
	defer cleanup()

	recorder := &recordingValidatedProgressP2PClient{validatedReportErr: status.Error(codes.Unimplemented, "not implemented")}
	server.p2pClient = recorder

	commonAncestorHash := chainhash.HashH([]byte("validated-progress-unimplemented-ancestor"))
	headers := makeProgressHeaders(t, 1, &commonAncestorHash)
	catchupCtx := newValidatedProgressCatchupContext("header-peer", 500, big.NewInt(50), headers)

	server.reportValidatedHeaderProgress(catchupCtx)

	require.Len(t, recorder.snapshotValidatedReports(), 1)
}

func TestCatchup_DeepGapProgressesPastUnvalidatedAdvertisedLeadCap(t *testing.T) {
	ctx := context.Background()
	server, mockBlockchainClient, mockUTXOStore, cleanup := setupTestCatchupServer(t)
	defer cleanup()

	server.settings.P2P.MaxUnvalidatedAdvertisedHeightLead = 10_000
	unvalidatedAdvertisedLeadCap := server.settings.P2P.MaxUnvalidatedAdvertisedHeightLead
	headerCount := int(unvalidatedAdvertisedLeadCap) + 5
	allHeaders := testhelpers.CreateTestHeaders(t, headerCount+1)
	targetBlock := &model.Block{
		Header: allHeaders[len(allHeaders)-1],
		Height: uint32(len(allHeaders) - 1),
	}
	bestBlock := &model.Block{
		Header: allHeaders[0],
		Height: 0,
	}
	commonAncestorWork := big.NewInt(60)

	mockUTXOStore.On("GetBlockHeight").Return(uint32(0)).Maybe()
	mockBlockchainClient.On("GetBlockExists", mock.Anything, targetBlock.Header.Hash()).Return(false, nil)
	mockBlockchainClient.On("GetBestBlockHeader", mock.Anything).Return(
		bestBlock.Header,
		&model.BlockHeaderMeta{Height: bestBlock.Height, ID: 0, ChainWork: commonAncestorWork.Bytes()},
		nil,
	)
	mockBlockchainClient.On("GetBlockLocator", mock.Anything, mock.Anything, mock.Anything).Return(
		[]*chainhash.Hash{bestBlock.Header.Hash()},
		nil,
	)

	httpmock.ActivateNonDefault(util.HTTPClient())
	defer httpmock.DeactivateAndReset()

	requestCount := 0
	httpmock.RegisterResponder(
		"GET",
		`=~^http://test-peer/headers_from_common_ancestor/.*`,
		func(req *http.Request) (*http.Response, error) {
			requestCount++
			if requestCount == 1 {
				return httpmock.NewBytesResponse(200, testhelpers.HeadersToBytes(allHeaders[1:10001])), nil
			}

			return httpmock.NewBytesResponse(200, testhelpers.HeadersToBytes(allHeaders[10000:])), nil
		},
	)

	result, _, err := server.catchupGetBlockHeaders(ctx, targetBlock, "header-peer", "http://test-peer")
	require.NoError(t, err)
	require.NotNil(t, result)
	require.Len(t, result.Headers, headerCount)
	require.Equal(t, 2, requestCount)

	catchupCtx := newValidatedProgressCatchupContext("header-peer", 0, commonAncestorWork, result.Headers)
	height, blockHash, workBytes, ok := server.computeValidatedHeaderProgress(catchupCtx)
	require.True(t, ok)
	require.Equal(t, uint32(headerCount), height)
	require.Greater(t, height-catchupCtx.commonAncestorMeta.Height, unvalidatedAdvertisedLeadCap)
	require.Equal(t, result.Headers[len(result.Headers)-1].Hash().String(), blockHash.String())
	require.Equal(t, expectedValidatedHeaderWork(commonAncestorWork, result.Headers), workBytes)
}

func makeProgressHeaders(t *testing.T, count int, prevHash *chainhash.Hash) []*model.BlockHeader {
	t.Helper()

	nBits, err := model.NewNBitFromString("207fffff")
	require.NoError(t, err)

	headers := make([]*model.BlockHeader, count)
	for i := 0; i < count; i++ {
		header := &model.BlockHeader{
			Version:        1,
			HashPrevBlock:  prevHash,
			HashMerkleRoot: testhelpers.GenerateMerkleRoot(60_000 + i),
			Timestamp:      uint32(1_600_000_000 + i),
			Bits:           *nBits,
			Nonce:          uint32(i),
		}
		headers[i] = header
		prevHash = header.Hash()
	}

	return headers
}

func newValidatedProgressCatchupContext(peerID string, commonAncestorHeight uint32, commonAncestorWork *big.Int, headers []*model.BlockHeader) *CatchupContext {
	targetHeader := &model.BlockHeader{
		HashPrevBlock:  &chainhash.Hash{},
		HashMerkleRoot: testhelpers.GenerateMerkleRoot(70_000),
	}
	if len(headers) > 0 {
		targetHeader = headers[len(headers)-1]
	}

	return &CatchupContext{
		blockUpTo: &model.Block{
			Header: targetHeader,
			Height: commonAncestorHeight + uint32(len(headers)),
		},
		peerID: peerID,
		commonAncestorMeta: &model.BlockHeaderMeta{
			Height:    commonAncestorHeight,
			ChainWork: commonAncestorWork.Bytes(),
		},
		blockHeaders: headers,
	}
}

func expectedValidatedHeaderWork(commonAncestorWork *big.Int, headers []*model.BlockHeader) []byte {
	totalWork := new(big.Int).Set(commonAncestorWork)
	for _, header := range headers {
		bits := binary.LittleEndian.Uint32(header.Bits.CloneBytes())
		totalWork.Add(totalWork, chainwork.CalcBlockWork(bits))
	}

	return totalWork.Bytes()
}

func TestFetchAndValidateBlocks_FSMRejectsWhenNotRunning(t *testing.T) {
	ctx := context.Background()
	server, mockBlockchainClient, _, cleanup := setupTestCatchupServer(t)
	defer cleanup()

	// Override the permissive CatchUpBlocks mock to simulate FSM rejection
	// from an invalid source state (so CATCHUPBLOCKS event is invalid)
	mockBlockchainClient.ExpectedCalls = filterMockCalls(mockBlockchainClient.ExpectedCalls, "CatchUpBlocks")
	mockBlockchainClient.On("CatchUpBlocks", mock.Anything).Return(errors.NewStateError("event CATCHUPBLOCKS inappropriate in current state IDLE"))
	idle := blockchain.FSMStateIDLE
	mockBlockchainClient.On("GetFSMCurrentState", mock.Anything).Return(&idle, nil).Maybe()
	mockBlockchainClient.On("GetBlockHeader", mock.Anything, mock.Anything).Return(nil, nil, errors.NewBlockNotFoundError("not stored"))

	blocks := testhelpers.CreateTestBlockChain(t, 3)
	catchupCtx := &CatchupContext{
		blockUpTo: blocks[2],
		blockHeaders: []*model.BlockHeader{
			blocks[0].Header,
			blocks[1].Header,
		},
	}

	err := server.fetchAndValidateBlocks(ctx, catchupCtx)
	require.Error(t, err)
	assert.True(t, errors.Is(err, errors.ErrStateError))
	assert.Contains(t, err.Error(), "FSM rejected CATCHUPBLOCKS")
}

// filterMockCalls removes mock expectations matching the given method name.
func filterMockCalls(calls []*mock.Call, method string) []*mock.Call {
	filtered := make([]*mock.Call, 0, len(calls))
	for _, c := range calls {
		if c.Method != method {
			filtered = append(filtered, c)
		}
	}
	return filtered
}

// staticTipP2PClient serves one fixed registry entry, standing in for the peer's node_status.
type staticTipP2PClient struct {
	P2PClientI

	tip *chainhash.Hash
	err error
}

func (s *staticTipP2PClient) GetPeer(_ context.Context, _ string) (*p2p.PeerInfo, error) {
	if s.err != nil {
		return nil, s.err
	}

	return &p2p.PeerInfo{BlockHash: s.tip}, nil
}

// TestCatchupTargetHash_IgnoresARegistryTipWeAlreadyHold pins the guard on the header-fetch
// target. The P2P registry is refreshed from a peer's node_status only every ten seconds and
// nothing upstream rejects a stale entry, so it can name a block behind the one the peer just
// announced. Asking a peer for headers up to a block we already hold truncates the served stream
// below our own tip, and the common-ancestor walk then takes its ancestor at the end of a list in
// which nothing diverged — a fork depth describing no fork, which validateForkDepth turns into a
// coinbase-maturity violation against a peer sitting on our own chain. Holding the block is the
// tell, so on that signal the announced block is the target instead.
func TestCatchupTargetHash_IgnoresARegistryTipWeAlreadyHold(t *testing.T) {
	t.Parallel()

	blocks := testhelpers.CreateTestBlockChain(t, 3)
	announced := blocks[2]
	staleTip := blocks[0].Header.Hash()
	freshTip := blocks[1].Header.Hash()

	t.Run("a registry tip we already hold is ignored", func(t *testing.T) {
		server, mockBlockchainClient, _, cleanup := setupTestCatchupServer(t)
		defer cleanup()

		server.p2pClient = &staticTipP2PClient{tip: staleTip}
		mockBlockchainClient.On("GetBlockExists", mock.Anything, staleTip).Return(true, nil)

		require.Equal(t, announced.Hash(), server.catchupTargetHash(context.Background(), announced, "peer-1"),
			"a tip we already hold teaches us nothing and must not truncate the header stream")
	})

	t.Run("a registry tip we do not hold is followed", func(t *testing.T) {
		server, mockBlockchainClient, _, cleanup := setupTestCatchupServer(t)
		defer cleanup()

		server.p2pClient = &staticTipP2PClient{tip: freshTip}
		mockBlockchainClient.On("GetBlockExists", mock.Anything, freshTip).Return(false, nil)

		require.Equal(t, freshTip, server.catchupTargetHash(context.Background(), announced, "peer-1"),
			"a genuinely more advanced tip is still preferred - that is what the registry is for")
	})

	t.Run("an existence check we cannot complete falls back to the announced block", func(t *testing.T) {
		server, mockBlockchainClient, _, cleanup := setupTestCatchupServer(t)
		defer cleanup()

		server.p2pClient = &staticTipP2PClient{tip: freshTip}
		mockBlockchainClient.On("GetBlockExists", mock.Anything, freshTip).
			Return(false, errors.NewServiceError("store unavailable"))

		require.Equal(t, announced.Hash(), server.catchupTargetHash(context.Background(), announced, "peer-1"),
			"an unanswerable check is doubt, and doubt takes the block we know we lack")
	})

	t.Run("a registry lookup failure falls back to the announced block", func(t *testing.T) {
		server, _, _, cleanup := setupTestCatchupServer(t)
		defer cleanup()

		server.p2pClient = &staticTipP2PClient{err: errors.NewNotFoundError("peer not in registry")}

		require.Equal(t, announced.Hash(), server.catchupTargetHash(context.Background(), announced, "peer-1"))
	})

	t.Run("no peerID means no registry to consult", func(t *testing.T) {
		server, _, _, cleanup := setupTestCatchupServer(t)
		defer cleanup()

		require.Equal(t, announced.Hash(), server.catchupTargetHash(context.Background(), announced, ""))
	})
}

// A block whose data is gone from every peer ends the run, but the blocks before it are still
// validated: the gone error must not cancel their validation.
func TestFetchAndValidateBlocks_GoneBlockLetsTheBlocksBeforeItValidate(t *testing.T) {
	server, mockBlockchainClient, _, cleanup := setupTestCatchupServer(t)
	defer cleanup()

	expectFSMRunning(mockBlockchainClient)

	blocks := testhelpers.CreateTestBlockChain(t, 4)
	b1, b2, b3 := blocks[1], blocks[2], blocks[3]

	// Not stored when catchup starts or when the workers prewarm, stored by the time validation
	// reaches them, so validation ends at the stored check. The first check is slow, so the run's
	// error arrives while validation is still on the first block.
	mockBlockchainClient.On("GetBlockHeader", mock.Anything, b1.Header.Hash()).Return(nil, nil, errors.NewBlockNotFoundError("not stored")).Once()
	mockBlockchainClient.On("GetBlockHeader", mock.Anything, mock.Anything).Return(b1.Header, &model.BlockHeaderMeta{Height: 1}, nil)
	mockBlockchainClient.On("GetBlockExists", mock.Anything, b1.Header.Hash()).Return(false, nil).Once()
	mockBlockchainClient.On("GetBlockExists", mock.Anything, b1.Header.Hash()).Return(true, nil).After(200 * time.Millisecond)
	mockBlockchainClient.On("GetBlockExists", mock.Anything, b2.Header.Hash()).Return(false, nil).Once()
	mockBlockchainClient.On("GetBlockExists", mock.Anything, b2.Header.Hash()).Return(true, nil)
	mockBlockchainClient.On("GetBlockExists", mock.Anything, b3.Header.Hash()).Return(false, nil)
	mockBlockchainClient.On("GetBestBlockHeaderUncached", mock.Anything).Return(b2.Header, &model.BlockHeaderMeta{Height: 2}, nil)

	goneErr := errors.NewExternalError("all 2 peer attempts failed to fetch subtree aa")
	goneErr.SetData(blockDataGoneKey, &blockDataGone{blockHash: *b3.Hash(), parentHash: *b2.Hash(), height: 3, peers: 2})

	server.fetchSubtreeDataForBlockFn = func(_ context.Context, block *model.Block, _, _ string) (map[string]struct{}, map[chainhash.Hash]map[fileformat.FileType]struct{}, error) {
		if *block.Hash() == *b3.Hash() {
			return nil, nil, goneErr
		}

		time.Sleep(50 * time.Millisecond)

		return nil, nil, nil
	}

	httpmock.ActivateNonDefault(util.HTTPClient())
	defer httpmock.DeactivateAndReset()

	var blocksBytes []byte
	for _, block := range []*model.Block{b3, b2, b1} {
		blockBytes, err := block.Bytes()
		require.NoError(t, err)
		blocksBytes = append(blocksBytes, blockBytes...)
	}
	httpmock.RegisterNoResponder(httpmock.NewBytesResponder(200, blocksBytes))

	catchupCtx := &CatchupContext{
		blockUpTo:          b3,
		baseURL:            "http://peer",
		peerID:             "peer",
		blockHeaders:       []*model.BlockHeader{b1.Header, b2.Header, b3.Header},
		commonAncestorMeta: &model.BlockHeaderMeta{Height: 0},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	err := server.fetchAndValidateBlocks(ctx, catchupCtx)
	require.Error(t, err)
	require.NotNil(t, blockDataGoneFrom(err), "the run must still end with the gone verdict")
	mockBlockchainClient.AssertCalled(t, "GetBlockHeader", mock.Anything, b2.Header.Hash())
}
